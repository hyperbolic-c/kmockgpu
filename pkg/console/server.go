package console

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/console/presets"
	"github.com/hyperbolic-c/kmockgpu/pkg/console/ui"
	"github.com/hyperbolic-c/kmockgpu/pkg/controller"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	maxRequestBodyBytes = 1 << 20 // 1 MiB
	maxOverrideTempMC   = 150000  // 150 °C
	maxOverridePowerMW  = 2000000 // 2000 W
	maxOverrideTTLSec   = 86400   // 24h
)

var invalidDNSChars = regexp.MustCompile(`[^a-z0-9-]+`)

// Config configures the kmockgpu-console HTTP server.
type Config struct {
	Store                Store
	Namespace            string
	ClusterName          string
	AuthMode             AuthMode
	AuthToken            string
	CookieSigningKey     string
	AllowAnonymous       bool
	SecureCookie         bool
	AllowPodDrain        bool
	StatusStaleThreshold time.Duration
	UIMode               ui.Mode
	Version              string
}

// Server serves the Console REST API, SSE stream, and embedded React UI.
type Server struct {
	cfg    Config
	auth   *authenticator
	events *EventHub
	mux    *http.ServeMux
}

// NewServer constructs and validates a kmockgpu-console Server (fail-closed on invalid auth config).
func NewServer(cfg Config) (*Server, error) {
	if cfg.Store == nil {
		return nil, errors.New("console Store must not be nil")
	}
	if cfg.Namespace == "" {
		cfg.Namespace = "kmockgpu-system"
	}
	if cfg.UIMode == "" {
		cfg.UIMode = ui.ModeEmbedded
	}
	if cfg.Version == "" {
		cfg.Version = "v0.2.0"
	}
	if cfg.StatusStaleThreshold <= 0 {
		cfg.StatusStaleThreshold = DefaultStatusStaleThreshold
	}
	auth, err := newAuthenticator(cfg.AuthMode, cfg.AuthToken, cfg.CookieSigningKey, cfg.AllowAnonymous, cfg.SecureCookie)
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg:    cfg,
		auth:   auth,
		events: NewEventHub(),
		mux:    http.NewServeMux(),
	}
	s.registerRoutes()
	return s, nil
}

// Handler returns the root http.Handler wrapped with auth, CSRF, audit, and security headers.
func (s *Server) Handler() http.Handler {
	return s.auth.middleware(s.mux)
}

// EventHub returns the SSE event broadcaster.
func (s *Server) EventHub() *EventHub { return s.events }

// Close gracefully closes all active SSE subscriber streams.
func (s *Server) Close() { s.events.Close() }

func (s *Server) registerRoutes() {
	// Probes & UI runtime config (Codex P1-11: /readyz verifies K8s Store reachability!)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "ok")
	})
	s.mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := s.cfg.Store.Ping(ctx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, "not ready: kubernetes store unavailable: %v\n", err)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "ready")
	})
	s.mux.HandleFunc("GET /ui-config.json", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"authMode":      s.auth.mode,
			"clusterName":   s.cfg.ClusterName,
			"namespace":     s.cfg.Namespace,
			"version":       s.cfg.Version,
			"allowPodDrain": s.cfg.AllowPodDrain,
		})
	})

	// Auth endpoints
	s.mux.HandleFunc("POST /api/v1/auth/login", s.auth.handleLogin)
	s.mux.HandleFunc("POST /api/v1/auth/logout", s.auth.handleLogout)
	s.mux.HandleFunc("GET /api/v1/auth/me", s.auth.handleMe)

	// System & Overview
	s.mux.HandleFunc("GET /api/v1/system/info", s.handleSystemInfo)
	s.mux.HandleFunc("GET /api/v1/overview", s.handleOverview)

	// Nodes & per-node GPU config
	s.mux.HandleFunc("GET /api/v1/nodes", s.handleListNodes)
	s.mux.HandleFunc("GET /api/v1/nodes/{nodeName}", s.handleGetNode)
	s.mux.HandleFunc("PUT /api/v1/nodes/{nodeName}/gpu-config", s.handleSetNodeGPUConfig)
	s.mux.HandleFunc("DELETE /api/v1/nodes/{nodeName}/gpu-config", s.handleDeleteNodeGPUConfig)
	s.mux.HandleFunc("POST /api/v1/nodes/{nodeName}/drain-mock-pods", s.handleDrainNodeMockPods)

	// Telemetry Overrides
	s.mux.HandleFunc("PUT /api/v1/nodes/{nodeName}/devices/{deviceUID}/override", s.handleUpsertOverride)
	s.mux.HandleFunc("DELETE /api/v1/nodes/{nodeName}/devices/{deviceUID}/override", s.handleDeleteOverride)

	// Catalog & Profiles
	s.mux.HandleFunc("GET /api/v1/catalog/presets", s.handleListPresets)
	s.mux.HandleFunc("GET /api/v1/profiles", s.handleListProfiles)
	s.mux.HandleFunc("POST /api/v1/profiles", s.handleCreateProfile)
	s.mux.HandleFunc("GET /api/v1/profiles/{name}", s.handleGetProfile)
	s.mux.HandleFunc("PUT /api/v1/profiles/{name}", s.handleUpdateProfile)
	s.mux.HandleFunc("DELETE /api/v1/profiles/{name}", s.handleDeleteProfile)
	s.mux.HandleFunc("POST /api/v1/profiles/validate", s.handleValidateProfile)

	// NodePools
	s.mux.HandleFunc("GET /api/v1/node-pools", s.handleListNodePools)
	s.mux.HandleFunc("POST /api/v1/node-pools", s.handleCreateNodePool)
	s.mux.HandleFunc("GET /api/v1/node-pools/{name}", s.handleGetNodePool)
	s.mux.HandleFunc("PUT /api/v1/node-pools/{name}", s.handleUpdateNodePool)
	s.mux.HandleFunc("DELETE /api/v1/node-pools/{name}", s.handleDeleteNodePool)
	s.mux.HandleFunc("POST /api/v1/node-pools/preview", s.handlePreviewNodePool)

	// FaultPolicies
	s.mux.HandleFunc("GET /api/v1/fault-policies", s.handleListFaultPolicies)
	s.mux.HandleFunc("POST /api/v1/fault-policies", s.handleCreateFaultPolicy)
	s.mux.HandleFunc("GET /api/v1/fault-policies/{name}", s.handleGetFaultPolicy)
	s.mux.HandleFunc("PUT /api/v1/fault-policies/{name}", s.handleUpdateFaultPolicy)
	s.mux.HandleFunc("DELETE /api/v1/fault-policies/{name}", s.handleDeleteFaultPolicy)

	// Real-time SSE events
	s.mux.Handle("GET /api/v1/events/stream", s.events)

	// Embedded UI fallback for all non-API paths
	s.mux.Handle("/", ui.Handler(s.cfg.UIMode))
}

// --- DTOs ---

type NodeDetail struct {
	Name            string                                   `json:"name"`
	Ready           bool                                     `json:"ready"`
	Labels          map[string]string                        `json:"labels"`
	KubeletVersion  string                                   `json:"kubeletVersion,omitempty"`
	OSImage         string                                   `json:"osImage,omitempty"`
	Capacity        map[string]string                        `json:"capacity,omitempty"`
	Allocatable     map[string]string                        `json:"allocatable,omitempty"`
	AgentOnline     bool                                     `json:"agentOnline"`
	Phase           agent.AgentPhase                         `json:"phase"`
	PoolName        string                                   `json:"poolName,omitempty"`
	ProfileName     string                                   `json:"profileName,omitempty"`
	BindingMode     string                                   `json:"bindingMode,omitempty"` // per-node | node-pool | none
	ManagedBy       string                                   `json:"managedBy,omitempty"`
	ConflictedPools []string                                 `json:"conflictedPools,omitempty"`
	Status          *agent.NodeStatusDoc                     `json:"status,omitempty"`
	Overrides       map[string]state.DeviceTelemetryOverride `json:"overrides,omitempty"`
	FaultAcks       map[string]agent.FaultIntentAck          `json:"faultAcks,omitempty"`
}

type OverviewSummary struct {
	TotalNodes        int                              `json:"totalNodes"`
	ActiveMockNodes   int                              `json:"activeMockNodes"`
	IdleNodes         int                              `json:"idleNodes"`
	BlockedNodes      int                              `json:"blockedNodes"`
	ErrorNodes        int                              `json:"errorNodes"`
	OfflineNodes      int                              `json:"offlineNodes"`
	TotalDevices      int                              `json:"totalDevices"`
	HealthyDevices    int                              `json:"healthyDevices"`
	AllocatedDevices  int                              `json:"allocatedDevices"`
	ActiveAllocations int                              `json:"activeAllocations"`
	ActiveFaults      int                              `json:"activeFaults"`
	ProfileCount      int                              `json:"profileCount"`
	NodePoolCount     int                              `json:"nodePoolCount"`
	FaultPolicyCount  int                              `json:"faultPolicyCount"`
	ByVendor          map[model.VendorID]VendorSummary `json:"byVendor"`
}

type VendorSummary struct {
	Total     int `json:"total"`
	Healthy   int `json:"healthy"`
	Allocated int `json:"allocated"`
}

type NodeGPUConfigRequest struct {
	ProfileRef string                      `json:"profileRef,omitempty"`
	Groups     []presets.GroupBuildRequest `json:"groups,omitempty"`
	RandomSeed int64                       `json:"randomSeed,omitempty"`
}

type OverrideRequest struct {
	TemperatureMilliC    *int64  `json:"temperatureMilliC,omitempty"`
	PowerUsageMilliWatts *int64  `json:"powerUsageMilliWatts,omitempty"`
	MemoryUsedBytes      *uint64 `json:"memoryUsedBytes,omitempty"`
	ComputeUtilBP        *int64  `json:"computeUtilBP,omitempty"`
	TTLSeconds           int64   `json:"ttlSeconds,omitempty"`
}

// --- Handlers ---

func (s *Server) handleSystemInfo(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version":       s.cfg.Version,
		"namespace":     s.cfg.Namespace,
		"clusterName":   s.cfg.ClusterName,
		"authMode":      s.auth.mode,
		"uiMode":        s.cfg.UIMode,
		"allowPodDrain": s.cfg.AllowPodDrain,
	})
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	details, profiles, pools, faults, err := s.aggregateCluster(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "CLUSTER_QUERY_FAILED", err.Error(), nil)
		return
	}
	ov := OverviewSummary{
		TotalNodes:       len(details),
		ProfileCount:     len(profiles),
		NodePoolCount:    len(pools),
		FaultPolicyCount: len(faults),
		ByVendor:         make(map[model.VendorID]VendorSummary),
	}
	for _, n := range details {
		if !n.AgentOnline {
			ov.OfflineNodes++
			continue
		}
		switch n.Phase {
		case agent.AgentPhaseActive:
			ov.ActiveMockNodes++
		case agent.AgentPhaseIdle:
			ov.IdleNodes++
		case agent.AgentPhaseBlocked:
			ov.BlockedNodes++
			ov.ActiveMockNodes++
		case agent.AgentPhaseError:
			ov.ErrorNodes++
		}
		if n.Status != nil {
			// Codex P1-25: Derive allocated device counts strictly from authoritative AllocationSets (NOT telemetry overrides!).
			allocatedDevUIDs := make(map[string]bool)
			for _, alloc := range n.Status.Allocations {
				if alloc.Phase == model.AllocationPhaseReleased || alloc.Phase == model.AllocationPhaseRevoked || alloc.Phase == model.AllocationPhaseFailed {
					continue
				}
				ov.ActiveAllocations++
				for _, ent := range alloc.Entries {
					allocatedDevUIDs[ent.DeviceUID] = true
				}
			}
			for _, d := range n.Status.Devices {
				ov.TotalDevices++
				vs := ov.ByVendor[d.Vendor]
				vs.Total++
				if d.Healthy {
					ov.HealthyDevices++
					vs.Healthy++
				}
				if allocatedDevUIDs[d.UID] {
					ov.AllocatedDevices++
					vs.Allocated++
				}
				ov.ByVendor[d.Vendor] = vs
				ov.ActiveFaults += len(d.ActiveFaults)
			}
		}
	}
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	details, _, _, _, err := s.aggregateCluster(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, details)
}

func (s *Server) handleGetNode(w http.ResponseWriter, r *http.Request) {
	nodeName := r.PathValue("nodeName")
	details, _, _, _, err := s.aggregateCluster(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "GET_NODE_FAILED", err.Error(), nil)
		return
	}
	for _, d := range details {
		if d.Name == nodeName {
			writeJSON(w, http.StatusOK, d)
			return
		}
	}
	writeError(w, http.StatusNotFound, "NODE_NOT_FOUND", fmt.Sprintf("node %q not found", nodeName), nil)
}

func (s *Server) handleSetNodeGPUConfig(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	dryRun, err := parseDryRunParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUERY_PARAM", err.Error(), nil)
		return
	}
	nodeName := r.PathValue("nodeName")

	var req NodeGPUConfigRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	// Codex P2-02: Require exactly one of profileRef or groups (never silently pick one!).
	if req.ProfileRef != "" && len(req.Groups) > 0 {
		writeError(w, http.StatusUnprocessableEntity, "AMBIGUOUS_CONFIG", "specify either profileRef or groups, not both", nil)
		return
	}
	if req.ProfileRef == "" && len(req.Groups) == 0 {
		writeError(w, http.StatusUnprocessableEntity, "EMPTY_GROUPS", "either profileRef or at least one accelerator group is required", nil)
		return
	}

	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	var targetNode *KubeNodeInfo
	for i := range nodes {
		if nodes[i].Name == nodeName {
			targetNode = &nodes[i]
			break
		}
	}
	if targetNode == nil {
		writeError(w, http.StatusNotFound, "NODE_NOT_FOUND", fmt.Sprintf("node %q not found", nodeName), nil)
		return
	}

	// Codex P1-17: Resolve actual kubernetes.io/hostname label and verify it selects EXACTLY targetNode!
	hostnameVal := targetNode.Labels["kubernetes.io/hostname"]
	if hostnameVal == "" {
		writeError(w, http.StatusUnprocessableEntity, "MISSING_HOSTNAME_LABEL",
			fmt.Sprintf("node %q lacks kubernetes.io/hostname label required for per-node binding", nodeName), nil)
		return
	}
	for _, other := range nodes {
		if other.Name != nodeName && other.Labels["kubernetes.io/hostname"] == hostnameVal {
			writeError(w, http.StatusConflict, "DUPLICATE_HOSTNAME_LABEL",
				fmt.Sprintf("multiple nodes share kubernetes.io/hostname=%q; use a unique label selector via MockNodePool instead", hostnameVal), nil)
			return
		}
	}

	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_STATUSES_FAILED", err.Error(), nil)
		return
	}

	poolName := perNodePoolName(nodeName)
	profileName := perNodeProfileName(nodeName)

	// Codex P0-04: Verify existing per-node pool ownership BEFORE mutation (refuse to hijack unrelated/GitOps CRD!).
	var existingPool *v1alpha1.MockNodePool
	if ep, gerr := s.cfg.Store.GetNodePool(ctx, poolName); gerr == nil {
		if !isOwnedPerNodePool(ep, nodeName) {
			writeError(w, http.StatusConflict, "OWNERSHIP_CONFLICT",
				fmt.Sprintf("existing MockNodePool %q is not a console per-node binding for %q", poolName, nodeName), nil)
			return
		}
		existingPool = ep
	} else if !apierrors.IsNotFound(gerr) {
		writeError(w, http.StatusServiceUnavailable, "GET_POOL_FAILED", gerr.Error(), nil)
		return
	}

	var (
		profileToUse    *v1alpha1.MockAcceleratorProfile
		existingProfile *v1alpha1.MockAcceleratorProfile
		createProfile   bool
	)
	if req.ProfileRef != "" {
		prof, gerr := s.cfg.Store.GetProfile(ctx, req.ProfileRef)
		if gerr != nil {
			if apierrors.IsNotFound(gerr) {
				writeError(w, http.StatusNotFound, "PROFILE_NOT_FOUND", fmt.Sprintf("profile %q not found", req.ProfileRef), nil)
				return
			}
			writeError(w, http.StatusServiceUnavailable, "GET_PROFILE_FAILED", gerr.Error(), nil)
			return
		}
		profileToUse = prof
		profileName = prof.Metadata.Name
	} else {
		if ep, gerr := s.cfg.Store.GetProfile(ctx, profileName); gerr == nil {
			if !isOwnedPerNodeProfile(ep, nodeName) {
				writeError(w, http.StatusConflict, "OWNERSHIP_CONFLICT",
					fmt.Sprintf("existing MockAcceleratorProfile %q is not a console per-node profile for %q", profileName, nodeName), nil)
				return
			}
			existingProfile = ep
		} else if !apierrors.IsNotFound(gerr) {
			writeError(w, http.StatusServiceUnavailable, "GET_PROFILE_FAILED", gerr.Error(), nil)
			return
		}

		groups := make([]v1alpha1.AcceleratorGroupSpec, 0, len(req.Groups))
		baseCounts := make(map[string]int)
		usedNames := make(map[string]bool)
		for _, gr := range req.Groups {
			built, berr := presets.BuildAcceleratorGroup(gr)
			if berr != nil {
				writeError(w, http.StatusUnprocessableEntity, "INVALID_PRESET_GROUP", berr.Error(), nil)
				return
			}
			// Codex P0-2: Deduplicate repeated preset group names cleanly without infinite loop!
			baseName := built.Name
			idx := baseCounts[baseName]
			candidate := baseName
			if idx > 0 {
				candidate = fmt.Sprintf("%s-%d", baseName, idx)
			}
			for usedNames[candidate] {
				idx++
				candidate = fmt.Sprintf("%s-%d", baseName, idx)
			}
			baseCounts[baseName] = idx
			usedNames[candidate] = true
			built.Name = candidate
			groups = append(groups, built)
		}
		profileToUse = &v1alpha1.MockAcceleratorProfile{
			APIVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindAcceleratorProfile,
			Metadata: v1alpha1.ObjectMeta{
				Name: profileName,
				Labels: map[string]string{
					controller.ManagedByLabelKey:  ConsoleManagedByValue,
					BindingModeLabelKey:           BindingModePerNode,
					controller.TargetNodeLabelKey: agent.BoundedLabelValue(nodeName),
				},
				Annotations: map[string]string{
					controller.TargetNodeLabelKey: nodeName,
				},
			},
			Spec: v1alpha1.NodeProfileSpec{
				RandomSeed:        req.RandomSeed,
				AcceleratorGroups: groups,
			},
		}
		if existingProfile != nil {
			profileToUse.Metadata.ResourceVersion = existingProfile.Metadata.ResourceVersion
		}
		profileToUse.ApplyDefaults()
		createProfile = true
	}

	pool := &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindNodePool,
		Metadata: v1alpha1.ObjectMeta{
			Name: poolName,
			Labels: map[string]string{
				controller.ManagedByLabelKey:  ConsoleManagedByValue,
				BindingModeLabelKey:           BindingModePerNode,
				controller.TargetNodeLabelKey: agent.BoundedLabelValue(nodeName),
			},
			Annotations: map[string]string{
				controller.TargetNodeLabelKey: nodeName,
			},
		},
		Spec: v1alpha1.MockNodePoolSpec{
			NodeSelector: map[string]string{"kubernetes.io/hostname": hostnameVal},
			ProfileRef:   profileName,
		},
	}
	if existingPool != nil {
		pool.Metadata.ResourceVersion = existingPool.Metadata.ResourceVersion
	}

	preflight := RunPreflight(profileToUse, pool, pools, nodes, statuses, PreflightOptions{
		Now:                 time.Now().UTC(),
		StaleThreshold:      s.cfg.StatusStaleThreshold,
		RequireOnlineStatus: true,
	})
	if dryRun {
		writeJSON(w, http.StatusOK, preflight)
		return
	}
	if !preflight.OK {
		writeError(w, preflight.StatusCode, "PREFLIGHT_FAILED", "configuration failed preflight checks", preflight)
		return
	}

	// Upsert managed per-node Profile first (with rollback if subsequent pool create fails; Codex P1-18).
	createdFreshProfile := false
	if createProfile {
		if existingProfile == nil {
			if _, err := s.cfg.Store.CreateProfile(ctx, profileToUse); err != nil {
				writeKubeError(w, "CREATE_PROFILE_FAILED", err)
				return
			}
			createdFreshProfile = true
		} else {
			if _, err := s.cfg.Store.UpdateProfile(ctx, profileToUse); err != nil {
				writeKubeError(w, "UPDATE_PROFILE_FAILED", err)
				return
			}
		}
	}

	// Upsert managed per-node MockNodePool.
	if existingPool == nil {
		if _, err := s.cfg.Store.CreateNodePool(ctx, pool); err != nil {
			if createdFreshProfile {
				_ = s.cfg.Store.DeleteProfile(ctx, profileName, "", "")
			}
			writeKubeError(w, "CREATE_POOL_FAILED", err)
			return
		}
	} else {
		if _, err := s.cfg.Store.UpdateNodePool(ctx, pool); err != nil {
			writeKubeError(w, "UPDATE_POOL_FAILED", err)
			return
		}
	}

	s.events.Publish(Event{Type: "node.config.updated", Resource: poolName, NodeName: nodeName})
	writeJSON(w, http.StatusOK, map[string]any{
		"nodeName":    nodeName,
		"poolName":    poolName,
		"profileName": profileName,
		"preflight":   preflight,
	})
}

func (s *Server) handleDeleteNodeGPUConfig(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	dryRun, err := parseDryRunParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUERY_PARAM", err.Error(), nil)
		return
	}
	nodeName := r.PathValue("nodeName")

	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_STATUSES_FAILED", err.Error(), nil)
		return
	}

	poolName := perNodePoolName(nodeName)
	existingPool, gerr := s.cfg.Store.GetNodePool(ctx, poolName)
	if apierrors.IsNotFound(gerr) {
		writeError(w, http.StatusNotFound, "POOL_NOT_FOUND", fmt.Sprintf("no console per-node GPU config found for node %q", nodeName), nil)
		return
	}
	if gerr != nil {
		writeError(w, http.StatusServiceUnavailable, "GET_POOL_FAILED", gerr.Error(), nil)
		return
	}
	// Codex P0-04: Never delete an unmanaged/foreign MockNodePool!
	if !isOwnedPerNodePool(existingPool, nodeName) {
		writeError(w, http.StatusConflict, "OWNERSHIP_CONFLICT",
			fmt.Sprintf("refusing to delete MockNodePool %q not owned as per-node binding for %q", poolName, nodeName), nil)
		return
	}

	preflight := RunPreflight(nil, nil, pools, nodes, statuses, PreflightOptions{
		Now:              time.Now().UTC(),
		StaleThreshold:   s.cfg.StatusStaleThreshold,
		RemovingPoolName: poolName,
		RemovingNodeName: nodeName,
	})
	if dryRun {
		writeJSON(w, http.StatusOK, preflight)
		return
	}
	if !preflight.OK {
		errCode := "PREFLIGHT_FAILED"
		for _, c := range preflight.Checks {
			if !c.Passed && c.Code != "" {
				errCode = c.Code
				break
			}
		}
		writeError(w, preflight.StatusCode, errCode, "cannot remove node GPU configuration", preflight)
		return
	}

	if err := s.cfg.Store.DeleteNodePool(ctx, poolName, existingPool.Metadata.UID, existingPool.Metadata.ResourceVersion); err != nil {
		writeKubeError(w, "DELETE_POOL_FAILED", err)
		return
	}

	// Clean up auto-generated per-node profile ONLY if owned by console for this node and unreferenced!
	profName := perNodeProfileName(nodeName)
	stillReferenced := false
	for _, p := range pools {
		if p.Metadata.Name != poolName && p.Spec.ProfileRef == profName {
			stillReferenced = true
			break
		}
	}
	if !stillReferenced {
		if ep, perr := s.cfg.Store.GetProfile(ctx, profName); perr == nil && isOwnedPerNodeProfile(ep, nodeName) {
			if derr := s.cfg.Store.DeleteProfile(ctx, profName, ep.Metadata.UID, ep.Metadata.ResourceVersion); derr != nil {
				writeKubeError(w, "DELETE_PROFILE_FAILED", derr)
				return
			}
		}
	}

	s.events.Publish(Event{Type: "node.config.deleted", Resource: poolName, NodeName: nodeName})
	writeJSON(w, http.StatusOK, map[string]any{"nodeName": nodeName, "deletedPool": poolName})
}

// handleDrainNodeMockPods executes live-verified, UID-preconditioned Pod eviction (Codex P0-05, P2-09).
func (s *Server) handleDrainNodeMockPods(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.AllowPodDrain {
		writeError(w, http.StatusForbidden, "DRAIN_DISABLED", "Pod drain is disabled (enable console.allowPodDrain=true)", nil)
		return
	}
	ctx := r.Context()
	nodeName := r.PathValue("nodeName")
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_STATUS_FAILED", err.Error(), nil)
		return
	}
	st, ok := statuses[nodeName]
	if !ok || !IsStatusFresh(st, time.Now().UTC(), s.cfg.StatusStaleThreshold) {
		writeError(w, http.StatusConflict, "AGENT_STATUS_STALE", fmt.Sprintf("agent status for node %q is missing or stale; refusing blind eviction", nodeName), nil)
		return
	}

	evicted := make([]string, 0)
	skipped := make([]map[string]string, 0)
	failed := make([]map[string]string, 0)
	seen := make(map[string]bool)

	for _, a := range st.Allocations {
		if a.Phase == model.AllocationPhaseReleased || a.Phase == model.AllocationPhaseRevoked || a.Phase == model.AllocationPhaseFailed {
			continue
		}
		// Codex P0-05: Never blindly evict DRA synthetic ResourceClaim entries or unresolved identities!
		if a.Source == model.AllocationSourceDRA || a.Namespace == "" || a.PodName == "" || a.PodUID == "" {
			skipped = append(skipped, map[string]string{
				"target": fmt.Sprintf("%s/%s", a.Namespace, a.PodName),
				"reason": "unresolved or DRA claim allocation cannot be evicted directly by claim name",
			})
			continue
		}
		key := a.Namespace + "/" + a.PodName + "@" + a.PodUID
		if seen[key] {
			continue
		}
		seen[key] = true

		// Verify live Pod UID and spec.nodeName BEFORE evicting!
		livePod, gerr := s.cfg.Store.GetPod(ctx, a.Namespace, a.PodName)
		if apierrors.IsNotFound(gerr) {
			skipped = append(skipped, map[string]string{"target": a.Namespace + "/" + a.PodName, "reason": "pod already gone"})
			continue
		}
		if gerr != nil {
			failed = append(failed, map[string]string{"target": a.Namespace + "/" + a.PodName, "error": gerr.Error()})
			continue
		}
		if livePod.UID != a.PodUID || livePod.NodeName != nodeName {
			skipped = append(skipped, map[string]string{
				"target": a.Namespace + "/" + a.PodName,
				"reason": fmt.Sprintf("live pod mismatch (uid=%s node=%s vs expected uid=%s node=%s)", livePod.UID, livePod.NodeName, a.PodUID, nodeName),
			})
			continue
		}

		if eerr := s.cfg.Store.EvictPod(ctx, a.Namespace, a.PodName, livePod.UID); eerr != nil && !apierrors.IsNotFound(eerr) {
			failed = append(failed, map[string]string{"target": a.Namespace + "/" + a.PodName, "error": eerr.Error()})
			continue
		}
		evicted = append(evicted, a.Namespace+"/"+a.PodName)
	}

	s.events.Publish(Event{Type: "node.drained", NodeName: nodeName})
	respPayload := map[string]any{
		"nodeName":    nodeName,
		"evictedPods": evicted,
		"skippedPods": skipped,
		"failedPods":  failed,
	}
	if len(failed) > 0 {
		writeError(w, http.StatusConflict, "PARTIAL_DRAIN_FAILURE", "some pod evictions failed or were rejected by PDB", respPayload)
		return
	}
	writeJSON(w, http.StatusOK, respPayload)
}

// --- Overrides (Codex P1-25) ---

func (s *Server) handleUpsertOverride(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	nodeName := r.PathValue("nodeName")
	deviceUID := r.PathValue("deviceUID")
	var req OverrideRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	if req.TemperatureMilliC == nil && req.PowerUsageMilliWatts == nil && req.MemoryUsedBytes == nil && req.ComputeUtilBP == nil {
		writeError(w, http.StatusUnprocessableEntity, "EMPTY_OVERRIDE", "at least one override metric must be specified", nil)
		return
	}
	if req.TemperatureMilliC != nil && (*req.TemperatureMilliC < 0 || *req.TemperatureMilliC > maxOverrideTempMC) {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_OVERRIDE", fmt.Sprintf("temperatureMilliC must be in [0, %d]", maxOverrideTempMC), nil)
		return
	}
	if req.PowerUsageMilliWatts != nil && (*req.PowerUsageMilliWatts < 0 || *req.PowerUsageMilliWatts > maxOverridePowerMW) {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_OVERRIDE", fmt.Sprintf("powerUsageMilliWatts must be in [0, %d]", maxOverridePowerMW), nil)
		return
	}
	if req.ComputeUtilBP != nil && (*req.ComputeUtilBP < 0 || *req.ComputeUtilBP > model.ComputeBasisPointsFull) {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_OVERRIDE", "computeUtilBP must be in [0, 10000]", nil)
		return
	}
	if req.TTLSeconds < 0 || req.TTLSeconds > maxOverrideTTLSec {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_OVERRIDE", fmt.Sprintf("ttlSeconds must be in [0, %d]", maxOverrideTTLSec), nil)
		return
	}

	// Verify target deviceUID exists on the live node status (Codex P1-25)!
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_STATUS_FAILED", err.Error(), nil)
		return
	}
	st, ok := statuses[nodeName]
	if !ok || !IsStatusFresh(st, time.Now().UTC(), s.cfg.StatusStaleThreshold) {
		writeError(w, http.StatusConflict, "AGENT_OFFLINE", fmt.Sprintf("node %q agent is offline or stale", nodeName), nil)
		return
	}
	deviceFound := false
	for _, d := range st.Devices {
		if d.UID == deviceUID {
			deviceFound = true
			if req.MemoryUsedBytes != nil && d.PhysicalMemoryBytes > 0 && *req.MemoryUsedBytes > d.PhysicalMemoryBytes {
				writeError(w, http.StatusUnprocessableEntity, "INVALID_OVERRIDE",
					fmt.Sprintf("memoryUsedBytes %d exceeds device physical memory %d", *req.MemoryUsedBytes, d.PhysicalMemoryBytes), nil)
				return
			}
			break
		}
	}
	if !deviceFound {
		writeError(w, http.StatusNotFound, "DEVICE_NOT_FOUND", fmt.Sprintf("device %q not found on node %q", deviceUID, nodeName), nil)
		return
	}

	now := time.Now().UTC()
	ov := state.DeviceTelemetryOverride{
		OperationID:          fmt.Sprintf("console-%d", now.UnixNano()),
		Source:               "console",
		DeviceUID:            deviceUID,
		TemperatureMilliC:    req.TemperatureMilliC,
		PowerUsageMilliWatts: req.PowerUsageMilliWatts,
		MemoryUsedBytes:      req.MemoryUsedBytes,
		ComputeUtilBP:        req.ComputeUtilBP,
	}
	if req.TTLSeconds > 0 {
		ov.ExpiresAt = now.Add(time.Duration(req.TTLSeconds) * time.Second)
	}
	if err := s.cfg.Store.UpsertDeviceOverride(ctx, nodeName, ov); err != nil {
		writeKubeError(w, "UPSERT_OVERRIDE_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "override.changed", Resource: deviceUID, NodeName: nodeName})
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleDeleteOverride(w http.ResponseWriter, r *http.Request) {
	nodeName := r.PathValue("nodeName")
	deviceUID := r.PathValue("deviceUID")
	if err := s.cfg.Store.DeleteDeviceOverride(r.Context(), nodeName, deviceUID); err != nil {
		writeKubeError(w, "DELETE_OVERRIDE_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "override.changed", Resource: deviceUID, NodeName: nodeName})
	writeJSON(w, http.StatusOK, map[string]any{"nodeName": nodeName, "deviceUID": deviceUID, "deleted": true})
}

// --- Catalog & Profiles ---

func (s *Server) handleListPresets(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, presets.List())
}

func (s *Server) handleListProfiles(w http.ResponseWriter, r *http.Request) {
	list, err := s.cfg.Store.ListProfiles(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_PROFILES_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleGetProfile(w http.ResponseWriter, r *http.Request) {
	p, err := s.cfg.Store.GetProfile(r.Context(), r.PathValue("name"))
	if err != nil {
		writeKubeError(w, "GET_PROFILE_FAILED", err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleCreateProfile(w http.ResponseWriter, r *http.Request) {
	dryRun, err := parseDryRunParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUERY_PARAM", err.Error(), nil)
		return
	}
	var prof v1alpha1.MockAcceleratorProfile
	if err := decodeJSONBody(w, r, &prof); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	if prof.APIVersion == "" {
		prof.APIVersion = v1alpha1.APIVersion
	}
	if prof.Kind == "" {
		prof.Kind = v1alpha1.KindAcceleratorProfile
	}
	prof.ApplyDefaults()
	if err := prof.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_PROFILE", err.Error(), nil)
		return
	}
	nodeProf := &v1alpha1.MockNodeProfile{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindProfile, Metadata: prof.Metadata, Spec: prof.Spec}
	if _, _, berr := EstimateProfileWorstCaseProtoBytes(nodeProf); berr != nil {
		writeError(w, http.StatusUnprocessableEntity, "BUDGET_EXCEEDED", berr.Error(), nil)
		return
	}
	if dryRun {
		writeJSON(w, http.StatusOK, map[string]any{"valid": true, "profile": prof})
		return
	}
	if prof.Metadata.Labels == nil {
		prof.Metadata.Labels = map[string]string{}
	}
	if prof.Metadata.Labels[controller.ManagedByLabelKey] == "" {
		prof.Metadata.Labels[controller.ManagedByLabelKey] = ConsoleManagedByValue
	}
	created, err := s.cfg.Store.CreateProfile(r.Context(), &prof)
	if err != nil {
		writeKubeError(w, "CREATE_PROFILE_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "profile.changed", Resource: created.Metadata.Name})
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateProfile(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	dryRun, err := parseDryRunParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUERY_PARAM", err.Error(), nil)
		return
	}
	adopt := r.URL.Query().Get("adopt") == "true"
	name := r.PathValue("name")

	existing, err := s.cfg.Store.GetProfile(ctx, name)
	if err != nil {
		writeKubeError(w, "GET_PROFILE_FAILED", err)
		return
	}
	// Codex P1-20: Protect externally managed CRDs unless explicit ?adopt=true takeover!
	if !isConsoleManaged(existing.Metadata.Labels) && !adopt {
		writeError(w, http.StatusConflict, "EXTERNAL_RESOURCE_PROTECTED",
			fmt.Sprintf("MockAcceleratorProfile %q is externally managed; pass ?adopt=true to take over", name), nil)
		return
	}

	var prof v1alpha1.MockAcceleratorProfile
	if err := decodeJSONBody(w, r, &prof); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	prof.Metadata.Name = name
	if prof.APIVersion == "" {
		prof.APIVersion = v1alpha1.APIVersion
	}
	if prof.Kind == "" {
		prof.Kind = v1alpha1.KindAcceleratorProfile
	}
	prof.ApplyDefaults()
	if adopt {
		if prof.Metadata.Labels == nil {
			prof.Metadata.Labels = map[string]string{}
		}
		prof.Metadata.Labels[controller.ManagedByLabelKey] = ConsoleManagedByValue
	}

	// Codex P1-16: Run full preflight across ALL nodes matched by pools referencing this shared profile!
	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_STATUSES_FAILED", err.Error(), nil)
		return
	}
	var affectedNodes []string
	for _, p := range pools {
		if p.Spec.Paused || p.Spec.ProfileRef != name {
			continue
		}
		for _, n := range nodes {
			if p.MatchesNode(n.Labels) {
				affectedNodes = append(affectedNodes, n.Name)
			}
		}
	}
	preflight := RunPreflight(&prof, nil, pools, nodes, statuses, PreflightOptions{
		Now:                     time.Now().UTC(),
		StaleThreshold:          s.cfg.StatusStaleThreshold,
		AdditionalAffectedNodes: affectedNodes,
		CheckCapabilitiesOnAll:  true,
		RequireOnlineStatus:     len(affectedNodes) > 0,
	})
	if dryRun {
		writeJSON(w, http.StatusOK, preflight)
		return
	}
	if !preflight.OK {
		writeError(w, preflight.StatusCode, "PREFLIGHT_FAILED", "profile update failed preflight checks", preflight)
		return
	}

	updated, err := s.cfg.Store.UpdateProfile(ctx, &prof)
	if err != nil {
		writeKubeError(w, "UPDATE_PROFILE_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "profile.changed", Resource: updated.Metadata.Name})
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteProfile(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	adopt := r.URL.Query().Get("adopt") == "true"
	name := r.PathValue("name")

	existing, err := s.cfg.Store.GetProfile(ctx, name)
	if err != nil {
		writeKubeError(w, "GET_PROFILE_FAILED", err)
		return
	}
	if !isConsoleManaged(existing.Metadata.Labels) && !adopt {
		writeError(w, http.StatusConflict, "EXTERNAL_RESOURCE_PROTECTED",
			fmt.Sprintf("MockAcceleratorProfile %q is externally managed; pass ?adopt=true to delete", name), nil)
		return
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	var refs []string
	for _, p := range pools {
		if p.Spec.ProfileRef == name {
			refs = append(refs, p.Metadata.Name)
		}
	}
	if len(refs) > 0 {
		writeError(w, http.StatusConflict, "PROFILE_IN_USE",
			fmt.Sprintf("profile %q is still referenced by MockNodePool(s): %s", name, strings.Join(refs, ", ")),
			map[string]any{"referencingPools": refs})
		return
	}
	if err := s.cfg.Store.DeleteProfile(ctx, name, existing.Metadata.UID, existing.Metadata.ResourceVersion); err != nil {
		writeKubeError(w, "DELETE_PROFILE_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "profile.changed", Resource: name})
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "deleted": true})
}

func (s *Server) handleValidateProfile(w http.ResponseWriter, r *http.Request) {
	var req struct {
		YAML    string                           `json:"yaml,omitempty"`
		Profile *v1alpha1.MockAcceleratorProfile `json:"profile,omitempty"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	errs := make([]string, 0) // Always serialize as [] instead of null (Codex P2-11)
	var prof *v1alpha1.MockAcceleratorProfile
	if req.YAML != "" {
		p, err := v1alpha1.ParseAcceleratorProfile([]byte(req.YAML))
		if err != nil {
			errs = append(errs, err.Error())
		} else {
			prof = p
		}
	} else if req.Profile != nil {
		prof = req.Profile
		if prof.APIVersion == "" {
			prof.APIVersion = v1alpha1.APIVersion
		}
		if prof.Kind == "" {
			prof.Kind = v1alpha1.KindAcceleratorProfile
		}
		prof.ApplyDefaults()
		if err := prof.Validate(); err != nil {
			errs = append(errs, err.Error())
		}
	} else {
		errs = append(errs, "either yaml or profile object must be provided")
	}

	worstBytes := 0
	limitBytes := 0
	if prof != nil && len(errs) == 0 {
		nodeProf := &v1alpha1.MockNodeProfile{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindProfile, Metadata: prof.Metadata, Spec: prof.Spec}
		var berr error
		worstBytes, limitBytes, berr = EstimateProfileWorstCaseProtoBytes(nodeProf)
		if berr != nil {
			errs = append(errs, berr.Error())
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"valid":               len(errs) == 0,
		"errors":              errs,
		"worstCaseProtoBytes": worstBytes,
		"budgetLimitBytes":    limitBytes,
	})
}

// --- NodePools ---

func (s *Server) handleListNodePools(w http.ResponseWriter, r *http.Request) {
	list, err := s.cfg.Store.ListNodePools(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleGetNodePool(w http.ResponseWriter, r *http.Request) {
	p, err := s.cfg.Store.GetNodePool(r.Context(), r.PathValue("name"))
	if err != nil {
		writeKubeError(w, "GET_POOL_FAILED", err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleCreateNodePool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	dryRun, err := parseDryRunParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUERY_PARAM", err.Error(), nil)
		return
	}
	var pool v1alpha1.MockNodePool
	if err := decodeJSONBody(w, r, &pool); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	if pool.APIVersion == "" {
		pool.APIVersion = v1alpha1.APIVersion
	}
	if pool.Kind == "" {
		pool.Kind = v1alpha1.KindNodePool
	}
	if err := pool.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_POOL", err.Error(), nil)
		return
	}

	prof, err := s.cfg.Store.GetProfile(ctx, pool.Spec.ProfileRef)
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusUnprocessableEntity, "PROFILE_NOT_FOUND", fmt.Sprintf("referenced profile %q does not exist", pool.Spec.ProfileRef), nil)
			return
		}
		writeError(w, http.StatusServiceUnavailable, "GET_PROFILE_FAILED", err.Error(), nil)
		return
	}
	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_STATUSES_FAILED", err.Error(), nil)
		return
	}

	preflight := RunPreflight(prof, &pool, pools, nodes, statuses, PreflightOptions{
		Now:                 time.Now().UTC(),
		StaleThreshold:      s.cfg.StatusStaleThreshold,
		RequireOnlineStatus: true,
	})
	if dryRun {
		writeJSON(w, http.StatusOK, preflight)
		return
	}
	if !preflight.OK {
		writeError(w, preflight.StatusCode, "PREFLIGHT_FAILED", "node pool failed preflight checks", preflight)
		return
	}

	if pool.Metadata.Labels == nil {
		pool.Metadata.Labels = map[string]string{}
	}
	if pool.Metadata.Labels[controller.ManagedByLabelKey] == "" {
		pool.Metadata.Labels[controller.ManagedByLabelKey] = ConsoleManagedByValue
	}
	created, err := s.cfg.Store.CreateNodePool(ctx, &pool)
	if err != nil {
		writeKubeError(w, "CREATE_POOL_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "pool.changed", Resource: created.Metadata.Name})
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateNodePool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	dryRun, err := parseDryRunParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUERY_PARAM", err.Error(), nil)
		return
	}
	adopt := r.URL.Query().Get("adopt") == "true"
	name := r.PathValue("name")

	existing, err := s.cfg.Store.GetNodePool(ctx, name)
	if err != nil {
		writeKubeError(w, "GET_POOL_FAILED", err)
		return
	}
	if !isConsoleManaged(existing.Metadata.Labels) && !adopt {
		writeError(w, http.StatusConflict, "EXTERNAL_RESOURCE_PROTECTED",
			fmt.Sprintf("MockNodePool %q is externally managed; pass ?adopt=true to take over", name), nil)
		return
	}

	var pool v1alpha1.MockNodePool
	if err := decodeJSONBody(w, r, &pool); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	pool.Metadata.Name = name
	if pool.APIVersion == "" {
		pool.APIVersion = v1alpha1.APIVersion
	}
	if pool.Kind == "" {
		pool.Kind = v1alpha1.KindNodePool
	}
	if adopt {
		if pool.Metadata.Labels == nil {
			pool.Metadata.Labels = map[string]string{}
		}
		pool.Metadata.Labels[controller.ManagedByLabelKey] = ConsoleManagedByValue
	}
	if err := pool.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_POOL", err.Error(), nil)
		return
	}

	if !pool.Spec.Paused {
		prof, err := s.cfg.Store.GetProfile(ctx, pool.Spec.ProfileRef)
		if err != nil {
			if apierrors.IsNotFound(err) {
				writeError(w, http.StatusUnprocessableEntity, "PROFILE_NOT_FOUND", fmt.Sprintf("referenced profile %q does not exist", pool.Spec.ProfileRef), nil)
				return
			}
			writeError(w, http.StatusServiceUnavailable, "GET_PROFILE_FAILED", err.Error(), nil)
			return
		}
		nodes, err := s.cfg.Store.ListNodes(ctx)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "LIST_NODES_FAILED", err.Error(), nil)
			return
		}
		pools, err := s.cfg.Store.ListNodePools(ctx)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
			return
		}
		statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "LIST_STATUSES_FAILED", err.Error(), nil)
			return
		}
		// Codex P1-16: Include previously matched nodes (shrunk selector) in affected set so active GPU Pods cannot be orphaned!
		var oldMatched []string
		for _, n := range nodes {
			if existing.MatchesNode(n.Labels) {
				oldMatched = append(oldMatched, n.Name)
			}
		}
		preflight := RunPreflight(prof, &pool, pools, nodes, statuses, PreflightOptions{
			Now:                     time.Now().UTC(),
			StaleThreshold:          s.cfg.StatusStaleThreshold,
			AdditionalAffectedNodes: oldMatched,
			RequireOnlineStatus:     true,
		})
		if dryRun {
			writeJSON(w, http.StatusOK, preflight)
			return
		}
		if !preflight.OK {
			writeError(w, preflight.StatusCode, "PREFLIGHT_FAILED", "node pool update failed preflight checks", preflight)
			return
		}
	} else if dryRun {
		writeJSON(w, http.StatusOK, PreflightResult{OK: true, StatusCode: 200})
		return
	}

	updated, err := s.cfg.Store.UpdateNodePool(ctx, &pool)
	if err != nil {
		writeKubeError(w, "UPDATE_POOL_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "pool.changed", Resource: updated.Metadata.Name})
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteNodePool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	dryRun, err := parseDryRunParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUERY_PARAM", err.Error(), nil)
		return
	}
	adopt := r.URL.Query().Get("adopt") == "true"
	name := r.PathValue("name")

	existing, err := s.cfg.Store.GetNodePool(ctx, name)
	if err != nil {
		writeKubeError(w, "GET_POOL_FAILED", err)
		return
	}
	if !isConsoleManaged(existing.Metadata.Labels) && !adopt {
		writeError(w, http.StatusConflict, "EXTERNAL_RESOURCE_PROTECTED",
			fmt.Sprintf("MockNodePool %q is externally managed; pass ?adopt=true to delete", name), nil)
		return
	}

	// Codex P1-16: Check active GPU Pods on ALL nodes matched by the pool being deleted!
	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_STATUSES_FAILED", err.Error(), nil)
		return
	}
	var oldMatched []string
	for _, n := range nodes {
		if existing.MatchesNode(n.Labels) {
			oldMatched = append(oldMatched, n.Name)
		}
	}
	preflight := RunPreflight(nil, nil, pools, nodes, statuses, PreflightOptions{
		Now:                     time.Now().UTC(),
		StaleThreshold:          s.cfg.StatusStaleThreshold,
		RemovingPoolName:        name,
		AdditionalAffectedNodes: oldMatched,
	})
	if dryRun {
		writeJSON(w, http.StatusOK, preflight)
		return
	}
	if !preflight.OK {
		writeError(w, preflight.StatusCode, "ACTIVE_ALLOCATIONS_BLOCKING", "cannot delete MockNodePool while matched nodes have active GPU Pods", preflight)
		return
	}

	if err := s.cfg.Store.DeleteNodePool(ctx, name, existing.Metadata.UID, existing.Metadata.ResourceVersion); err != nil {
		writeKubeError(w, "DELETE_POOL_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "pool.changed", Resource: name})
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "deleted": true})
}

func (s *Server) handlePreviewNodePool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var pool v1alpha1.MockNodePool
	if err := decodeJSONBody(w, r, &pool); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	if pool.APIVersion == "" {
		pool.APIVersion = v1alpha1.APIVersion
	}
	if pool.Kind == "" {
		pool.Kind = v1alpha1.KindNodePool
	}
	if pool.Metadata.Name == "" {
		pool.Metadata.Name = "preview-pool"
	}
	if pool.Spec.ProfileRef == "" {
		writeError(w, http.StatusUnprocessableEntity, "PROFILE_REF_REQUIRED", "spec.profileRef is required", nil)
		return
	}
	prof, err := s.cfg.Store.GetProfile(ctx, pool.Spec.ProfileRef)
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeJSON(w, http.StatusOK, PreflightResult{
				OK:         false,
				StatusCode: 422,
				Checks: []PreflightCheck{{
					Name:    "profile_ref",
					Passed:  false,
					Code:    "PROFILE_NOT_FOUND",
					Message: fmt.Sprintf("referenced profile %q does not exist", pool.Spec.ProfileRef),
				}},
			})
			return
		}
		writeError(w, http.StatusServiceUnavailable, "GET_PROFILE_FAILED", err.Error(), nil)
		return
	}
	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_STATUSES_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, RunPreflight(prof, &pool, pools, nodes, statuses, PreflightOptions{
		Now:                 time.Now().UTC(),
		StaleThreshold:      s.cfg.StatusStaleThreshold,
		RequireOnlineStatus: true,
	}))
}

// --- FaultPolicies ---

func (s *Server) handleListFaultPolicies(w http.ResponseWriter, r *http.Request) {
	list, err := s.cfg.Store.ListFaultPolicies(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "LIST_FAULTS_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleGetFaultPolicy(w http.ResponseWriter, r *http.Request) {
	p, err := s.cfg.Store.GetFaultPolicy(r.Context(), r.PathValue("name"))
	if err != nil {
		writeKubeError(w, "GET_FAULT_FAILED", err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleCreateFaultPolicy(w http.ResponseWriter, r *http.Request) {
	var pol v1alpha1.MockFaultPolicy
	if err := decodeJSONBody(w, r, &pol); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	if pol.APIVersion == "" {
		pol.APIVersion = v1alpha1.APIVersion
	}
	if pol.Kind == "" {
		pol.Kind = v1alpha1.KindFaultPolicy
	}
	pol.ApplyDefaults()
	if err := pol.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_FAULT_POLICY", err.Error(), nil)
		return
	}
	if pol.Metadata.Labels == nil {
		pol.Metadata.Labels = map[string]string{}
	}
	if pol.Metadata.Labels[controller.ManagedByLabelKey] == "" {
		pol.Metadata.Labels[controller.ManagedByLabelKey] = ConsoleManagedByValue
	}
	created, err := s.cfg.Store.CreateFaultPolicy(r.Context(), &pol)
	if err != nil {
		writeKubeError(w, "CREATE_FAULT_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "fault.changed", Resource: created.Metadata.Name})
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateFaultPolicy(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	adopt := r.URL.Query().Get("adopt") == "true"
	name := r.PathValue("name")

	existing, err := s.cfg.Store.GetFaultPolicy(ctx, name)
	if err != nil {
		writeKubeError(w, "GET_FAULT_FAILED", err)
		return
	}
	if !isConsoleManaged(existing.Metadata.Labels) && !adopt {
		writeError(w, http.StatusConflict, "EXTERNAL_RESOURCE_PROTECTED",
			fmt.Sprintf("MockFaultPolicy %q is externally managed; pass ?adopt=true to take over", name), nil)
		return
	}

	var pol v1alpha1.MockFaultPolicy
	if err := decodeJSONBody(w, r, &pol); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}
	pol.Metadata.Name = name
	if pol.APIVersion == "" {
		pol.APIVersion = v1alpha1.APIVersion
	}
	if pol.Kind == "" {
		pol.Kind = v1alpha1.KindFaultPolicy
	}
	if adopt {
		if pol.Metadata.Labels == nil {
			pol.Metadata.Labels = map[string]string{}
		}
		pol.Metadata.Labels[controller.ManagedByLabelKey] = ConsoleManagedByValue
	}
	pol.ApplyDefaults()
	if err := pol.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_FAULT_POLICY", err.Error(), nil)
		return
	}
	updated, err := s.cfg.Store.UpdateFaultPolicy(ctx, &pol)
	if err != nil {
		writeKubeError(w, "UPDATE_FAULT_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "fault.changed", Resource: updated.Metadata.Name})
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteFaultPolicy(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	adopt := r.URL.Query().Get("adopt") == "true"
	name := r.PathValue("name")

	existing, err := s.cfg.Store.GetFaultPolicy(ctx, name)
	if err != nil {
		writeKubeError(w, "GET_FAULT_FAILED", err)
		return
	}
	if !isConsoleManaged(existing.Metadata.Labels) && !adopt {
		writeError(w, http.StatusConflict, "EXTERNAL_RESOURCE_PROTECTED",
			fmt.Sprintf("MockFaultPolicy %q is externally managed; pass ?adopt=true to delete", name), nil)
		return
	}
	if err := s.cfg.Store.DeleteFaultPolicy(ctx, name, existing.Metadata.UID, existing.Metadata.ResourceVersion); err != nil {
		writeKubeError(w, "DELETE_FAULT_FAILED", err)
		return
	}
	s.events.Publish(Event{Type: "fault.changed", Resource: name})
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "deleted": true})
}

// --- Aggregation & Naming Helpers ---

func (s *Server) aggregateCluster(ctx context.Context) ([]NodeDetail, []*v1alpha1.MockAcceleratorProfile, []*v1alpha1.MockNodePool, []*v1alpha1.MockFaultPolicy, error) {
	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list node statuses: %w", err)
	}
	overrides, err := s.cfg.Store.ListNodeOverrides(ctx)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list node overrides: %w", err)
	}
	faultAcks, err := s.cfg.Store.ListFaultAcks(ctx)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list fault acks: %w", err)
	}
	profiles, err := s.cfg.Store.ListProfiles(ctx)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list profiles: %w", err)
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list node pools: %w", err)
	}
	faults, err := s.cfg.Store.ListFaultPolicies(ctx)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list fault policies: %w", err)
	}

	now := time.Now().UTC()
	details := make([]NodeDetail, 0, len(nodes))
	for _, n := range nodes {
		d := NodeDetail{
			Name:           n.Name,
			Ready:          n.Ready,
			Labels:         n.Labels,
			KubeletVersion: n.KubeletVersion,
			OSImage:        n.OSImage,
			Capacity:       n.Capacity,
			Allocatable:    n.Allocatable,
			BindingMode:    "none",
			Phase:          "Offline",
		}

		var matched []*v1alpha1.MockNodePool
		for _, p := range pools {
			if !p.Spec.Paused && p.MatchesNode(n.Labels) {
				matched = append(matched, p)
			}
		}
		if len(matched) == 1 {
			p := matched[0]
			d.PoolName = p.Metadata.Name
			d.ProfileName = p.Spec.ProfileRef
			d.ManagedBy = p.Metadata.Labels[controller.ManagedByLabelKey]
			if p.Metadata.Labels[BindingModeLabelKey] == BindingModePerNode {
				d.BindingMode = BindingModePerNode
			} else {
				d.BindingMode = "node-pool"
			}
		} else if len(matched) > 1 {
			for _, p := range matched {
				d.ConflictedPools = append(d.ConflictedPools, p.Metadata.Name)
			}
			sort.Strings(d.ConflictedPools)
		}

		if st, ok := statuses[n.Name]; ok {
			stCopy := st
			d.Status = &stCopy
			if IsStatusFresh(st, now, s.cfg.StatusStaleThreshold) {
				d.AgentOnline = true
				d.Phase = st.Phase
			} else {
				// Codex P1-23: Mark stale heartbeat agents Offline!
				d.AgentOnline = false
				d.Phase = "Offline"
			}
			if d.ProfileName == "" && st.AppliedProfileName != "" {
				d.ProfileName = st.AppliedProfileName
			}
		}
		if ov, ok := overrides[n.Name]; ok {
			d.Overrides = ov.Overrides
		}
		if ack, ok := faultAcks[n.Name]; ok {
			d.FaultAcks = ack.Acks
		}
		details = append(details, d)
	}
	return details, profiles, pools, faults, nil
}

// PerNodePoolName returns a collision-free, DNS-safe, bounded (<= 48 char) MockNodePool name for nodeName (Codex P0-04, P0-09).
func PerNodePoolName(nodeName string) string {
	return perNodePoolName(nodeName)
}

// PerNodeProfileName returns a collision-free, DNS-safe, bounded (<= 56 char) MockAcceleratorProfile name for nodeName (Codex P0-04, P0-09).
func PerNodeProfileName(nodeName string) string {
	return perNodeProfileName(nodeName)
}

func perNodePoolName(nodeName string) string {
	sum := sha256.Sum256([]byte(nodeName))
	h := hex.EncodeToString(sum[:])[:8]
	slug := sanitizeDNSName(nodeName, 32)
	return fmt.Sprintf("node-%s-%s", slug, h)
}

func perNodeProfileName(nodeName string) string {
	return perNodePoolName(nodeName) + "-profile"
}

func sanitizeDNSName(raw string, maxLen int) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = invalidDNSChars.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if len(s) > maxLen {
		s = strings.TrimRight(s[:maxLen], "-")
	}
	if s == "" {
		return "node"
	}
	return s
}

func isConsoleManaged(labels map[string]string) bool {
	return labels[controller.ManagedByLabelKey] == ConsoleManagedByValue
}

func isOwnedPerNodePool(p *v1alpha1.MockNodePool, nodeName string) bool {
	if p == nil || !isConsoleManaged(p.Metadata.Labels) || p.Metadata.Labels[BindingModeLabelKey] != BindingModePerNode {
		return false
	}
	if anno := p.Metadata.Annotations[controller.TargetNodeLabelKey]; anno != "" {
		return anno == nodeName
	}
	lbl := p.Metadata.Labels[controller.TargetNodeLabelKey]
	return lbl == nodeName || lbl == agent.BoundedLabelValue(nodeName)
}

func isOwnedPerNodeProfile(p *v1alpha1.MockAcceleratorProfile, nodeName string) bool {
	if p == nil || !isConsoleManaged(p.Metadata.Labels) || p.Metadata.Labels[BindingModeLabelKey] != BindingModePerNode {
		return false
	}
	if anno := p.Metadata.Annotations[controller.TargetNodeLabelKey]; anno != "" {
		return anno == nodeName
	}
	lbl := p.Metadata.Labels[controller.TargetNodeLabelKey]
	return lbl == nodeName || lbl == agent.BoundedLabelValue(nodeName)
}

func parseDryRunParam(r *http.Request) (bool, error) {
	v := strings.TrimSpace(r.URL.Query().Get("dryRun"))
	switch v {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("invalid dryRun query value %q (allowed: true|false)", v)
	}
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, out any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // Codex P1-24: enforce strict unknown-field rejection on all JSON inputs!
	if err := dec.Decode(out); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func writeKubeError(w http.ResponseWriter, fallbackCode string, err error) {
	switch {
	case apierrors.IsNotFound(err):
		writeError(w, http.StatusNotFound, "NOT_FOUND", err.Error(), nil)
	case apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err):
		writeError(w, http.StatusConflict, "CONFLICT", err.Error(), nil)
	case apierrors.IsForbidden(err):
		writeError(w, http.StatusForbidden, "FORBIDDEN", err.Error(), nil)
	case apierrors.IsInvalid(err) || apierrors.IsBadRequest(err):
		writeError(w, http.StatusUnprocessableEntity, "INVALID_RESOURCE", err.Error(), nil)
	default:
		writeError(w, http.StatusInternalServerError, fallbackCode, err.Error(), nil)
	}
}

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

func writeError(w http.ResponseWriter, code int, errCode, msg string, details any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	payload := map[string]any{
		"code":    errCode,
		"message": msg,
	}
	if details != nil {
		payload["details"] = details
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"error": payload})
}
