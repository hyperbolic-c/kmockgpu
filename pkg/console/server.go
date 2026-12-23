package console

import (
	"context"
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

const maxRequestBodyBytes = 1 << 20 // 1 MiB

var invalidDNSChars = regexp.MustCompile(`[^a-z0-9-]+`)

// Config configures the kmockgpu-console HTTP server.
type Config struct {
	Store          Store
	Namespace      string
	ClusterName    string
	AuthMode       AuthMode
	AuthToken      string
	AllowAnonymous bool
	SecureCookie   bool
	AllowPodDrain  bool
	UIMode         ui.Mode
	Version        string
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
	auth, err := newAuthenticator(cfg.AuthMode, cfg.AuthToken, cfg.AllowAnonymous, cfg.SecureCookie)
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

// Handler returns the root http.Handler wrapped with auth and security headers.
func (s *Server) Handler() http.Handler {
	return s.auth.middleware(s.mux)
}

// EventHub returns the SSE event broadcaster.
func (s *Server) EventHub() *EventHub { return s.events }

func (s *Server) registerRoutes() {
	// Probes & UI runtime config
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "ok")
	})
	s.mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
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

// NodeDetail merges Kubernetes Node metadata, Agent NodeStatusDoc, and MockNodePool binding.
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

// OverviewSummary powers the Console Overview dashboard.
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

// NodeGPUConfigRequest configures a single node via high-level preset groups or an existing ProfileRef.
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
	ctx := r.Context()
	details, profiles, pools, faults, err := s.aggregateCluster(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "CLUSTER_QUERY_FAILED", err.Error(), nil)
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
			ov.ActiveAllocations += len(n.Status.Allocations)
			for _, d := range n.Status.Devices {
				ov.TotalDevices++
				vs := ov.ByVendor[d.Vendor]
				vs.Total++
				if d.Healthy {
					ov.HealthyDevices++
					vs.Healthy++
				}
				if d.AllocatedMemoryBytes > 0 || d.AllocatedComputeBP > 0 {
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
		writeError(w, http.StatusInternalServerError, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, details)
}

func (s *Server) handleGetNode(w http.ResponseWriter, r *http.Request) {
	nodeName := r.PathValue("nodeName")
	details, _, _, _, err := s.aggregateCluster(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "GET_NODE_FAILED", err.Error(), nil)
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
	nodeName := r.PathValue("nodeName")
	dryRun := r.URL.Query().Get("dryRun") == "true"

	var req NodeGPUConfigRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error(), nil)
		return
	}

	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_NODES_FAILED", err.Error(), nil)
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

	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, _ := s.cfg.Store.ListNodeStatuses(ctx)

	var (
		profileToUse  *v1alpha1.MockAcceleratorProfile
		createProfile bool
		profileName   string
	)
	if req.ProfileRef != "" {
		prof, gerr := s.cfg.Store.GetProfile(ctx, req.ProfileRef)
		if gerr != nil {
			if apierrors.IsNotFound(gerr) {
				writeError(w, http.StatusNotFound, "PROFILE_NOT_FOUND", fmt.Sprintf("profile %q not found", req.ProfileRef), nil)
				return
			}
			writeError(w, http.StatusInternalServerError, "GET_PROFILE_FAILED", gerr.Error(), nil)
			return
		}
		profileToUse = prof
		profileName = prof.Metadata.Name
	} else {
		if len(req.Groups) == 0 {
			writeError(w, http.StatusUnprocessableEntity, "EMPTY_GROUPS", "either profileRef or at least one accelerator group is required", nil)
			return
		}
		groups := make([]v1alpha1.AcceleratorGroupSpec, 0, len(req.Groups))
		seenNames := make(map[string]int)
		for _, gr := range req.Groups {
			built, berr := presets.BuildAcceleratorGroup(gr)
			if berr != nil {
				writeError(w, http.StatusUnprocessableEntity, "INVALID_PRESET_GROUP", berr.Error(), nil)
				return
			}
			if seenNames[built.Name] > 0 {
				built.Name = fmt.Sprintf("%s-%d", built.Name, seenNames[built.Name])
			}
			seenNames[built.Name]++
			groups = append(groups, built)
		}
		profileName = perNodeProfileName(nodeName)
		profileToUse = &v1alpha1.MockAcceleratorProfile{
			APIVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindAcceleratorProfile,
			Metadata: v1alpha1.ObjectMeta{
				Name: profileName,
				Labels: map[string]string{
					controller.ManagedByLabelKey:  ConsoleManagedByValue,
					BindingModeLabelKey:           BindingModePerNode,
					controller.TargetNodeLabelKey: nodeName,
				},
			},
			Spec: v1alpha1.NodeProfileSpec{
				RandomSeed:        req.RandomSeed,
				AcceleratorGroups: groups,
			},
		}
		profileToUse.ApplyDefaults()
		createProfile = true
	}

	poolName := perNodePoolName(nodeName)
	pool := &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindNodePool,
		Metadata: v1alpha1.ObjectMeta{
			Name: poolName,
			Labels: map[string]string{
				controller.ManagedByLabelKey:  ConsoleManagedByValue,
				BindingModeLabelKey:           BindingModePerNode,
				controller.TargetNodeLabelKey: nodeName,
			},
		},
		Spec: v1alpha1.MockNodePoolSpec{
			NodeSelector: map[string]string{"kubernetes.io/hostname": nodeName},
			ProfileRef:   profileName,
		},
	}

	preflight := RunPreflight(profileToUse, pool, pools, nodes, statuses, "")
	if dryRun {
		writeJSON(w, http.StatusOK, preflight)
		return
	}
	if !preflight.OK {
		writeError(w, preflight.StatusCode, "PREFLIGHT_FAILED", "configuration failed preflight checks", preflight)
		return
	}

	// Upsert managed per-node Profile first (if inline preset mode).
	if createProfile {
		if _, gerr := s.cfg.Store.GetProfile(ctx, profileName); apierrors.IsNotFound(gerr) {
			if _, err := s.cfg.Store.CreateProfile(ctx, profileToUse); err != nil {
				writeError(w, http.StatusInternalServerError, "CREATE_PROFILE_FAILED", err.Error(), nil)
				return
			}
		} else if gerr == nil {
			if _, err := s.cfg.Store.UpdateProfile(ctx, profileToUse); err != nil {
				writeError(w, http.StatusInternalServerError, "UPDATE_PROFILE_FAILED", err.Error(), nil)
				return
			}
		} else {
			writeError(w, http.StatusInternalServerError, "GET_PROFILE_FAILED", gerr.Error(), nil)
			return
		}
	}

	// Upsert managed per-node MockNodePool.
	if _, gerr := s.cfg.Store.GetNodePool(ctx, poolName); apierrors.IsNotFound(gerr) {
		if _, err := s.cfg.Store.CreateNodePool(ctx, pool); err != nil {
			writeError(w, http.StatusInternalServerError, "CREATE_POOL_FAILED", err.Error(), nil)
			return
		}
	} else if gerr == nil {
		if _, err := s.cfg.Store.UpdateNodePool(ctx, pool); err != nil {
			writeError(w, http.StatusInternalServerError, "UPDATE_POOL_FAILED", err.Error(), nil)
			return
		}
	} else {
		writeError(w, http.StatusInternalServerError, "GET_POOL_FAILED", gerr.Error(), nil)
		return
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
	nodeName := r.PathValue("nodeName")
	dryRun := r.URL.Query().Get("dryRun") == "true"

	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, _ := s.cfg.Store.ListNodeStatuses(ctx)

	preflight := RunPreflight(nil, nil, pools, nodes, statuses, nodeName)
	if dryRun {
		writeJSON(w, http.StatusOK, preflight)
		return
	}
	if !preflight.OK {
		writeError(w, preflight.StatusCode, "ACTIVE_ALLOCATIONS_BLOCKING", "cannot remove node GPU configuration while active GPU Pods exist", preflight)
		return
	}

	poolName := perNodePoolName(nodeName)
	if err := s.cfg.Store.DeleteNodePool(ctx, poolName); err != nil {
		writeError(w, http.StatusInternalServerError, "DELETE_POOL_FAILED", err.Error(), nil)
		return
	}
	// Clean up auto-generated per-node profile only if no other pool references it.
	profName := perNodeProfileName(nodeName)
	stillReferenced := false
	for _, p := range pools {
		if p.Metadata.Name != poolName && p.Spec.ProfileRef == profName {
			stillReferenced = true
			break
		}
	}
	if !stillReferenced {
		_ = s.cfg.Store.DeleteProfile(ctx, profName)
	}

	s.events.Publish(Event{Type: "node.config.deleted", Resource: poolName, NodeName: nodeName})
	writeJSON(w, http.StatusOK, map[string]any{"nodeName": nodeName, "deletedPool": poolName})
}

func (s *Server) handleDrainNodeMockPods(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.AllowPodDrain {
		writeError(w, http.StatusForbidden, "DRAIN_DISABLED", "Pod drain is disabled (enable console.allowPodDrain=true)", nil)
		return
	}
	ctx := r.Context()
	nodeName := r.PathValue("nodeName")
	statuses, err := s.cfg.Store.ListNodeStatuses(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_STATUS_FAILED", err.Error(), nil)
		return
	}
	st, ok := statuses[nodeName]
	if !ok {
		writeError(w, http.StatusNotFound, "NODE_STATUS_NOT_FOUND", fmt.Sprintf("no active agent status for node %q", nodeName), nil)
		return
	}
	evicted := make([]string, 0)
	seen := make(map[string]bool)
	for _, a := range st.Allocations {
		if a.Namespace == "" || a.PodName == "" {
			continue
		}
		key := a.Namespace + "/" + a.PodName
		if seen[key] {
			continue
		}
		seen[key] = true
		if err := s.cfg.Store.EvictPod(ctx, a.Namespace, a.PodName); err != nil && !apierrors.IsNotFound(err) {
			writeError(w, http.StatusInternalServerError, "EVICT_POD_FAILED", fmt.Sprintf("evict %s: %v", key, err), nil)
			return
		}
		evicted = append(evicted, key)
	}
	s.events.Publish(Event{Type: "node.drained", NodeName: nodeName})
	writeJSON(w, http.StatusOK, map[string]any{"nodeName": nodeName, "evictedPods": evicted})
}

// --- Overrides ---

func (s *Server) handleUpsertOverride(w http.ResponseWriter, r *http.Request) {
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
	now := time.Now().UTC()
	ov := state.DeviceTelemetryOverride{
		OperationID:          fmt.Sprintf("console-%d", now.UnixNano()),
		DeviceUID:            deviceUID,
		TemperatureMilliC:    req.TemperatureMilliC,
		PowerUsageMilliWatts: req.PowerUsageMilliWatts,
		MemoryUsedBytes:      req.MemoryUsedBytes,
		ComputeUtilBP:        req.ComputeUtilBP,
	}
	if req.TTLSeconds > 0 {
		ov.ExpiresAt = now.Add(time.Duration(req.TTLSeconds) * time.Second)
	}
	if err := s.cfg.Store.UpsertDeviceOverride(r.Context(), nodeName, ov); err != nil {
		writeError(w, http.StatusInternalServerError, "UPSERT_OVERRIDE_FAILED", err.Error(), nil)
		return
	}
	s.events.Publish(Event{Type: "override.changed", Resource: deviceUID, NodeName: nodeName})
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleDeleteOverride(w http.ResponseWriter, r *http.Request) {
	nodeName := r.PathValue("nodeName")
	deviceUID := r.PathValue("deviceUID")
	if err := s.cfg.Store.DeleteDeviceOverride(r.Context(), nodeName, deviceUID); err != nil {
		writeError(w, http.StatusInternalServerError, "DELETE_OVERRIDE_FAILED", err.Error(), nil)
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
		writeError(w, http.StatusInternalServerError, "LIST_PROFILES_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleGetProfile(w http.ResponseWriter, r *http.Request) {
	p, err := s.cfg.Store.GetProfile(r.Context(), r.PathValue("name"))
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "PROFILE_NOT_FOUND", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "GET_PROFILE_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleCreateProfile(w http.ResponseWriter, r *http.Request) {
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
	if prof.Metadata.Labels == nil {
		prof.Metadata.Labels = map[string]string{}
	}
	if prof.Metadata.Labels[controller.ManagedByLabelKey] == "" {
		prof.Metadata.Labels[controller.ManagedByLabelKey] = ConsoleManagedByValue
	}
	created, err := s.cfg.Store.CreateProfile(r.Context(), &prof)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			writeError(w, http.StatusConflict, "ALREADY_EXISTS", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "CREATE_PROFILE_FAILED", err.Error(), nil)
		return
	}
	s.events.Publish(Event{Type: "profile.changed", Resource: created.Metadata.Name})
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateProfile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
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
	if err := prof.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_PROFILE", err.Error(), nil)
		return
	}
	nodeProf := &v1alpha1.MockNodeProfile{APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindProfile, Metadata: prof.Metadata, Spec: prof.Spec}
	if _, _, berr := EstimateProfileWorstCaseProtoBytes(nodeProf); berr != nil {
		writeError(w, http.StatusUnprocessableEntity, "BUDGET_EXCEEDED", berr.Error(), nil)
		return
	}
	updated, err := s.cfg.Store.UpdateProfile(r.Context(), &prof)
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "PROFILE_NOT_FOUND", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "UPDATE_PROFILE_FAILED", err.Error(), nil)
		return
	}
	s.events.Publish(Event{Type: "profile.changed", Resource: updated.Metadata.Name})
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteProfile(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	name := r.PathValue("name")
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_POOLS_FAILED", err.Error(), nil)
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
	if err := s.cfg.Store.DeleteProfile(ctx, name); err != nil {
		writeError(w, http.StatusInternalServerError, "DELETE_PROFILE_FAILED", err.Error(), nil)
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
	var (
		prof *v1alpha1.MockAcceleratorProfile
		errs []string
	)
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
		writeError(w, http.StatusInternalServerError, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleGetNodePool(w http.ResponseWriter, r *http.Request) {
	p, err := s.cfg.Store.GetNodePool(r.Context(), r.PathValue("name"))
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "POOL_NOT_FOUND", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "GET_POOL_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleCreateNodePool(w http.ResponseWriter, r *http.Request) {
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
		writeError(w, http.StatusInternalServerError, "GET_PROFILE_FAILED", err.Error(), nil)
		return
	}
	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_NODES_FAILED", err.Error(), nil)
		return
	}
	pools, err := s.cfg.Store.ListNodePools(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_POOLS_FAILED", err.Error(), nil)
		return
	}
	statuses, _ := s.cfg.Store.ListNodeStatuses(ctx)

	preflight := RunPreflight(prof, &pool, pools, nodes, statuses, "")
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
		if apierrors.IsAlreadyExists(err) {
			writeError(w, http.StatusConflict, "ALREADY_EXISTS", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "CREATE_POOL_FAILED", err.Error(), nil)
		return
	}
	s.events.Publish(Event{Type: "pool.changed", Resource: created.Metadata.Name})
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateNodePool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	name := r.PathValue("name")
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
			writeError(w, http.StatusInternalServerError, "GET_PROFILE_FAILED", err.Error(), nil)
			return
		}
		nodes, _ := s.cfg.Store.ListNodes(ctx)
		pools, _ := s.cfg.Store.ListNodePools(ctx)
		statuses, _ := s.cfg.Store.ListNodeStatuses(ctx)
		preflight := RunPreflight(prof, &pool, pools, nodes, statuses, "")
		if !preflight.OK {
			writeError(w, preflight.StatusCode, "PREFLIGHT_FAILED", "node pool update failed preflight checks", preflight)
			return
		}
	}

	updated, err := s.cfg.Store.UpdateNodePool(ctx, &pool)
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "POOL_NOT_FOUND", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "UPDATE_POOL_FAILED", err.Error(), nil)
		return
	}
	s.events.Publish(Event{Type: "pool.changed", Resource: updated.Metadata.Name})
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteNodePool(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	name := r.PathValue("name")
	if err := s.cfg.Store.DeleteNodePool(ctx, name); err != nil {
		writeError(w, http.StatusInternalServerError, "DELETE_POOL_FAILED", err.Error(), nil)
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
	var prof *v1alpha1.MockAcceleratorProfile
	if pool.Spec.ProfileRef != "" {
		prof, _ = s.cfg.Store.GetProfile(ctx, pool.Spec.ProfileRef)
	}
	nodes, _ := s.cfg.Store.ListNodes(ctx)
	pools, _ := s.cfg.Store.ListNodePools(ctx)
	statuses, _ := s.cfg.Store.ListNodeStatuses(ctx)
	writeJSON(w, http.StatusOK, RunPreflight(prof, &pool, pools, nodes, statuses, ""))
}

// --- FaultPolicies ---

func (s *Server) handleListFaultPolicies(w http.ResponseWriter, r *http.Request) {
	list, err := s.cfg.Store.ListFaultPolicies(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "LIST_FAULTS_FAILED", err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleGetFaultPolicy(w http.ResponseWriter, r *http.Request) {
	p, err := s.cfg.Store.GetFaultPolicy(r.Context(), r.PathValue("name"))
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "FAULT_POLICY_NOT_FOUND", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "GET_FAULT_FAILED", err.Error(), nil)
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
		if apierrors.IsAlreadyExists(err) {
			writeError(w, http.StatusConflict, "ALREADY_EXISTS", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "CREATE_FAULT_FAILED", err.Error(), nil)
		return
	}
	s.events.Publish(Event{Type: "fault.changed", Resource: created.Metadata.Name})
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateFaultPolicy(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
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
	pol.ApplyDefaults()
	if err := pol.Validate(); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "INVALID_FAULT_POLICY", err.Error(), nil)
		return
	}
	updated, err := s.cfg.Store.UpdateFaultPolicy(r.Context(), &pol)
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "FAULT_POLICY_NOT_FOUND", err.Error(), nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "UPDATE_FAULT_FAILED", err.Error(), nil)
		return
	}
	s.events.Publish(Event{Type: "fault.changed", Resource: updated.Metadata.Name})
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteFaultPolicy(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.cfg.Store.DeleteFaultPolicy(r.Context(), name); err != nil {
		writeError(w, http.StatusInternalServerError, "DELETE_FAULT_FAILED", err.Error(), nil)
		return
	}
	s.events.Publish(Event{Type: "fault.changed", Resource: name})
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "deleted": true})
}

// --- Aggregation Helpers ---

func (s *Server) aggregateCluster(ctx context.Context) ([]NodeDetail, []*v1alpha1.MockAcceleratorProfile, []*v1alpha1.MockNodePool, []*v1alpha1.MockFaultPolicy, error) {
	nodes, err := s.cfg.Store.ListNodes(ctx)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	statuses, _ := s.cfg.Store.ListNodeStatuses(ctx)
	overrides, _ := s.cfg.Store.ListNodeOverrides(ctx)
	faultAcks, _ := s.cfg.Store.ListFaultAcks(ctx)
	profiles, _ := s.cfg.Store.ListProfiles(ctx)
	pools, _ := s.cfg.Store.ListNodePools(ctx)
	faults, _ := s.cfg.Store.ListFaultPolicies(ctx)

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

		// Match active MockNodePools.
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
			d.AgentOnline = true
			d.Phase = st.Phase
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

func sanitizeDNSName(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = invalidDNSChars.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if len(s) > 48 {
		s = strings.TrimRight(s[:48], "-")
	}
	if s == "" {
		return "node"
	}
	return s
}

func perNodePoolName(nodeName string) string {
	return "node-" + sanitizeDNSName(nodeName)
}

func perNodeProfileName(nodeName string) string {
	return "node-" + sanitizeDNSName(nodeName) + "-profile"
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, out any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(out); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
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
