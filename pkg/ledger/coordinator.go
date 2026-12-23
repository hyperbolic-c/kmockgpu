package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// NodeLock records authoritative ownership of a HAMi node mutex lock (§4.3, Codex P0-01).
type NodeLock struct {
	NodeName              string    `json:"nodeName"`
	PodUID                string    `json:"podUID"`
	OwnerNamespace        string    `json:"ownerNamespace,omitempty"`
	OwnerPodName          string    `json:"ownerPodName,omitempty"`
	RawValue              string    `json:"rawValue,omitempty"`
	ExternalSchedulerLock bool      `json:"externalSchedulerLock,omitempty"`
	LockGeneration        uint64    `json:"lockGeneration"`
	AcquiredAt            time.Time `json:"acquiredAt"`
}

// PodState represents the Kubernetes API server view of a Pod used during HAMi allocation & recovery.
type PodState struct {
	UID             string
	ResourceVersion string
	Namespace       string
	Name            string
	NodeName        string
	ServiceAccount  string
	Phase           string // Pending | Running | Failed | Succeeded
	Deleted         bool
	ContainerNames  []string
	ContainerLimits map[string]map[string]string // containerName -> resourceName -> quantity string
	ContainerReady  map[string]bool
	Annotations     map[string]string
	CreatedAt       time.Time
}

// Clone deep-copies PodState for thread-safe simulation.
func (p *PodState) Clone() *PodState {
	if p == nil {
		return nil
	}
	cp := *p
	cp.ContainerNames = append([]string(nil), p.ContainerNames...)
	cp.Annotations = make(map[string]string, len(p.Annotations))
	for k, v := range p.Annotations {
		cp.Annotations[k] = v
	}
	cp.ContainerReady = make(map[string]bool, len(p.ContainerReady))
	for k, v := range p.ContainerReady {
		cp.ContainerReady[k] = v
	}
	if len(p.ContainerLimits) > 0 {
		cp.ContainerLimits = make(map[string]map[string]string, len(p.ContainerLimits))
		for c, lims := range p.ContainerLimits {
			m := make(map[string]string, len(lims))
			for rk, rv := range lims {
				m[rk] = rv
			}
			cp.ContainerLimits[c] = m
		}
	}
	return &cp
}

// ClusterStore abstracts K8s Pod annotation patching and HAMi node lock management.
type ClusterStore interface {
	GetPod(podUID string) (*PodState, bool)
	ListPendingPods(nodeName string) []*PodState
	ListAllPodsOnNode(nodeName string) []*PodState
	PatchPodAnnotations(podUID string, set map[string]string, remove []string) error
	AcquireNodeLock(nodeName, podUID string) (NodeLock, error)
	ReleaseNodeLock(lock NodeLock) error
	GetNodeLock(nodeName string) (*NodeLock, bool)
}

// AllocateCall simulates a kubelet Device Plugin Allocate() RPC for one extended resource.
type AllocateCall struct {
	PodUID        string // Optional: real kubelet AllocateRequest omits PodUID; resolved via pending pod annotations when empty.
	Namespace     string
	PodName       string
	ContainerName string
	ResourceName  string
	DeviceIDs     []string
}

// AllocateResponse returns container mounts/envs produced by one resource's Allocate() call.
// Only the primary resource transaction populates AllocationSet mounts/envs; secondary resources return non-conflicting empty mounts.
type AllocateResponse struct {
	TxKey              string
	AllocationSetUID   string
	IsPrimary          bool
	MountSourceDir     string
	MountTargetDir     string
	Env                map[string]string
	ConsumedAnnotation bool
}

// PendingSpec parses a HAMi pending annotation into normalized allocation entries
// and carries exact multi-container patch fields so other containers' segments are NEVER dropped (P0-05).
type PendingSpec struct {
	ToAllocateKey       string
	AllocatedKey        string
	Vendor              model.VendorID
	Entries             []model.AllocationEntry
	ConsumedSegment     string            // Exact container segment being consumed
	RemainingToAllocate string            // Remaining container segments ("" => remove ToAllocateKey)
	ExtraSetAnnotations map[string]string // Optional vendor runtime annotations (e.g., hami.io/vgpu-time, predicate-time)
	ExtraEnv            map[string]string // Optional container env vars (e.g., BAIDU_COM_DEVICE_IDX)
}

// PendingParser decodes a Pod's pending HAMi annotation for a container.
type PendingParser interface {
	PrimaryResourceName() string
	SecondaryResourceNames() []string
	ParsePending(pod *PodState, containerName string) (*PendingSpec, string, error)
	EncodeAllocated(spec *PendingSpec) string
}

// CrashPoint allows deterministic fault-injection during Phase 0 crash-recovery testing (P0-T02).
type CrashPoint string

const (
	CrashNone                    CrashPoint = ""
	CrashBeforeJournalPrepared   CrashPoint = "before_journal_prepared"
	CrashAfterJournalPrepared    CrashPoint = "after_journal_prepared"
	CrashAfterPodPatch           CrashPoint = "after_pod_patch_before_wal"
	CrashAfterAnnotationConsume  CrashPoint = "after_annotation_consumed"
	CrashAfterCommitBeforeUnlock CrashPoint = "after_commit_before_unlock"
)

// ErrSimulatedCrash is returned (or triggers process kill in subprocess test) at an injected CrashPoint.
var ErrSimulatedCrash = errors.New("simulated agent crash")

type txRecord struct {
	TxKey                       string
	State                       WALRecordType
	AllocationSet               *model.AllocationSet
	Lock                        NodeLock
	ToAllocateKey               string
	AllocatedKey                string
	PrePatchPendingVal          string
	ExpectedPendingVal          string
	ExpectedRemainingPendingVal string
	ExpectedAllocatedVal        string
	ConsumeCount                int
}

// TxCoordinator implements order-independent HAMi multi-resource allocation transactions,
// durable WAL journaling, crash recovery, and two-stage PodUID identity resolution.
type TxCoordinator struct {
	mu       sync.Mutex
	nodeName string
	store    ClusterStore
	wal      *WAL
	parser   PendingParser

	txs                 map[string]*txRecord            // txKey -> txRecord
	setsByUID           map[string]*model.AllocationSet // setUID -> AllocationSet
	revision            uint64
	allocRoot           string
	crashPoint          CrashPoint
	crashHook           func(CrashPoint) // Optional hook (e.g. os.Exit / SIGKILL self in subprocess test)
	secondaryOf         map[string]bool
	preCommitValidator  func(entries []model.AllocationEntry) ([]model.AllocationEntry, error)
	commitSurfaceHook   func(ctx context.Context, set *model.AllocationSet) (string, error)
	rollbackSurfaceHook func(setUID string)
}

// SetPreCommitValidator registers a hook run BEFORE Pod annotation consumption or WALCommitted (P0-07):
// resolves VendorUUID -> canonical DeviceUID, validates health & quota availability, and prevents
// consuming Pod annotations for unhealthy/over-quota devices!
func (c *TxCoordinator) SetPreCommitValidator(fn func(entries []model.AllocationEntry) ([]model.AllocationEntry, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.preCommitValidator = fn
}

// SetCommitSurfaceHooks binds authoritative quota reservation & UDS surface creation directly into
// TxCoordinator's transaction BEFORE Pod annotation consumption or WALCommitted (Codex P0-04).
func (c *TxCoordinator) SetCommitSurfaceHooks(
	commitFn func(ctx context.Context, set *model.AllocationSet) (string, error),
	rollbackFn func(setUID string),
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.commitSurfaceHook = commitFn
	c.rollbackSurfaceHook = rollbackFn
}

// NewTxCoordinator initializes a coordinator from a WAL file and replays prior records.
func NewTxCoordinator(nodeName, allocRoot string, store ClusterStore, wal *WAL, replay []WALRecord, parser PendingParser) *TxCoordinator {
	sec := make(map[string]bool)
	if parser != nil {
		for _, r := range parser.SecondaryResourceNames() {
			sec[r] = true
		}
	}
	c := &TxCoordinator{
		nodeName:    nodeName,
		store:       store,
		wal:         wal,
		parser:      parser,
		txs:         make(map[string]*txRecord),
		setsByUID:   make(map[string]*model.AllocationSet),
		allocRoot:   allocRoot,
		secondaryOf: sec,
	}
	c.replayWAL(replay)
	return c
}

// SetCrashHook configures an injected crash point for P0-T02 testing.
func (c *TxCoordinator) SetCrashHook(cp CrashPoint, fn func(CrashPoint)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.crashPoint = cp
	c.crashHook = fn
}

func (c *TxCoordinator) maybeCrash(cp CrashPoint) error {
	if c.crashPoint != "" && c.crashPoint == cp {
		if c.crashHook != nil {
			c.crashHook(cp)
		}
		return fmt.Errorf("%w at %s", ErrSimulatedCrash, cp)
	}
	return nil
}

func (c *TxCoordinator) replayWAL(records []WALRecord) {
	for _, rec := range records {
		tx, ok := c.txs[rec.TxKey]
		if !ok {
			tx = &txRecord{TxKey: rec.TxKey}
			c.txs[rec.TxKey] = tx
		}
		tx.State = rec.Type
		if rec.AllocationSet != nil {
			cp := *rec.AllocationSet
			cp.Entries = append([]model.AllocationEntry(nil), rec.AllocationSet.Entries...)
			tx.AllocationSet = &cp
			c.setsByUID[cp.UID] = &cp
			if cp.Revision > c.revision {
				c.revision = cp.Revision
			}
		}
		if rec.LockGeneration > 0 || rec.ExternalSchedulerLock {
			tx.Lock = NodeLock{
				NodeName:              rec.NodeName,
				PodUID:                rec.PodUID,
				LockGeneration:        rec.LockGeneration,
				ExternalSchedulerLock: rec.ExternalSchedulerLock,
				RawValue:              rec.ExternalLockRawValue,
			}
		}
		if rec.ToAllocateKey != "" {
			tx.ToAllocateKey = rec.ToAllocateKey
		}
		if rec.AllocatedKey != "" {
			tx.AllocatedKey = rec.AllocatedKey
		}
		if rec.PrePatchPendingVal != "" {
			tx.PrePatchPendingVal = rec.PrePatchPendingVal
		}
		if rec.ExpectedPendingVal != "" {
			tx.ExpectedPendingVal = rec.ExpectedPendingVal
		}
		if rec.ExpectedRemainingPendingVal != "" {
			tx.ExpectedRemainingPendingVal = rec.ExpectedRemainingPendingVal
		}
		if rec.ExpectedAllocatedVal != "" {
			tx.ExpectedAllocatedVal = rec.ExpectedAllocatedVal
		}
		if rec.Type == WALAnnotationConsumed {
			tx.ConsumeCount++
		}
	}
}

// RecoverAfterCrash reconciles ALL 4 crash windows against the live ClusterStore (P0-08):
//  1. Before JournalPrepared (lingering node lock for a dead/missing pod -> safely release)
//  2. WALJournalPrepared: inspects live Pod annotations to distinguish whether the external Patch
//     already landed before the crash! If already consumed -> transition through AnnotationConsumed recovery;
//     if not consumed -> roll back journal and release lock (surfacing unlock errors!).
//  3. WALAnnotationConsumed: if Pod missing/Deleted/Failed/Succeeded -> roll back & unlock; else commit & unlock.
//  4. WALCommitted: checks if the transaction's NodeLock is still held (crashed before unlock) and releases it!
func (c *TxCoordinator) RecoverAfterCrash() (recovered int, rolledBack int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, tx := range c.txs {
		switch tx.State {
		case WALJournalPrepared:
			// Inspect live Pod to see if external API Patch landed BEFORE crash!
			// Codex P0-02: Upstream HAMi v2.11.1 scheduler pre-populates BOTH to-allocate AND allocated
			// annotations on Bind(), so AllocatedKey presence alone is NOT sufficient!
			// Require actual pending-annotation transition (ToAllocateKey changed from PrePatchPendingVal
			// to ExpectedRemainingPendingVal) alongside ExpectedAllocatedVal presence.
			pod, exists := c.store.GetPod(tx.Lock.PodUID)
			externalConsumed := false
			if exists && tx.AllocatedKey != "" && tx.ExpectedAllocatedVal != "" {
				hasAllocated := strings.Contains(pod.Annotations[tx.AllocatedKey], strings.TrimSuffix(tx.ExpectedAllocatedVal, ";"))
				if hasAllocated {
					if tx.ToAllocateKey != "" && tx.PrePatchPendingVal != "" {
						curPending := strings.TrimSpace(pod.Annotations[tx.ToAllocateKey])
						expRemaining := strings.TrimSpace(tx.ExpectedRemainingPendingVal)
						if curPending != strings.TrimSpace(tx.PrePatchPendingVal) && curPending == expRemaining {
							externalConsumed = true
						}
					} else {
						externalConsumed = true
					}
				}
			}

			if externalConsumed {
				// Crashed AFTER Pod annotation patch, BEFORE writing WALAnnotationConsumed!
				if isPodTerminalOrGone(pod, exists) {
					if tx.Lock.LockGeneration > 0 {
						if uerr := c.store.ReleaseNodeLock(tx.Lock); uerr != nil {
							return recovered, rolledBack, fmt.Errorf("unlock during prepared-consumed rollback: %w", uerr)
						}
					}
					if tx.AllocationSet != nil {
						tx.AllocationSet.Phase = model.AllocationPhaseReleased
						delete(c.setsByUID, tx.AllocationSet.UID)
					}
					if _, werr := c.wal.Append(WALRecord{
						Type:           WALRolledBack,
						TxKey:          tx.TxKey,
						AllocationSet:  tx.AllocationSet,
						NodeName:       c.nodeName,
						PodUID:         tx.Lock.PodUID,
						LockGeneration: tx.Lock.LockGeneration,
						Reason:         "external patch landed before crash, pod now terminal/deleted",
					}); werr != nil {
						return recovered, rolledBack, werr
					}
					tx.State = WALRolledBack
					rolledBack++
				} else {
					if tx.Lock.LockGeneration > 0 {
						if uerr := c.store.ReleaseNodeLock(tx.Lock); uerr != nil {
							return recovered, rolledBack, fmt.Errorf("unlock during prepared-consumed commit: %w", uerr)
						}
					}
					tx.AllocationSet.Phase = model.AllocationPhaseBound
					c.setsByUID[tx.AllocationSet.UID] = tx.AllocationSet
					if _, werr := c.wal.Append(WALRecord{
						Type:           WALCommitted,
						TxKey:          tx.TxKey,
						AllocationSet:  tx.AllocationSet,
						NodeName:       c.nodeName,
						PodUID:         tx.AllocationSet.PodUID,
						LockGeneration: tx.Lock.LockGeneration,
						Reason:         "recovered transaction whose external patch landed before crash",
					}); werr != nil {
						return recovered, rolledBack, werr
					}
					tx.State = WALCommitted
					recovered++
				}
				continue
			}

			// External patch had NOT landed: roll back journal & release lock cleanly!
			if tx.Lock.LockGeneration > 0 {
				if uerr := c.store.ReleaseNodeLock(tx.Lock); uerr != nil {
					return recovered, rolledBack, fmt.Errorf("unlock during prepared rollback: %w", uerr)
				}
			}
			if tx.AllocationSet != nil {
				tx.AllocationSet.Phase = model.AllocationPhaseFailed
				delete(c.setsByUID, tx.AllocationSet.UID)
			}
			if _, werr := c.wal.Append(WALRecord{
				Type:           WALRolledBack,
				TxKey:          tx.TxKey,
				NodeName:       c.nodeName,
				PodUID:         tx.Lock.PodUID,
				LockGeneration: tx.Lock.LockGeneration,
				Reason:         "crash before annotation consumption",
			}); werr != nil {
				return recovered, rolledBack, werr
			}
			tx.State = WALRolledBack
			rolledBack++

		case WALAnnotationConsumed:
			pod, exists := c.store.GetPod(tx.AllocationSet.PodUID)
			if isPodTerminalOrGone(pod, exists) {
				if tx.Lock.LockGeneration > 0 {
					if uerr := c.store.ReleaseNodeLock(tx.Lock); uerr != nil {
						return recovered, rolledBack, fmt.Errorf("unlock during consumed rollback: %w", uerr)
					}
				}
				tx.AllocationSet.Phase = model.AllocationPhaseReleased
				delete(c.setsByUID, tx.AllocationSet.UID)
				if _, werr := c.wal.Append(WALRecord{
					Type:           WALRolledBack,
					TxKey:          tx.TxKey,
					AllocationSet:  tx.AllocationSet,
					NodeName:       c.nodeName,
					PodUID:         tx.AllocationSet.PodUID,
					LockGeneration: tx.Lock.LockGeneration,
					Reason:         "pod terminal or deleted after annotation consumption",
				}); werr != nil {
					return recovered, rolledBack, werr
				}
				tx.State = WALRolledBack
				rolledBack++
			} else {
				if tx.Lock.LockGeneration > 0 {
					if uerr := c.store.ReleaseNodeLock(tx.Lock); uerr != nil {
						return recovered, rolledBack, fmt.Errorf("unlock during consumed recovery: %w", uerr)
					}
				}
				tx.AllocationSet.Phase = model.AllocationPhaseBound
				c.setsByUID[tx.AllocationSet.UID] = tx.AllocationSet
				if _, werr := c.wal.Append(WALRecord{
					Type:           WALCommitted,
					TxKey:          tx.TxKey,
					AllocationSet:  tx.AllocationSet,
					NodeName:       c.nodeName,
					PodUID:         tx.AllocationSet.PodUID,
					LockGeneration: tx.Lock.LockGeneration,
					Reason:         "recovered committed transaction after crash",
				}); werr != nil {
					return recovered, rolledBack, werr
				}
				tx.State = WALCommitted
				recovered++
			}

		case WALCommitted:
			// Crash window #4: WALCommitted written, crashed BEFORE ReleaseNodeLock!
			if tx.Lock.LockGeneration > 0 {
				if cur, held := c.store.GetNodeLock(c.nodeName); held &&
					cur.PodUID == tx.Lock.PodUID && cur.LockGeneration == tx.Lock.LockGeneration {
					if uerr := c.store.ReleaseNodeLock(tx.Lock); uerr != nil {
						return recovered, rolledBack, fmt.Errorf("release lingering committed lock: %w", uerr)
					}
					recovered++
				}
			}
		}
	}

	// Crash window #1: NodeLock acquired, crashed BEFORE WALJournalPrepared was written!
	// If the lingering lock belongs to a pod that is now deleted/terminal, safely release it.
	if cur, held := c.store.GetNodeLock(c.nodeName); held {
		pod, exists := c.store.GetPod(cur.PodUID)
		if isPodTerminalOrGone(pod, exists) {
			if uerr := c.store.ReleaseNodeLock(*cur); uerr != nil {
				return recovered, rolledBack, fmt.Errorf("release orphaned pre-journal lock: %w", uerr)
			}
			rolledBack++
		}
	}

	return recovered, rolledBack, nil
}

func isPodTerminalOrGone(pod *PodState, exists bool) bool {
	return !exists || pod == nil || pod.Deleted || pod.Phase == "Failed" || pod.Phase == "Succeeded"
}

// Allocate executes one resource's kubelet Device Plugin Allocate() call through the shared TxCoordinator.
// Regardless of whether primary or secondary resources arrive first (or concurrently),
// annotation consumption and authoritative AllocationSet commitment happen AT MOST ONCE per TxKey.
func (c *TxCoordinator) Allocate(_ context.Context, call AllocateCall) (AllocateResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.parser == nil {
		return AllocateResponse{}, errors.New("pending parser not configured")
	}
	isPrimary := call.ResourceName == c.parser.PrimaryResourceName()
	if !isPrimary && !c.secondaryOf[call.ResourceName] {
		return AllocateResponse{}, fmt.Errorf("resource %q is not managed by this coordinator", call.ResourceName)
	}

	// 1. Locate the unique target Pod & ContainerName (recovering ContainerName for PodUID-less kubelet RPCs, P0-05).
	pod, pendingSpec, txKey, committed, resolvedCtr, err := c.resolveTargetPodLocked(call)
	if err != nil {
		return AllocateResponse{}, err
	}
	if call.ContainerName == "" && resolvedCtr != "" {
		call.ContainerName = resolvedCtr
	}

	// 2. Check if this transaction already committed (either primary ran earlier, or kubelet retried after recovery).
	if committed == nil {
		if existing, ok := c.txs[txKey]; ok && existing.State == WALCommitted && existing.AllocationSet != nil {
			committed = existing
		}
	}
	if committed != nil && committed.AllocationSet != nil {
		resp := AllocateResponse{
			TxKey:              committed.TxKey,
			AllocationSetUID:   committed.AllocationSet.UID,
			IsPrimary:          isPrimary,
			ConsumedAnnotation: false, // Already consumed once; never consume twice!
		}
		if isPrimary {
			resp.MountSourceDir = fmt.Sprintf("%s/%s", c.allocRoot, committed.AllocationSet.UID)
			resp.MountTargetDir = "/run/kmockgpu/allocation"
			resp.Env = map[string]string{
				"KMOCKGPU_ALLOCATION_SET": committed.AllocationSet.UID,
			}
		}
		return resp, nil
	}

	// 3. Secondary resource arriving BEFORE primary: validate transaction context & return non-conflicting empty response.
	//    It does NOT consume annotations and does NOT create duplicate mounts!
	if !isPrimary {
		setUID := model.ComputeAllocationSetUID(pod.UID, call.ContainerName, 1)
		return AllocateResponse{
			TxKey:              txKey,
			AllocationSetUID:   setUID,
			IsPrimary:          false,
			ConsumedAnnotation: false,
		}, nil
	}

	// P0-07: Validate & canonicalize DeviceUIDs, health, and quota BEFORE touching Pod annotations or WAL!
	committedEntries := append([]model.AllocationEntry(nil), pendingSpec.Entries...)
	if c.preCommitValidator != nil {
		validated, verr := c.preCommitValidator(committedEntries)
		if verr != nil {
			return AllocateResponse{}, fmt.Errorf("pre-commit allocation validation failed: %w", verr)
		}
		committedEntries = validated
	}

	// 4. Primary resource commit path: acquire node lock, journal 4-point WAL, consume annotation ONCE, commit, unlock.
	lock, err := c.store.AcquireNodeLock(c.nodeName, pod.UID)
	if err != nil {
		return AllocateResponse{}, fmt.Errorf("acquire node lock: %w", err)
	}
	lockReleased := false
	releaseLockOnErr := func() {
		if !lockReleased {
			_ = c.store.ReleaseNodeLock(lock)
			lockReleased = true
		}
	}

	if err := c.maybeCrash(CrashBeforeJournalPrepared); err != nil {
		// Real crash before WAL write leaves lock; caller/recovery or TTL handles it —
		// for in-process simulation we intentionally do NOT run deferred cleanup on simulated crash!
		return AllocateResponse{}, err
	}

	c.revision++
	setUID := model.ComputeAllocationSetUID(pod.UID, call.ContainerName, 1)
	allocSet := &model.AllocationSet{
		UID:           setUID,
		NodeName:      c.nodeName,
		PodUID:        pod.UID,
		Namespace:     pod.Namespace,
		PodName:       pod.Name,
		ContainerName: call.ContainerName,
		Generation:    1,
		TxKey:         txKey,
		Entries:       committedEntries,
		Phase:         model.AllocationPhaseAllocating,
		Revision:      c.revision,
	}

	allocatedVal := c.parser.EncodeAllocated(pendingSpec)
	prePatchPending := strings.TrimSpace(pod.Annotations[pendingSpec.ToAllocateKey])
	// Point 1: JournalPrepared (fsynced BEFORE touching K8s annotations, recording exact pre/post pending state for P0-02/P0-08 recovery).
	if _, err := c.wal.Append(WALRecord{
		Type:                        WALJournalPrepared,
		TxKey:                       txKey,
		AllocationSet:               allocSet,
		NodeName:                    c.nodeName,
		PodUID:                      pod.UID,
		LockGeneration:              lock.LockGeneration,
		ExternalSchedulerLock:       lock.ExternalSchedulerLock,
		ExternalLockRawValue:        lock.RawValue,
		ToAllocateKey:               pendingSpec.ToAllocateKey,
		AllocatedKey:                pendingSpec.AllocatedKey,
		PrePatchPendingVal:          prePatchPending,
		ExpectedPendingVal:          pendingSpec.ConsumedSegment,
		ExpectedRemainingPendingVal: strings.TrimSpace(pendingSpec.RemainingToAllocate),
		ExpectedAllocatedVal:        allocatedVal,
	}); err != nil {
		releaseLockOnErr()
		return AllocateResponse{}, fmt.Errorf("wal prepare: %w", err)
	}

	tx := &txRecord{
		TxKey:                       txKey,
		State:                       WALJournalPrepared,
		AllocationSet:               allocSet,
		Lock:                        lock,
		ToAllocateKey:               pendingSpec.ToAllocateKey,
		AllocatedKey:                pendingSpec.AllocatedKey,
		PrePatchPendingVal:          prePatchPending,
		ExpectedPendingVal:          pendingSpec.ConsumedSegment,
		ExpectedRemainingPendingVal: strings.TrimSpace(pendingSpec.RemainingToAllocate),
		ExpectedAllocatedVal:        allocatedVal,
	}
	c.txs[txKey] = tx

	if err := c.maybeCrash(CrashAfterJournalPrepared); err != nil {
		return AllocateResponse{}, err
	}

	// Codex P0-04: Reserve authoritative FaultEngine quota and start Scoped UDS surface BEFORE consuming
	// Pod annotations or releasing the scheduler lock, rolling back cleanly if annotation patch/WAL commit fails!
	mountSrcDir := fmt.Sprintf("%s/%s", c.allocRoot, allocSet.UID)
	surfaceCommitted := false
	rollbackSurfaceOnErr := func() {
		if surfaceCommitted && c.rollbackSurfaceHook != nil {
			c.rollbackSurfaceHook(allocSet.UID)
			surfaceCommitted = false
		}
	}
	if c.commitSurfaceHook != nil {
		allocSet.Phase = model.AllocationPhaseRunning
		dir, serr := c.commitSurfaceHook(context.Background(), allocSet)
		if serr != nil {
			allocSet.Phase = model.AllocationPhaseFailed
			releaseLockOnErr()
			return AllocateResponse{}, fmt.Errorf("commit authoritative HAMi surface: %w", serr)
		}
		if dir != "" {
			mountSrcDir = dir
		}
		surfaceCommitted = true
	}

	// Point 2: Consume ONLY this container's segment from to-allocate (preserving remaining containers! P0-05)
	// and append cleanly to allocated without overwriting prior containers' allocations.
	setAnnos := make(map[string]string)
	for k, v := range pendingSpec.ExtraSetAnnotations {
		setAnnos[k] = v
	}
	prevAlloc := strings.TrimSpace(pod.Annotations[pendingSpec.AllocatedKey])
	if prevAlloc != "" && !strings.Contains(prevAlloc, strings.TrimSuffix(allocatedVal, ";")) {
		setAnnos[pendingSpec.AllocatedKey] = prevAlloc + allocatedVal
	} else if prevAlloc == "" {
		setAnnos[pendingSpec.AllocatedKey] = allocatedVal
	}
	var removeAnnos []string
	if strings.TrimSpace(pendingSpec.RemainingToAllocate) != "" {
		setAnnos[pendingSpec.ToAllocateKey] = pendingSpec.RemainingToAllocate
	} else {
		removeAnnos = []string{pendingSpec.ToAllocateKey}
	}

	if err := c.store.PatchPodAnnotations(pod.UID, setAnnos, removeAnnos); err != nil {
		rollbackSurfaceOnErr()
		releaseLockOnErr()
		return AllocateResponse{}, fmt.Errorf("patch pod annotations: %w", err)
	}

	if err := c.maybeCrash(CrashAfterPodPatch); err != nil {
		return AllocateResponse{}, err
	}

	if _, err := c.wal.Append(WALRecord{
		Type:                  WALAnnotationConsumed,
		TxKey:                 txKey,
		AllocationSet:         allocSet,
		NodeName:              c.nodeName,
		PodUID:                pod.UID,
		LockGeneration:        lock.LockGeneration,
		ExternalSchedulerLock: lock.ExternalSchedulerLock,
		ExternalLockRawValue:  lock.RawValue,
		ToAllocateKey:         pendingSpec.ToAllocateKey,
		AllocatedKey:          pendingSpec.AllocatedKey,
		ExpectedAllocatedVal:  allocatedVal,
	}); err != nil {
		rollbackSurfaceOnErr()
		releaseLockOnErr()
		return AllocateResponse{}, fmt.Errorf("wal annotation consumed: %w", err)
	}
	tx.State = WALAnnotationConsumed
	tx.ConsumeCount++

	if err := c.maybeCrash(CrashAfterAnnotationConsume); err != nil {
		return AllocateResponse{}, err
	}

	// Point 3: Commit AllocationSet & release node lock verifying PodUID + LockGeneration (or upstream RawValue).
	allocSet.Phase = model.AllocationPhaseBound
	c.setsByUID[allocSet.UID] = allocSet
	if _, err := c.wal.Append(WALRecord{
		Type:                  WALCommitted,
		TxKey:                 txKey,
		AllocationSet:         allocSet,
		NodeName:              c.nodeName,
		PodUID:                pod.UID,
		LockGeneration:        lock.LockGeneration,
		ExternalSchedulerLock: lock.ExternalSchedulerLock,
		ExternalLockRawValue:  lock.RawValue,
	}); err != nil {
		rollbackSurfaceOnErr()
		releaseLockOnErr()
		return AllocateResponse{}, fmt.Errorf("wal commit: %w", err)
	}
	tx.State = WALCommitted

	if err := c.maybeCrash(CrashAfterCommitBeforeUnlock); err != nil {
		return AllocateResponse{}, err
	}

	if err := c.store.ReleaseNodeLock(lock); err != nil {
		return AllocateResponse{}, fmt.Errorf("release node lock: %w", err)
	}
	lockReleased = true

	envOut := map[string]string{"KMOCKGPU_ALLOCATION_SET": allocSet.UID}
	for k, v := range pendingSpec.ExtraEnv {
		envOut[k] = v
	}
	return AllocateResponse{
		TxKey:              txKey,
		AllocationSetUID:   allocSet.UID,
		IsPrimary:          true,
		MountSourceDir:     mountSrcDir,
		MountTargetDir:     "/run/kmockgpu/allocation",
		Env:                envOut,
		ConsumedAnnotation: true,
	}, nil
}

func (c *TxCoordinator) resolveTargetPodLocked(call AllocateCall) (*PodState, *PendingSpec, string, *txRecord, string, error) {
	if call.PodUID != "" {
		pod, ok := c.store.GetPod(call.PodUID)
		if !ok {
			return nil, nil, "", nil, "", fmt.Errorf("pod %q not found", call.PodUID)
		}
		ctrName := call.ContainerName
		if ctrName == "" {
			resolved, rerr := c.inferPendingContainerNameLocked(pod, call.ResourceName)
			if rerr != nil {
				return nil, nil, "", nil, "", rerr
			}
			ctrName = resolved
		}
		// Check if already committed for this pod+container (secondary arriving after primary consumed pending anno, or retry).
		if committed := c.findCommittedForPodContainerLocked(pod.UID, ctrName); committed != nil {
			spec := &PendingSpec{Entries: committed.AllocationSet.Entries}
			return pod, spec, committed.TxKey, committed, ctrName, nil
		}
		spec, raw, err := c.parser.ParsePending(pod, ctrName)
		if err != nil {
			return nil, nil, "", nil, "", err
		}
		txKey := model.ComputeTxKey(pod.UID, ctrName, sha256Hex(raw))
		return pod, spec, txKey, nil, ctrName, nil
	}

	// Kubelet AllocateRequest has no PodUID or ContainerName (P0-01 / P0-05):
	// First check if upstream HAMi v2.11.1 holds a named node lock (<ts>,<ns>,<podName>) —
	// when present, ONLY that exact Pod is authorized (never scanning or stealing another Pod!).
	if lock, held := c.store.GetNodeLock(c.nodeName); held && lock.ExternalSchedulerLock && lock.OwnerNamespace != "" && lock.OwnerPodName != "" {
		call.Namespace = lock.OwnerNamespace
		call.PodName = lock.OwnerPodName
	}

	// Scan pending pods on this node (strictly filtered to lock owner when scheduler lock is present)
	// AND resolve exact ContainerName from PodSpec limits!
	candidates := c.store.ListPendingPods(c.nodeName)
	var matched []*PodState
	var matchedSpecs []*PendingSpec
	var matchedRaws []string
	var matchedCtrs []string
	for _, p := range candidates {
		if call.Namespace != "" && p.Namespace != call.Namespace {
			continue
		}
		if call.PodName != "" && p.Name != call.PodName {
			continue
		}
		ctrName := call.ContainerName
		if ctrName == "" {
			inferred, ierr := c.inferPendingContainerNameLocked(p, call.ResourceName)
			if ierr != nil {
				continue
			}
			ctrName = inferred
		}
		spec, raw, err := c.parser.ParsePending(p, ctrName)
		if err == nil && spec != nil {
			matched = append(matched, p)
			matchedSpecs = append(matchedSpecs, spec)
			matchedRaws = append(matchedRaws, raw)
			matchedCtrs = append(matchedCtrs, ctrName)
		}
	}
	if len(matched) == 1 {
		txKey := model.ComputeTxKey(matched[0].UID, matchedCtrs[0], sha256Hex(matchedRaws[0]))
		return matched[0], matchedSpecs[0], txKey, nil, matchedCtrs[0], nil
	}
	if len(matched) > 1 {
		return nil, nil, "", nil, "", fmt.Errorf("ambiguous pending allocation (Unresolved): %d pods match container %q", len(matched), call.ContainerName)
	}

	// If no pending annotation remains, check if a primary commit already completed for this PodName/ContainerName.
	if call.Namespace != "" && call.PodName != "" {
		for _, tx := range c.txs {
			if tx.State == WALCommitted && tx.AllocationSet != nil &&
				tx.AllocationSet.Namespace == call.Namespace &&
				tx.AllocationSet.PodName == call.PodName &&
				tx.AllocationSet.ContainerName == call.ContainerName {
				if pod, ok := c.store.GetPod(tx.AllocationSet.PodUID); ok && !pod.Deleted {
					return pod, &PendingSpec{Entries: tx.AllocationSet.Entries}, tx.TxKey, tx, tx.AllocationSet.ContainerName, nil
				}
			}
		}
	}
	return nil, nil, "", nil, "", fmt.Errorf("no pending HAMi allocation found for container %q", call.ContainerName)
}

// inferPendingContainerNameLocked resolves the target container name when kubelet omits ContainerName (P0-05).
func (c *TxCoordinator) inferPendingContainerNameLocked(pod *PodState, resourceName string) (string, error) {
	if len(pod.ContainerNames) == 0 {
		return "", fmt.Errorf("unresolved container identity: pod %s/%s has no ContainerNames in PodState", pod.Namespace, pod.Name)
	}
	var matching []string
	for _, cname := range pod.ContainerNames {
		if c.findCommittedForPodContainerLocked(pod.UID, cname) != nil {
			continue
		}
		if len(pod.ContainerLimits) > 0 {
			lims := pod.ContainerLimits[cname]
			if lims[resourceName] == "" && lims[c.parser.PrimaryResourceName()] == "" {
				continue
			}
		}
		matching = append(matching, cname)
	}
	if len(matching) == 1 {
		return matching[0], nil
	}
	if len(matching) == 0 {
		var committed []string
		for _, cname := range pod.ContainerNames {
			if c.findCommittedForPodContainerLocked(pod.UID, cname) != nil {
				committed = append(committed, cname)
			}
		}
		if len(committed) == 1 {
			return committed[0], nil
		}
	}
	return "", fmt.Errorf("unresolved container identity on pod %s/%s for resource %q (candidates=%v)", pod.Namespace, pod.Name, resourceName, matching)
}

func (c *TxCoordinator) findCommittedForPodContainerLocked(podUID, containerName string) *txRecord {
	for _, tx := range c.txs {
		if tx.State == WALCommitted && tx.AllocationSet != nil &&
			tx.AllocationSet.PodUID == podUID &&
			tx.AllocationSet.ContainerName == containerName {
			return tx
		}
	}
	return nil
}

// AllocateByTxOverride is handled seamlessly when secondary calls arrive after primary consumed the pending annotation:
// Let's make sure Allocate checks findCommittedForPodContainerLocked directly when rawPending == tx.TxKey!
// (We handle that cleanly by checking an already-committed set for (pod.UID, containerName) before hashing.)

// ActiveAllocationSets returns all currently Bound/Running AllocationSets (excluding Released/Revoked/Failed/Unresolved).
func (c *TxCoordinator) ActiveAllocationSets() []*model.AllocationSet {
	c.mu.Lock()
	defer c.mu.Unlock()

	var out []*model.AllocationSet
	for _, s := range c.setsByUID {
		if s.Phase == model.AllocationPhaseBound || s.Phase == model.AllocationPhaseRunning {
			cp := *s
			cp.Entries = append([]model.AllocationEntry(nil), s.Entries...)
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UID < out[j].UID })
	return out
}

// ConsumeCount returns how many times a transaction consumed K8s pending annotations.
func (c *TxCoordinator) ConsumeCount(txKey string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tx, ok := c.txs[txKey]; ok {
		return tx.ConsumeCount
	}
	return 0
}

// --- Stage 1 -> Stage 2 Observation Identity Resolution (P0-T03) ---

// AllocationObservation represents a raw observation (e.g., from PodResources v1) which LACKS PodUID.
type AllocationObservation struct {
	Namespace     string
	PodName       string
	ContainerName string
	ResourceName  string
	DeviceIDs     []string
	Source        model.AllocationSource
	ObservedAt    time.Time
}

// ResolutionResult reports the deterministic resolution outcome of a raw observation.
type ResolutionResult struct {
	Resolved      bool
	Phase         model.AllocationPhase // Bound | Unresolved
	PodUID        string
	AllocationSet *model.AllocationSet
	Reason        string
}

// ResolveObservation resolves a PodResources v1 observation (no PodUID!) against the live Pod Informer
// and authoritative Ledger. If a same-name Pod was recently deleted & recreated with a new PodUID while
// PodResources lags behind, the new Pod NEVER inherits the old Pod's authorization and enters Unresolved.
func (c *TxCoordinator) ResolveObservation(obs AllocationObservation) ResolutionResult {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Find all live & recently deleted pods matching (Namespace, PodName) on this node.
	allPods := c.store.ListAllPodsOnNode(c.nodeName)
	var liveMatches []*PodState
	var deletedMatches []*PodState
	for _, p := range allPods {
		if p.Namespace == obs.Namespace && p.Name == obs.PodName {
			if p.Deleted {
				deletedMatches = append(deletedMatches, p)
			} else {
				liveMatches = append(liveMatches, p)
			}
		}
	}

	if len(liveMatches) == 0 {
		return ResolutionResult{
			Resolved: false,
			Phase:    model.AllocationPhaseUnresolved,
			Reason:   "no live pod matches observation namespace/name",
		}
	}
	if len(liveMatches) > 1 {
		return ResolutionResult{
			Resolved: false,
			Phase:    model.AllocationPhaseUnresolved,
			Reason:   "multiple live pods share namespace/name",
		}
	}

	livePod := liveMatches[0]

	// Check if there is an existing Ledger AllocationSet for a DIFFERENT PodUID with the same (Namespace, PodName, ContainerName)
	// holding the exact same DeviceIDs — classic PodResources v1 lag after fast same-name recreation!
	for _, s := range c.setsByUID {
		if s.Namespace == obs.Namespace && s.PodName == obs.PodName && s.ContainerName == obs.ContainerName && s.PodUID != livePod.UID {
			if hasAnyOverlap(s, obs.DeviceIDs) {
				// Conflict detected! Stale PodResources references old PodUID's devices while new PodUID exists.
				unresolvedSet := &model.AllocationSet{
					UID:           model.ComputeAllocationSetUID(livePod.UID, obs.ContainerName, 1),
					NodeName:      c.nodeName,
					PodUID:        livePod.UID,
					Namespace:     livePod.Namespace,
					PodName:       livePod.Name,
					ContainerName: obs.ContainerName,
					Phase:         model.AllocationPhaseUnresolved,
				}
				_, _ = c.wal.Append(WALRecord{
					Type:          WALUnresolved,
					TxKey:         "unresolved-" + livePod.UID + "-" + obs.ContainerName,
					AllocationSet: unresolvedSet,
					NodeName:      c.nodeName,
					PodUID:        livePod.UID,
					Reason:        fmt.Sprintf("PodResources observation conflicts with previous PodUID %s", s.PodUID),
				})
				return ResolutionResult{
					Resolved:      false,
					Phase:         model.AllocationPhaseUnresolved,
					PodUID:        livePod.UID,
					AllocationSet: unresolvedSet,
					Reason:        fmt.Sprintf("stale PodResources observation matches prior PodUID %s; refusing to inherit authorization for new PodUID %s", s.PodUID, livePod.UID),
				}
			}
		}
	}

	// If a deleted pod with the same name exists AND the live pod has NOT yet completed its own
	// authoritative transaction in the Ledger, we also refuse to bind a PodUID-less observation!
	if len(deletedMatches) > 0 {
		if committed := c.findCommittedForPodContainerLocked(livePod.UID, obs.ContainerName); committed == nil {
			// Check whether observation timestamp predates the new pod creation or has no Ledger backing.
			unresolvedSet := &model.AllocationSet{
				UID:           model.ComputeAllocationSetUID(livePod.UID, obs.ContainerName, 1),
				NodeName:      c.nodeName,
				PodUID:        livePod.UID,
				Namespace:     livePod.Namespace,
				PodName:       livePod.Name,
				ContainerName: obs.ContainerName,
				Phase:         model.AllocationPhaseUnresolved,
			}
			return ResolutionResult{
				Resolved:      false,
				Phase:         model.AllocationPhaseUnresolved,
				PodUID:        livePod.UID,
				AllocationSet: unresolvedSet,
				Reason:        fmt.Sprintf("same-name pod recreated (new PodUID %s) without authoritative Ledger entry; PodResources observation held in Unresolved", livePod.UID),
			}
		}
	}

	// Authoritative match: live pod already has a committed Ledger AllocationSet for this PodUID + ContainerName.
	if committed := c.findCommittedForPodContainerLocked(livePod.UID, obs.ContainerName); committed != nil {
		return ResolutionResult{
			Resolved:      true,
			Phase:         committed.AllocationSet.Phase,
			PodUID:        livePod.UID,
			AllocationSet: committed.AllocationSet,
			Reason:        "verified against authoritative Ledger PodUID",
		}
	}

	return ResolutionResult{
		Resolved: false,
		Phase:    model.AllocationPhaseUnresolved,
		PodUID:   livePod.UID,
		Reason:   "observation lacks authoritative Ledger transaction",
	}
}

func hasAnyOverlap(set *model.AllocationSet, devIDs []string) bool {
	if len(devIDs) == 0 {
		return false
	}
	wanted := make(map[string]bool, len(devIDs))
	for _, id := range devIDs {
		wanted[id] = true
	}
	for _, e := range set.Entries {
		if wanted[e.DeviceUID] || wanted[e.VendorUUID] {
			return true
		}
	}
	return false
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// --- In-memory thread-safe ClusterStore implementation for prototypes & tests ---

// MemoryClusterStore is a deterministic in-memory ClusterStore enforcing PodUID+LockGeneration lock ownership.
type MemoryClusterStore struct {
	mu         sync.Mutex
	pods       map[string]*PodState // podUID -> PodState
	locks      map[string]*NodeLock // nodeName -> active NodeLock
	lockGenSeq uint64
	patchCount map[string]int
}

// NewMemoryClusterStore constructs an empty in-memory ClusterStore.
func NewMemoryClusterStore() *MemoryClusterStore {
	return &MemoryClusterStore{
		pods:       make(map[string]*PodState),
		locks:      make(map[string]*NodeLock),
		patchCount: make(map[string]int),
	}
}

func (s *MemoryClusterStore) PutPod(p *PodState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pods[p.UID] = p.Clone()
}

func (s *MemoryClusterStore) MarkPodDeleted(podUID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.pods[podUID]; ok {
		p.Deleted = true
	}
}

func (s *MemoryClusterStore) GetPod(podUID string) (*PodState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pods[podUID]
	if !ok {
		return nil, false
	}
	return p.Clone(), true
}

func (s *MemoryClusterStore) ListPendingPods(nodeName string) []*PodState {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*PodState
	for _, p := range s.pods {
		if p.NodeName == nodeName && !p.Deleted {
			out = append(out, p.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out
}

func (s *MemoryClusterStore) ListAllPodsOnNode(nodeName string) []*PodState {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*PodState
	for _, p := range s.pods {
		if p.NodeName == nodeName {
			out = append(out, p.Clone())
		}
	}
	return out
}

func (s *MemoryClusterStore) PatchPodAnnotations(podUID string, set map[string]string, remove []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pods[podUID]
	if !ok {
		return fmt.Errorf("pod %q not found", podUID)
	}
	if p.Annotations == nil {
		p.Annotations = make(map[string]string)
	}
	for k, v := range set {
		p.Annotations[k] = v
	}
	for _, k := range remove {
		delete(p.Annotations, k)
	}
	s.patchCount[podUID]++
	return nil
}

func (s *MemoryClusterStore) PatchCount(podUID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.patchCount[podUID]
}

func (s *MemoryClusterStore) AcquireNodeLock(nodeName, podUID string) (NodeLock, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.locks[nodeName]; ok {
		return NodeLock{}, fmt.Errorf("node %q already locked by pod %q (gen=%d)", nodeName, existing.PodUID, existing.LockGeneration)
	}
	s.lockGenSeq++
	lock := NodeLock{
		NodeName:       nodeName,
		PodUID:         podUID,
		LockGeneration: s.lockGenSeq,
		AcquiredAt:     time.Now().UTC(),
	}
	s.locks[nodeName] = &lock
	return lock, nil
}

func (s *MemoryClusterStore) ReleaseNodeLock(lock NodeLock) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, ok := s.locks[lock.NodeName]
	if !ok {
		return nil
	}
	// Strict ownership verification: prevent stale/late unlock from releasing a newer Pod's lock!
	if existing.PodUID != lock.PodUID || existing.LockGeneration != lock.LockGeneration {
		return fmt.Errorf("lock ownership mismatch on node %q: held by (%s, gen=%d), caller presented (%s, gen=%d)",
			lock.NodeName, existing.PodUID, existing.LockGeneration, lock.PodUID, lock.LockGeneration)
	}
	delete(s.locks, lock.NodeName)
	return nil
}

func (s *MemoryClusterStore) GetNodeLock(nodeName string) (*NodeLock, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.locks[nodeName]
	if !ok {
		return nil, false
	}
	cp := *l
	return &cp, true
}

// SimpleHAMiParser implements PendingParser for standard HAMi annotation format:
// "<UUID>,<VENDOR>,<MEM_MIB>,<CORES>:;"
type SimpleHAMiParser struct {
	Primary     string
	Secondaries []string
	ToAllocKey  string
	AllocKey    string
	Vendor      model.VendorID
}

func (p *SimpleHAMiParser) PrimaryResourceName() string      { return p.Primary }
func (p *SimpleHAMiParser) SecondaryResourceNames() []string { return p.Secondaries }

func (p *SimpleHAMiParser) ParsePending(pod *PodState, _ string) (*PendingSpec, string, error) {
	raw, ok := pod.Annotations[p.ToAllocKey]
	if !ok || strings.TrimSpace(raw) == "" {
		return nil, "", fmt.Errorf("annotation %q absent on pod %s", p.ToAllocKey, pod.UID)
	}
	var entries []model.AllocationEntry
	parts := strings.Split(strings.TrimSuffix(raw, ";"), ":")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		fields := strings.Split(part, ",")
		if len(fields) < 4 {
			return nil, "", fmt.Errorf("malformed HAMi allocation entry %q", part)
		}
		var memMiB uint64
		var corePct int64
		_, _ = fmt.Sscanf(fields[2], "%d", &memMiB)
		_, _ = fmt.Sscanf(fields[3], "%d", &corePct)
		entries = append(entries, model.AllocationEntry{
			Vendor:             p.Vendor,
			ResourceName:       p.Primary,
			DeviceUID:          fields[0],
			VendorUUID:         fields[0],
			MemoryBytes:        memMiB * model.MiB,
			ComputeBasisPoints: corePct * 100, // 1% = 100 bp, 100% = 10000 bp
			Source:             model.AllocationSourceHAMi,
		})
	}
	return &PendingSpec{
		ToAllocateKey: p.ToAllocKey,
		AllocatedKey:  p.AllocKey,
		Vendor:        p.Vendor,
		Entries:       entries,
	}, raw, nil
}

func (p *SimpleHAMiParser) EncodeAllocated(spec *PendingSpec) string {
	var parts []string
	for _, e := range spec.Entries {
		memMiB := e.MemoryBytes / model.MiB
		corePct := e.ComputeBasisPoints / 100
		parts = append(parts, fmt.Sprintf("%s,%s,%d,%d", e.VendorUUID, strings.ToUpper(string(e.Vendor)), memMiB, corePct))
	}
	return strings.Join(parts, ":") + ":;"
}
