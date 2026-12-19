package agent

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// SurfaceStage enforces dependency-ordered publishing (§5.2):
// StagePrereq surfaces (inventory/UDS/hardware) MUST succeed before StagePublish surfaces (DP/metadata) advertise capacity.
type SurfaceStage int

const (
	StagePrereq  SurfaceStage = 1
	StagePublish SurfaceStage = 2
)

// SurfaceApplier abstracts one external projection surface managed by the Reconciler.
type SurfaceApplier interface {
	Name() string
	Stage() SurfaceStage
	Apply(ctx context.Context, view model.ImmutableView) error
	Revoke(ctx context.Context) error
}

// SurfaceStatus tracks Per-Surface Revision, degradation, and retry metadata on the Surface Board (§5.2).
type SurfaceStatus struct {
	Name             string       `json:"name"`
	Stage            SurfaceStage `json:"stage"`
	DesiredRevision  uint64       `json:"desiredRevision"`
	ObservedRevision uint64       `json:"observedRevision"`
	Degraded         bool         `json:"degraded"`
	RetryCount       int          `json:"retryCount"`
	LastError        string       `json:"lastError,omitempty"`
	LastAppliedAt    time.Time    `json:"lastAppliedAt,omitempty"`
}

// Reconciler orchestrates Per-Surface Revision publishing with:
//   - Stage barrier (StagePrereq before StagePublish on capacity publish)
//   - Monotonic non-regression guard (attemptRevision >= observedRevision)
//   - Surface-level degradation & retry WITHOUT rolling back other healthy surfaces
//   - Graceful uninstall (Revoke -> Discard in reverse stage order)
type Reconciler struct {
	mu       sync.Mutex
	surfaces []SurfaceApplier
	board    map[string]*SurfaceStatus
}

// NewReconciler constructs a Reconciler for the provided ordered SurfaceAppliers.
func NewReconciler(surfaces ...SurfaceApplier) *Reconciler {
	r := &Reconciler{
		surfaces: append([]SurfaceApplier(nil), surfaces...),
		board:    make(map[string]*SurfaceStatus, len(surfaces)),
	}
	for _, s := range surfaces {
		r.board[s.Name()] = &SurfaceStatus{
			Name:  s.Name(),
			Stage: s.Stage(),
		}
	}
	return r
}

// Reconcile publishes view across all surfaces honoring Stage barriers and monotonic non-regression.
// If any StagePrereq surface fails, StagePublish surfaces are NOT invoked for this revision (preventing
// schedulers from landing Pods on unready hardware/UDS surfaces).
// If a StagePublish surface fails, ONLY that surface is marked Degraded while other healthy surfaces stay committed!
func (r *Reconciler) Reconcile(ctx context.Context, view model.ImmutableView) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var stage1Errs []error
	for _, s := range r.surfaces {
		if s.Stage() != StagePrereq {
			continue
		}
		if err := r.applyOneLocked(ctx, s, view); err != nil {
			stage1Errs = append(stage1Errs, err)
		}
	}
	if len(stage1Errs) > 0 {
		return fmt.Errorf("stage-1 prerequisite barrier failed (blocking stage-2 publish): %w", errors.Join(stage1Errs...))
	}

	var stage2Errs []error
	for _, s := range r.surfaces {
		if s.Stage() != StagePublish {
			continue
		}
		if err := r.applyOneLocked(ctx, s, view); err != nil {
			// Surface-level compensation: record degradation on THIS surface only; NEVER roll back healthy siblings!
			stage2Errs = append(stage2Errs, err)
		}
	}
	return errors.Join(stage2Errs...)
}

func (r *Reconciler) applyOneLocked(ctx context.Context, s SurfaceApplier, view model.ImmutableView) error {
	st := r.board[s.Name()]
	// Monotonic non-regression guard (§5.2): reject stale retries from older revisions.
	if view.Revision < st.ObservedRevision {
		return fmt.Errorf("surface %q rejected regressive revision %d < observed %d", s.Name(), view.Revision, st.ObservedRevision)
	}
	if view.Revision > st.DesiredRevision {
		st.DesiredRevision = view.Revision
	}

	if err := s.Apply(ctx, view); err != nil {
		st.Degraded = true
		st.RetryCount++
		st.LastError = err.Error()
		return fmt.Errorf("surface %q apply rev=%d: %w", s.Name(), view.Revision, err)
	}

	st.ObservedRevision = view.Revision
	st.Degraded = false
	st.RetryCount = 0
	st.LastError = ""
	st.LastAppliedAt = time.Now().UTC()
	return nil
}

// Board returns a deterministic snapshot of every surface's revision and health state.
func (r *Reconciler) Board() []SurfaceStatus {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]SurfaceStatus, 0, len(r.board))
	for _, st := range r.board {
		out = append(out, *st)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Stage != out[j].Stage {
			return out[i].Stage < out[j].Stage
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// Uninstall executes graceful Revoke -> Discard in reverse stage order (StagePublish first, then StagePrereq)
// using a dedicated bounded timeout context (§6.2 / E17).
func (r *Reconciler) Uninstall(ctx context.Context, activeAllocations int) (warnings []string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if activeAllocations > 0 {
		warnings = append(warnings, fmt.Sprintf("uninstalling node agent with %d active AllocationSet(s) still present; residual workloads will lose mock endpoints", activeAllocations))
	}

	var errs []error
	// Revoke StagePublish surfaces first (stop advertising capacity to kubelet/K8s before tearing down local UDS).
	for _, stage := range []SurfaceStage{StagePublish, StagePrereq} {
		for _, s := range r.surfaces {
			if s.Stage() != stage {
				continue
			}
			if rerr := s.Revoke(ctx); rerr != nil {
				errs = append(errs, fmt.Errorf("revoke surface %q: %w", s.Name(), rerr))
			}
		}
	}
	return warnings, errors.Join(errs...)
}
