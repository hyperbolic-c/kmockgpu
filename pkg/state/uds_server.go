package state

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// SnapshotSchemaVersion is stamped into every snapshot.json and UDS handshake.
const SnapshotSchemaVersion = "kmockgpu.io/state-snapshot/v1alpha1"

// ViewScope classifies the three strictly isolated UDS/snapshot surfaces (§5.3.1).
type ViewScope string

const (
	ScopeAdmin      ViewScope = "admin"
	ScopeManagement ViewScope = "management"
	ScopeAllocation ViewScope = "allocation"
)

// DeviceHealthSnapshot records authoritative per-device health, identity & telemetry inside AllocationSnapshot (P1-07, E11).
type DeviceHealthSnapshot struct {
	Healthy              bool     `json:"healthy"`
	BusPresent           bool     `json:"busPresent"`
	DriverInitFailed     bool     `json:"driverInitFailed,omitempty"`
	FaultCodes           []string `json:"faultCodes,omitempty"`
	Model                string   `json:"model,omitempty"`
	PhysicalCardID       int      `json:"physicalCardID"`
	CardLocalID          int      `json:"cardLocalID"`
	LogicalIndex         int      `json:"logicalIndex"`
	AllocatedMemoryBytes uint64   `json:"allocatedMemoryBytes,omitempty"`
	TemperatureMilliC    int64    `json:"temperatureMilliC"`
	PowerUsageMilliWatts int64    `json:"powerUsageMilliWatts"`
}

// AllocationSnapshot is atomically written (rename) into /run/kmockgpu/allocations/<set-uid>/snapshot.json
// and served over the sibling state.sock.
type AllocationSnapshot struct {
	SchemaVersion    string                          `json:"schemaVersion"`
	Scope            ViewScope                       `json:"scope"`
	AgentEpoch       uint64                          `json:"agentEpoch"`
	Revision         uint64                          `json:"revision"`
	AllocationSetUID string                          `json:"allocationSetUID,omitempty"`
	GeneratedAt      time.Time                       `json:"generatedAt"`
	ExpiresAt        time.Time                       `json:"expiresAt"`
	DriverInitFailed bool                            `json:"driverInitFailed,omitempty"`
	VisibleDevices   []model.AllocationEntry         `json:"visibleDevices"`
	DeviceHealth     map[string]DeviceHealthSnapshot `json:"deviceHealth,omitempty"`
}

// UDSRequest is a JSON-line request sent over a scoped UDS socket.
type UDSRequest struct {
	Action string `json:"action"` // "query" | "mutate"
}

// UDSResponse is a JSON-line response returned by a scoped UDS socket.
type UDSResponse struct {
	OK       bool                `json:"ok"`
	Error    string              `json:"error,omitempty"`
	Snapshot *AllocationSnapshot `json:"snapshot,omitempty"`
}

type scopedListener struct {
	scope    ViewScope
	setUID   string
	dirPath  string
	sockPath string
	snapPath string
	ln       net.Listener

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

func (sl *scopedListener) track(c net.Conn) bool {
	const maxConcurrentConns = 128 // P1-05: bound concurrent UDS connections per listener
	sl.mu.Lock()
	defer sl.mu.Unlock()
	if sl.closed || len(sl.conns) >= maxConcurrentConns {
		return false
	}
	sl.conns[c] = struct{}{}
	return true
}

func (sl *scopedListener) untrack(c net.Conn) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	delete(sl.conns, c)
}

func (sl *scopedListener) forceCloseAll() {
	sl.mu.Lock()
	sl.closed = true
	if sl.ln != nil {
		_ = sl.ln.Close()
	}
	for c := range sl.conns {
		_ = c.Close()
		delete(sl.conns, c)
	}
	sl.mu.Unlock()
}

// ScopedServer serves /admin, /management, and per-AllocationSet /allocations/<uid> UDS + snapshots.
// Enforces parent-directory inode preservation across restarts, monotonic agentEpoch,
// fail-closed snapshot expiration, and strict revocation ordering (§5.3.1 / P0-T09).
type ScopedServer struct {
	mu          sync.RWMutex
	runRoot     string
	stateRoot   string
	agentEpoch  uint64
	snapshotTTL time.Duration
	listeners   map[string]*scopedListener // key: "admin", "management", or "alloc:"+setUID
	snapshots   map[string]*AllocationSnapshot
	revokedSets map[string]bool
	revokedPath string
	wg          sync.WaitGroup
}

// NewScopedServer initializes a ScopedServer, advancing and fsyncing persistent agentEpoch
// and loading previously revoked AllocationSet UIDs so revoked sets can NEVER be re-served after restart.
func NewScopedServer(runRoot, stateRoot string, snapshotTTL time.Duration) (*ScopedServer, error) {
	if snapshotTTL <= 0 {
		snapshotTTL = 30 * time.Second
	}
	if err := os.MkdirAll(filepath.Join(runRoot, "admin"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(runRoot, "management"), 0o750); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(runRoot, "allocations"), 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(stateRoot, 0o750); err != nil {
		return nil, err
	}

	epoch, err := bumpAgentEpoch(filepath.Join(stateRoot, "agent.epoch"))
	if err != nil {
		return nil, fmt.Errorf("bump agent epoch: %w", err)
	}

	revokedPath := filepath.Join(stateRoot, "revoked-sets.json")
	revoked, err := loadRevokedSets(revokedPath)
	if err != nil {
		return nil, fmt.Errorf("load revoked sets: %w", err)
	}

	return &ScopedServer{
		runRoot:     runRoot,
		stateRoot:   stateRoot,
		agentEpoch:  epoch,
		snapshotTTL: snapshotTTL,
		listeners:   make(map[string]*scopedListener),
		snapshots:   make(map[string]*AllocationSnapshot),
		revokedSets: revoked,
		revokedPath: revokedPath,
	}, nil
}

// AgentEpoch returns the current monotonic AgentEpoch.
func (s *ScopedServer) AgentEpoch() uint64 { return s.agentEpoch }

// AllocationDir returns the stable parent directory path for an AllocationSet.
func (s *ScopedServer) AllocationDir(setUID string) string {
	return filepath.Join(s.runRoot, "allocations", setUID)
}

// StartAllocationSurface creates (or reuses WITHOUT deleting!) the parent directory allocations/<set-uid>/,
// binds state.sock inside it, and atomically writes snapshot.json.
// If setUID is already revoked, it refuses to start (Fail-Closed across restarts).
func (s *ScopedServer) StartAllocationSurface(set *model.AllocationSet) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if set == nil || set.UID == "" {
		return errors.New("allocation set UID required")
	}
	if s.revokedSets[set.UID] {
		return fmt.Errorf("allocation set %q is revoked and cannot be served", set.UID)
	}
	// P1-06: Only Bound or Running AllocationSets may serve authorized devices (reject Unresolved/Failed/Releasing/Released/Revoked).
	if set.Phase != model.AllocationPhaseBound && set.Phase != model.AllocationPhaseRunning {
		return fmt.Errorf("allocation set %q in phase %q is not eligible to serve devices", set.UID, set.Phase)
	}

	dir := s.AllocationDir(set.UID)
	// CRITICAL INVARIANT (§5.3.1): NEVER remove/recreate an existing parent directory!
	// os.MkdirAll preserves the exact parent directory inode so containers with an active bind-mount
	// immediately observe the recreated state.sock and renamed snapshot.json after Agent restart.
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("ensure allocation dir: %w", err)
	}

	key := "alloc:" + set.UID
	snap := s.buildSnapshot(ScopeAllocation, set.UID, set.Revision, set.Entries)
	snapPath := filepath.Join(dir, "snapshot.json")
	if err := writeAtomicJSON(snapPath, snap); err != nil {
		return fmt.Errorf("write snapshot: %w", err)
	}
	s.snapshots[key] = snap

	if existing, ok := s.listeners[key]; ok && !existing.closed {
		return nil
	}

	sockPath := filepath.Join(dir, "state.sock")
	_ = os.Remove(sockPath) // Unlink stale socket file only (parent dir inode stays intact!)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return fmt.Errorf("listen %s: %w", sockPath, err)
	}
	// Mode 0666 inside container-dedicated bind-mounted directory allows runAsNonRoot containers to connect (P1-06).
	_ = os.Chmod(sockPath, 0o666)

	sl := &scopedListener{
		scope:    ScopeAllocation,
		setUID:   set.UID,
		dirPath:  dir,
		sockPath: sockPath,
		snapPath: snapPath,
		ln:       ln,
		conns:    make(map[net.Conn]struct{}),
	}
	s.listeners[key] = sl

	s.wg.Add(1)
	go s.serveListener(key, sl)
	return nil
}

// StartManagementSurface serves full-node read-only view under /run/kmockgpu/management/.
func (s *ScopedServer) StartManagementSurface(revision uint64, allDevices []model.AllocationEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	dir := filepath.Join(s.runRoot, "management")
	snap := s.buildSnapshot(ScopeManagement, "", revision, allDevices)
	snapPath := filepath.Join(dir, "snapshot.json")
	if err := writeAtomicJSON(snapPath, snap); err != nil {
		return err
	}
	const key = "management"
	s.snapshots[key] = snap

	if existing, ok := s.listeners[key]; ok && !existing.closed {
		return nil
	}
	sockPath := filepath.Join(dir, "state.sock")
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return err
	}
	// Mode 0666 inside container-dedicated bind-mounted directory allows runAsNonRoot containers to connect (P1-06).
	_ = os.Chmod(sockPath, 0o666)
	sl := &scopedListener{
		scope:    ScopeManagement,
		dirPath:  dir,
		sockPath: sockPath,
		snapPath: snapPath,
		ln:       ln,
		conns:    make(map[net.Conn]struct{}),
	}
	s.listeners[key] = sl
	s.wg.Add(1)
	go s.serveListener(key, sl)
	return nil
}

// RevokeAllocationSet executes the strict §5.3.1 revocation sequence:
//  1. Persist Revoked status to disk (fsync)
//  2. Disconnect all active UDS connections & stop accepting handshakes
//  3. Remove state.sock and snapshot.json inside the directory
func (s *ScopedServer) RevokeAllocationSet(setUID string) error {
	s.mu.Lock()
	// Step 1: Persist revocation BEFORE dropping listeners so even a crash mid-revoke won't revive it.
	s.revokedSets[setUID] = true
	if err := saveRevokedSets(s.revokedPath, s.revokedSets); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("persist revoked set %q: %w", setUID, err)
	}

	key := "alloc:" + setUID
	sl := s.listeners[key]
	delete(s.listeners, key)
	delete(s.snapshots, key)
	s.mu.Unlock()

	// Step 2: Actively drop all live UDS connections and close listener.
	if sl != nil {
		sl.forceCloseAll()
	}

	// Step 3: Remove socket and snapshot files (directory can be removed after container terminates).
	dir := s.AllocationDir(setUID)
	_ = os.Remove(filepath.Join(dir, "state.sock"))
	_ = os.Remove(filepath.Join(dir, "snapshot.json"))
	return nil
}

// Shutdown cleanly closes all listeners (simulating graceful stop; tests may also SIGKILL a subprocess).
func (s *ScopedServer) Shutdown() {
	s.mu.Lock()
	listeners := make([]*scopedListener, 0, len(s.listeners))
	for _, sl := range s.listeners {
		listeners = append(listeners, sl)
	}
	s.listeners = make(map[string]*scopedListener)
	s.mu.Unlock()

	for _, sl := range listeners {
		sl.forceCloseAll()
	}
	s.wg.Wait()
}

func (s *ScopedServer) serveListener(key string, sl *scopedListener) {
	defer s.wg.Done()
	for {
		conn, err := sl.ln.Accept()
		if err != nil {
			return
		}
		if !sl.track(conn) {
			_ = conn.Close()
			return
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer sl.untrack(c)
			defer func() { _ = c.Close() }()
			s.handleConn(key, sl, c)
		}(conn)
	}
}

func (s *ScopedServer) handleConn(key string, sl *scopedListener, conn net.Conn) {
	const maxReqBytes = 4096 // P1-05: bound incoming request line size
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 1024), maxReqBytes)
	enc := json.NewEncoder(conn)
	for {
		// P1-05: enforce idle read deadline so stale/slow clients never hold server goroutines indefinitely.
		_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		if !scanner.Scan() {
			return
		}
		var req UDSRequest
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			_ = enc.Encode(UDSResponse{OK: false, Error: "invalid request json"})
			continue
		}
		// Workload & Management views are strictly READ-ONLY; mutations are rejected.
		if req.Action != "query" {
			_ = enc.Encode(UDSResponse{OK: false, Error: fmt.Sprintf("action %q forbidden on %s scope (read-only)", req.Action, sl.scope)})
			continue
		}
		s.mu.RLock()
		revoked := sl.setUID != "" && s.revokedSets[sl.setUID]
		snap := s.snapshots[key]
		s.mu.RUnlock()
		if revoked || snap == nil {
			_ = enc.Encode(UDSResponse{OK: false, Error: "allocation revoked"})
			return
		}
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_ = enc.Encode(UDSResponse{OK: true, Snapshot: snap})
	}
}

func (s *ScopedServer) buildSnapshot(scope ViewScope, setUID string, revision uint64, entries []model.AllocationEntry) *AllocationSnapshot {
	now := time.Now().UTC()
	visible := append([]model.AllocationEntry(nil), entries...)
	if visible == nil {
		visible = []model.AllocationEntry{}
	}
	return &AllocationSnapshot{
		SchemaVersion:    SnapshotSchemaVersion,
		Scope:            scope,
		AgentEpoch:       s.agentEpoch,
		Revision:         revision,
		AllocationSetUID: setUID,
		GeneratedAt:      now,
		ExpiresAt:        now.Add(s.snapshotTTL),
		VisibleDevices:   visible,
	}
}

// QueryUDS connects to a scoped state.sock and issues a single read-only query.
func QueryUDS(sockPath string, timeout time.Duration) (*AllocationSnapshot, error) {
	conn, err := net.DialTimeout("unix", sockPath, timeout)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	return QueryOverConn(conn)
}

// QueryOverConn sends a query over an already-established UDS connection (for testing live disconnect on revoke).
func QueryOverConn(conn net.Conn) (*AllocationSnapshot, error) {
	if _, err := conn.Write([]byte("{\"action\":\"query\"}\n")); err != nil {
		return nil, err
	}
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	var resp UDSResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return nil, err
	}
	if !resp.OK {
		return nil, errors.New(resp.Error)
	}
	return resp.Snapshot, nil
}

// RenewActiveSnapshots refreshes ExpiresAt on all active snapshots so long-running healthy containers
// do not hit false snapshot expiration when no Publish event occurs (P1-06).
func (s *ScopedServer) RenewActiveSnapshots(healthByUID map[string]DeviceHealthSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	for key, sl := range s.listeners {
		if sl.closed {
			continue
		}
		snap, ok := s.snapshots[key]
		if !ok || snap == nil {
			continue
		}
		cp := *snap
		cp.GeneratedAt = now
		cp.ExpiresAt = now.Add(s.snapshotTTL)
		cp.DriverInitFailed = false
		if len(healthByUID) > 0 {
			cp.DeviceHealth = make(map[string]DeviceHealthSnapshot, len(cp.VisibleDevices))
			for _, e := range cp.VisibleDevices {
				if h, found := healthByUID[e.DeviceUID]; found {
					cp.DeviceHealth[e.DeviceUID] = h
					if h.DriverInitFailed {
						cp.DriverInitFailed = true
					}
				}
			}
		}
		if err := writeAtomicJSON(sl.snapPath, &cp); err == nil {
			s.snapshots[key] = &cp
		}
	}
}

// ReadSnapshotVerified reads snapshot.json and strictly checks schema, expiration, AND expected scope/setUID (P1-06).
func ReadSnapshotVerified(snapPath, expectedSetUID string, expectedScope ViewScope, now time.Time) (*AllocationSnapshot, error) {
	snap, err := ReadSnapshotWithFallback(snapPath, now)
	if err != nil {
		return nil, err
	}
	if expectedScope != "" && snap.Scope != expectedScope {
		return nil, fmt.Errorf("snapshot scope mismatch: expected %q, got %q", expectedScope, snap.Scope)
	}
	if expectedSetUID != "" && snap.AllocationSetUID != expectedSetUID {
		return nil, fmt.Errorf("snapshot allocationSetUID mismatch: expected %q, got %q", expectedSetUID, snap.AllocationSetUID)
	}
	return snap, nil
}

// ReadSnapshotWithFallback reads snapshot.json when UDS is unavailable, strictly enforcing
// Fail-Closed expiration semantics (§5.3.1): expired snapshots NEVER expand visibility and return an error.
func ReadSnapshotWithFallback(snapPath string, now time.Time) (*AllocationSnapshot, error) {
	data, err := os.ReadFile(snapPath)
	if err != nil {
		return nil, fmt.Errorf("read snapshot: %w", err)
	}
	var snap AllocationSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, fmt.Errorf("parse snapshot: %w", err)
	}
	if snap.SchemaVersion != SnapshotSchemaVersion {
		return nil, fmt.Errorf("unsupported snapshot schema %q", snap.SchemaVersion)
	}
	if !now.Before(snap.ExpiresAt) {
		return nil, fmt.Errorf("snapshot expired at %s (fail-closed: returning 0 devices)", snap.ExpiresAt.Format(time.RFC3339))
	}
	return &snap, nil
}

func writeAtomicJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func bumpAgentEpoch(path string) (uint64, error) {
	var epoch uint64
	if raw, err := os.ReadFile(path); err == nil {
		if n, perr := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64); perr == nil {
			epoch = n
		}
	}
	epoch++
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, err
	}
	if _, err := fmt.Fprintf(f, "%d\n", epoch); err != nil {
		_ = f.Close()
		return 0, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return 0, err
	}
	if err := f.Close(); err != nil {
		return 0, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return 0, err
	}
	return epoch, nil
}

func loadRevokedSets(path string) (map[string]bool, error) {
	out := make(map[string]bool)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return out, nil
		}
		return nil, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func saveRevokedSets(path string, revoked map[string]bool) error {
	return writeAtomicJSON(path, revoked)
}
