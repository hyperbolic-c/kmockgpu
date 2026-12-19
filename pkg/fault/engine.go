package fault

import (
	"fmt"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// FaultType distinguishes device_lost vs device_bus_absent and vendor error classes (§5.5).
type FaultType string

const (
	FaultDeviceLost      FaultType = "device_lost"       // Device remains in list as Unhealthy; Capacity unchanged, Allocatable reduced
	FaultDeviceBusAbsent FaultType = "device_bus_absent" // Device removed from PCI/list; both Capacity and Allocatable drop
	FaultECCDoubleBit    FaultType = "ecc_double_bit"    // NVIDIA Xid 48 / Ascend 0x80E01801
	FaultPageRetirement  FaultType = "page_retirement"   // NVIDIA Xid 63
	FaultContainedError  FaultType = "contained_error"   // NVIDIA Xid 94 (Contained Error, distinct from raw ECC)
	FaultDriverInitFail  FaultType = "driver_init_fail"  // PCI healthy, management library Init() fails
)

// FaultAction records lifecycle transitions in the bounded FaultEvent log.
type FaultAction string

const (
	ActionInjected FaultAction = "injected"
	ActionCleared  FaultAction = "cleared"
)

// FaultEvent is one sequenced entry in the bounded ring log (§5.5).
type FaultEvent struct {
	Sequence   uint64      `json:"sequence"`
	AgentEpoch uint64      `json:"agentEpoch"`
	Revision   uint64      `json:"revision"`
	FaultID    string      `json:"faultID"`
	DeviceUID  string      `json:"deviceUID"`
	Type       FaultType   `json:"type"`
	Action     FaultAction `json:"action"`
	Timestamp  time.Time   `json:"timestamp"`
}

// KernelLogMode enforces the 3-state kernel log safety model (§4.2).
type KernelLogMode string

const (
	KernelLogDisabled  KernelLogMode = "disabled"
	KernelLogSimulated KernelLogMode = "simulated"
	KernelLogHost      KernelLogMode = "host"
)

// ActiveFault describes a currently active fault on a device.
type ActiveFault struct {
	FaultID   string
	DeviceUID string
	Type      FaultType
	Injected  time.Time
}

// Engine manages per-device fault injection, bounded FaultEvent logs, and exact per-healthy-card accounting (P0-T08).
type Engine struct {
	mu           sync.RWMutex
	agentEpoch   uint64
	revision     uint64
	eventSeq     uint64
	faultIDSeq   uint64
	maxEvents    int
	events       []FaultEvent
	devices      map[string]*model.DeviceCapacity
	deviceOrder  []string
	activeFaults map[string]map[FaultType]ActiveFault // deviceUID -> faultType -> ActiveFault
}

// NewEngine creates a Fault Engine initialized with the node's devices.
func NewEngine(agentEpoch uint64, maxEvents int, initial []model.DeviceCapacity) *Engine {
	if maxEvents <= 0 {
		maxEvents = 1000
	}
	e := &Engine{
		agentEpoch:   agentEpoch,
		maxEvents:    maxEvents,
		devices:      make(map[string]*model.DeviceCapacity, len(initial)),
		activeFaults: make(map[string]map[FaultType]ActiveFault),
	}
	for _, d := range initial {
		cp := d
		e.devices[d.DeviceUID] = &cp
		e.deviceOrder = append(e.deviceOrder, d.DeviceUID)
	}
	return e
}

// AllocationItem represents one device quota deduction in an atomic batch (P0-10).
type AllocationItem struct {
	DeviceUID string
	MemBytes  uint64
	ComputeBP int64
}

// RecordAllocationBatch atomically validates and applies all items under one lock (P0-10, P1-05).
// Uses overflow-safe subtraction checks; if ANY item fails, ZERO items are mutated!
func (e *Engine) RecordAllocationBatch(items []AllocationItem) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	pendingMem := make(map[string]uint64, len(items))
	pendingBP := make(map[string]int64, len(items))
	for _, item := range items {
		if item.ComputeBP < 0 {
			return fmt.Errorf("device %q negative compute quota %d rejected", item.DeviceUID, item.ComputeBP)
		}
		d, ok := e.devices[item.DeviceUID]
		if !ok {
			return fmt.Errorf("device %q not found", item.DeviceUID)
		}
		if !d.Healthy || !d.BusPresent {
			return fmt.Errorf("device %q is unhealthy or bus-absent: new allocations blocked", item.DeviceUID)
		}
		usedMem := d.AllocatedMemoryBytes + d.ReservedMemoryBytes + pendingMem[item.DeviceUID]
		if item.MemBytes > d.SchedulableMemoryBytes || usedMem > d.SchedulableMemoryBytes-item.MemBytes {
			return fmt.Errorf("device %q insufficient schedulable memory", item.DeviceUID)
		}
		usedBP := d.AllocatedComputeBP + d.ReservedComputeBP + pendingBP[item.DeviceUID]
		if item.ComputeBP > d.SchedulableComputeBP || usedBP > d.SchedulableComputeBP-item.ComputeBP {
			return fmt.Errorf("device %q insufficient schedulable compute", item.DeviceUID)
		}
		pendingMem[item.DeviceUID] += item.MemBytes
		pendingBP[item.DeviceUID] += item.ComputeBP
	}
	for uid, m := range pendingMem {
		e.devices[uid].AllocatedMemoryBytes += m
		e.devices[uid].AllocatedComputeBP += pendingBP[uid]
	}
	return nil
}

// RestoreAllocation replays a previously committed WAL AllocationEntry into FaultEngine on Agent restart (P0-09).
// Works even if the card was later marked unhealthy so UnavailableAllocatedQuota stays exact!
func (e *Engine) RestoreAllocation(deviceUID string, memBytes uint64, computeBP int64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	d, ok := e.devices[deviceUID]
	if !ok {
		return fmt.Errorf("restore allocation: device %q not found", deviceUID)
	}
	d.AllocatedMemoryBytes += memBytes
	if computeBP > 0 {
		d.AllocatedComputeBP += computeBP
	}
	return nil
}

// RecordAllocation adds allocated memory and compute quota to a healthy device.
// Immediately rejects allocation if the target device is unhealthy or bus-absent (local blocking §5.2/§5.5).
func (e *Engine) RecordAllocation(deviceUID string, memBytes uint64, computeBP int64) error {
	return e.RecordAllocationBatch([]AllocationItem{{
		DeviceUID: deviceUID,
		MemBytes:  memBytes,
		ComputeBP: computeBP,
	}})
}

// ReleaseAllocation returns quota from a device (works even if the device is currently unhealthy, e.g. when a Pod is evicted).
func (e *Engine) ReleaseAllocation(deviceUID string, memBytes uint64, computeBP int64) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	d, ok := e.devices[deviceUID]
	if !ok {
		return fmt.Errorf("device %q not found", deviceUID)
	}
	if d.AllocatedMemoryBytes >= memBytes {
		d.AllocatedMemoryBytes -= memBytes
	} else {
		d.AllocatedMemoryBytes = 0
	}
	if d.AllocatedComputeBP >= computeBP {
		d.AllocatedComputeBP -= computeBP
	} else {
		d.AllocatedComputeBP = 0
	}
	return nil
}

// Inject injects a fault on a device, immediately updates health/bus status, and records a sequenced FaultEvent.
func (e *Engine) Inject(deviceUID string, ft FaultType) (FaultEvent, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	d, ok := e.devices[deviceUID]
	if !ok {
		return FaultEvent{}, fmt.Errorf("device %q not found", deviceUID)
	}
	if e.activeFaults[deviceUID] == nil {
		e.activeFaults[deviceUID] = make(map[FaultType]ActiveFault)
	}
	e.faultIDSeq++
	e.revision++
	e.eventSeq++

	fid := fmt.Sprintf("flt-%d-%d", e.agentEpoch, e.faultIDSeq)
	e.activeFaults[deviceUID][ft] = ActiveFault{
		FaultID:   fid,
		DeviceUID: deviceUID,
		Type:      ft,
		Injected:  time.Now().UTC(),
	}
	e.recomputeDeviceHealthLocked(d)

	ev := FaultEvent{
		Sequence:   e.eventSeq,
		AgentEpoch: e.agentEpoch,
		Revision:   e.revision,
		FaultID:    fid,
		DeviceUID:  deviceUID,
		Type:       ft,
		Action:     ActionInjected,
		Timestamp:  time.Now().UTC(),
	}
	e.appendEventLocked(ev)
	return ev, nil
}

// Clear removes an active fault from a device and emits a new sequenced FaultEvent.
// Re-injecting the same fault type later generates a distinct FaultID and higher Sequence (§5.5 / E12).
func (e *Engine) Clear(deviceUID string, ft FaultType) (FaultEvent, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	d, ok := e.devices[deviceUID]
	if !ok {
		return FaultEvent{}, fmt.Errorf("device %q not found", deviceUID)
	}
	active, exists := e.activeFaults[deviceUID][ft]
	if !exists {
		return FaultEvent{}, fmt.Errorf("fault %q is not active on device %q", ft, deviceUID)
	}
	delete(e.activeFaults[deviceUID], ft)
	e.recomputeDeviceHealthLocked(d)

	e.revision++
	e.eventSeq++
	ev := FaultEvent{
		Sequence:   e.eventSeq,
		AgentEpoch: e.agentEpoch,
		Revision:   e.revision,
		FaultID:    active.FaultID,
		DeviceUID:  deviceUID,
		Type:       ft,
		Action:     ActionCleared,
		Timestamp:  time.Now().UTC(),
	}
	e.appendEventLocked(ev)
	return ev, nil
}

func (e *Engine) recomputeDeviceHealthLocked(d *model.DeviceCapacity) {
	faults := e.activeFaults[d.DeviceUID]
	d.Healthy = true
	d.BusPresent = true
	for ft := range faults {
		switch ft {
		case FaultDeviceBusAbsent:
			d.Healthy = false
			d.BusPresent = false
		case FaultDeviceLost, FaultECCDoubleBit, FaultContainedError, FaultDriverInitFail:
			// NOTE (E11): FaultDriverInitFail keeps d.BusPresent=true so PCI sysfs still discovers hardware,
			// while blocking new allocations and signaling management library Init() to return driver failure!
			d.Healthy = false
		}
	}
}

// DeviceDriverInitFailed returns true when FaultDriverInitFail is active on deviceUID (E11).
func (e *Engine) DeviceDriverInitFailed(deviceUID string) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	_, ok := e.activeFaults[deviceUID][FaultDriverInitFail]
	return ok
}

// ActiveFaultCodes returns deterministic vendor-consumable fault codes active on deviceUID (E11 / ECC).
func (e *Engine) ActiveFaultCodes(deviceUID string) []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	fm := e.activeFaults[deviceUID]
	if len(fm) == 0 {
		return nil
	}
	var out []string
	for _, ft := range []FaultType{
		FaultDriverInitFail,
		FaultDeviceBusAbsent,
		FaultDeviceLost,
		FaultECCDoubleBit,
		FaultPageRetirement,
		FaultContainedError,
	} {
		if _, ok := fm[ft]; !ok {
			continue
		}
		switch ft {
		case FaultDriverInitFail:
			out = append(out, "DRIVER_INIT_FAIL")
		case FaultDeviceBusAbsent:
			out = append(out, "DEVICE_BUS_ABSENT")
		case FaultDeviceLost:
			out = append(out, "DEVICE_LOST")
		case FaultECCDoubleBit:
			out = append(out, "0x80E01801", "XID_48")
		case FaultPageRetirement:
			out = append(out, "XID_63")
		case FaultContainedError:
			out = append(out, "XID_94")
		}
	}
	return out
}

func (e *Engine) appendEventLocked(ev FaultEvent) {
	e.events = append(e.events, ev)
	if len(e.events) > e.maxEvents {
		e.events = e.events[len(e.events)-e.maxEvents:]
	}
}

// Summary returns the exact per-healthy-card CapacitySummary (§4.2 / P0-T08).
func (e *Engine) Summary() model.CapacitySummary {
	e.mu.RLock()
	defer e.mu.RUnlock()

	list := make([]model.DeviceCapacity, 0, len(e.deviceOrder))
	for _, uid := range e.deviceOrder {
		list = append(list, *e.devices[uid])
	}
	return model.SummarizeCapacity(list)
}

// DeviceState returns a copy of a single device's current capacity, health, and bus presence.
func (e *Engine) DeviceState(deviceUID string) (model.DeviceCapacity, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	d, ok := e.devices[deviceUID]
	if !ok {
		return model.DeviceCapacity{}, false
	}
	return *d, true
}

// ActiveFaults returns a snapshot of all currently active faults on the node.
func (e *Engine) ActiveFaults() []ActiveFault {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var out []ActiveFault
	for _, uid := range e.deviceOrder {
		for _, f := range e.activeFaults[uid] {
			out = append(out, f)
		}
	}
	return out
}

// EventsSince returns all FaultEvents with Sequence > afterSeq for independent subscriber cursors.
func (e *Engine) EventsSince(afterSeq uint64) []FaultEvent {
	e.mu.RLock()
	defer e.mu.RUnlock()

	var out []FaultEvent
	for _, ev := range e.events {
		if ev.Sequence > afterSeq {
			out = append(out, ev)
		}
	}
	return out
}
