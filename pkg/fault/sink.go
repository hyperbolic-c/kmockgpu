package fault

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// FaultLogRecord is one structured fault log entry emitted by FaultLogSink (E18).
type FaultLogRecord struct {
	NodeName  string    `json:"nodeName"`
	DeviceUID string    `json:"deviceUID"`
	FaultID   string    `json:"faultID"`
	Sequence  uint64    `json:"sequence"`
	Type      FaultType `json:"type"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

// LogSinkConfig enforces the 3-state kernelLog safety model (§4.2 & §5.5).
type LogSinkConfig struct {
	NodeName            string
	Mode                KernelLogMode // disabled | simulated | host
	HostWriteAuthorized bool
	SimulatedLogDir     string // Per-node simulated kmsg file directory (default for mode=simulated)
	HostKmsgPath        string // Defaults to /dev/kmsg (ONLY touched if mode=host && HostWriteAuthorized=true)
	MaxBufferedRecords  int
}

// LogSink writes fault notifications strictly honoring mode isolation (zero host /dev/kmsg pollution by default, E18).
type LogSink struct {
	mu             sync.Mutex
	cfg            LogSinkConfig
	simLogPath     string
	records        []FaultLogRecord
	hostWriteCount int
}

// NewLogSink validates mode & authorization fail-closed and initializes the per-node log sink.
func NewLogSink(cfg LogSinkConfig) (*LogSink, error) {
	if cfg.NodeName == "" {
		return nil, errors.New("fault log sink requires nodeName")
	}
	if cfg.Mode == "" {
		cfg.Mode = KernelLogSimulated
	}
	if cfg.MaxBufferedRecords <= 0 {
		cfg.MaxBufferedRecords = 1000
	}
	switch cfg.Mode {
	case KernelLogDisabled, KernelLogSimulated:
	case KernelLogHost:
		if !cfg.HostWriteAuthorized {
			return nil, errors.New("kernelLog.mode=host forbidden unless hostWriteAuthorized=true")
		}
	default:
		return nil, fmt.Errorf("unsupported kernelLog.mode %q", cfg.Mode)
	}

	s := &LogSink{cfg: cfg}
	if cfg.Mode == KernelLogSimulated && cfg.SimulatedLogDir != "" {
		if err := os.MkdirAll(cfg.SimulatedLogDir, 0o755); err != nil {
			return nil, fmt.Errorf("create simulated fault log dir: %w", err)
		}
		// Strictly per-node filename prevents multi-node Kind fault misattribution (E18)!
		s.simLogPath = filepath.Join(cfg.SimulatedLogDir, cfg.NodeName+"-kmsg.log")
	}
	return s, nil
}

// Emit formats and writes a FaultEvent according to the configured 3-state mode.
func (s *LogSink) Emit(ev FaultEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cfg.Mode == KernelLogDisabled {
		return nil
	}

	msg := formatVendorKernelMessage(s.cfg.NodeName, ev)
	rec := FaultLogRecord{
		NodeName:  s.cfg.NodeName,
		DeviceUID: ev.DeviceUID,
		FaultID:   ev.FaultID,
		Sequence:  ev.Sequence,
		Type:      ev.Type,
		Message:   msg,
		Timestamp: ev.Timestamp,
	}

	s.records = append(s.records, rec)
	if len(s.records) > s.cfg.MaxBufferedRecords {
		s.records = s.records[len(s.records)-s.cfg.MaxBufferedRecords:]
	}

	switch s.cfg.Mode {
	case KernelLogSimulated:
		if s.simLogPath != "" {
			f, err := os.OpenFile(s.simLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				return err
			}
			_, werr := fmt.Fprintf(f, "%s %s\n", ev.Timestamp.UTC().Format(time.RFC3339Nano), msg)
			cerr := f.Close()
			if werr != nil {
				return werr
			}
			return cerr
		}
		return nil

	case KernelLogHost:
		if !s.cfg.HostWriteAuthorized {
			return errors.New("host /dev/kmsg write not authorized")
		}
		target := s.cfg.HostKmsgPath
		if target == "" {
			target = "/dev/kmsg"
		}
		f, err := os.OpenFile(target, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		_, werr := fmt.Fprintf(f, "<3>%s\n", msg)
		cerr := f.Close()
		if werr != nil {
			return werr
		}
		s.hostWriteCount++
		return cerr
	}
	return nil
}

// Records returns a copy of buffered fault log records for this node only.
func (s *LogSink) Records() []FaultLogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]FaultLogRecord, len(s.records))
	copy(out, s.records)
	return out
}

// HostWriteCount returns the number of writes performed to the host kernel log (MUST be 0 in simulated/disabled modes!).
func (s *LogSink) HostWriteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hostWriteCount
}

// SimulatedLogPath returns the per-node simulated log file path (empty when disabled/in-memory).
func (s *LogSink) SimulatedLogPath() string { return s.simLogPath }

func formatVendorKernelMessage(nodeName string, ev FaultEvent) string {
	switch ev.Type {
	case FaultECCDoubleBit:
		return fmt.Sprintf("[kmockgpu node=%s seq=%d fault=%s] NVRM: Xid (device %s): 48, An uncorrectable double bit error (DBE) / Ascend 0x80E01801 (%s)",
			nodeName, ev.Sequence, ev.FaultID, ev.DeviceUID, ev.Action)
	case FaultPageRetirement:
		return fmt.Sprintf("[kmockgpu node=%s seq=%d fault=%s] NVRM: Xid (device %s): 63, Row remapping / page retirement event (%s)",
			nodeName, ev.Sequence, ev.FaultID, ev.DeviceUID, ev.Action)
	case FaultContainedError:
		return fmt.Sprintf("[kmockgpu node=%s seq=%d fault=%s] NVRM: Xid (device %s): 94, Contained ECC error (%s)",
			nodeName, ev.Sequence, ev.FaultID, ev.DeviceUID, ev.Action)
	case FaultDeviceBusAbsent:
		return fmt.Sprintf("[kmockgpu node=%s seq=%d fault=%s] pci: device %s absent from PCI bus (%s)",
			nodeName, ev.Sequence, ev.FaultID, ev.DeviceUID, ev.Action)
	default:
		return fmt.Sprintf("[kmockgpu node=%s seq=%d fault=%s] accelerator %s fault=%s action=%s",
			nodeName, ev.Sequence, ev.FaultID, ev.DeviceUID, ev.Type, ev.Action)
	}
}
