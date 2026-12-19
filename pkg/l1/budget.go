package l1

import (
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// DefaultGRPCMaxRecvMsgSize is gRPC-Go's default client receive limit (4 MiB).
	DefaultGRPCMaxRecvMsgSize = 4 * 1024 * 1024
	// DefaultSafeListAndWatchBudget leaves headroom below the 4 MiB gRPC ceiling (3 MiB, §4.2).
	DefaultSafeListAndWatchBudget = 3 * 1024 * 1024

	// Kubelet Device Plugin v1beta1 health strings.
	HealthHealthy   = "Healthy"
	HealthUnhealthy = "Unhealthy"
)

// ProtoDevice mirrors k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1.Device wire fields:
//
//	message NUMANode     { int64 ID = 1; }
//	message TopologyInfo { repeated NUMANode nodes = 1; }
//	message Device       { string ID = 1; string health = 2; TopologyInfo topology = 3; }
//	message ListAndWatchResponse { repeated Device devices = 1; }
type ProtoDevice struct {
	ID        string
	Health    string
	NUMANodes []int64
}

// MarshalListAndWatchResponse encodes the exact protobuf wire format of
// k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1.ListAndWatchResponse.
func MarshalListAndWatchResponse(devices []ProtoDevice) []byte {
	var out []byte
	for _, dev := range devices {
		devBytes := marshalDevice(dev)
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, devBytes)
	}
	return out
}

func marshalDevice(dev ProtoDevice) []byte {
	var b []byte
	if dev.ID != "" {
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendString(b, dev.ID)
	}
	if dev.Health != "" {
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendString(b, dev.Health)
	}
	if len(dev.NUMANodes) > 0 {
		var topo []byte
		for _, nodeID := range dev.NUMANodes {
			var numa []byte
			// Proto3 omits default 0 values on scalar int64 fields; non-zero IDs encode tag+varint.
			if nodeID != 0 {
				numa = protowire.AppendTag(numa, 1, protowire.VarintType)
				numa = protowire.AppendVarint(numa, uint64(nodeID))
			}
			topo = protowire.AppendTag(topo, 1, protowire.BytesType)
			topo = protowire.AppendBytes(topo, numa)
		}
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendBytes(b, topo)
	}
	return b
}

// ProtoSize returns the exact protobuf wire size (equivalent to proto.Size()) of ListAndWatchResponse.
func ProtoSize(devices []ProtoDevice) int {
	return len(MarshalListAndWatchResponse(devices))
}

// WorstCaseProtoSize calculates the worst-case ListAndWatchResponse size where EVERY device
// reports "Unhealthy" (longer than "Healthy") and carries full TopologyInfo (worst-case non-zero NUMA ID).
func WorstCaseProtoSize(deviceIDs []string, includeTopology bool) int {
	worst := make([]ProtoDevice, len(deviceIDs))
	for i, id := range deviceIDs {
		d := ProtoDevice{
			ID:     id,
			Health: HealthUnhealthy,
		}
		if includeTopology {
			d.NUMANodes = []int64{1} // Non-zero NUMA ID forces full varint encoding in proto3.
		}
		worst[i] = d
	}
	return ProtoSize(worst)
}

// ValidateBudget enforces Fail-Closed startup & pre-send protobuf message budget checks (§4.2).
func ValidateBudget(actualSize, maxBytes int) error {
	if maxBytes <= 0 {
		maxBytes = DefaultSafeListAndWatchBudget
	}
	if maxBytes >= DefaultGRPCMaxRecvMsgSize {
		return fmt.Errorf("configured maxListAndWatchBytes (%d) must be strictly below gRPC 4 MiB ceiling (%d)", maxBytes, DefaultGRPCMaxRecvMsgSize)
	}
	if actualSize > maxBytes {
		return fmt.Errorf("ListAndWatchResponse protobuf size %d bytes exceeds configured budget %d bytes (gRPC limit=%d)",
			actualSize, maxBytes, DefaultGRPCMaxRecvMsgSize)
	}
	return nil
}
