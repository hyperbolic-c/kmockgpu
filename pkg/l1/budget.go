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
// k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1.ListAndWatchResponse with minimal allocations.
func MarshalListAndWatchResponse(devices []ProtoDevice) []byte {
	out := make([]byte, 0, ProtoSize(devices))
	var devBuf, topoBuf, numaBuf []byte
	for _, dev := range devices {
		devBuf = appendDevice(devBuf[:0], dev, &topoBuf, &numaBuf)
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, devBuf)
	}
	return out
}

func appendDevice(b []byte, dev ProtoDevice, topoBuf, numaBuf *[]byte) []byte {
	if dev.ID != "" {
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendString(b, dev.ID)
	}
	if dev.Health != "" {
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendString(b, dev.Health)
	}
	if len(dev.NUMANodes) > 0 {
		topo := (*topoBuf)[:0]
		for _, nodeID := range dev.NUMANodes {
			numa := (*numaBuf)[:0]
			// Proto3 omits default 0 values on scalar int64 fields; non-zero IDs encode tag+varint.
			if nodeID != 0 {
				numa = protowire.AppendTag(numa, 1, protowire.VarintType)
				numa = protowire.AppendVarint(numa, uint64(nodeID))
			}
			*numaBuf = numa
			topo = protowire.AppendTag(topo, 1, protowire.BytesType)
			topo = protowire.AppendBytes(topo, numa)
		}
		*topoBuf = topo
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendBytes(b, topo)
	}
	return b
}

func sizeDevice(id, health string, numaNodes []int64) int {
	n := 0
	if id != "" {
		n += protowire.SizeTag(1) + protowire.SizeBytes(len(id))
	}
	if health != "" {
		n += protowire.SizeTag(2) + protowire.SizeBytes(len(health))
	}
	if len(numaNodes) > 0 {
		topoLen := 0
		for _, nodeID := range numaNodes {
			numaLen := 0
			if nodeID != 0 {
				numaLen += protowire.SizeTag(1) + protowire.SizeVarint(uint64(nodeID))
			}
			topoLen += protowire.SizeTag(1) + protowire.SizeBytes(numaLen)
		}
		n += protowire.SizeTag(3) + protowire.SizeBytes(topoLen)
	}
	return n
}

// ProtoSize returns the exact protobuf wire size (equivalent to proto.Size()) of ListAndWatchResponse
// with zero heap allocations.
func ProtoSize(devices []ProtoDevice) int {
	total := 0
	for _, dev := range devices {
		dl := sizeDevice(dev.ID, dev.Health, dev.NUMANodes)
		total += protowire.SizeTag(1) + protowire.SizeBytes(dl)
	}
	return total
}

// WorstCaseProtoSize calculates the worst-case ListAndWatchResponse size where EVERY device
// reports "Unhealthy" (longer than "Healthy") and carries full TopologyInfo (worst-case non-zero NUMA ID),
// with zero heap allocations.
func WorstCaseProtoSize(deviceIDs []string, includeTopology bool) int {
	var numa []int64
	if includeTopology {
		numa = []int64{1} // Non-zero NUMA ID forces full varint encoding in proto3.
	}
	total := 0
	for _, id := range deviceIDs {
		dl := sizeDevice(id, HealthUnhealthy, numa)
		total += protowire.SizeTag(1) + protowire.SizeBytes(dl)
	}
	return total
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
