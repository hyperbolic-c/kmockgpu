package model

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// InventoryIDRecord persists stable slotKey -> DeviceIdentity.UID and PartitionGeneration
// to /var/lib/kmockgpu/state/inventory-ids.json so profile reordering or restarts never drift identity (§4.1).
type InventoryIDRecord struct {
	NodeName            string `json:"nodeName"`
	GroupName           string `json:"groupName"`
	SlotKey             string `json:"slotKey"`
	PartitionGeneration uint64 `json:"partitionGeneration"`
	DeviceUID           string `json:"deviceUID"`
	VendorUUID          string `json:"vendorUUID"`
}

// InventoryIDStore manages durable identity mappings on disk.
type InventoryIDStore struct {
	mu      sync.Mutex
	path    string
	records map[string]InventoryIDRecord // key: groupName + "|" + slotKey
}

// NewInMemoryInventoryIDStore creates an ephemeral, pure in-memory InventoryIDStore
// with zero disk I/O (safe inside readOnlyRootFilesystem containers such as kmockgpu-console).
func NewInMemoryInventoryIDStore() *InventoryIDStore {
	return &InventoryIDStore{
		records: make(map[string]InventoryIDRecord),
	}
}

// OpenInventoryIDStore loads or initializes an InventoryIDStore at path.
func OpenInventoryIDStore(path string) (*InventoryIDStore, error) {
	s := &InventoryIDStore{
		path:    path,
		records: make(map[string]InventoryIDRecord),
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil
		}
		return nil, fmt.Errorf("read inventory ids %s: %w", path, err)
	}
	var list []InventoryIDRecord
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("parse inventory ids %s: %w", path, err)
	}
	for _, rec := range list {
		s.records[slotMapKey(rec.GroupName, rec.SlotKey)] = rec
	}
	return s, nil
}

// ResolveOrCreate returns the persisted UID/VendorUUID for (nodeName, groupName, slotKey)
// or deterministically creates and fsyncs it on first sight.
func (s *InventoryIDStore) ResolveOrCreate(nodeName, groupName, slotKey string, vendorUUIDFn func(uid string) string) (InventoryIDRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := slotMapKey(groupName, slotKey)
	if existing, ok := s.records[k]; ok {
		return existing, nil
	}
	uid := ComputeDeviceUID(nodeName, groupName, slotKey, 0)
	vuuid := uid
	if vendorUUIDFn != nil {
		vuuid = vendorUUIDFn(uid)
	}
	rec := InventoryIDRecord{
		NodeName:            nodeName,
		GroupName:           groupName,
		SlotKey:             slotKey,
		PartitionGeneration: 0,
		DeviceUID:           uid,
		VendorUUID:          vuuid,
	}
	s.records[k] = rec
	if err := s.flushLocked(); err != nil {
		return InventoryIDRecord{}, err
	}
	return rec, nil
}

// NextPartitionUID increments PartitionGeneration for a dynamic partition slot so recreated
// partitions NEVER inherit a previous UID (§4.1).
func (s *InventoryIDStore) NextPartitionUID(nodeName, groupName, slotKey string, vendorUUIDFn func(uid string) string) (InventoryIDRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	k := slotMapKey(groupName, slotKey)
	var nextGen uint64 = 1
	if existing, ok := s.records[k]; ok {
		nextGen = existing.PartitionGeneration + 1
	}
	uid := ComputeDeviceUID(nodeName, groupName, slotKey, nextGen)
	vuuid := uid
	if vendorUUIDFn != nil {
		vuuid = vendorUUIDFn(uid)
	}
	rec := InventoryIDRecord{
		NodeName:            nodeName,
		GroupName:           groupName,
		SlotKey:             slotKey,
		PartitionGeneration: nextGen,
		DeviceUID:           uid,
		VendorUUID:          vuuid,
	}
	s.records[k] = rec
	if err := s.flushLocked(); err != nil {
		return InventoryIDRecord{}, err
	}
	return rec, nil
}

func (s *InventoryIDStore) flushLocked() error {
	if s.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o750); err != nil {
		return err
	}
	list := make([]InventoryIDRecord, 0, len(s.records))
	for _, r := range s.records {
		list = append(list, r)
	}
	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func slotMapKey(groupName, slotKey string) string {
	return groupName + "|" + slotKey
}
