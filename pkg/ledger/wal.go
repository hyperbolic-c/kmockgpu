package ledger

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// WALRecordType marks the exact 4-point transactional journal milestones (§4.3).
type WALRecordType string

const (
	WALJournalPrepared    WALRecordType = "JournalPrepared"
	WALAnnotationConsumed WALRecordType = "AnnotationConsumed"
	WALCommitted          WALRecordType = "Committed"
	WALRolledBack         WALRecordType = "RolledBack"
	WALRevoked            WALRecordType = "Revoked"
	WALReleased           WALRecordType = "Released"
	WALUnresolved         WALRecordType = "Unresolved"
)

// WALRecord is a single fsynced JSONL record in ledger.wal.
// Carries annotation context in JournalPrepared so recovery can verify whether an external K8s patch
// already landed before a crash (P0-08).
type WALRecord struct {
	Seq                         uint64               `json:"seq"`
	Timestamp                   time.Time            `json:"timestamp"`
	Type                        WALRecordType        `json:"type"`
	TxKey                       string               `json:"txKey"`
	AllocationSet               *model.AllocationSet `json:"allocationSet,omitempty"`
	NodeName                    string               `json:"nodeName,omitempty"`
	PodUID                      string               `json:"podUID,omitempty"`
	LockGeneration              uint64               `json:"lockGeneration,omitempty"`
	ExternalSchedulerLock       bool                 `json:"externalSchedulerLock,omitempty"`
	ExternalLockRawValue        string               `json:"externalLockRawValue,omitempty"`
	ToAllocateKey               string               `json:"toAllocateKey,omitempty"`
	AllocatedKey                string               `json:"allocatedKey,omitempty"`
	PrePatchPendingVal          string               `json:"prePatchPendingVal,omitempty"`
	ExpectedPendingVal          string               `json:"expectedPendingVal,omitempty"`
	ExpectedRemainingPendingVal string               `json:"expectedRemainingPendingVal,omitempty"`
	ExpectedAllocatedVal        string               `json:"expectedAllocatedVal,omitempty"`
	Reason                      string               `json:"reason,omitempty"`
}

// WAL provides crash-safe, fsynced append-only persistence for AllocationSets and transactions.
type WAL struct {
	mu   sync.Mutex
	path string
	file *os.File
	seq  uint64
}

// OpenWAL opens or creates a durable WAL file at path, replaying all valid complete records.
// Fix P0-07: If a trailing partial/corrupt line exists at EOF (from SIGKILL mid-write), OpenWAL
// deterministically truncates & fsyncs the file back to validOffset BEFORE appending any new records,
// so subsequent writes survive second and later restarts! Mid-file corruption fails closed with an error.
func OpenWAL(path string) (*WAL, []WALRecord, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, nil, fmt.Errorf("create wal dir: %w", err)
	}

	records, maxSeq, validOffset, needsTruncate, err := scanAndVerifyWAL(path)
	if err != nil {
		return nil, nil, err
	}

	if needsTruncate {
		tf, terr := os.OpenFile(path, os.O_RDWR, 0o600)
		if terr != nil {
			return nil, nil, fmt.Errorf("open wal for tail truncate: %w", terr)
		}
		if terr := tf.Truncate(validOffset); terr != nil {
			_ = tf.Close()
			return nil, nil, fmt.Errorf("truncate corrupt wal tail at %d: %w", validOffset, terr)
		}
		if terr := tf.Sync(); terr != nil {
			_ = tf.Close()
			return nil, nil, fmt.Errorf("fsync truncated wal: %w", terr)
		}
		if terr := tf.Close(); terr != nil {
			return nil, nil, fmt.Errorf("close truncated wal: %w", terr)
		}
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, nil, fmt.Errorf("open wal %s: %w", path, err)
	}

	return &WAL{
		path: path,
		file: f,
		seq:  maxSeq,
	}, records, nil
}

func scanAndVerifyWAL(path string) (records []WALRecord, maxSeq uint64, validOffset int64, needsTruncate bool, err error) {
	rf, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, 0, false, nil
		}
		return nil, 0, 0, false, err
	}
	defer func() { _ = rf.Close() }()

	stat, err := rf.Stat()
	if err != nil {
		return nil, 0, 0, false, err
	}
	fileSize := stat.Size()

	reader := bufio.NewReaderSize(rf, 64*1024)
	var offset int64
	for {
		line, rerr := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			isEOFLine := errors.Is(rerr, io.EOF)
			hasNewline := line[len(line)-1] == '\n'

			if len(trimmed) == 0 {
				offset += int64(len(line))
				validOffset = offset
				if isEOFLine {
					break
				}
				continue
			}

			var rec WALRecord
			if uerr := json.Unmarshal(trimmed, &rec); uerr != nil {
				// Only allow repairing a torn trailing record at EOF; mid-file corruption MUST fail closed!
				if isEOFLine || !hasNewline || offset+int64(len(line)) >= fileSize {
					needsTruncate = true
					break
				}
				return nil, 0, 0, false, fmt.Errorf("wal mid-file corruption at offset %d: %w", offset, uerr)
			}
			if rec.Seq <= maxSeq && maxSeq > 0 {
				return nil, 0, 0, false, fmt.Errorf("wal sequence regression at offset %d: seq %d <= prev %d", offset, rec.Seq, maxSeq)
			}
			maxSeq = rec.Seq
			records = append(records, rec)
			offset += int64(len(line))
			validOffset = offset
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return nil, 0, 0, false, fmt.Errorf("read wal: %w", rerr)
		}
	}

	if validOffset < fileSize {
		needsTruncate = true
	}
	return records, maxSeq, validOffset, needsTruncate, nil
}

// Append writes a record to the WAL and calls fsync before returning.
func (w *WAL) Append(rec WALRecord) (WALRecord, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return WALRecord{}, errors.New("wal is closed")
	}

	w.seq++
	rec.Seq = w.seq
	if rec.Timestamp.IsZero() {
		rec.Timestamp = time.Now().UTC()
	}

	data, err := json.Marshal(rec)
	if err != nil {
		return WALRecord{}, fmt.Errorf("marshal wal record: %w", err)
	}
	data = append(data, '\n')

	if _, err := w.file.Write(data); err != nil {
		return WALRecord{}, fmt.Errorf("write wal record: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return WALRecord{}, fmt.Errorf("fsync wal record: %w", err)
	}
	return rec, nil
}

// Close flushes and closes the WAL file descriptor.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}
