package ada

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/obligation"
)

// ReceiverStats summarizes receiver-side delivery counters independently of
// sender restarts and sender-side telemetry.
type ReceiverStats struct {
	StoreID         string `json:"storeId"`
	Issuer          string `json:"issuer"`
	DurableDedup    bool   `json:"durableDedup"`
	SendAttempts    int64  `json:"sendAttempts"`
	ReceiverChanges int64  `json:"receiverChanges"`
}

type fileReceiverDisk struct {
	StoreID         string                     `json:"storeId"`
	Issuer          string                     `json:"issuer"`
	DurableDedup    bool                       `json:"durableDedup"`
	DefaultCost     int64                      `json:"defaultCost"`
	SendAttempts    int64                      `json:"sendAttempts"`
	ReceiverChanges int64                      `json:"receiverChanges"`
	Applied         map[string]DeliveryReceipt `json:"applied"`
	Rejected        map[string]DeliveryReceipt `json:"rejected"`
	Pending         map[string]DeliveryReceipt `json:"pending"`
}

// FileReceiver is a durable, file-backed Receiver whose state outlives Ada host
// restarts and separate OS processes. Writes use mater/durable.ReplaceFile.
// Unknown operations return effect.Uncertain by default unless SetAbsentProven
// is enabled explicitly to simulate a verified exclusion proof.
type FileReceiver struct {
	mu             sync.Mutex
	path           string
	expectedIssuer string
	absentProven   bool
	lookupErr      error
	failNextSend   error
}

// OpenFileReceiver opens or initializes a FileReceiver persisted at path.
// When reopening an existing file, a non-empty issuer must match the persisted
// issuer and the persisted issuer must be non-empty.
func OpenFileReceiver(path, issuer string, durableDedup bool, defaultCost int64) (*FileReceiver, error) {
	p := strings.TrimSpace(path)
	if p == "" {
		return nil, errors.New("ada: file receiver path is required")
	}
	wantIssuer := strings.TrimSpace(issuer)
	if issuer != "" && (wantIssuer == "" || wantIssuer != issuer) {
		return nil, fmt.Errorf("%w: receiver issuer is blank or has surrounding whitespace", obligation.ErrReceiptInvalid)
	}
	if defaultCost < 0 {
		return nil, mater.ErrInvalidBudget
	}
	r := &FileReceiver{path: p}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, existed, err := r.loadLocked()
	if err != nil {
		return nil, err
	}
	if !existed {
		if wantIssuer == "" {
			wantIssuer = "local-file-receiver"
		}
		id, err := randomHex16()
		if err != nil {
			return nil, err
		}
		d = fileReceiverDisk{
			StoreID:      id,
			Issuer:       wantIssuer,
			DurableDedup: durableDedup,
			DefaultCost:  defaultCost,
			Applied:      make(map[string]DeliveryReceipt),
			Rejected:     make(map[string]DeliveryReceipt),
			Pending:      make(map[string]DeliveryReceipt),
		}
		if err := r.saveLocked(d); err != nil {
			return nil, err
		}
	} else {
		if strings.TrimSpace(d.Issuer) == "" || strings.TrimSpace(d.Issuer) != d.Issuer {
			return nil, fmt.Errorf("%w: persisted receiver issuer is empty or invalid", obligation.ErrReceiptInvalid)
		}
		if wantIssuer != "" && d.Issuer != wantIssuer {
			return nil, fmt.Errorf("%w: receiver issuer=%q want=%q", obligation.ErrReceiptInvalid, d.Issuer, wantIssuer)
		}
	}
	r.expectedIssuer = d.Issuer
	return r, nil
}

func randomHex16() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (r *FileReceiver) loadLocked() (fileReceiverDisk, bool, error) {
	d := fileReceiverDisk{
		Applied:  make(map[string]DeliveryReceipt),
		Rejected: make(map[string]DeliveryReceipt),
		Pending:  make(map[string]DeliveryReceipt),
	}
	raw, err := os.ReadFile(r.path)
	if errors.Is(err, os.ErrNotExist) {
		return d, false, nil
	}
	if err != nil {
		return d, false, fmt.Errorf("ada: read file receiver: %w", err)
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return d, false, fmt.Errorf("ada: decode file receiver: %w", err)
	}
	if r.expectedIssuer != "" && d.Issuer != r.expectedIssuer {
		return d, true, fmt.Errorf("%w: receiver issuer=%q expected=%q", obligation.ErrReceiptInvalid, d.Issuer, r.expectedIssuer)
	}
	if d.Applied == nil {
		d.Applied = make(map[string]DeliveryReceipt)
	}
	if d.Rejected == nil {
		d.Rejected = make(map[string]DeliveryReceipt)
	}
	if d.Pending == nil {
		d.Pending = make(map[string]DeliveryReceipt)
	}
	return d, true, nil
}

func (r *FileReceiver) saveLocked(d fileReceiverDisk) error {
	if err := os.MkdirAll(filepath.Dir(r.path), 0o755); err != nil {
		return fmt.Errorf("ada: mkdir file receiver dir: %w", err)
	}
	raw, err := json.MarshalIndent(d, "", "  ")
	if err != nil {
		return fmt.Errorf("ada: encode file receiver: %w", err)
	}
	raw = append(raw, '\n')
	_, err = durable.ReplaceFile(r.path, raw, durable.Options{
		TempPattern: ".tmp-receiver-*",
		Perm:        0o600,
	})
	return err
}

// Issuer returns the receiver's persisted issuer identifier, or "" if unavailable or mismatched.
func (r *FileReceiver) Issuer() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, existed, err := r.loadLocked()
	if err != nil || !existed {
		return ""
	}
	return d.Issuer
}

// DurableDeduplication reports whether the receiver persists deduplication across retries.
func (r *FileReceiver) DurableDeduplication() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _, err := r.loadLocked()
	if err != nil {
		return false
	}
	return d.DurableDedup
}

// SetDurableDeduplication updates the receiver's persisted deduplication setting.
func (r *FileReceiver) SetDurableDeduplication(enabled bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _, err := r.loadLocked()
	if err != nil {
		return err
	}
	d.DurableDedup = enabled
	return r.saveLocked(d)
}

// SetAbsentProven configures whether an unknown operation ID returns
// effect.ProvenAbsent (true) instead of the conservative default effect.Uncertain.
func (r *FileReceiver) SetAbsentProven(proven bool) {
	r.mu.Lock()
	r.absentProven = proven
	r.mu.Unlock()
}

// SetLookupError injects a lookup failure (causing Lookup to return Uncertain).
func (r *FileReceiver) SetLookupError(err error) {
	r.mu.Lock()
	r.lookupErr = err
	r.mu.Unlock()
}

// SetFailNextSend injects a one-shot send failure before receiver mutation.
func (r *FileReceiver) SetFailNextSend(err error) {
	r.mu.Lock()
	r.failNextSend = err
	r.mu.Unlock()
}

// SetPending records an in-flight pending receipt durably.
func (r *FileReceiver) SetPending(opID string, rcpt DeliveryReceipt) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _, err := r.loadLocked()
	if err != nil {
		return err
	}
	delete(d.Applied, opID)
	delete(d.Rejected, opID)
	rcpt.OperationID = opID
	rcpt.Pending = true
	rcpt.Applied = false
	rcpt.Rejected = false
	d.Pending[opID] = rcpt
	return r.saveLocked(d)
}

// SetApplied records an applied receipt durably (incrementing ReceiverChanges if newly applied).
func (r *FileReceiver) SetApplied(opID string, rcpt DeliveryReceipt) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _, err := r.loadLocked()
	if err != nil {
		return err
	}
	_, already := d.Applied[opID]
	delete(d.Pending, opID)
	delete(d.Rejected, opID)
	rcpt.OperationID = opID
	rcpt.Applied = true
	rcpt.Rejected = false
	rcpt.Pending = false
	d.Applied[opID] = rcpt
	if !already {
		d.ReceiverChanges++
	}
	return r.saveLocked(d)
}

// SetRejected records a definitively rejected receipt durably.
func (r *FileReceiver) SetRejected(opID string, rcpt DeliveryReceipt) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _, err := r.loadLocked()
	if err != nil {
		return err
	}
	delete(d.Pending, opID)
	delete(d.Applied, opID)
	rcpt.OperationID = opID
	rcpt.Rejected = true
	rcpt.Applied = false
	rcpt.Pending = false
	d.Rejected[opID] = rcpt
	return r.saveLocked(d)
}

// Stats returns persisted receiver-side counters independent of sender restarts.
func (r *FileReceiver) Stats() (ReceiverStats, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _, err := r.loadLocked()
	if err != nil {
		return ReceiverStats{}, err
	}
	return ReceiverStats{
		StoreID:         d.StoreID,
		Issuer:          d.Issuer,
		DurableDedup:    d.DurableDedup,
		SendAttempts:    d.SendAttempts,
		ReceiverChanges: d.ReceiverChanges,
	}, nil
}

// Send durably applies slot on the receiver, deduplicating when DurableDedup is true.
func (r *FileReceiver) Send(_ context.Context, slot OutboxSlot) (DeliveryReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failNextSend != nil {
		err := r.failNextSend
		r.failNextSend = nil
		return DeliveryReceipt{}, err
	}
	d, _, err := r.loadLocked()
	if err != nil {
		return DeliveryReceipt{}, err
	}
	d.SendAttempts++
	if existing, ok := d.Applied[slot.OperationID]; ok && d.DurableDedup {
		if err := r.saveLocked(d); err != nil {
			return DeliveryReceipt{}, err
		}
		return existing, nil
	}
	cost := d.DefaultCost
	if cost <= 0 || cost > slot.MaxCost {
		cost = slot.MaxCost
	}
	short := slot.OperationID
	if len(short) > 12 {
		short = short[:12]
	}
	ref := "rcpt-" + short
	if _, already := d.Applied[slot.OperationID]; already {
		ref = fmt.Sprintf("rcpt-%s-%d", short, d.SendAttempts)
	}
	rcpt := DeliveryReceipt{
		OperationID: slot.OperationID,
		ReceiptRef:  ref,
		ActualCost:  cost,
		Applied:     true,
	}
	delete(d.Pending, slot.OperationID)
	d.Applied[slot.OperationID] = rcpt
	d.ReceiverChanges++
	if err := r.saveLocked(d); err != nil {
		return DeliveryReceipt{}, err
	}
	return rcpt, nil
}

// Lookup inspects the persisted receiver state for opID.
func (r *FileReceiver) Lookup(_ context.Context, opID string) (effect.Lookup, DeliveryReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lookupErr != nil {
		return effect.Uncertain, DeliveryReceipt{}, r.lookupErr
	}
	d, _, err := r.loadLocked()
	if err != nil {
		return effect.Uncertain, DeliveryReceipt{}, err
	}
	if rcpt, ok := d.Applied[opID]; ok {
		return effect.Applied, rcpt, nil
	}
	if rcpt, ok := d.Rejected[opID]; ok {
		return effect.Rejected, rcpt, nil
	}
	if rcpt, ok := d.Pending[opID]; ok {
		return effect.Pending, rcpt, nil
	}
	if r.absentProven {
		return effect.ProvenAbsent, DeliveryReceipt{}, nil
	}
	return effect.Uncertain, DeliveryReceipt{}, nil
}
