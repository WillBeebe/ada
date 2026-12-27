// Package sharedstore implements Ada Sui's S9 distributed fenced storage and
// single-key subject-and-partition coordinator over a CASStore interface
// isomorphic to github.com/WillBeebe/pgwire/cas.Store.
//
// This package uses only the Go standard library and github.com/WillBeebe/ada/self
// so root github.com/WillBeebe/ada remains offline-buildable without extra
// dependencies or replace directives. See the nested submodule pgwirecas for
// the concrete pgwire/cas.Store binding and cmd/suiq2 drill.
//
// SharedStore is disabled by default and requires FeatureFlags.SharedStore=true.
// Single-host or in-memory runs do not establish physically independent two-host
// Q2 qualification (catena-docs/ada/sui/conformance.md, handoff.md).
package sharedstore

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Sentinel errors mirroring github.com/WillBeebe/pgwire/cas 1:1.
var (
	ErrNotFound     = errors.New("sharedstore/cas: key not found")
	ErrCASMismatch  = errors.New("sharedstore/cas: compare-and-swap version mismatch")
	ErrFenced       = errors.New("sharedstore/cas: writer fenced by newer epoch")
	ErrInvalidKey   = errors.New("sharedstore/cas: invalid key")
	ErrInvalidLease = errors.New("sharedstore/cas: invalid or expired lease")
	ErrClosed       = errors.New("sharedstore/cas: store closed")
)

// CASStore is the 4-operation atomic compare-and-swap storage contract
// isomorphic to github.com/WillBeebe/pgwire/cas.Store.
//
// Implementations must be safe for concurrent use, enforce monotonic versions
// starting at 1 on insert (ExpectedVersion == 0), enforce monotonic per-key
// fencing epochs and lease expiration using the storage owner's clock, and
// preserve defensive copy semantics on byte slices.
type CASStore interface {
	Get(ctx context.Context, key string) (CASEntry, error)
	BatchGet(ctx context.Context, keys []string) (map[string]CASEntry, error)
	CompareAndSwap(ctx context.Context, req CASRequest) (CASEntry, error)
	FenceLease(ctx context.Context, req FenceRequest) (CASLease, error)
}

// CASEntry mirrors github.com/WillBeebe/pgwire/cas.Entry.
type CASEntry struct {
	Key       string
	Value     []byte
	Version   uint64
	Epoch     uint64
	UpdatedAt time.Time
}

// Clone returns a defensive copy of e with an independent Value slice.
func (e CASEntry) Clone() CASEntry {
	e.Value = cloneBytes(e.Value)
	return e
}

// CASRequest mirrors github.com/WillBeebe/pgwire/cas.CASRequest.
type CASRequest struct {
	Key             string
	ExpectedVersion uint64
	Value           []byte
	LeaseToken      string
	FenceEpoch      uint64
}

// FenceRequest mirrors github.com/WillBeebe/pgwire/cas.FenceRequest.
type FenceRequest struct {
	Key      string
	Owner    string
	MinEpoch uint64
	TTL      time.Duration
}

// CASLease mirrors github.com/WillBeebe/pgwire/cas.Lease.
type CASLease struct {
	Key       string
	Owner     string
	Epoch     uint64
	Token     string
	ExpiresAt time.Time
}

// MemCASOption configures MemCAS.
type MemCASOption func(*MemCAS)

// WithMemClock overrides the clock used by MemCAS for UpdatedAt and lease expiry.
func WithMemClock(fn func() time.Time) MemCASOption {
	return func(m *MemCAS) {
		if fn != nil {
			m.now = fn
		}
	}
}

type memRecord struct {
	present bool
	entry   CASEntry
	epoch   uint64
	lease   *CASLease
}

// MemCAS is an in-memory reference CASStore matching pgwire/cas.Store semantics.
// It is intended for deterministic conformance tests, not distributed durability.
type MemCAS struct {
	mu      sync.RWMutex
	closed  bool
	records map[string]*memRecord
	now     func() time.Time
}

var _ CASStore = (*MemCAS)(nil)

// NewMemCAS constructs an empty in-memory CASStore.
func NewMemCAS(opts ...MemCASOption) *MemCAS {
	m := &MemCAS{
		records: make(map[string]*memRecord),
		now:     func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}

// Close marks m closed. Subsequent calls fail with ErrClosed. Idempotent.
func (m *MemCAS) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}

// CorruptRaw replaces the stored value bytes for an existing key without
// advancing Version or Epoch, simulating storage-level corruption in tests.
// Returns ErrNotFound if key does not exist.
func (m *MemCAS) CorruptRaw(key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	rec := m.records[key]
	if rec == nil || !rec.present {
		return ErrNotFound
	}
	rec.entry.Value = cloneBytes(value)
	return nil
}

// Get retrieves the current entry for key, or ErrNotFound if absent.
func (m *MemCAS) Get(ctx context.Context, key string) (CASEntry, error) {
	if err := checkCtx(ctx); err != nil {
		return CASEntry{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return CASEntry{}, ErrClosed
	}
	if err := validateCASKey(key); err != nil {
		return CASEntry{}, err
	}
	rec := m.records[key]
	if rec == nil || !rec.present {
		return CASEntry{}, ErrNotFound
	}
	return rec.entry.Clone(), nil
}

// BatchGet retrieves entries for existing keys, omitting absent keys.
// BatchGet is NOT a multi-key transaction.
func (m *MemCAS) BatchGet(ctx context.Context, keys []string) (map[string]CASEntry, error) {
	if err := checkCtx(ctx); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, ErrClosed
	}
	for _, k := range keys {
		if err := validateCASKey(k); err != nil {
			return nil, err
		}
	}
	out := make(map[string]CASEntry, len(keys))
	for _, k := range keys {
		if _, seen := out[k]; seen {
			continue
		}
		if rec := m.records[k]; rec != nil && rec.present {
			out[k] = rec.entry.Clone()
		}
	}
	return out, nil
}

// CompareAndSwap validates fencing/lease state and ExpectedVersion atomically.
func (m *MemCAS) CompareAndSwap(ctx context.Context, req CASRequest) (CASEntry, error) {
	if err := checkCtx(ctx); err != nil {
		return CASEntry{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return CASEntry{}, ErrClosed
	}
	if err := validateCASKey(req.Key); err != nil {
		return CASEntry{}, err
	}

	now := m.now().UTC()
	rec := m.records[req.Key]
	var keyEpoch uint64
	if rec != nil {
		if rec.present || rec.epoch > 0 {
			keyEpoch = rec.epoch
		}
		if rec.lease != nil && rec.lease.Epoch > keyEpoch {
			keyEpoch = rec.lease.Epoch
		}
	}
	if req.FenceEpoch > 0 && req.FenceEpoch < keyEpoch {
		return CASEntry{}, ErrFenced
	}
	if req.FenceEpoch == 0 && req.LeaseToken == "" && keyEpoch > 0 {
		return CASEntry{}, ErrFenced
	}

	var nextEpoch uint64
	if rec != nil && rec.lease != nil {
		if req.LeaseToken == "" || subtle.ConstantTimeCompare([]byte(req.LeaseToken), []byte(rec.lease.Token)) != 1 {
			return CASEntry{}, ErrInvalidLease
		}
		if !now.Before(rec.lease.ExpiresAt.UTC()) {
			return CASEntry{}, ErrInvalidLease
		}
		if req.FenceEpoch > 0 && req.FenceEpoch != rec.lease.Epoch {
			return CASEntry{}, ErrInvalidLease
		}
		nextEpoch = rec.lease.Epoch
	} else {
		if req.LeaseToken != "" {
			return CASEntry{}, ErrInvalidLease
		}
		nextEpoch = keyEpoch
		if req.FenceEpoch > 0 {
			nextEpoch = req.FenceEpoch
		}
	}

	var currVer uint64
	if rec != nil && rec.present {
		currVer = rec.entry.Version
	}
	if req.ExpectedVersion != currVer || currVer == math.MaxUint64 {
		return CASEntry{}, ErrCASMismatch
	}
	if rec == nil {
		rec = &memRecord{}
		m.records[req.Key] = rec
	}
	rec.present = true
	rec.epoch = nextEpoch
	rec.entry = CASEntry{
		Key:       req.Key,
		Value:     cloneBytes(req.Value),
		Version:   currVer + 1,
		Epoch:     nextEpoch,
		UpdatedAt: now,
	}
	return rec.entry.Clone(), nil
}

// FenceLease atomically advances the monotonic fencing epoch for req.Key and
// grants a new time-bounded lease without creating a KV entry if absent.
func (m *MemCAS) FenceLease(ctx context.Context, req FenceRequest) (CASLease, error) {
	if err := checkCtx(ctx); err != nil {
		return CASLease{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return CASLease{}, ErrClosed
	}
	if err := validateCASKey(req.Key); err != nil {
		return CASLease{}, err
	}
	if req.Owner == "" || req.TTL <= 0 {
		return CASLease{}, ErrInvalidLease
	}

	rec := m.records[req.Key]
	var currEpoch uint64
	if rec != nil {
		if rec.present || rec.epoch > 0 {
			currEpoch = rec.epoch
		}
		if rec.lease != nil && rec.lease.Epoch > currEpoch {
			currEpoch = rec.lease.Epoch
		}
	}
	if currEpoch == math.MaxUint64 {
		return CASLease{}, ErrFenced
	}
	nextEpoch := currEpoch + 1
	if req.MinEpoch > nextEpoch {
		nextEpoch = req.MinEpoch
	}

	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return CASLease{}, err
	}
	now := m.now().UTC()
	lease := CASLease{
		Key:       req.Key,
		Owner:     req.Owner,
		Epoch:     nextEpoch,
		Token:     hex.EncodeToString(raw[:]),
		ExpiresAt: now.Add(req.TTL),
	}
	if rec == nil {
		rec = &memRecord{}
		m.records[req.Key] = rec
	}
	rec.epoch = nextEpoch
	leaseCopy := lease
	rec.lease = &leaseCopy
	if rec.present {
		rec.entry.Epoch = nextEpoch
	}
	return lease, nil
}

// FaultPoint identifies an injection point on FaultCAS.
type FaultPoint string

const (
	FaultBeforeGet        FaultPoint = "before_get"
	FaultBeforeCAS        FaultPoint = "before_cas"
	FaultAfterCASCommit   FaultPoint = "after_cas_commit"
	FaultBeforeFence      FaultPoint = "before_fence"
	FaultAfterFenceCommit FaultPoint = "after_fence_commit"
)

// FaultHook is invoked outside FaultCAS's lock so callers may coordinate
// barriers, advance fake clocks, or trigger competing operations without deadlock.
type FaultHook func(ctx context.Context, point FaultPoint, key string) error

// FaultCAS wraps any CASStore (including MemCAS or pgwirecas.Adapter) with
// deterministic fault injection and read-corruption overrides for tests/drills.
type FaultCAS struct {
	inner CASStore

	mu          sync.RWMutex
	hook        FaultHook
	corruptRead map[string][]byte
}

var _ CASStore = (*FaultCAS)(nil)

// NewFaultCAS wraps inner with deterministic fault hooks.
func NewFaultCAS(inner CASStore) *FaultCAS {
	return &FaultCAS{
		inner:       inner,
		corruptRead: make(map[string][]byte),
	}
}

// SetFaultHook installs or clears (when nil) the active FaultHook.
func (f *FaultCAS) SetFaultHook(hook FaultHook) {
	f.mu.Lock()
	f.hook = hook
	f.mu.Unlock()
}

// SetCorruptRead causes subsequent Get/BatchGet calls for key to return value
// instead of the stored bytes, simulating on-disk or wire corruption.
func (f *FaultCAS) SetCorruptRead(key string, value []byte) {
	f.mu.Lock()
	f.corruptRead[key] = cloneBytes(value)
	f.mu.Unlock()
}

// ClearFaults removes any active FaultHook and read-corruption overrides.
func (f *FaultCAS) ClearFaults() {
	f.mu.Lock()
	f.hook = nil
	clear(f.corruptRead)
	f.mu.Unlock()
}

// Close closes the underlying CASStore if it implements io.Closer.
func (f *FaultCAS) Close() error {
	if f == nil || f.inner == nil {
		return nil
	}
	if c, ok := f.inner.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (f *FaultCAS) fire(ctx context.Context, point FaultPoint, key string) error {
	f.mu.RLock()
	h := f.hook
	f.mu.RUnlock()
	if h == nil {
		return nil
	}
	return h(ctx, point, key)
}

func (f *FaultCAS) maybeCorrupt(e CASEntry) CASEntry {
	f.mu.RLock()
	raw, ok := f.corruptRead[e.Key]
	f.mu.RUnlock()
	if ok {
		e.Value = cloneBytes(raw)
	}
	return e
}

func (f *FaultCAS) Get(ctx context.Context, key string) (CASEntry, error) {
	if f == nil || f.inner == nil {
		return CASEntry{}, ErrClosed
	}
	if err := f.fire(ctx, FaultBeforeGet, key); err != nil {
		return CASEntry{}, err
	}
	e, err := f.inner.Get(ctx, key)
	if err != nil {
		return CASEntry{}, err
	}
	return f.maybeCorrupt(e), nil
}

func (f *FaultCAS) BatchGet(ctx context.Context, keys []string) (map[string]CASEntry, error) {
	if f == nil || f.inner == nil {
		return nil, ErrClosed
	}
	for _, k := range keys {
		if err := f.fire(ctx, FaultBeforeGet, k); err != nil {
			return nil, err
		}
	}
	res, err := f.inner.BatchGet(ctx, keys)
	if err != nil {
		return nil, err
	}
	for k, e := range res {
		res[k] = f.maybeCorrupt(e)
	}
	return res, nil
}

func (f *FaultCAS) CompareAndSwap(ctx context.Context, req CASRequest) (CASEntry, error) {
	if f == nil || f.inner == nil {
		return CASEntry{}, ErrClosed
	}
	if err := f.fire(ctx, FaultBeforeCAS, req.Key); err != nil {
		return CASEntry{}, err
	}
	e, err := f.inner.CompareAndSwap(ctx, req)
	if err != nil {
		return CASEntry{}, err
	}
	if herr := f.fire(ctx, FaultAfterCASCommit, req.Key); herr != nil {
		return CASEntry{}, herr
	}
	return e, nil
}

func (f *FaultCAS) FenceLease(ctx context.Context, req FenceRequest) (CASLease, error) {
	if f == nil || f.inner == nil {
		return CASLease{}, ErrClosed
	}
	if err := f.fire(ctx, FaultBeforeFence, req.Key); err != nil {
		return CASLease{}, err
	}
	l, err := f.inner.FenceLease(ctx, req)
	if err != nil {
		return CASLease{}, err
	}
	if herr := f.fire(ctx, FaultAfterFenceCommit, req.Key); herr != nil {
		return CASLease{}, herr
	}
	return l, nil
}

func validateCASKey(key string) error {
	if key == "" || strings.IndexByte(key, 0) >= 0 || !utf8.ValidString(key) {
		return ErrInvalidKey
	}
	return nil
}

func checkCtx(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}
