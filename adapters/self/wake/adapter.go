package wake

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/ada/self"
	evcontract "github.com/WillBeebe/eventum/contract"
)

const (
	// DefaultSource is the Eventum event source assigned to Sui wake envelopes.
	DefaultSource = "sui-reflection"
	// DefaultEventType is the Eventum event type emitted for Sui reflection wakes.
	DefaultEventType = "sui.reflection.wake"
	// DefaultMaxTrackedKeys caps the bounded in-memory deduplication key set.
	DefaultMaxTrackedKeys = 1024
	// MaxTrackedKeysCeiling is the hard upper bound on tracked deduplication keys.
	MaxTrackedKeysCeiling = 4096
)

// EventEmitter receives validated, RFC 8785 canonicalized eventum.event/v1
// wake envelopes. Callers supply a durable Eventum ingress client in
// production or MemoryEmitter in offline tests.
type EventEmitter interface {
	EmitEvent(ctx context.Context, ev evcontract.Event, canonicalJSON []byte) error
}

// Config binds an Adapter to one exact self.Subject and Eventum envelope
// identity. Flags.Reflection defaults to false (dark by default).
type Config struct {
	Flags          self.FeatureFlags
	Subject        self.Subject
	Namespace      string
	Source         string
	EventType      string
	Emitter        EventEmitter
	Clock          func() time.Time
	MaxTrackedKeys int
	MaxEmits       int
}

// Adapter implements self.WakeSink by constructing strict eventum.event/v1
// envelopes for one bound Subject, coalescing duplicate dedupKeys, and
// forwarding validated canonical bytes to EventEmitter.
type Adapter struct {
	cfg     Config
	mu      sync.Mutex
	closed  bool
	seen    map[string]struct{}
	emitted int
}

var _ self.WakeSink = (*Adapter)(nil)

// New validates cfg and constructs a strictly subject-bound wake Adapter.
// No Eventum daemon or network connection is required.
func New(cfg Config) (*Adapter, error) {
	if err := cfg.Subject.Validate(); err != nil {
		return nil, err
	}
	if cfg.Emitter == nil {
		return nil, self.NewError(self.DiagIncompatible, "wake adapter requires a non-nil EventEmitter", self.ErrInvalid)
	}
	if strings.TrimSpace(cfg.Namespace) == "" {
		cfg.Namespace = cfg.Subject.Tenant
	}
	if strings.TrimSpace(cfg.Source) == "" {
		cfg.Source = DefaultSource
	}
	if strings.TrimSpace(cfg.EventType) == "" {
		cfg.EventType = DefaultEventType
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}
	if cfg.MaxTrackedKeys < 0 || cfg.MaxTrackedKeys > MaxTrackedKeysCeiling {
		return nil, self.NewError(self.DiagBudgetExceeded, "wake adapter maxTrackedKeys out of range", self.ErrInvalid)
	}
	if cfg.MaxTrackedKeys == 0 {
		cfg.MaxTrackedKeys = DefaultMaxTrackedKeys
	}
	if cfg.MaxEmits < 0 {
		return nil, self.NewError(self.DiagBudgetExceeded, "wake adapter maxEmits must be >= 0", self.ErrInvalid)
	}
	if isForbiddenEventType(cfg.EventType) {
		return nil, self.NewError(self.DiagIncompatible, "wake adapter event type cannot request execution or self-trigger", self.ErrInvalid)
	}
	// Validate static envelope identifiers against Eventum's strict v1 contract.
	probe := evcontract.Event{
		Schema:     evcontract.SchemaEventV1,
		Namespace:  cfg.Namespace,
		Source:     cfg.Source,
		ID:         "wake-probe",
		Type:       cfg.EventType,
		Subject:    cfg.Subject.ID,
		OccurredAt: evcontract.FormatUTC(cfg.Clock().UTC()),
		Data:       map[string]any{"probe": true},
	}
	if err := evcontract.ValidateEvent(probe); err != nil {
		return nil, self.NewError(self.DiagIncompatible, "wake adapter config violates eventum.event/v1", err)
	}
	return &Adapter{
		cfg:  cfg,
		seen: make(map[string]struct{}),
	}, nil
}

func isForbiddenEventType(evType string) bool {
	return strings.HasPrefix(evType, "self.") ||
		strings.Contains(evType, "grant") ||
		strings.Contains(evType, "dispatch") ||
		strings.Contains(evType, "launch") ||
		strings.Contains(evType, "enroll")
}

func isSelfTriggerReason(reason string) bool {
	low := strings.ToLower(strings.TrimSpace(reason))
	for _, prefix := range []string{"proposal:", "reading:", "wake:", "reflection_result:", "self_output:", "hypothesis:", "forecast:"} {
		if strings.HasPrefix(low, prefix) {
			return true
		}
	}
	return false
}

// RequestWake emits a single validated, deduplicated eventum.event/v1 wake
// envelope for subject. Duplicate dedupKeys that already succeeded are
// coalesced without re-emitting. Failed emissions are not recorded as seen so
// callers may safely retry wake delivery.
func (a *Adapter) RequestWake(ctx context.Context, subject self.Subject, dedupKey string, reason string) error {
	if a == nil {
		return self.NewError(self.DiagUnavailable, "nil wake adapter", self.ErrUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return self.NewError(self.DiagUnavailable, "wake cancelled", err)
	}
	if !a.cfg.Flags.Reflection {
		return self.NewError(self.DiagUnavailable, "reflection wake adapter disabled", self.ErrUnavailable)
	}
	if err := subject.Validate(); err != nil || !subject.Equal(a.cfg.Subject) {
		return self.NewNotVisibleError()
	}
	if !validBoundedPrintable(dedupKey, self.MaxIDLen) {
		return self.NewError(self.DiagIncompatible, "wake dedupKey must be trimmed and non-empty", self.ErrInvalid)
	}
	if !validBoundedPrintable(reason, self.MaxReasonLen) {
		return self.NewError(self.DiagIncompatible, "wake reason must be trimmed and bounded", self.ErrInvalid)
	}
	if isSelfTriggerReason(reason) {
		return self.NewError(self.DiagIncompatible, "self-generated wake reason rejected", self.ErrInvalid)
	}

	ev, raw, err := a.buildEnvelope(subject, dedupKey, reason)
	if err != nil {
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return self.NewError(self.DiagUnavailable, "wake adapter closed", self.ErrUnavailable)
	}
	if _, dup := a.seen[dedupKey]; dup {
		return nil
	}
	if a.cfg.MaxEmits > 0 && a.emitted >= a.cfg.MaxEmits {
		return self.NewError(self.DiagBudgetExceeded, "wake adapter maxEmits reached", self.ErrBudgetExceeded)
	}
	if len(a.seen) >= a.cfg.MaxTrackedKeys {
		// Bounded dedup set: fail closed rather than silently dropping dedup history.
		return self.NewError(self.DiagBudgetExceeded, "wake adapter dedup table full", self.ErrBudgetExceeded)
	}
	if err := a.cfg.Emitter.EmitEvent(ctx, cloneEvent(ev), slices.Clone(raw)); err != nil {
		return self.NewError(self.DiagOutcomeUncertain, "wake emission failed", err)
	}
	a.seen[dedupKey] = struct{}{}
	a.emitted++
	return nil
}

func validBoundedPrintable(s string, maxLen int) bool {
	if s == "" || len(s) > maxLen || strings.TrimSpace(s) != s || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func (a *Adapter) buildEnvelope(subject self.Subject, dedupKey, reason string) (evcontract.Event, []byte, error) {
	idSum := sha256.Sum256([]byte("sui.wake.id/v1\x00" + a.cfg.Namespace + "\x00" + a.cfg.EventType + "\x00" + subject.Key() + "\x00" + dedupKey))
	corrSum := sha256.Sum256([]byte("sui.wake.corr/v1\x00" + a.cfg.Namespace + "\x00" + subject.Key() + "\x00" + dedupKey))
	ev := evcontract.Event{
		Schema:      evcontract.SchemaEventV1,
		Namespace:   a.cfg.Namespace,
		Source:      a.cfg.Source,
		ID:          "wake-" + hex.EncodeToString(idSum[:16]),
		Type:        a.cfg.EventType,
		Subject:     subject.ID,
		OccurredAt:  evcontract.FormatUTC(a.cfg.Clock().UTC()),
		Correlation: "corr-" + hex.EncodeToString(corrSum[:16]),
		Data: map[string]any{
			"advisory":        true,
			"dedup_key":       dedupKey,
			"no_self_trigger": true,
			"reason":          reason,
			"subject_key":     subject.Key(),
			"tenant":          subject.Tenant,
		},
	}
	if err := evcontract.ValidateEvent(ev); err != nil {
		return evcontract.Event{}, nil, self.NewError(self.DiagIncompatible, "invalid eventum.event/v1 wake envelope", err)
	}
	raw, err := evcontract.CanonicalizeValue(ev)
	if err != nil {
		return evcontract.Event{}, nil, self.NewError(self.DiagIncompatible, "canonicalize wake envelope failed", err)
	}
	if _, err := evcontract.DecodeEvent(raw); err != nil {
		return evcontract.Event{}, nil, self.NewError(self.DiagIncompatible, "wake envelope round-trip failed", err)
	}
	return ev, raw, nil
}

// EmittedCount returns the number of successfully emitted wake envelopes.
func (a *Adapter) EmittedCount() int {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.emitted
}

// Close marks the adapter closed so subsequent RequestWake calls fail closed.
func (a *Adapter) Close() error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
	return nil
}

func cloneEvent(ev evcontract.Event) evcontract.Event {
	if ev.Data != nil {
		ev.Data = maps.Clone(ev.Data)
	}
	return ev
}

// RecordedEvent captures one emitted eventum.event/v1 envelope and its raw
// canonical JSON bytes.
type RecordedEvent struct {
	Event         evcontract.Event
	CanonicalJSON []byte
}

// MemoryEmitter is a concurrency-safe, bounded offline EventEmitter for tests
// and local composition without a live Eventum daemon.
type MemoryEmitter struct {
	mu        sync.Mutex
	maxEvents int
	events    []RecordedEvent
}

// NewMemoryEmitter constructs a bounded MemoryEmitter (default cap 1024 when <= 0).
func NewMemoryEmitter(maxEvents int) *MemoryEmitter {
	if maxEvents <= 0 || maxEvents > MaxTrackedKeysCeiling {
		maxEvents = DefaultMaxTrackedKeys
	}
	return &MemoryEmitter{maxEvents: maxEvents}
}

// EmitEvent strictly validates canonicalJSON via eventum/contract.DecodeEvent
// and appends a deep copy to the bounded buffer.
func (m *MemoryEmitter) EmitEvent(ctx context.Context, _ evcontract.Event, canonicalJSON []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	decoded, err := evcontract.DecodeEvent(canonicalJSON)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.events) >= m.maxEvents {
		return self.ErrBudgetExceeded
	}
	m.events = append(m.events, RecordedEvent{
		Event:         cloneEvent(decoded),
		CanonicalJSON: slices.Clone(canonicalJSON),
	})
	return nil
}

// Events returns deep copies of all recorded wake envelopes in emission order.
func (m *MemoryEmitter) Events() []RecordedEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]RecordedEvent, len(m.events))
	for i, rec := range m.events {
		out[i] = RecordedEvent{
			Event:         cloneEvent(rec.Event),
			CanonicalJSON: slices.Clone(rec.CanonicalJSON),
		}
	}
	return out
}
