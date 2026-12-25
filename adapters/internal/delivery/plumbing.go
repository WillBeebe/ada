package delivery

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/mater/memory"
)

const maxSanitizedTokenLen = 120

// ExecutionCounter provides lock-free race-safe execution counting for adapter receivers.
type ExecutionCounter struct {
	n atomic.Int64
}

// Inc increments the execution counter and returns the new value.
func (c *ExecutionCounter) Inc() int64 {
	return c.n.Add(1)
}

// Load returns the current execution count.
func (c *ExecutionCounter) Load() int64 {
	return c.n.Load()
}

// Reset resets the counter to zero.
func (c *ExecutionCounter) Reset() {
	c.n.Store(0)
}

// CheckContext verifies ctx is non-nil and active; canceled or expired contexts wrap ErrContextCanceled.
func CheckContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrContextCanceled)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrContextCanceled, err)
	}
	return nil
}

// NormalizeOperationID trims leading/trailing whitespace and rejects empty operation IDs.
func NormalizeOperationID(opID string) (string, error) {
	trimmed := strings.TrimSpace(opID)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty operation_id", ErrInvalidPayload)
	}
	return trimmed, nil
}

// CheckOperation validates context and extracts a normalized non-empty OperationID.
func CheckOperation(ctx context.Context, opID string) (string, error) {
	if err := CheckContext(ctx); err != nil {
		return "", err
	}
	return NormalizeOperationID(opID)
}

// ClampCost applies Ada adapter cost bounds uniformly:
//   - maxCost <= 0 falls back to defaultCost if positive, else 0;
//   - positive maxCost bounds defaultCost when defaultCost <= 0 or defaultCost > maxCost.
func ClampCost(defaultCost, maxCost int64) int64 {
	if maxCost <= 0 {
		if defaultCost > 0 {
			return defaultCost
		}
		return 0
	}
	if defaultCost <= 0 || defaultCost > maxCost {
		return maxCost
	}
	return defaultCost
}

// ShortToken trims raw and caps its length to width, returning "none" when raw is empty.
func ShortToken(raw string, width int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "none"
	}
	if width > 0 && len(trimmed) > width {
		return trimmed[:width]
	}
	return trimmed
}

// SanitizeToken normalizes a protocol identifier to safe ASCII [A-Za-z0-9-_:.#], capped at 120 bytes,
// trimming leading/trailing "._" and falling back to fallback if empty.
func SanitizeToken(raw, fallback string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	var b strings.Builder
	b.Grow(min(len(trimmed), maxSanitizedTokenLen))
	for _, r := range trimmed {
		if b.Len() >= maxSanitizedTokenLen {
			break
		}
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
		case r == '-' || r == '_' || r == ':' || r == '.' || r == '#':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	cleaned := strings.Trim(b.String(), "._")
	if cleaned == "" {
		return fallback
	}
	return cleaned
}

// Receipt mirrors ada.DeliveryReceipt field-for-field so adapters convert via
// ada.DeliveryReceipt(delivery.BuildReceipt(spec)) without coupling delivery to root package ada.
type Receipt struct {
	OperationID string `json:"operationId"`
	ReceiptRef  string `json:"receiptRef"`
	ActualCost  int64  `json:"actualCost"`
	Applied     bool   `json:"applied"`
	Rejected    bool   `json:"rejected"`
	Pending     bool   `json:"pending"`
}

// ReceiptSpec describes adapter-specific formatting for a normalized delivery Receipt.
type ReceiptSpec struct {
	OperationID string
	Prefix      string
	Token       string
	TokenWidth  int
	Applied     bool
	Rejected    bool
	Pending     bool
	ActualCost  int64
}

// FormatReceiptRef formats prefix + ShortToken(token, width) while preserving adapter receipt prefixes.
func FormatReceiptRef(prefix, token string, width int) string {
	return prefix + ShortToken(token, width)
}

// BuildReceipt builds a Receipt with a trimmed OperationID and formatted ReceiptRef.
func BuildReceipt(spec ReceiptSpec) Receipt {
	return Receipt{
		OperationID: strings.TrimSpace(spec.OperationID),
		ReceiptRef:  FormatReceiptRef(spec.Prefix, spec.Token, spec.TokenWidth),
		ActualCost:  spec.ActualCost,
		Applied:     spec.Applied,
		Rejected:    spec.Rejected,
		Pending:     spec.Pending,
	}
}

// RepairRequestInput parameterizes shared evnectere.RepairPendingSlotRequest construction
// so Eventum and Nectere adapters retain distinct defaults and sanitization choices.
type RepairRequestInput struct {
	EffectKey                string
	SwarmID                  string
	DefaultSwarmID           string
	TaskName                 string
	DefaultTaskName          string
	GoalID                   string
	ProtocolID               string
	StageID                  string
	SlotID                   string
	DefaultSlotID            string
	Role                     string
	RequiredFamily           string
	PinnedReviewer           string
	PolicyAllowsSubstitution bool
	SubjectDigest            string
	ArtifactDigest           string
	SanitizeSubjectDigest    bool
	Generation               uint64
	Revision                 uint64
	ExpectedEpoch            uint64
	ExpectedAssignment       string
	DefaultExpectedAssign    string
	ReasonCode               string
	ReasonRef                string
	DefaultReasonRef         string
	CallerPrincipal          string
	RequestedBy              string
	RequestedAt              time.Time
}

// BuildRepairRequest constructs and validates a RepairPendingSlotRequest using NewRepairPendingSlotRequest.
func BuildRepairRequest(in RepairRequestInput) (evnectere.RepairPendingSlotRequest, error) {
	swarmID := SanitizeToken(firstNonEmpty(in.SwarmID, in.DefaultSwarmID), "swarm")
	taskName := SanitizeToken(firstNonEmpty(in.TaskName, in.DefaultTaskName, "task"), "task")
	slotID := SanitizeToken(firstNonEmpty(in.SlotID, in.DefaultSlotID, "slot-1"), "slot-1")
	expectedAssign := SanitizeToken(firstNonEmpty(in.ExpectedAssignment, in.DefaultExpectedAssign, "pending"), "pending")
	gen := in.Generation
	if gen == 0 {
		gen = 1
	}
	expectedEpoch := in.ExpectedEpoch
	if expectedEpoch == 0 {
		expectedEpoch = 1
	}
	subjectDigest := strings.TrimSpace(in.SubjectDigest)
	if in.SanitizeSubjectDigest && subjectDigest != "" {
		subjectDigest = SanitizeToken(subjectDigest, "digest")
	}
	reasonRef := strings.TrimSpace(firstNonEmpty(in.ReasonRef, in.DefaultReasonRef, "ada:delivery"))

	subject := evnectere.ReviewSubject{
		SwarmID:        swarmID,
		TaskName:       taskName,
		GoalID:         strings.TrimSpace(in.GoalID),
		ProtocolID:     strings.TrimSpace(in.ProtocolID),
		StageID:        strings.TrimSpace(in.StageID),
		SubjectDigest:  subjectDigest,
		ArtifactDigest: strings.TrimSpace(in.ArtifactDigest),
		Generation:     gen,
		Revision:       in.Revision,
	}
	slotRef := evnectere.ReviewSlotRef{
		SlotID:                   slotID,
		Role:                     strings.TrimSpace(in.Role),
		RequiredFamily:           strings.TrimSpace(in.RequiredFamily),
		PinnedReviewer:           strings.TrimSpace(in.PinnedReviewer),
		PolicyAllowsSubstitution: in.PolicyAllowsSubstitution,
	}
	req, err := evnectere.NewRepairPendingSlotRequest(
		strings.TrimSpace(in.EffectKey),
		subject,
		slotRef,
		expectedEpoch,
		expectedAssign,
		reasonRef,
	)
	if err != nil {
		return evnectere.RepairPendingSlotRequest{}, err
	}
	req.SubjectDigest = subjectDigest
	req.ReasonCode = strings.TrimSpace(in.ReasonCode)
	req.Scope.CallerPrincipal = strings.TrimSpace(in.CallerPrincipal)
	req.RequestedBy = strings.TrimSpace(in.RequestedBy)
	if !in.RequestedAt.IsZero() {
		req.RequestedAt = in.RequestedAt
	}
	if err := req.Validate(); err != nil {
		return evnectere.RepairPendingSlotRequest{}, err
	}
	return req, nil
}

// FilterIncremental returns records whose Seq exceeds cursor.HighWaterSeq or whose RecordKey is in cursor.OpenKeys.
// When cursor has zero HighWaterSeq and no OpenKeys, records is returned without filtering.
func FilterIncremental(records []memory.SourceRecord, cursor memory.PageCursor) []memory.SourceRecord {
	if cursor.HighWaterSeq == 0 && len(cursor.OpenKeys) == 0 {
		return records
	}
	openSet := make(map[string]struct{}, len(cursor.OpenKeys))
	for _, k := range cursor.OpenKeys {
		openSet[k] = struct{}{}
	}
	out := make([]memory.SourceRecord, 0, len(records))
	for _, rec := range records {
		if rec.Seq > cursor.HighWaterSeq {
			out = append(out, rec)
			continue
		}
		if _, isOpen := openSet[rec.RecordKey]; isOpen {
			out = append(out, rec)
		}
	}
	return out
}

// SlicePage returns a defensive paginated copy of records at [offset : offset+limit].
// Negative offset clamps to 0; limit <= 0 returns all remaining records from offset.
func SlicePage(records []memory.SourceRecord, offset, limit int, schema, readBoundary string) memory.SourcePage {
	total := len(records)
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return memory.SourcePage{
			Records:      []memory.SourceRecord{},
			NextOffset:   total,
			HasMore:      false,
			ReadBoundary: readBoundary,
			Schema:       schema,
		}
	}
	end := total
	if limit > 0 && limit < total-offset {
		end = offset + limit
	}
	page := make([]memory.SourceRecord, end-offset)
	copy(page, records[offset:end])
	return memory.SourcePage{
		Records:      page,
		NextOffset:   end,
		HasMore:      end < total,
		ReadBoundary: readBoundary,
		Schema:       schema,
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
