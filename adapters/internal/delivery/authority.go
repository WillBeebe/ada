package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
)

const (
	// AuthorityEnvelopeSchemaV1 identifies the validated dual-veto request envelope schema.
	AuthorityEnvelopeSchemaV1 = "ada.authority.envelope/v1"
	// MaxAuthorityEnvelopeBytes bounds serialized dual-veto authority envelopes (64 KiB).
	MaxAuthorityEnvelopeBytes int64 = 64 << 10
	// MaxAuthorityReasonBytes bounds preserved refusal, hold, and abstention reasons.
	MaxAuthorityReasonBytes = 512
	// MaxAuthorityTokenBytes bounds namespace, principal, purpose, and identifier tokens.
	MaxAuthorityTokenBytes = 256
)

var (
	// ErrRuntimeAuthorityDenied indicates Nectere runtime authority refused dispatch prior to mutation.
	ErrRuntimeAuthorityDenied = errors.New("delivery: runtime authority refused dispatch")
	// ErrRuntimeAuthorityUnavailable indicates runtime authority is missing, offline, or stale.
	ErrRuntimeAuthorityUnavailable = errors.New("delivery: runtime authority missing or stale")
	// ErrInvalidAuthorityEnvelope indicates an envelope failed namespace, schema, principal, purpose, generation, or size validation.
	ErrInvalidAuthorityEnvelope = errors.New("delivery: invalid authority envelope")
	// ErrInvalidDutyType indicates a blank or unrecognized DutyType was supplied.
	ErrInvalidDutyType = errors.New("delivery: invalid duty type")
	// ErrTargetMismatch indicates an authority target or envelope disagrees with the actual canonical slot repair request.
	ErrTargetMismatch = errors.New("delivery: authority target does not match planned slot")
	// ErrAuthorityOwnershipFenced indicates an attempted unilateral ownership transfer or issuer mismatch.
	ErrAuthorityOwnershipFenced = errors.New("delivery: ownership fenced; unilateral transfer forbidden")
)

// AuthorityVerdict is a single side's assessment (Ada eligibility/budget or Nectere runtime authority).
type AuthorityVerdict string

const (
	VerdictAllow   AuthorityVerdict = "allow"
	VerdictRefuse  AuthorityVerdict = "refuse"
	VerdictMissing AuthorityVerdict = "missing"
	VerdictStale   AuthorityVerdict = "stale"
)

// DutyType distinguishes unadmitted admission from committed or in-flight duties.
type DutyType string

const (
	// DutyAdmission represents an unadmitted commitment admission (abstain on missing/stale).
	DutyAdmission DutyType = "admission"
	// DutyCommitted represents a committed/open duty prior to dispatch (hold on missing/stale).
	DutyCommitted DutyType = "committed"
	// DutyInFlight represents an in-flight or held duty with an active reservation (hold intact on missing/stale).
	DutyInFlight DutyType = "in_flight"
)

// Valid reports whether d is an explicit supported duty type (admission, committed, or in_flight).
func (d DutyType) Valid() bool {
	return d == DutyAdmission || d == DutyCommitted || d == DutyInFlight
}

// ValidateDutyType rejects blank or unrecognized duty types so callers must supply
// DutyAdmission, DutyCommitted, or DutyInFlight explicitly without defaulting to dispatch.
func ValidateDutyType(d DutyType) error {
	if !d.Valid() {
		return fmt.Errorf("%w: %q (want %q, %q, or %q)", ErrInvalidDutyType, d, DutyAdmission, DutyCommitted, DutyInFlight)
	}
	return nil
}

// VetoOutcome is the combined 5-row dual-veto matrix result.
type VetoOutcome string

const (
	VetoAllow   VetoOutcome = "allow"
	VetoRefuse  VetoOutcome = "refuse"
	VetoHold    VetoOutcome = "hold"
	VetoAbstain VetoOutcome = "abstain"
)

// Row identifiers matching the 5-row dual-veto matrix in HOSTS.md.
const (
	VetoRowAllowAllow          = "allow_x_allow"
	VetoRowRefuseAllow         = "refuse_x_allow"
	VetoRowAllowRefuse         = "allow_x_refuse"
	VetoRowRefuseRefuse        = "refuse_x_refuse"
	VetoRowMissingOrStaleByAny = "missing_or_stale_x_any"
)

// SideAssessment captures one independent authority's verdict, reason, and freshness metadata.
type SideAssessment struct {
	Verdict    AuthorityVerdict `json:"verdict"`
	Reason     string           `json:"reason,omitempty"`
	ObservedAt time.Time        `json:"observedAt,omitempty"`
	ExpiresAt  time.Time        `json:"expiresAt,omitempty"`
	MaxAge     time.Duration    `json:"maxAge,omitempty"`
	SourceRef  string           `json:"sourceRef,omitempty"`
}

// AuthorityEnvelope carries only minimal validated identifiers, scope, generation, digest, and size
// across the adapter authority boundary (never prompts, transcripts, credentials, or file paths).
type AuthorityEnvelope struct {
	Namespace          string `json:"namespace"`
	Schema             string `json:"schema"`
	Principal          string `json:"principal"`
	Purpose            string `json:"purpose"`
	Generation         uint64 `json:"generation"`
	ExpectedGeneration uint64 `json:"expectedGeneration,omitempty"`
	SwarmID            string `json:"swarmId,omitempty"`
	OperationID        string `json:"operationId,omitempty"`
	SlotID             string `json:"slotId,omitempty"`
	Label              string `json:"label,omitempty"`
	PayloadSize        int64  `json:"payloadSize"`
	MaxSize            int64  `json:"maxSize,omitempty"`
	Digest             string `json:"digest,omitempty"`
	OwnerIssuer        string `json:"ownerIssuer,omitempty"`
	OwnerEpoch         uint64 `json:"ownerEpoch,omitempty"`
}

// ScopeKey returns an injective tenant-isolated key so distinct tenants using the
// same local label or containing delimiter characters remain strictly distinct.
func (e AuthorityEnvelope) ScopeKey() string {
	return strings.Join([]string{
		escapeAuthorityComponent(e.Namespace),
		escapeAuthorityComponent(e.SwarmID),
		escapeAuthorityComponent(e.Label),
		escapeAuthorityComponent(e.SlotID),
		escapeAuthorityComponent(e.OperationID),
	}, "|")
}

func escapeAuthorityComponent(s string) string {
	s = strings.ReplaceAll(s, "%", "%25")
	s = strings.ReplaceAll(s, "|", "%7C")
	s = strings.ReplaceAll(s, ":", "%3A")
	return strings.ReplaceAll(s, "/", "%2F")
}

// AuthorityRequest is passed to a read-only RuntimeAuthority checker before any dispatch or mutation.
type AuthorityRequest struct {
	OperationID string                             `json:"operationId"`
	Envelope    AuthorityEnvelope                  `json:"envelope"`
	Repair      evnectere.RepairPendingSlotRequest `json:"repair"`
	SlotStatus  string                             `json:"slotStatus,omitempty"`
	MaxCost     int64                              `json:"maxCost,omitempty"`
}

// RuntimeAuthority evaluates Nectere runtime authority without mutating downstream state.
type RuntimeAuthority interface {
	CheckAuthority(ctx context.Context, req AuthorityRequest) SideAssessment
}

// RuntimeAuthorityFunc adapts a pure or read-only function to RuntimeAuthority.
type RuntimeAuthorityFunc func(ctx context.Context, req AuthorityRequest) SideAssessment

// CheckAuthority invokes f (failing closed with VerdictMissing when f is nil).
func (f RuntimeAuthorityFunc) CheckAuthority(ctx context.Context, req AuthorityRequest) SideAssessment {
	if f == nil {
		return SideAssessment{Verdict: VerdictMissing, Reason: "runtime_authority_not_configured"}
	}
	return f(ctx, req)
}

// DualVetoDecision records the deterministic evaluation and execution outcome of the dual-veto matrix.
type DualVetoDecision struct {
	Row             string           `json:"row"`
	Duty            DutyType         `json:"duty"`
	Outcome         VetoOutcome      `json:"outcome"`
	Allowed         bool             `json:"allowed"`
	Dispatched      bool             `json:"dispatched"`
	KeepReservation bool             `json:"keepReservation"`
	AdaVerdict      AuthorityVerdict `json:"adaVerdict"`
	RuntimeVerdict  AuthorityVerdict `json:"runtimeVerdict"`
	AdaReason       string           `json:"adaReason,omitempty"`
	RuntimeReason   string           `json:"runtimeReason,omitempty"`
	RetainedReasons []string         `json:"retainedReasons,omitempty"`
	CombinedReason  string           `json:"combinedReason"`
	OperationID     string           `json:"operationId,omitempty"`
	SlotStatus      string           `json:"slotStatus,omitempty"`
	ReceiptRef      string           `json:"receiptRef,omitempty"`
	ScopeKey        string           `json:"scopeKey,omitempty"`
	EvaluatedAt     time.Time        `json:"evaluatedAt,omitempty"`
}

// AuthorityError is returned when a pre-dispatch authority guard blocks Send before mutation.
type AuthorityError struct {
	Decision SideAssessment
	Ada      *SideAssessment
	Veto     *DualVetoDecision
}

// NewAuthorityError wraps dec in an AuthorityError whose Unwrap matches
// ErrRuntimeAuthorityDenied (for refusal) or ErrRuntimeAuthorityUnavailable (otherwise).
func NewAuthorityError(dec SideAssessment) *AuthorityError {
	return &AuthorityError{Decision: dec}
}

func (e *AuthorityError) isDenied() bool {
	if e == nil {
		return false
	}
	if e.Veto != nil {
		return e.Veto.Outcome == VetoRefuse
	}
	return e.Decision.Verdict == VerdictRefuse
}

func (e *AuthorityError) Error() string {
	if e == nil {
		return ErrRuntimeAuthorityUnavailable.Error()
	}
	base := ErrRuntimeAuthorityUnavailable.Error()
	if e.isDenied() {
		base = ErrRuntimeAuthorityDenied.Error()
	}
	if e.Veto != nil && (e.Decision.Verdict == VerdictAllow || (e.Veto.Outcome == VetoHold && e.Decision.Verdict == VerdictRefuse)) {
		if reason := SanitizeReason(e.Veto.CombinedReason, ""); reason != "" {
			return fmt.Sprintf("%s (%s): %s", base, e.Veto.Outcome, reason)
		}
		return fmt.Sprintf("%s (%s)", base, e.Veto.Outcome)
	}
	if reason := SanitizeReason(e.Decision.Reason, ""); reason != "" {
		return fmt.Sprintf("%s (%s): %s", base, e.Decision.Verdict, reason)
	}
	return fmt.Sprintf("%s (%s)", base, e.Decision.Verdict)
}

// Unwrap exposes ErrRuntimeAuthorityDenied or ErrRuntimeAuthorityUnavailable.
func (e *AuthorityError) Unwrap() error {
	if e.isDenied() {
		return ErrRuntimeAuthorityDenied
	}
	return ErrRuntimeAuthorityUnavailable
}

// ValidateIssuer returns defaultVal when issuer is empty, or validates issuer has
// no surrounding whitespace, control characters, path separators, or excessive length.
func ValidateIssuer(issuer, defaultVal string) (string, error) {
	if issuer == "" {
		return defaultVal, nil
	}
	if err := validateAuthorityToken("issuer", issuer, true); err != nil {
		return "", err
	}
	return issuer, nil
}

// ValidateNamespace validates an optional tenant namespace token (empty returns nil).
func ValidateNamespace(ns string) error {
	if ns == "" {
		return nil
	}
	return validateAuthorityToken("namespace", ns, true)
}

// ValidateAuthorityEnvelope enforces namespace, schema, principal, purpose, generation,
// and payload/envelope size bounds before any authority evaluation or dispatch.
func ValidateAuthorityEnvelope(env AuthorityEnvelope) error {
	if err := validateAuthorityToken("namespace", env.Namespace, true); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidAuthorityEnvelope, err)
	}
	if env.Schema != AuthorityEnvelopeSchemaV1 {
		return fmt.Errorf("%w: unsupported schema %q (want %q)", ErrInvalidAuthorityEnvelope, env.Schema, AuthorityEnvelopeSchemaV1)
	}
	if err := validateAuthorityToken("principal", env.Principal, false); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidAuthorityEnvelope, err)
	}
	if err := validateAuthorityToken("purpose", env.Purpose, false); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidAuthorityEnvelope, err)
	}
	if env.Generation == 0 {
		return fmt.Errorf("%w: generation must be >= 1", ErrInvalidAuthorityEnvelope)
	}
	if env.ExpectedGeneration > 0 && env.Generation != env.ExpectedGeneration {
		return fmt.Errorf("%w: generation %d does not match expected %d", ErrInvalidAuthorityEnvelope, env.Generation, env.ExpectedGeneration)
	}
	if env.PayloadSize < 0 {
		return fmt.Errorf("%w: negative payload size %d", ErrInvalidAuthorityEnvelope, env.PayloadSize)
	}
	limit := env.MaxSize
	if limit < 0 {
		return fmt.Errorf("%w: negative max size %d", ErrInvalidAuthorityEnvelope, env.MaxSize)
	}
	if limit == 0 {
		limit = MaxAuthorityEnvelopeBytes
	}
	if limit > DefaultMaxPayloadBytes {
		limit = DefaultMaxPayloadBytes
	}
	if env.PayloadSize > limit {
		return fmt.Errorf("%w: payload size %d exceeds max %d", ErrInvalidAuthorityEnvelope, env.PayloadSize, limit)
	}
	for _, opt := range []struct {
		name string
		val  string
	}{
		{"swarmId", env.SwarmID},
		{"operationId", env.OperationID},
		{"slotId", env.SlotID},
		{"label", env.Label},
		{"digest", env.Digest},
	} {
		if opt.val == "" {
			continue
		}
		if err := validateAuthorityToken(opt.name, opt.val, false); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidAuthorityEnvelope, err)
		}
	}
	if env.OwnerIssuer != "" {
		if err := validateAuthorityToken("ownerIssuer", env.OwnerIssuer, true); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidAuthorityEnvelope, err)
		}
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("%w: marshal envelope: %v", ErrInvalidAuthorityEnvelope, err)
	}
	if int64(len(raw)) > MaxAuthorityEnvelopeBytes {
		return fmt.Errorf("%w: encoded envelope %d exceeds %d bytes", ErrInvalidAuthorityEnvelope, len(raw), MaxAuthorityEnvelopeBytes)
	}
	return nil
}

func validateAuthorityToken(name, val string, forbidPathSep bool) error {
	if !utf8.ValidString(val) {
		return fmt.Errorf("%s is not valid UTF-8", name)
	}
	trimmed := strings.TrimSpace(val)
	if trimmed == "" || trimmed != val {
		return fmt.Errorf("%s must not be blank or have surrounding whitespace", name)
	}
	if len(val) > MaxAuthorityTokenBytes {
		return fmt.Errorf("%s exceeds %d bytes", name, MaxAuthorityTokenBytes)
	}
	for _, r := range val {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%s contains whitespace or control character", name)
		}
		if forbidPathSep && (r == '/' || r == '\\') {
			return fmt.Errorf("%s contains forbidden path separator", name)
		}
	}
	return nil
}

// SanitizeReason strips control characters, redacts accidental bearer tokens,
// and bounds the returned string to MaxAuthorityReasonBytes on a UTF-8 rune boundary.
func SanitizeReason(raw, fallback string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	var b strings.Builder
	b.Grow(min(len(trimmed), MaxAuthorityReasonBytes))
	for _, r := range trimmed {
		if unicode.IsControl(r) {
			b.WriteByte(' ')
			continue
		}
		b.WriteRune(r)
	}
	cleaned := strings.Join(strings.Fields(b.String()), " ")
	if cleaned == "" {
		return fallback
	}
	cleaned = redactCredentials(cleaned)
	if len(cleaned) <= MaxAuthorityReasonBytes {
		return cleaned
	}
	var out strings.Builder
	for _, r := range cleaned {
		rl := utf8.RuneLen(r)
		if rl < 0 || out.Len()+rl > MaxAuthorityReasonBytes {
			break
		}
		out.WriteRune(r)
	}
	if out.Len() == 0 {
		return fallback
	}
	return out.String()
}

// asciiLower folds only ASCII A-Z to a-z so byte length and every byte offset
// match s 1:1 (unlike strings.ToLower, which changes byte length for runes such
// as U+212A 'K' and U+0130 'İ').
func asciiLower(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			if b.Len() == 0 {
				b.Grow(len(s))
				b.WriteString(s[:i])
			}
			b.WriteByte(c + ('a' - 'A'))
		} else if b.Len() > 0 {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return s
	}
	return b.String()
}

func isASCIIAlpha(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isQuoteStart(s string, i int) bool {
	if i >= len(s) {
		return false
	}
	if s[i] == '"' || s[i] == '\'' || s[i] == '`' {
		return true
	}
	return s[i] == '\\' && i+1 < len(s) && (s[i+1] == '"' || s[i+1] == '\'')
}

func advanceBearerSep(lower string, j int) int {
	if j >= len(lower) {
		return -1
	}
	if lower[j] == ' ' {
		j++
		if j < len(lower) && (lower[j] == ':' || lower[j] == '=') {
			j++
			if j < len(lower) && lower[j] == ' ' {
				j++
			}
		}
		return j
	}
	if lower[j] == ':' || lower[j] == '=' {
		j++
		if j < len(lower) && lower[j] == ' ' {
			j++
		}
		return j
	}
	if isQuoteStart(lower, j) {
		return j
	}
	return -1
}

func skipKVSep(lower string, j int) int {
	if j < len(lower) && lower[j] == ' ' {
		j++
	}
	if j >= len(lower) || (lower[j] != ':' && lower[j] != '=') {
		return -1
	}
	j++
	if j < len(lower) && lower[j] == ' ' {
		j++
	}
	return j
}

var (
	credentialAuthSchemes = []string{"bearer", "basic", "token", "digest"}
	credentialKVMarkers   = []string{"credential", "password", "api_key", "api-key", "apikey", "passwd", "secret", "cookie", "token"}
)

func matchCredentialMarker(lower string, i int) (valStart int, isBearer bool, ok bool) {
	if i > 0 && isASCIIAlpha(lower[i-1]) {
		return 0, false, false
	}
	rest := lower[i:]
	if strings.HasPrefix(rest, "bearer") {
		if j := advanceBearerSep(lower, i+len("bearer")); j >= 0 {
			return j, true, true
		}
	}
	if strings.HasPrefix(rest, "authorization") {
		if j := skipKVSep(lower, i+len("authorization")); j >= 0 {
			for _, scheme := range credentialAuthSchemes {
				if strings.HasPrefix(lower[j:], scheme) {
					if k := advanceBearerSep(lower, j+len(scheme)); k >= 0 {
						return k, scheme == "bearer", true
					}
				}
			}
			return j, false, true
		}
	}
	for _, marker := range credentialKVMarkers {
		if strings.HasPrefix(rest, marker) {
			if j := skipKVSep(lower, i+len(marker)); j >= 0 {
				return j, false, true
			}
		}
	}
	return 0, false, false
}

func isUnquotedValueDelim(s string, i int) bool {
	if s[i] == '\\' && i+1 < len(s) && (s[i+1] == '"' || s[i+1] == '\'') {
		return true
	}
	switch s[i] {
	case ' ', ',', ';', '"', '\'', '`', ')', ']', '}', '<', '>':
		return true
	default:
		return false
	}
}

func scanCredentialValueEnd(s, lower string, start int, isBearer bool) int {
	const redacted = "[redacted]"
	pos := start
	for {
		if pos >= len(s) {
			return pos
		}
		if strings.HasPrefix(s[pos:], redacted) {
			end := pos + len(redacted)
			for end < len(s) && !isUnquotedValueDelim(s, end) {
				end++
			}
			return end
		}
		if c := s[pos]; c == '"' || c == '\'' || c == '`' {
			j := pos + 1
			for j < len(s) {
				if s[j] == '\\' && j+1 < len(s) {
					j += 2
					continue
				}
				if s[j] == c {
					return j + 1
				}
				j++
			}
			return len(s)
		}
		if s[pos] == '\\' && pos+1 < len(s) && (s[pos+1] == '"' || s[pos+1] == '\'') {
			q := s[pos+1]
			j := pos + 2
			for j < len(s) {
				if s[j] == '\\' && j+1 < len(s) {
					if s[j+1] == q {
						return j + 2
					}
					j += 2
					continue
				}
				j++
			}
			return len(s)
		}
		j := pos
		for j < len(s) && !isUnquotedValueDelim(s, j) {
			j++
		}
		if isBearer && j > pos && lower[pos:j] == "bearer" && j < len(s) {
			if next := advanceBearerSep(lower, j); next >= 0 && next < len(s) {
				pos = next
				continue
			}
		}
		return j
	}
}

func redactCredentials(s string) string {
	lower := asciiLower(s)
	var b strings.Builder
	copied := 0
	for i := 0; i < len(s); {
		valStart, isBearer, ok := matchCredentialMarker(lower, i)
		if !ok {
			i++
			continue
		}
		if valStart >= len(s) {
			i = valStart
			continue
		}
		valEnd := scanCredentialValueEnd(s, lower, valStart, isBearer)
		if valEnd == valStart {
			i = valStart
			continue
		}
		if copied == 0 {
			b.Grow(len(s) + 16)
		}
		b.WriteString(s[copied:valStart])
		if valStart > 0 && isASCIIAlpha(s[valStart-1]) {
			b.WriteByte(' ')
		}
		b.WriteString("[redacted]")
		copied = valEnd
		i = valEnd
	}
	if copied == 0 {
		return s
	}
	b.WriteString(s[copied:])
	return b.String()
}

// EvaluateDualVeto evaluates the 5-row dual-veto matrix (HOSTS.md:108-115) strictly
// against the explicit evaluation instant now (never reading wall-clock time).
//
// Row precedence:
//  0. Blank or unknown duty type -> Hold (Allowed=false, KeepReservation=true), even if both sides allow.
//  1. Missing or stale on either side x Any -> Abstain (DutyAdmission) or Hold (DutyCommitted/DutyInFlight).
//  2. Refuse x Refuse -> Refuse, retaining BOTH observed reasons.
//  3. Refuse x Allow -> Refuse, retaining Ada's refusal reason.
//  4. Allow x Refuse -> Refuse, retaining Nectere runtime's refusal reason.
//  5. Allow x Allow (with valid duty) -> Allow (never inferred from missing/stale or blank duty).
func EvaluateDualVeto(duty DutyType, adaSide, runtimeSide SideAssessment, now time.Time) DualVetoDecision {
	normAda := normalizeSide("ada", adaSide, now)
	normRT := normalizeSide("runtime", runtimeSide, now)

	dec := DualVetoDecision{
		Duty:           duty,
		AdaVerdict:     normAda.Verdict,
		RuntimeVerdict: normRT.Verdict,
		AdaReason:      normAda.Reason,
		RuntimeReason:  normRT.Reason,
	}
	if !now.IsZero() {
		dec.EvaluatedAt = now.UTC()
	}

	if !duty.Valid() {
		dec.Row = VetoRowMissingOrStaleByAny
		dec.Allowed = false
		dec.Outcome = VetoHold
		dec.KeepReservation = true
		dec.RetainedReasons = []string{"invalid_duty", "ada:" + normAda.Reason, "runtime:" + normRT.Reason}
		dec.CombinedReason = strings.Join(dec.RetainedReasons, "; ")
		return dec
	}

	adaUncertain := normAda.Verdict == VerdictMissing || normAda.Verdict == VerdictStale
	rtUncertain := normRT.Verdict == VerdictMissing || normRT.Verdict == VerdictStale
	if adaUncertain || rtUncertain {
		dec.Row = VetoRowMissingOrStaleByAny
		dec.Allowed = false
		switch duty {
		case DutyAdmission:
			dec.Outcome = VetoAbstain
			dec.KeepReservation = false
		case DutyCommitted, DutyInFlight:
			dec.Outcome = VetoHold
			dec.KeepReservation = true
		default:
			dec.Outcome = VetoHold
			dec.KeepReservation = true
		}
		dec.RetainedReasons = []string{"ada:" + normAda.Reason, "runtime:" + normRT.Reason}
		dec.CombinedReason = strings.Join(dec.RetainedReasons, "; ")
		return dec
	}

	switch {
	case normAda.Verdict == VerdictRefuse && normRT.Verdict == VerdictRefuse:
		dec.Row = VetoRowRefuseRefuse
		dec.Outcome = VetoRefuse
		dec.RetainedReasons = []string{"ada:" + normAda.Reason, "runtime:" + normRT.Reason}
		dec.CombinedReason = strings.Join(dec.RetainedReasons, "; ")
	case normAda.Verdict == VerdictRefuse && normRT.Verdict == VerdictAllow:
		dec.Row = VetoRowRefuseAllow
		dec.Outcome = VetoRefuse
		dec.RetainedReasons = []string{"ada:" + normAda.Reason}
		dec.CombinedReason = "ada:" + normAda.Reason
	case normAda.Verdict == VerdictAllow && normRT.Verdict == VerdictRefuse:
		dec.Row = VetoRowAllowRefuse
		dec.Outcome = VetoRefuse
		dec.RetainedReasons = []string{"runtime:" + normRT.Reason}
		dec.CombinedReason = "runtime:" + normRT.Reason
	case normAda.Verdict == VerdictAllow && normRT.Verdict == VerdictAllow && duty.Valid():
		dec.Row = VetoRowAllowAllow
		dec.Outcome = VetoAllow
		dec.Allowed = true
		dec.CombinedReason = "allow"
	default:
		// Unreachable after normalizeSide, preserved for strict fail-closed defense.
		dec.Row = VetoRowMissingOrStaleByAny
		dec.Outcome = VetoHold
		dec.KeepReservation = true
		dec.RetainedReasons = []string{"ada:" + normAda.Reason, "runtime:" + normRT.Reason}
		dec.CombinedReason = strings.Join(dec.RetainedReasons, "; ")
	}
	return dec
}

func normalizeSide(side string, a SideAssessment, now time.Time) SideAssessment {
	out := a
	out.Reason = strings.TrimSpace(out.Reason)
	if out.Reason != "" {
		out.Reason = SanitizeReason(out.Reason, side+"_unspecified")
	}
	switch out.Verdict {
	case "", VerdictMissing:
		out.Verdict = VerdictMissing
		if out.Reason == "" {
			out.Reason = side + "_authority_missing"
		}
		return out
	case VerdictStale:
		out.Verdict = VerdictStale
		if out.Reason == "" {
			out.Reason = side + "_authority_stale"
		}
		return out
	case VerdictAllow, VerdictRefuse:
	default:
		out.Verdict = VerdictMissing
		out.Reason = SanitizeReason(side+"_authority_invalid_verdict:"+string(a.Verdict), side+"_authority_invalid_verdict")
		return out
	}
	if out.MaxAge < 0 {
		return markSideStale(out, side+"_authority_negative_max_age")
	}
	if !out.ExpiresAt.IsZero() {
		if now.IsZero() {
			return markSideStale(out, side+"_authority_missing_eval_time")
		}
		if !now.Before(out.ExpiresAt) {
			return markSideStale(out, side+"_authority_expired_at_boundary")
		}
	}
	if out.MaxAge > 0 {
		if out.ObservedAt.IsZero() {
			out.Verdict = VerdictMissing
			out.Reason = side + "_authority_missing_observed_at"
			return out
		}
		if now.IsZero() {
			return markSideStale(out, side+"_authority_missing_eval_time")
		}
		if now.Sub(out.ObservedAt) >= out.MaxAge {
			return markSideStale(out, side+"_authority_stale_at_boundary")
		}
	}
	if out.Verdict == VerdictRefuse && out.Reason == "" {
		out.Reason = side + "_refused_without_reason"
	}
	if out.Verdict == VerdictAllow && out.Reason == "" {
		out.Reason = side + "_allowed"
	}
	return out
}

func markSideStale(a SideAssessment, staleTag string) SideAssessment {
	prior := a.Reason
	wasRefuse := a.Verdict == VerdictRefuse
	a.Verdict = VerdictStale
	if wasRefuse && prior != "" {
		a.Reason = SanitizeReason(staleTag+":"+prior, staleTag)
		return a
	}
	a.Reason = staleTag
	return a
}

// PortAuthorityOptions configures a read-only ProbeReviewPortAuthority call.
type PortAuthorityOptions struct {
	Now                time.Time
	NowFn              func() time.Time
	MaxAge             time.Duration
	TaskName           string
	SlotID             string
	ExpectedEpoch      uint64
	ExpectedAssignment string
	RequireRepairCap   bool
}

// ProbeReviewPortAuthority queries an evnectere.ReviewPort using strictly read-only
// public methods (ReviewCapabilities and SnapshotReviews; never RepairPendingSlot).
// Auth denials (401/403) and blocked/revoked/mismatched slots return VerdictRefuse;
// offline/503/missing scopes or slots return VerdictMissing; expired snapshots return VerdictStale.
func ProbeReviewPortAuthority(ctx context.Context, port evnectere.ReviewPort, scope evnectere.ReviewScope, opts PortAuthorityOptions) SideAssessment {
	if port == nil {
		return SideAssessment{Verdict: VerdictMissing, Reason: "review_port_not_configured"}
	}
	if err := CheckContext(ctx); err != nil {
		return SideAssessment{Verdict: VerdictMissing, Reason: SanitizeReason("runtime_context:"+err.Error(), "runtime_context_canceled")}
	}
	if err := scope.Validate(); err != nil {
		return SideAssessment{Verdict: VerdictRefuse, Reason: SanitizeReason("runtime_invalid_scope:"+err.Error(), "runtime_invalid_scope")}
	}
	if opts.RequireRepairCap {
		caps, err := port.ReviewCapabilities(ctx)
		if err != nil {
			if IsAuthError(err) {
				return SideAssessment{Verdict: VerdictRefuse, Reason: SanitizeReason("runtime_auth_denied:"+err.Error(), "runtime_auth_denied")}
			}
			return SideAssessment{Verdict: VerdictMissing, Reason: SanitizeReason("runtime_unavailable:"+err.Error(), "runtime_unavailable")}
		}
		if caps.ShadowModeOnly {
			return SideAssessment{Verdict: VerdictRefuse, Reason: "runtime_shadow_mode_only"}
		}
		if !caps.CanRepair() {
			why := strings.TrimSpace(caps.UnavailableReasons["conditional_repair"])
			if why == "" {
				why = "runtime_repair_capability_disabled"
			} else {
				why = "runtime_repair_capability_disabled:" + why
			}
			return SideAssessment{Verdict: VerdictRefuse, Reason: SanitizeReason(why, "runtime_repair_capability_disabled")}
		}
	}

	snap, err := port.SnapshotReviews(ctx, scope)
	if err != nil {
		if IsAuthError(err) {
			return SideAssessment{Verdict: VerdictRefuse, Reason: SanitizeReason("runtime_auth_denied:"+err.Error(), "runtime_auth_denied")}
		}
		if errors.Is(err, ErrNotFound) || contract.IsReason(err, contract.ReasonNotFound) {
			return SideAssessment{Verdict: VerdictMissing, Reason: SanitizeReason("runtime_scope_not_found:"+err.Error(), "runtime_scope_not_found")}
		}
		return SideAssessment{Verdict: VerdictMissing, Reason: SanitizeReason("runtime_unavailable:"+err.Error(), "runtime_unavailable")}
	}

	observed := snap.CapturedAt
	srcRef := string(snap.HighWaterCursor)
	if opts.MaxAge < 0 {
		return SideAssessment{Verdict: VerdictStale, Reason: "runtime_negative_max_age", ObservedAt: observed, SourceRef: srcRef}
	}
	if opts.MaxAge > 0 {
		if observed.IsZero() {
			return SideAssessment{Verdict: VerdictMissing, Reason: "runtime_snapshot_missing_timestamp", SourceRef: srcRef}
		}
		evalNow := opts.Now
		if opts.NowFn != nil {
			if cur := opts.NowFn().UTC(); !cur.IsZero() && (evalNow.IsZero() || cur.After(evalNow)) {
				evalNow = cur
			}
		}
		if evalNow.IsZero() {
			return SideAssessment{Verdict: VerdictStale, Reason: "runtime_missing_eval_time", ObservedAt: observed, MaxAge: opts.MaxAge, SourceRef: srcRef}
		}
		if evalNow.Sub(observed) >= opts.MaxAge {
			return SideAssessment{Verdict: VerdictStale, Reason: "runtime_snapshot_stale_at_boundary", ObservedAt: observed, MaxAge: opts.MaxAge, SourceRef: srcRef}
		}
	}

	wantTask := strings.TrimSpace(opts.TaskName)
	wantSlot := strings.TrimSpace(opts.SlotID)
	if wantTask == "" && wantSlot == "" {
		return SideAssessment{
			Verdict:    VerdictAllow,
			Reason:     "runtime_scope_authorized",
			ObservedAt: observed,
			MaxAge:     opts.MaxAge,
			SourceRef:  srcRef,
		}
	}

	var matched *evnectere.ReviewSlotProjection
	for i := range snap.Slots {
		sl := &snap.Slots[i]
		if wantTask != "" && sl.Subject.TaskName != wantTask {
			continue
		}
		if wantSlot != "" && sl.Slot.SlotID != wantSlot {
			continue
		}
		matched = sl
		break
	}
	if matched == nil {
		return SideAssessment{
			Verdict:    VerdictMissing,
			Reason:     "runtime_slot_not_found",
			ObservedAt: observed,
			MaxAge:     opts.MaxAge,
			SourceRef:  srcRef,
		}
	}

	switch matched.Status {
	case evnectere.SlotBlocked, evnectere.SlotDissentHeld, evnectere.SlotRevoked, evnectere.SlotSuperseded:
		why := strings.TrimSpace(matched.BlockedReason)
		if why == "" {
			why = "runtime_slot_" + string(matched.Status)
		}
		return SideAssessment{
			Verdict:    VerdictRefuse,
			Reason:     SanitizeReason(why, "runtime_slot_blocked"),
			ObservedAt: observed,
			SourceRef:  srcRef,
		}
	case evnectere.SlotFilled, evnectere.SlotSettled:
		return SideAssessment{
			Verdict:    VerdictRefuse,
			Reason:     "runtime_slot_already_" + string(matched.Status),
			ObservedAt: observed,
			SourceRef:  srcRef,
		}
	case evnectere.SlotPending:
		if why := strings.TrimSpace(matched.BlockedReason); why != "" {
			return SideAssessment{
				Verdict:    VerdictRefuse,
				Reason:     SanitizeReason(why, "runtime_slot_blocked"),
				ObservedAt: observed,
				SourceRef:  srcRef,
			}
		}
		if opts.ExpectedEpoch > 0 && matched.Epoch != opts.ExpectedEpoch {
			return SideAssessment{
				Verdict:    VerdictRefuse,
				Reason:     fmt.Sprintf("runtime_epoch_mismatch:got=%d,want=%d", matched.Epoch, opts.ExpectedEpoch),
				ObservedAt: observed,
				SourceRef:  srcRef,
			}
		}
		if wantAssign := strings.TrimSpace(opts.ExpectedAssignment); wantAssign != "" {
			gotAssign := ""
			if matched.CurrentAssignment != nil {
				gotAssign = strings.TrimSpace(matched.CurrentAssignment.AssignmentID)
			}
			if gotAssign != wantAssign {
				return SideAssessment{
					Verdict:    VerdictRefuse,
					Reason:     "runtime_assignment_mismatch",
					ObservedAt: observed,
					SourceRef:  srcRef,
				}
			}
		}
		return SideAssessment{
			Verdict:    VerdictAllow,
			Reason:     "runtime_slot_eligible",
			ObservedAt: observed,
			MaxAge:     opts.MaxAge,
			SourceRef:  srcRef,
		}
	default:
		return SideAssessment{
			Verdict:    VerdictMissing,
			Reason:     SanitizeReason("runtime_slot_unknown_status:"+string(matched.Status), "runtime_slot_unknown_status"),
			ObservedAt: observed,
			SourceRef:  srcRef,
		}
	}
}

// SameRepairTarget reports whether two validated repair requests share the exact
// canonical digest, scope, effect key, and caller principal (ignoring RequestedAt).
func SameRepairTarget(a evnectere.RepairPendingSlotRequest, digA string, b evnectere.RepairPendingSlotRequest, digB string) bool {
	return digA != "" && digA == digB &&
		a.Scope == b.Scope &&
		strings.TrimSpace(a.EffectKey) == strings.TrimSpace(b.EffectKey) &&
		strings.TrimSpace(a.RequestedBy) == strings.TrimSpace(b.RequestedBy)
}

// CombineSideAssessments intersects two assessments for the same side so neither can
// weaken the other: missing/stale dominates refuse/allow, refuse dominates allow, and
// dual allows preserve the stricter expiry/age bound.
func CombineSideAssessments(side string, a, b SideAssessment, now time.Time) SideAssessment {
	na := normalizeSide(side, a, now)
	nb := normalizeSide(side, b, now)
	join := func(x, y string) string {
		if x == "" {
			return y
		}
		if y == "" || y == x {
			return x
		}
		return SanitizeReason(x+"; "+y, x)
	}
	aUnc := na.Verdict == VerdictMissing || na.Verdict == VerdictStale
	bUnc := nb.Verdict == VerdictMissing || nb.Verdict == VerdictStale
	switch {
	case aUnc && bUnc:
		v := VerdictMissing
		if na.Verdict == VerdictStale || nb.Verdict == VerdictStale {
			v = VerdictStale
		}
		return SideAssessment{Verdict: v, Reason: join(na.Reason, nb.Reason)}
	case aUnc:
		if nb.Verdict == VerdictRefuse {
			na.Reason = join(na.Reason, nb.Reason)
		}
		return na
	case bUnc:
		if na.Verdict == VerdictRefuse {
			nb.Reason = join(nb.Reason, na.Reason)
		}
		return nb
	case na.Verdict == VerdictRefuse && nb.Verdict == VerdictRefuse:
		return SideAssessment{Verdict: VerdictRefuse, Reason: join(na.Reason, nb.Reason)}
	case na.Verdict == VerdictRefuse:
		return na
	case nb.Verdict == VerdictRefuse:
		return nb
	default:
		out := na
		if out.Reason == side+"_allowed" && nb.Reason != "" {
			out.Reason = nb.Reason
		}
		if !nb.ExpiresAt.IsZero() && (out.ExpiresAt.IsZero() || nb.ExpiresAt.Before(out.ExpiresAt)) {
			out.ExpiresAt = nb.ExpiresAt
		}
		if nb.MaxAge > 0 {
			if out.MaxAge == 0 || nb.ObservedAt.Add(nb.MaxAge).Before(out.ObservedAt.Add(out.MaxAge)) {
				out.ObservedAt = nb.ObservedAt
				out.MaxAge = nb.MaxAge
			}
		}
		return out
	}
}

// IntersectAuthorities returns a RuntimeAuthority enforcing both a and b when both are
// non-nil (never allowing a per-request checker to bypass a configured receiver checker,
// or vice versa). Identical non-nil pointers of the same non-zero-sized concrete type are
// evaluated once; all value types (including structs containing uncomparable interface
// fields such as slices, maps, or functions), zero-sized pointers, typed-nil pointers, and
// function closures are always evaluated separately without interface equality checks.
func IntersectAuthorities(a, b RuntimeAuthority, nowFn func() time.Time) RuntimeAuthority {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if va, vb := reflect.ValueOf(a), reflect.ValueOf(b); va.Kind() == reflect.Pointer && vb.Kind() == reflect.Pointer &&
		va.Type() == vb.Type() && va.Type().Elem().Size() > 0 && va.Pointer() != 0 && va.Pointer() == vb.Pointer() {
		return a
	}
	return RuntimeAuthorityFunc(func(ctx context.Context, req AuthorityRequest) SideAssessment {
		sa := a.CheckAuthority(ctx, req)
		sb := b.CheckAuthority(ctx, req)
		var now time.Time
		if nowFn != nil {
			now = nowFn()
		}
		return CombineSideAssessments("runtime", sa, sb, now)
	})
}

// ClampAssessmentExpiry tightens side.ExpiresAt to expiresAt when expiresAt is non-zero
// and earlier than side.ExpiresAt (or side.ExpiresAt is zero).
func ClampAssessmentExpiry(side SideAssessment, expiresAt time.Time) SideAssessment {
	if !expiresAt.IsZero() && (side.ExpiresAt.IsZero() || expiresAt.Before(side.ExpiresAt)) {
		side.ExpiresAt = expiresAt
	}
	return side
}

// FormatVetoReceiptRef builds a deterministic, redacted reference token for a pre-dispatch refusal.
func FormatVetoReceiptRef(prefix, opID, reason string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(strings.TrimSpace(opID)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(SanitizeReason(reason, "veto")))
	return prefix + hex.EncodeToString(h.Sum(nil))[:16]
}
