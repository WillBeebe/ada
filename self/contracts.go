package self

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Frozen v1 wire limits, defaults, and extension policy constants.
const (
	ExtensionPolicy           = "strict_v1_reject_unknown"
	PermissionRecheckRequired = "recheck_required"
	DimensionIrrelevant       = "irrelevant"
	DigestPrefixSHA256        = "sha256:"
	FacetCount                = 7
	ReadingProfileCount       = 6
	DiagnosticCodeCount       = 10

	MaxIDLen            = 256
	MaxLabelLen         = 128
	MaxUnitLen          = 64
	MaxPredicateLen     = 128
	MaxReasonLen        = 512
	MaxSummaryLen       = 2048
	MaxListItems        = 4096
	MaxExplanationDepth = 32
	MaxJSONNestingDepth = 64
	MaxObjectBytes      = 4 << 20  // 4 MiB per immutable staged object
	MaxReadingBytes     = 64 << 10 // 64 KiB hard wire cap per serialized reading
	MinDecimalScale     = 0
	MaxDecimalScale     = 18

	DefaultReadingMaxBytes = 16384 // 16 KiB (matches B0 baseline FirstWakeOptions)
	DefaultReadingMaxItems = 16    // matches B0 baseline defaultLimits/FirstWakeOptions
	DefaultPassTimeout     = 2 * time.Second
	DefaultStaleRetries    = 2
	DefaultMaxReferences   = 256
)

// Sentinel errors returned wrapped inside *SuiError or directly by ports.
var (
	ErrNotFound       = errors.New("self: not found")
	ErrInvalid        = errors.New("self: invalid value")
	ErrUnauthorized   = errors.New("self: unauthorized")
	ErrBudgetExceeded = errors.New("self: budget exceeded")
	ErrConflict       = errors.New("self: conflict")
	ErrStaleOwner     = errors.New("self: stale owner or parent")
	ErrCorrupt        = errors.New("self: corrupt data")
	ErrUnavailable    = errors.New("self: unavailable")
)

// DiagnosticCode is the closed set of ten v1 diagnostic classes from protocol.md.
type DiagnosticCode string

const (
	DiagUnknown           DiagnosticCode = "unknown"
	DiagUnavailable       DiagnosticCode = "unavailable"
	DiagPinChanged        DiagnosticCode = "pin_changed"
	DiagStaleOwner        DiagnosticCode = "stale_owner"
	DiagConflict          DiagnosticCode = "conflict"
	DiagIncompleteHistory DiagnosticCode = "incomplete_history"
	DiagBudgetExceeded    DiagnosticCode = "budget_exceeded"
	DiagOutcomeUncertain  DiagnosticCode = "outcome_uncertain"
	DiagCorrupt           DiagnosticCode = "corrupt"
	DiagIncompatible      DiagnosticCode = "incompatible"
)

// AllDiagnosticCodes returns all ten frozen v1 diagnostic codes.
func AllDiagnosticCodes() [DiagnosticCodeCount]DiagnosticCode {
	return [DiagnosticCodeCount]DiagnosticCode{
		DiagUnknown, DiagUnavailable, DiagPinChanged, DiagStaleOwner, DiagConflict,
		DiagIncompleteHistory, DiagBudgetExceeded, DiagOutcomeUncertain, DiagCorrupt, DiagIncompatible,
	}
}

func (c DiagnosticCode) Valid() bool {
	all := AllDiagnosticCodes()
	return slices.Contains(all[:], c)
}
func (c DiagnosticCode) Validate() error { return checkEnum("diagnostic code", c, c.Valid()) }
func (c DiagnosticCode) MarshalJSON() ([]byte, error) {
	return marshalEnum(string(c), c.Validate())
}
func (c *DiagnosticCode) UnmarshalJSON(b []byte) error {
	return parseEnum(b, c, DiagnosticCode.Validate)
}

// SuiError is the structured public error envelope. Message must stay minimal
// and disclosure-safe; Cause is never serialized.
type SuiError struct {
	Code     DiagnosticCode `json:"code"`
	Message  string         `json:"message"`
	ScopeRef string         `json:"scopeRef,omitempty"`
	Cause    error          `json:"-"`
}

// NewError constructs a SuiError with a validated code (defaulting to unknown).
func NewError(code DiagnosticCode, message string, cause error) *SuiError {
	if !code.Valid() {
		code = DiagUnknown
	}
	return &SuiError{Code: code, Message: message, Cause: cause}
}

// NewScopedError constructs a SuiError bound to an opaque scopeRef.
func NewScopedError(code DiagnosticCode, scopeRef, message string, cause error) *SuiError {
	e := NewError(code, message, cause)
	e.ScopeRef = scopeRef
	return e
}

// NewNotVisibleError returns the uniform external error for both forbidden and
// absent references (C10: prevents existence oracles).
func NewNotVisibleError() *SuiError {
	return &SuiError{Code: DiagUnavailable, Message: "unavailable", Cause: ErrUnavailable}
}

func (e *SuiError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message == "" {
		return string(e.Code)
	}
	return string(e.Code) + ": " + e.Message
}

func (e *SuiError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func (e *SuiError) Is(target error) bool {
	t, ok := target.(*SuiError)
	if !ok || e == nil || t == nil {
		return false
	}
	return e.Code == t.Code && (t.Message == "" || t.Message == e.Message)
}

// FeatureFlags holds Sui runtime switches. Every flag defaults to false.
type FeatureFlags struct {
	Enabled           bool `json:"enabled"`
	DevelopmentReader bool `json:"developmentReader"`
	Reflection        bool `json:"reflection"`
	SharedStore       bool `json:"sharedStore"`
}

// DefaultFeatureFlags returns the all-false default flag set.
func DefaultFeatureFlags() FeatureFlags { return FeatureFlags{} }

// Digest is an integrity reference formatted as "sha256:<64-lower-hex>".
// Never a bearer credential or proof of authorship.
type Digest string

func DigestFromSHA256(sum [sha256.Size]byte) Digest {
	return Digest(DigestPrefixSHA256 + hex.EncodeToString(sum[:]))
}

func DigestBytes(b []byte) Digest { return DigestFromSHA256(sha256.Sum256(b)) }

func ParseDigest(s string) (Digest, error) {
	d := Digest(s)
	if err := d.Validate(); err != nil {
		return "", err
	}
	return d, nil
}

func (d Digest) Validate() error {
	s := string(d)
	if !strings.HasPrefix(s, DigestPrefixSHA256) {
		return NewError(DiagCorrupt, "digest must start with sha256:", ErrInvalid)
	}
	h := strings.TrimPrefix(s, DigestPrefixSHA256)
	if len(h) != sha256.Size*2 {
		return NewError(DiagCorrupt, "digest must contain 64 lowercase hex characters", ErrInvalid)
	}
	for i := 0; i < len(h); i++ {
		if c := h[i]; !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return NewError(DiagCorrupt, "digest must be lowercase hexadecimal", ErrInvalid)
		}
	}
	return nil
}

func (d Digest) Hex() string { return strings.TrimPrefix(string(d), DigestPrefixSHA256) }
func (d Digest) Algorithm() string {
	if strings.HasPrefix(string(d), DigestPrefixSHA256) {
		return "sha256"
	}
	return ""
}
func (d Digest) MarshalJSON() ([]byte, error)  { return marshalEnum(string(d), d.Validate()) }
func (d *Digest) UnmarshalJSON(b []byte) error { return parseEnum(b, d, Digest.Validate) }

// Ref is an opaque, scoped identifier plus revision and content digest.
// Never a bearer credential.
type Ref struct {
	ID       string `json:"id"`
	Revision string `json:"revision"`
	Digest   Digest `json:"digest"`
	ScopeRef string `json:"scopeRef,omitempty"`
}

func (r Ref) Validate() error {
	return firstErr(
		checkIDs([2]string{"ref.id", r.ID}, [2]string{"ref.revision", r.Revision}),
		wrapField("ref.digest", r.Digest.Validate()),
		validateOptionalID("ref.scopeRef", r.ScopeRef),
	)
}
func (r Ref) Equal(other Ref) bool { return r == other }
func (r *Ref) Clone() *Ref {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

// Uint64Str encodes an unsigned 64-bit counter as a canonical base-10 JSON string.
type Uint64Str uint64

func (u Uint64Str) Uint64() uint64               { return uint64(u) }
func (u Uint64Str) String() string               { return strconv.FormatUint(uint64(u), 10) }
func (u Uint64Str) MarshalJSON() ([]byte, error) { return json.Marshal(u.String()) }

func (u *Uint64Str) UnmarshalJSON(data []byte) error {
	var s string
	if err := unmarshalStrictString(data, &s); err != nil {
		return NewError(DiagIncompatible, "uint64 counter must be a decimal string", err)
	}
	if !isCanonicalUnsignedDecimal(s) {
		return NewError(DiagIncompatible, fmt.Sprintf("invalid canonical uint64 string %q", s), ErrInvalid)
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return NewError(DiagIncompatible, "uint64 counter overflow", ErrInvalid)
	}
	*u = Uint64Str(v)
	return nil
}

// Decimal represents an exact fixed-point value: Value * 10^(-Scale) in Unit.
// On the wire, value is serialized as a canonical signed base-10 JSON string.
type Decimal struct {
	Value int64  `json:"value,string"`
	Scale int32  `json:"scale"`
	Unit  string `json:"unit"`
}

func (d Decimal) Validate() error {
	if d.Scale < MinDecimalScale || d.Scale > MaxDecimalScale {
		return NewError(DiagIncompatible, fmt.Sprintf("decimal.scale %d outside [%d,%d]", d.Scale, MinDecimalScale, MaxDecimalScale), ErrInvalid)
	}
	return validateBoundedText("decimal.unit", d.Unit, MaxUnitLen, true)
}

func (d Decimal) String() string {
	if d.Scale <= 0 {
		return fmt.Sprintf("%d %s", d.Value, d.Unit)
	}
	neg := d.Value < 0
	var mag uint64
	if neg {
		if d.Value == math.MinInt64 {
			mag = uint64(1) << 63
		} else {
			mag = uint64(-d.Value)
		}
	} else {
		mag = uint64(d.Value)
	}
	digits := strconv.FormatUint(mag, 10)
	if sc := int(d.Scale); len(digits) <= sc {
		digits = strings.Repeat("0", sc-len(digits)+1) + digits
	}
	split := len(digits) - int(d.Scale)
	if neg {
		return "-" + digits[:split] + "." + digits[split:] + " " + d.Unit
	}
	return digits[:split] + "." + digits[split:] + " " + d.Unit
}

func (d *Decimal) Clone() *Decimal {
	if d == nil {
		return nil
	}
	cp := *d
	return &cp
}

type decimalWire struct {
	Value *string `json:"value"`
	Scale *int32  `json:"scale"`
	Unit  *string `json:"unit"`
}

func (d Decimal) MarshalJSON() ([]byte, error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	vs, sc, u := strconv.FormatInt(d.Value, 10), d.Scale, d.Unit
	return json.Marshal(decimalWire{Value: &vs, Scale: &sc, Unit: &u})
}

func (d *Decimal) UnmarshalJSON(data []byte) error {
	var w decimalWire
	if err := DecodeStrictJSON(data, &w); err != nil {
		return err
	}
	if w.Value == nil || w.Scale == nil || w.Unit == nil {
		return NewError(DiagIncompleteHistory, "decimal requires value, scale, and unit", ErrInvalid)
	}
	if !isCanonicalSignedDecimal(*w.Value) {
		return NewError(DiagIncompatible, fmt.Sprintf("invalid canonical signed decimal %q", *w.Value), ErrInvalid)
	}
	v, err := strconv.ParseInt(*w.Value, 10, 64)
	if err != nil {
		return NewError(DiagIncompatible, "decimal value out of int64 range", ErrInvalid)
	}
	cand := Decimal{Value: v, Scale: *w.Scale, Unit: *w.Unit}
	if err := cand.Validate(); err != nil {
		return err
	}
	*d = cand
	return nil
}

// CoverageStatus classifies completeness of a source or facet cut.
type CoverageStatus string

const (
	CoverageComplete    CoverageStatus = "complete"
	CoveragePartial     CoverageStatus = "partial"
	CoverageMissing     CoverageStatus = "missing"
	CoverageUnavailable CoverageStatus = "unavailable"
	CoverageRevoked     CoverageStatus = "revoked"
	CoverageConflict    CoverageStatus = "conflict"
	CoverageStale       CoverageStatus = "stale"
)

func (c CoverageStatus) Valid() bool {
	return slices.Contains([]CoverageStatus{
		CoverageComplete, CoveragePartial, CoverageMissing,
		CoverageUnavailable, CoverageRevoked, CoverageConflict, CoverageStale,
	}, c)
}
func (c CoverageStatus) Validate() error              { return checkEnum("coverage status", c, c.Valid()) }
func (c CoverageStatus) MarshalJSON() ([]byte, error) { return marshalEnum(string(c), c.Validate()) }
func (c *CoverageStatus) UnmarshalJSON(b []byte) error {
	return parseEnum(b, c, CoverageStatus.Validate)
}

// FacetKind identifies one of the seven frozen Sui faculties.
type FacetKind string

const (
	FacetIdentity      FacetKind = "identity"
	FacetKnowledge     FacetKind = "knowledge"
	FacetIntentions    FacetKind = "intentions"
	FacetCapabilities  FacetKind = "capabilities"
	FacetRelationships FacetKind = "relationships"
	FacetOperations    FacetKind = "operations"
	FacetDevelopment   FacetKind = "development"
)

// AllFacetKinds returns the seven facet kinds in canonical protocol order.
func AllFacetKinds() [FacetCount]FacetKind {
	return [FacetCount]FacetKind{
		FacetIdentity, FacetKnowledge, FacetIntentions, FacetCapabilities,
		FacetRelationships, FacetOperations, FacetDevelopment,
	}
}

func (k FacetKind) Index() int {
	all := AllFacetKinds()
	return slices.Index(all[:], k)
}
func (k FacetKind) Valid() bool                  { return k.Index() >= 0 }
func (k FacetKind) Validate() error              { return checkEnum("facet kind", k, k.Valid()) }
func (k FacetKind) MarshalJSON() ([]byte, error) { return marshalEnum(string(k), k.Validate()) }
func (k *FacetKind) UnmarshalJSON(b []byte) error {
	return parseEnum(b, k, FacetKind.Validate)
}

// ReadingProfile selects one of the six frozen bounded reading profiles.
type ReadingProfile string

const (
	ReadingProfileIdentity      ReadingProfile = "identity"
	ReadingProfileWake          ReadingProfile = "wake"
	ReadingProfileTask          ReadingProfile = "task"
	ReadingProfileRelationship  ReadingProfile = "relationship"
	ReadingProfileReflection    ReadingProfile = "reflection"
	ReadingProfileInvestigation ReadingProfile = "investigation"
)

// AllReadingProfiles returns the six frozen v1 reading profiles.
func AllReadingProfiles() [ReadingProfileCount]ReadingProfile {
	return [ReadingProfileCount]ReadingProfile{
		ReadingProfileIdentity, ReadingProfileWake, ReadingProfileTask,
		ReadingProfileRelationship, ReadingProfileReflection, ReadingProfileInvestigation,
	}
}

func (p ReadingProfile) Valid() bool {
	all := AllReadingProfiles()
	return slices.Contains(all[:], p)
}
func (p ReadingProfile) Validate() error              { return checkEnum("reading profile", p, p.Valid()) }
func (p ReadingProfile) RequiresTask() bool           { return p == ReadingProfileTask }
func (p ReadingProfile) MarshalJSON() ([]byte, error) { return marshalEnum(string(p), p.Validate()) }
func (p *ReadingProfile) UnmarshalJSON(b []byte) error {
	return parseEnum(b, p, ReadingProfile.Validate)
}

// InitialTokenTarget returns the README.md planning token target (0 = on request).
func (p ReadingProfile) InitialTokenTarget() int {
	switch p {
	case ReadingProfileIdentity:
		return 500
	case ReadingProfileWake:
		return 1500
	case ReadingProfileTask:
		return 2000
	case ReadingProfileRelationship:
		return 1000
	default:
		return 0
	}
}

// ProvenanceOrigin is the first orthogonal status axis on a Claim.
type ProvenanceOrigin string

const (
	OriginObserved     ProvenanceOrigin = "observed"
	OriginReported     ProvenanceOrigin = "reported"
	OriginInferred     ProvenanceOrigin = "inferred"
	OriginHypothesized ProvenanceOrigin = "hypothesized"
)

func (o ProvenanceOrigin) Valid() bool {
	return slices.Contains([]ProvenanceOrigin{OriginObserved, OriginReported, OriginInferred, OriginHypothesized}, o)
}
func (o ProvenanceOrigin) Validate() error { return checkEnum("provenance origin", o, o.Valid()) }
func (o ProvenanceOrigin) MarshalJSON() ([]byte, error) {
	return marshalEnum(string(o), o.Validate())
}
func (o *ProvenanceOrigin) UnmarshalJSON(b []byte) error {
	return parseEnum(b, o, ProvenanceOrigin.Validate)
}

// ClaimFinding is the second orthogonal status axis on a Claim.
type ClaimFinding string

const (
	FindingUnknown   ClaimFinding = "unknown"
	FindingSupported ClaimFinding = "supported"
	FindingVerified  ClaimFinding = "verified"
	FindingDisputed  ClaimFinding = "disputed"
	FindingRefuted   ClaimFinding = "refuted"
)

func (f ClaimFinding) Valid() bool {
	return slices.Contains([]ClaimFinding{FindingUnknown, FindingSupported, FindingVerified, FindingDisputed, FindingRefuted}, f)
}
func (f ClaimFinding) Validate() error              { return checkEnum("claim finding", f, f.Valid()) }
func (f ClaimFinding) MarshalJSON() ([]byte, error) { return marshalEnum(string(f), f.Validate()) }
func (f *ClaimFinding) UnmarshalJSON(b []byte) error {
	return parseEnum(b, f, ClaimFinding.Validate)
}

// ClaimCurrency is the third orthogonal status axis on a Claim.
type ClaimCurrency string

const (
	CurrencyCurrent    ClaimCurrency = "current"
	CurrencyStale      ClaimCurrency = "stale"
	CurrencySuperseded ClaimCurrency = "superseded"
)

func (c ClaimCurrency) Valid() bool {
	return slices.Contains([]ClaimCurrency{CurrencyCurrent, CurrencyStale, CurrencySuperseded}, c)
}
func (c ClaimCurrency) Validate() error              { return checkEnum("claim currency", c, c.Valid()) }
func (c ClaimCurrency) MarshalJSON() ([]byte, error) { return marshalEnum(string(c), c.Validate()) }
func (c *ClaimCurrency) UnmarshalJSON(b []byte) error {
	return parseEnum(b, c, ClaimCurrency.Validate)
}

// ClaimEdgeKind classifies directed typed edges between pinned claim versions.
type ClaimEdgeKind string

const (
	EdgeDependsOn   ClaimEdgeKind = "dependsOn"
	EdgeSupersedes  ClaimEdgeKind = "supersedes"
	EdgeContradicts ClaimEdgeKind = "contradicts"
	EdgeDerivedFrom ClaimEdgeKind = "derivedFrom"
	EdgeMotivates   ClaimEdgeKind = "motivates"
)

func (k ClaimEdgeKind) Valid() bool {
	return slices.Contains([]ClaimEdgeKind{EdgeDependsOn, EdgeSupersedes, EdgeContradicts, EdgeDerivedFrom, EdgeMotivates}, k)
}
func (k ClaimEdgeKind) Validate() error              { return checkEnum("claim edge kind", k, k.Valid()) }
func (k ClaimEdgeKind) MarshalJSON() ([]byte, error) { return marshalEnum(string(k), k.Validate()) }
func (k *ClaimEdgeKind) UnmarshalJSON(b []byte) error {
	return parseEnum(b, k, ClaimEdgeKind.Validate)
}

// ObjectiveKind distinguishes owner-assigned, standing, and proposed objectives.
type ObjectiveKind string

const (
	ObjectiveAssigned ObjectiveKind = "assigned"
	ObjectiveStanding ObjectiveKind = "standing"
	ObjectiveProposed ObjectiveKind = "proposed"
)

func (k ObjectiveKind) Valid() bool {
	return slices.Contains([]ObjectiveKind{ObjectiveAssigned, ObjectiveStanding, ObjectiveProposed}, k)
}
func (k ObjectiveKind) Validate() error              { return checkEnum("objective kind", k, k.Valid()) }
func (k ObjectiveKind) MarshalJSON() ([]byte, error) { return marshalEnum(string(k), k.Validate()) }
func (k *ObjectiveKind) UnmarshalJSON(b []byte) error {
	return parseEnum(b, k, ObjectiveKind.Validate)
}

// PreferenceKind separates explicit, historical, and inferred preferences.
type PreferenceKind string

const (
	PreferenceExplicit   PreferenceKind = "explicit"
	PreferenceHistorical PreferenceKind = "historical"
	PreferenceInferred   PreferenceKind = "inferred"
)

func (k PreferenceKind) Valid() bool {
	return slices.Contains([]PreferenceKind{PreferenceExplicit, PreferenceHistorical, PreferenceInferred}, k)
}
func (k PreferenceKind) Validate() error              { return checkEnum("preference kind", k, k.Valid()) }
func (k PreferenceKind) MarshalJSON() ([]byte, error) { return marshalEnum(string(k), k.Validate()) }
func (k *PreferenceKind) UnmarshalJSON(b []byte) error {
	return parseEnum(b, k, PreferenceKind.Validate)
}

// DevelopmentStage tracks the lifecycle stage of an evaluated capability or habit.
type DevelopmentStage string

const (
	DevProposed             DevelopmentStage = "proposed"
	DevTested               DevelopmentStage = "tested"
	DevReplicated           DevelopmentStage = "replicated"
	DevAdopted              DevelopmentStage = "adopted"
	DevWithdrawn            DevelopmentStage = "withdrawn"
	DevRequiresRevalidation DevelopmentStage = "requires_revalidation"
	DevInconclusive         DevelopmentStage = "inconclusive"
	DevSuperseded           DevelopmentStage = "superseded"
)

func (s DevelopmentStage) Valid() bool {
	return slices.Contains([]DevelopmentStage{
		DevProposed, DevTested, DevReplicated, DevAdopted, DevWithdrawn,
		DevRequiresRevalidation, DevInconclusive, DevSuperseded,
	}, s)
}
func (s DevelopmentStage) Validate() error { return checkEnum("development stage", s, s.Valid()) }
func (s DevelopmentStage) MarshalJSON() ([]byte, error) {
	return marshalEnum(string(s), s.Validate())
}
func (s *DevelopmentStage) UnmarshalJSON(b []byte) error {
	return parseEnum(b, s, DevelopmentStage.Validate)
}

// SourceCoverage reports completeness or explicit unavailability for a source/facet.
type SourceCoverage struct {
	SourceID   string         `json:"sourceId"`
	Facet      FacetKind      `json:"facet,omitempty"`
	Required   bool           `json:"required"`
	Status     CoverageStatus `json:"status"`
	Reason     string         `json:"reason,omitempty"`
	Diagnostic DiagnosticCode `json:"diagnostic,omitempty"`
}

func (c SourceCoverage) Validate() error {
	return firstErr(
		validateID("sourceCoverage.sourceId", c.SourceID),
		condErr(c.Facet != "", func() error { return c.Facet.Validate() }),
		c.Status.Validate(),
		condErr(c.Reason != "", func() error { return validateReason("sourceCoverage.reason", c.Reason) }),
		condErr(c.Diagnostic != "", func() error { return c.Diagnostic.Validate() }),
	)
}

// SourcePin records a repeatable per-source snapshot boundary inside a Cut.
type SourcePin struct {
	SourceID  string         `json:"sourceId"`
	Placement string         `json:"placement"`
	Lineage   string         `json:"lineage"`
	Role      string         `json:"role"`
	Schema    string         `json:"schema"`
	Epoch     string         `json:"epoch,omitempty"`
	Boundary  string         `json:"boundary"`
	Revision  string         `json:"revision"`
	Digest    Digest         `json:"digest"`
	Required  bool           `json:"required"`
	Coverage  CoverageStatus `json:"coverage"`
}

func (p SourcePin) Validate() error {
	return firstErr(
		checkIDs(
			[2]string{"sourcePin.sourceId", p.SourceID},
			[2]string{"sourcePin.placement", p.Placement},
			[2]string{"sourcePin.lineage", p.Lineage},
			[2]string{"sourcePin.schema", p.Schema},
			[2]string{"sourcePin.boundary", p.Boundary},
			[2]string{"sourcePin.revision", p.Revision},
		),
		validateLabel("sourcePin.role", p.Role),
		validateOptionalID("sourcePin.epoch", p.Epoch),
		wrapField("sourcePin.digest", p.Digest.Validate()),
		p.Coverage.Validate(),
	)
}

// Cut freezes trusted host inputs and per-source snapshot pins for one build.
type Cut struct {
	Subject                Subject     `json:"subject"`
	Partition              string      `json:"partition"`
	ApprovedManifestDigest Digest      `json:"approvedManifestDigest"`
	MemoryPin              string      `json:"memoryPin"`
	PolicyRevision         string      `json:"policyRevision"`
	DisclosureRevision     string      `json:"disclosureRevision"`
	ConfigRef              ConfigRef   `json:"configRef"`
	AsOf                   time.Time   `json:"asOf"`
	SourcePins             []SourcePin `json:"sourcePins"`
	RevocationWatermark    string      `json:"revocationWatermark"`
}

func (c Cut) Validate() error {
	return firstErr(
		c.Subject.Validate(),
		checkIDs(
			[2]string{"cut.partition", c.Partition},
			[2]string{"cut.memoryPin", c.MemoryPin},
			[2]string{"cut.policyRevision", c.PolicyRevision},
			[2]string{"cut.disclosureRevision", c.DisclosureRevision},
			[2]string{"cut.revocationWatermark", c.RevocationWatermark},
		),
		wrapField("cut.approvedManifestDigest", c.ApprovedManifestDigest.Validate()),
		c.ConfigRef.Validate(),
		validateRequiredTime("cut.asOf", c.AsOf),
		validateSlice("cut.sourcePins", c.SourcePins),
	)
}

func (c Cut) Clone() Cut {
	c.AsOf = c.AsOf.UTC()
	c.SourcePins = slices.Clone(c.SourcePins)
	return c
}

// EvidenceRef points to one owner-retained source record without copying raw
// prompts, transcripts, audio, or credentials.
type EvidenceRef struct {
	Owner          string    `json:"owner"`
	RecordID       string    `json:"recordId"`
	Revision       string    `json:"revision"`
	Digest         Digest    `json:"digest"`
	MethodRef      *Ref      `json:"methodRef,omitempty"`
	Attribution    string    `json:"attribution"`
	OccurredAt     time.Time `json:"occurredAt"`
	ScopeRef       string    `json:"scopeRef"`
	LabelRefs      []string  `json:"labelRefs"`
	CorrectionHead *Ref      `json:"correctionHead,omitempty"`
}

func (e EvidenceRef) Validate() error {
	return firstErr(
		checkIDs(
			[2]string{"evidenceRef.owner", e.Owner},
			[2]string{"evidenceRef.recordId", e.RecordID},
			[2]string{"evidenceRef.revision", e.Revision},
			[2]string{"evidenceRef.scopeRef", e.ScopeRef},
		),
		wrapField("evidenceRef.digest", e.Digest.Validate()),
		validateOptRef("evidenceRef.methodRef", e.MethodRef),
		validateLabel("evidenceRef.attribution", e.Attribution),
		validateRequiredTime("evidenceRef.occurredAt", e.OccurredAt),
		validateIDSlice("evidenceRef.labelRefs", e.LabelRefs),
		validateOptRef("evidenceRef.correctionHead", e.CorrectionHead),
	)
}

func (e EvidenceRef) Clone() EvidenceRef {
	e.OccurredAt = e.OccurredAt.UTC()
	e.MethodRef = e.MethodRef.Clone()
	e.LabelRefs = slices.Clone(e.LabelRefs)
	e.CorrectionHead = e.CorrectionHead.Clone()
	return e
}

// FacetRef points to one immutable reduced facet object in a Generation.
type FacetRef struct {
	Kind              FacetKind `json:"kind"`
	Schema            int       `json:"schema"`
	LogicalDigest     Digest    `json:"logicalDigest"`
	ObjectRef         Ref       `json:"objectRef"`
	InputDependencies []string  `json:"inputDependencies"`
}

func (f FacetRef) Validate() error {
	return firstErr(
		f.Kind.Validate(),
		validateSchema("facetRef", f.Schema),
		wrapField("facetRef.logicalDigest", f.LogicalDigest.Validate()),
		wrapField("facetRef.objectRef", f.ObjectRef.Validate()),
		validateIDSlice("facetRef.inputDependencies", f.InputDependencies),
	)
}

func (f FacetRef) Clone() FacetRef {
	f.InputDependencies = slices.Clone(f.InputDependencies)
	return f
}

// FacetPayload is the immutable canonical output emitted by a FacetReducer.
type FacetPayload struct {
	Schema            int             `json:"schema"`
	Kind              FacetKind       `json:"kind"`
	Subject           Subject         `json:"subject"`
	Partition         string          `json:"partition"`
	LogicalDigest     Digest          `json:"logicalDigest"`
	CanonicalJSON     json.RawMessage `json:"canonicalJson"`
	InputDependencies []string        `json:"inputDependencies"`
}

func (p FacetPayload) Validate() error {
	return firstErr(
		validateSchema("facetPayload", p.Schema),
		p.Kind.Validate(),
		p.Subject.Validate(),
		validateID("facetPayload.partition", p.Partition),
		wrapField("facetPayload.logicalDigest", p.LogicalDigest.Validate()),
		validateRawJSON("facetPayload.canonicalJson", p.CanonicalJSON, MaxObjectBytes),
		validateIDSlice("facetPayload.inputDependencies", p.InputDependencies),
	)
}

func (p FacetPayload) Clone() FacetPayload {
	p.CanonicalJSON = slices.Clone(p.CanonicalJSON)
	p.InputDependencies = slices.Clone(p.InputDependencies)
	return p
}

// Conflict records a structural or evidential conflict observed during build.
type Conflict struct {
	ID       string    `json:"id"`
	Kind     string    `json:"kind"`
	SourceID string    `json:"sourceId,omitempty"`
	Facet    FacetKind `json:"facet,omitempty"`
	Refs     []Ref     `json:"refs"`
	Blocking bool      `json:"blocking"`
	Reason   string    `json:"reason"`
}

func (c Conflict) Validate() error {
	return firstErr(
		validateID("conflict.id", c.ID),
		validateLabel("conflict.kind", c.Kind),
		validateOptionalID("conflict.sourceId", c.SourceID),
		condErr(c.Facet != "", func() error { return c.Facet.Validate() }),
		validateSlice("conflict.refs", c.Refs),
		validateReason("conflict.reason", c.Reason),
	)
}

func (c Conflict) Clone() Conflict {
	c.Refs = slices.Clone(c.Refs)
	return c
}

// Generation is an immutable manifest selecting seven compatible facet versions.
type Generation struct {
	Schema               int                  `json:"schema"`
	Subject              Subject              `json:"subject"`
	Partition            string               `json:"partition"`
	Sequence             Uint64Str            `json:"sequence"`
	GenerationID         string               `json:"generationId"`
	ParentID             string               `json:"parentId,omitempty"`
	LogicalDigest        Digest               `json:"logicalDigest"`
	PublicationDigest    Digest               `json:"publicationDigest,omitempty"`
	Cut                  Cut                  `json:"cut"`
	Facets               [FacetCount]FacetRef `json:"facets"`
	Coverage             []SourceCoverage     `json:"coverage"`
	Conflicts            []Conflict           `json:"conflicts"`
	SourceIndexRef       Ref                  `json:"sourceIndexRef"`
	EvaluatorVersion     string               `json:"evaluatorVersion"`
	PublicationOperation string               `json:"publicationOperation"`
}

// Facet returns a defensive copy of the FacetRef for kind, if present.
func (g Generation) Facet(kind FacetKind) (FacetRef, bool) {
	for _, f := range g.Facets {
		if f.Kind == kind {
			return f.Clone(), true
		}
	}
	return FacetRef{}, false
}

func (g Generation) Validate() error {
	if err := firstErr(
		validateSchema("generation", g.Schema),
		g.Subject.Validate(),
		checkIDs([2]string{"generation.partition", g.Partition}, [2]string{"generation.generationId", g.GenerationID}),
		condErr(g.Sequence == 0, func() error { return NewError(DiagIncompatible, "generation.sequence must be >= 1", ErrInvalid) }),
		validateParentLink("generation", g.Sequence, g.GenerationID, g.ParentID),
		wrapField("generation.logicalDigest", g.LogicalDigest.Validate()),
		condErr(g.PublicationDigest != "", func() error { return wrapField("generation.publicationDigest", g.PublicationDigest.Validate()) }),
		g.Cut.Validate(),
	); err != nil {
		return err
	}
	if !g.Cut.Subject.Equal(g.Subject) || g.Cut.Partition != g.Partition {
		return NewError(DiagConflict, "generation cut subject/partition mismatch", ErrInvalid)
	}
	var seen [FacetCount]bool
	for i, f := range g.Facets {
		if err := wrapField(fmt.Sprintf("generation.facets[%d]", i), f.Validate()); err != nil {
			return err
		}
		if seen[f.Kind.Index()] {
			return NewError(DiagConflict, fmt.Sprintf("duplicate facet kind %q", f.Kind), ErrInvalid)
		}
		seen[f.Kind.Index()] = true
	}
	return firstErr(
		validateSlice("generation.coverage", g.Coverage),
		validateSlice("generation.conflicts", g.Conflicts),
		wrapField("generation.sourceIndexRef", g.SourceIndexRef.Validate()),
		checkIDs(
			[2]string{"generation.evaluatorVersion", g.EvaluatorVersion},
			[2]string{"generation.publicationOperation", g.PublicationOperation},
		),
	)
}

func (g Generation) Clone() Generation {
	g.Cut = g.Cut.Clone()
	for i := range g.Facets {
		g.Facets[i] = g.Facets[i].Clone()
	}
	g.Coverage = slices.Clone(g.Coverage)
	g.Conflicts = cloneSlice(g.Conflicts)
	return g
}

type generationAlias Generation

// UnmarshalJSON strictly decodes Generation, rejecting unknown or wrong-case
// keys, duplicate keys, invalid UTF-8, trailing data, and facet arrays whose
// length differs from FacetCount (7).
func (g *Generation) UnmarshalJSON(data []byte) error {
	var al generationAlias
	if err := DecodeStrictJSON(data, &al); err != nil {
		return err
	}
	*g = Generation(al)
	return nil
}

// HeadValue is the small mutable pointer guarding one (Subject, Partition).
// A publication fence protects this head, not execution authority.
type HeadValue struct {
	Schema               int       `json:"schema"`
	Subject              Subject   `json:"subject"`
	Partition            string    `json:"partition"`
	GenerationID         string    `json:"generationId"`
	Sequence             Uint64Str `json:"sequence"`
	LogicalDigest        Digest    `json:"logicalDigest"`
	OwnerEpoch           Uint64Str `json:"ownerEpoch"`
	PublicationOperation string    `json:"publicationOperation"`
	ParentID             string    `json:"parentId,omitempty"`
}

func (h HeadValue) Validate() error {
	return firstErr(
		validateSchema("headValue", h.Schema),
		h.Subject.Validate(),
		checkIDs(
			[2]string{"headValue.partition", h.Partition},
			[2]string{"headValue.generationId", h.GenerationID},
			[2]string{"headValue.publicationOperation", h.PublicationOperation},
		),
		condErr(h.Sequence == 0, func() error { return NewError(DiagIncompatible, "headValue.sequence must be >= 1", ErrInvalid) }),
		validateParentLink("headValue", h.Sequence, h.GenerationID, h.ParentID),
		wrapField("headValue.logicalDigest", h.LogicalDigest.Validate()),
		condErr(h.OwnerEpoch == 0, func() error { return NewError(DiagStaleOwner, "headValue.ownerEpoch must be >= 1", ErrInvalid) }),
	)
}

// Limits bounds retrieval, derivation, explanation depth, and reading output.
type Limits struct {
	MaxItems       int           `json:"maxItems"`
	MaxBytes       int           `json:"maxBytes"`
	MaxSourceBytes int           `json:"maxSourceBytes,omitempty"`
	MaxDepth       int           `json:"maxDepth,omitempty"`
	MaxReferences  int           `json:"maxReferences,omitempty"`
	MaxTokens      int           `json:"maxTokens,omitempty"`
	PassTimeout    time.Duration `json:"passTimeout"`
	StaleRetries   int           `json:"staleRetries"`
}

// DefaultLimits returns conservative v1 limits aligned with the B0 baseline.
func DefaultLimits() Limits {
	return Limits{
		MaxItems: DefaultReadingMaxItems, MaxBytes: DefaultReadingMaxBytes,
		MaxSourceBytes: MaxObjectBytes, MaxDepth: MaxExplanationDepth,
		MaxReferences: DefaultMaxReferences, PassTimeout: DefaultPassTimeout,
		StaleRetries: DefaultStaleRetries,
	}
}

func (l Limits) Validate() error {
	switch {
	case l.MaxItems <= 0 || l.MaxItems > MaxListItems:
		return NewError(DiagBudgetExceeded, "limits.maxItems out of range", ErrInvalid)
	case l.MaxBytes <= 0 || l.MaxBytes > MaxObjectBytes:
		return NewError(DiagBudgetExceeded, "limits.maxBytes out of range", ErrInvalid)
	case l.MaxSourceBytes < 0 || l.MaxSourceBytes > MaxObjectBytes:
		return NewError(DiagBudgetExceeded, "limits.maxSourceBytes out of range", ErrInvalid)
	case l.MaxDepth < 0 || l.MaxDepth > MaxExplanationDepth:
		return NewError(DiagBudgetExceeded, "limits.maxDepth out of range", ErrInvalid)
	case l.MaxReferences < 0 || l.MaxReferences > MaxListItems:
		return NewError(DiagBudgetExceeded, "limits.maxReferences out of range", ErrInvalid)
	case l.MaxTokens < 0:
		return NewError(DiagBudgetExceeded, "limits.maxTokens must be >= 0", ErrInvalid)
	case l.PassTimeout <= 0:
		return NewError(DiagBudgetExceeded, "limits.passTimeout must be > 0", ErrInvalid)
	case l.StaleRetries < 0:
		return NewError(DiagBudgetExceeded, "limits.staleRetries must be >= 0", ErrInvalid)
	default:
		return nil
	}
}

// ReadingBinding pins every freshness, disclosure, configuration, and ledger
// epoch governing a single bounded Reading.
type ReadingBinding struct {
	Audience            Audience       `json:"audience"`
	Profile             ReadingProfile `json:"profile"`
	GenerationID        string         `json:"generationId"`
	MemoryPin           string         `json:"memoryPin"`
	PolicyRevision      string         `json:"policyRevision"`
	DisclosureRevision  string         `json:"disclosureRevision"`
	RevocationWatermark string         `json:"revocationWatermark"`
	LedgerCheckpoint    string         `json:"ledgerCheckpoint"`
	CurrentConfigRef    ConfigRef      `json:"currentConfigRef"`
	HostStateRevision   string         `json:"hostStateRevision"`
	ValidUntil          time.Time      `json:"validUntil"`
	Limits              Limits         `json:"limits"`
}

func (b ReadingBinding) Validate() error {
	return firstErr(
		b.Audience.ValidateForProfile(b.Profile),
		checkIDs(
			[2]string{"readingBinding.generationId", b.GenerationID},
			[2]string{"readingBinding.memoryPin", b.MemoryPin},
			[2]string{"readingBinding.policyRevision", b.PolicyRevision},
			[2]string{"readingBinding.disclosureRevision", b.DisclosureRevision},
			[2]string{"readingBinding.revocationWatermark", b.RevocationWatermark},
			[2]string{"readingBinding.ledgerCheckpoint", b.LedgerCheckpoint},
			[2]string{"readingBinding.hostStateRevision", b.HostStateRevision},
		),
		b.CurrentConfigRef.Validate(),
		validateRequiredTime("readingBinding.validUntil", b.ValidUntil),
		b.Limits.Validate(),
		condErr(b.Limits.MaxBytes > MaxReadingBytes, func() error {
			return NewError(DiagBudgetExceeded, "readingBinding.limits.maxBytes exceeds MaxReadingBytes", ErrInvalid)
		}),
	)
}

// ReadingItem is one structured fact inside a Reading.
type ReadingItem struct {
	Key          string          `json:"key"`
	Facet        FacetKind       `json:"facet"`
	Kind         string          `json:"kind"`
	Mandatory    bool            `json:"mandatory"`
	Priority     int             `json:"priority"`
	Payload      json.RawMessage `json:"payload"`
	EvidenceRefs []Ref           `json:"evidenceRefs,omitempty"`
}

func (r ReadingItem) Validate() error {
	return firstErr(
		validateID("readingItem.key", r.Key),
		r.Facet.Validate(),
		validateLabel("readingItem.kind", r.Kind),
		validateRawJSON("readingItem.payload", r.Payload, MaxReadingBytes),
		validateSlice("readingItem.evidenceRefs", r.EvidenceRefs),
	)
}

func (r ReadingItem) Clone() ReadingItem {
	r.Payload = slices.Clone(r.Payload)
	r.EvidenceRefs = slices.Clone(r.EvidenceRefs)
	return r
}

// Reading is a bounded, immutable, point-in-time answer for one ReadingBinding.
// Never consent to act or transmit.
type Reading struct {
	Schema            int              `json:"schema"`
	Binding           ReadingBinding   `json:"binding"`
	Required          []ReadingItem    `json:"required"`
	Optional          []ReadingItem    `json:"optional"`
	Unavailable       []SourceCoverage `json:"unavailable"`
	TruncatedOptional bool             `json:"truncatedOptional"`
	ByteSize          int              `json:"byteSize,omitempty"`
}

func (r Reading) Validate() error {
	if err := firstErr(
		validateSchema("reading", r.Schema),
		r.Binding.Validate(),
		validateSlice("reading.required", r.Required),
		validateSlice("reading.optional", r.Optional),
		validateSlice("reading.unavailable", r.Unavailable),
	); err != nil {
		return err
	}
	for i, it := range r.Required {
		if !it.Mandatory {
			return NewError(DiagIncompatible, fmt.Sprintf("reading.required[%d] must have mandatory=true", i), ErrInvalid)
		}
	}
	for i, it := range r.Optional {
		if it.Mandatory {
			return NewError(DiagIncompatible, fmt.Sprintf("reading.optional[%d] must have mandatory=false", i), ErrInvalid)
		}
	}
	if len(r.Required)+len(r.Optional) > r.Binding.Limits.MaxItems {
		return NewError(DiagBudgetExceeded, "reading item count exceeds limit", ErrBudgetExceeded)
	}
	if r.ByteSize < 0 || r.ByteSize > r.Binding.Limits.MaxBytes {
		return NewError(DiagBudgetExceeded, "reading.byteSize exceeds limit", ErrBudgetExceeded)
	}
	return nil
}

func (r Reading) Clone() Reading {
	r.Binding.ValidUntil = r.Binding.ValidUntil.UTC()
	r.Required = cloneSlice(r.Required)
	r.Optional = cloneSlice(r.Optional)
	r.Unavailable = slices.Clone(r.Unavailable)
	return r
}

// Claim is a versioned, typed proposition with three orthogonal status axes.
type Claim struct {
	Schema      int              `json:"schema"`
	ID          string           `json:"id"`
	Revision    string           `json:"revision"`
	Subject     Subject          `json:"subject"`
	Predicate   string           `json:"predicate"`
	TypedValue  json.RawMessage  `json:"typedValue"`
	ScopeRef    string           `json:"scopeRef"`
	Origin      ProvenanceOrigin `json:"origin"`
	Finding     ClaimFinding     `json:"finding"`
	Currency    ClaimCurrency    `json:"currency"`
	ValidFrom   time.Time        `json:"validFrom"`
	ReviewAfter *time.Time       `json:"reviewAfter,omitempty"`
	MethodRef   *Ref             `json:"methodRef,omitempty"`
	Supporting  []Ref            `json:"supporting"`
	Contrary    []Ref            `json:"contrary"`
	DependsOn   []Ref            `json:"dependsOn"`
	Supersedes  *Ref             `json:"supersedes,omitempty"`
	Coverage    CoverageStatus   `json:"coverage"`
}

func (c Claim) Validate() error {
	return firstErr(
		validateSchema("claim", c.Schema),
		checkIDs([2]string{"claim.id", c.ID}, [2]string{"claim.revision", c.Revision}, [2]string{"claim.scopeRef", c.ScopeRef}),
		c.Subject.Validate(),
		validateBoundedText("claim.predicate", c.Predicate, MaxPredicateLen, true),
		validateRawJSON("claim.typedValue", c.TypedValue, MaxObjectBytes),
		c.Origin.Validate(), c.Finding.Validate(), c.Currency.Validate(),
		validateRequiredTime("claim.validFrom", c.ValidFrom),
		validateOptRef("claim.methodRef", c.MethodRef),
		validateSlice("claim.supporting", c.Supporting),
		validateSlice("claim.contrary", c.Contrary),
		validateSlice("claim.dependsOn", c.DependsOn),
		validateOptRef("claim.supersedes", c.Supersedes),
		condErr(c.Supersedes != nil && c.Supersedes.ID == c.ID && c.Supersedes.Revision == c.Revision, func() error {
			return NewError(DiagConflict, "claim cannot supersede itself", ErrConflict)
		}),
		c.Coverage.Validate(),
	)
}

func (c Claim) Clone() Claim {
	c.TypedValue = slices.Clone(c.TypedValue)
	c.ValidFrom = c.ValidFrom.UTC()
	c.ReviewAfter = cloneTimePtr(c.ReviewAfter)
	c.MethodRef = c.MethodRef.Clone()
	c.Supporting = slices.Clone(c.Supporting)
	c.Contrary = slices.Clone(c.Contrary)
	c.DependsOn = slices.Clone(c.DependsOn)
	c.Supersedes = c.Supersedes.Clone()
	return c
}

// ClaimEdge connects two pinned claim versions under a typed relation.
type ClaimEdge struct {
	Kind ClaimEdgeKind `json:"kind"`
	From Ref           `json:"from"`
	To   Ref           `json:"to"`
}

func (e ClaimEdge) Validate() error {
	return firstErr(
		e.Kind.Validate(),
		wrapField("claimEdge.from", e.From.Validate()),
		wrapField("claimEdge.to", e.To.Validate()),
		condErr(e.From.Equal(e.To), func() error { return NewError(DiagConflict, "claimEdge cannot be a self-loop", ErrConflict) }),
	)
}

// Objective represents one entry in the Intentions facet. A proposed objective
// is never an owed duty; live duty status comes from LiveLedgerSnapshot.
type Objective struct {
	Schema         int           `json:"schema"`
	ID             string        `json:"id"`
	Kind           ObjectiveKind `json:"kind"`
	Reason         string        `json:"reason"`
	PrioritySource string        `json:"prioritySource"`
	OwnerRefs      []Ref         `json:"ownerRefs"`
	ProposalState  string        `json:"proposalState,omitempty"`
	PlanLinks      []string      `json:"planLinks"`
	TaskLinks      []string      `json:"taskLinks"`
	DutyID         string        `json:"dutyId,omitempty"`
	ScopeRef       string        `json:"scopeRef"`
}

func (o Objective) Validate() error {
	return firstErr(
		validateSchema("objective", o.Schema),
		checkIDs([2]string{"objective.id", o.ID}, [2]string{"objective.prioritySource", o.PrioritySource}, [2]string{"objective.scopeRef", o.ScopeRef}),
		o.Kind.Validate(),
		validateReason("objective.reason", o.Reason),
		validateSlice("objective.ownerRefs", o.OwnerRefs),
		condErr(o.ProposalState != "", func() error { return validateLabel("objective.proposalState", o.ProposalState) }),
		validateIDSlice("objective.planLinks", o.PlanLinks),
		validateIDSlice("objective.taskLinks", o.TaskLinks),
		validateOptionalID("objective.dutyId", o.DutyID),
	)
}

func (o Objective) Clone() Objective {
	o.OwnerRefs = slices.Clone(o.OwnerRefs)
	o.PlanLinks = slices.Clone(o.PlanLinks)
	o.TaskLinks = slices.Clone(o.TaskLinks)
	return o
}

// CompetenceKey indexes competence across all eight applicability dimensions.
type CompetenceKey struct {
	Capability           string   `json:"capability"`
	WorkloadDefinition   string   `json:"workloadDefinition"`
	ModelProfile         string   `json:"modelProfile"`
	PolicyProfile        string   `json:"policyProfile"`
	ToolProfile          string   `json:"toolProfile"`
	Environment          string   `json:"environment"`
	EvaluationMethod     string   `json:"evaluationMethod"`
	Population           string   `json:"population"`
	IrrelevantDimensions []string `json:"irrelevantDimensions,omitempty"`
}

func (k CompetenceKey) Validate() error {
	return firstErr(
		checkIDs(
			[2]string{"competenceKey.capability", k.Capability},
			[2]string{"competenceKey.workloadDefinition", k.WorkloadDefinition},
			[2]string{"competenceKey.modelProfile", k.ModelProfile},
			[2]string{"competenceKey.policyProfile", k.PolicyProfile},
			[2]string{"competenceKey.toolProfile", k.ToolProfile},
			[2]string{"competenceKey.environment", k.Environment},
			[2]string{"competenceKey.evaluationMethod", k.EvaluationMethod},
			[2]string{"competenceKey.population", k.Population},
		),
		validateIDSlice("competenceKey.irrelevantDimensions", k.IrrelevantDimensions),
	)
}

func (k CompetenceKey) Clone() CompetenceKey {
	k.IrrelevantDimensions = slices.Clone(k.IrrelevantDimensions)
	return k
}

// CompetenceCounts stores deduplicated terminal outcome counts. Eligible must
// equal Pass + Fail + Abstain.
type CompetenceCounts struct {
	Pass       Uint64Str `json:"pass"`
	Fail       Uint64Str `json:"fail"`
	Abstain    Uint64Str `json:"abstain"`
	Eligible   Uint64Str `json:"eligible"`
	Missing    Uint64Str `json:"missing"`
	Excluded   Uint64Str `json:"excluded"`
	Incomplete Uint64Str `json:"incomplete"`
	Late       Uint64Str `json:"late"`
	Unit       string    `json:"unit"`
}

func (c CompetenceCounts) Validate() error {
	p, f, a := uint64(c.Pass), uint64(c.Fail), uint64(c.Abstain)
	if math.MaxUint64-p < f || math.MaxUint64-(p+f) < a {
		return NewError(DiagIncompatible, "competenceCounts sum overflow", ErrInvalid)
	}
	if p+f+a != uint64(c.Eligible) {
		return NewError(DiagConflict, fmt.Sprintf("competenceCounts eligible %d != pass+fail+abstain %d", c.Eligible, p+f+a), ErrInvalid)
	}
	return validateBoundedText("competenceCounts.unit", c.Unit, MaxUnitLen, true)
}

// CompetenceProfile captures condition-scoped empirical evidence and limits.
type CompetenceProfile struct {
	Schema          int              `json:"schema"`
	Key             CompetenceKey    `json:"key"`
	Counts          CompetenceCounts `json:"counts"`
	SamplingWindow  string           `json:"samplingWindow"`
	Provenance      string           `json:"provenance"`
	ObservedAt      time.Time        `json:"observedAt"`
	Limitations     []string         `json:"limitations"`
	Fallbacks       []string         `json:"fallbacks"`
	CostEstimate    *Decimal         `json:"costEstimate,omitempty"`
	LatencyEstimate *Decimal         `json:"latencyEstimate,omitempty"`
	EvidenceRefs    []Ref            `json:"evidenceRefs"`
}

func (p CompetenceProfile) Validate() error {
	return firstErr(
		validateSchema("competenceProfile", p.Schema),
		p.Key.Validate(), p.Counts.Validate(),
		validateID("competenceProfile.samplingWindow", p.SamplingWindow),
		condErr(p.Provenance != "test" && p.Provenance != "production", func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("competenceProfile.provenance must be test or production, got %q", p.Provenance), ErrInvalid)
		}),
		validateRequiredTime("competenceProfile.observedAt", p.ObservedAt),
		validateReasonSlice("competenceProfile.limitations", p.Limitations),
		validateIDSlice("competenceProfile.fallbacks", p.Fallbacks),
		validateOptDecimal("competenceProfile.costEstimate", p.CostEstimate),
		validateOptDecimal("competenceProfile.latencyEstimate", p.LatencyEstimate),
		validateSlice("competenceProfile.evidenceRefs", p.EvidenceRefs),
	)
}

func (p CompetenceProfile) Clone() CompetenceProfile {
	p.Key = p.Key.Clone()
	p.ObservedAt = p.ObservedAt.UTC()
	p.Limitations = slices.Clone(p.Limitations)
	p.Fallbacks = slices.Clone(p.Fallbacks)
	p.CostEstimate = p.CostEstimate.Clone()
	p.LatencyEstimate = p.LatencyEstimate.Clone()
	p.EvidenceRefs = slices.Clone(p.EvidenceRefs)
	return p
}

// CapabilityReading reports the five separate capability questions without
// collapsing them. Permission MUST always equal "recheck_required".
type CapabilityReading struct {
	Schema        int                `json:"schema"`
	Capability    string             `json:"capability"`
	Availability  string             `json:"availability"`
	Permission    string             `json:"permission"`
	Competence    string             `json:"competence"`
	Affordability string             `json:"affordability"`
	Fit           string             `json:"fit"`
	ObservedAt    time.Time          `json:"observedAt"`
	ExpiresAt     *time.Time         `json:"expiresAt,omitempty"`
	Profile       *CompetenceProfile `json:"profile,omitempty"`
}

// NewCapabilityReading initializes a CapabilityReading with Permission fixed to
// PermissionRecheckRequired.
func NewCapabilityReading(capability string, observedAt time.Time) CapabilityReading {
	return CapabilityReading{
		Schema: SchemaVersion, Capability: capability,
		Availability: "unknown", Permission: PermissionRecheckRequired,
		Competence: "unknown", Affordability: "unknown", Fit: "unknown",
		ObservedAt: observedAt.UTC(),
	}
}

func (r CapabilityReading) Validate() error {
	return firstErr(
		validateSchema("capabilityReading", r.Schema),
		validateID("capabilityReading.capability", r.Capability),
		condErr(r.Permission != PermissionRecheckRequired, func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("capabilityReading.permission must always be %q, got %q", PermissionRecheckRequired, r.Permission), ErrUnauthorized)
		}),
		checkLabels(
			[2]string{"capabilityReading.availability", r.Availability},
			[2]string{"capabilityReading.competence", r.Competence},
			[2]string{"capabilityReading.affordability", r.Affordability},
			[2]string{"capabilityReading.fit", r.Fit},
		),
		validateRequiredTime("capabilityReading.observedAt", r.ObservedAt),
		condErr(r.ExpiresAt != nil && r.ExpiresAt.Before(r.ObservedAt), func() error {
			return NewError(DiagIncompatible, "capabilityReading.expiresAt precedes observedAt", ErrInvalid)
		}),
		condErr(r.Profile != nil, func() error { return wrapField("capabilityReading.profile", r.Profile.Validate()) }),
	)
}

func (r CapabilityReading) Clone() CapabilityReading {
	r.ObservedAt = r.ObservedAt.UTC()
	r.ExpiresAt = cloneTimePtr(r.ExpiresAt)
	if r.Profile != nil {
		cp := r.Profile.Clone()
		r.Profile = &cp
	}
	return r
}

type capabilityReadingAlias CapabilityReading

func (r CapabilityReading) MarshalJSON() ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(capabilityReadingAlias(r))
}

func (r *CapabilityReading) UnmarshalJSON(data []byte) error {
	var a capabilityReadingAlias
	if err := DecodeStrictJSON(data, &a); err != nil {
		return err
	}
	cand := CapabilityReading(a)
	if err := cand.Validate(); err != nil {
		return err
	}
	*r = cand
	return nil
}

// Preference records one attributed preference inside a RelationshipEntry.
type Preference struct {
	ID         string         `json:"id"`
	Kind       PreferenceKind `json:"kind"`
	Key        string         `json:"key"`
	Value      string         `json:"value"`
	Source     Ref            `json:"source"`
	ScopeRef   string         `json:"scopeRef"`
	DeclaredAt time.Time      `json:"declaredAt"`
	Suppressed bool           `json:"suppressed,omitempty"`
}

func (p Preference) Validate() error {
	return firstErr(
		checkIDs([2]string{"preference.id", p.ID}, [2]string{"preference.key", p.Key}, [2]string{"preference.scopeRef", p.ScopeRef}),
		p.Kind.Validate(),
		validateReason("preference.value", p.Value),
		wrapField("preference.source", p.Source.Validate()),
		validateRequiredTime("preference.declaredAt", p.DeclaredAt),
	)
}

func (p Preference) Clone() Preference {
	p.DeclaredAt = p.DeclaredAt.UTC()
	return p
}

// RelationshipEntry stores scoped, attributed relationship experience.
// Never grants contact consent, disclosure, or execution authority.
type RelationshipEntry struct {
	Schema           int          `json:"schema"`
	ID               string       `json:"id"`
	Counterparty     string       `json:"counterparty"`
	AttributedRole   string       `json:"attributedRole"`
	ScopeRef         string       `json:"scopeRef"`
	Preferences      []Preference `json:"preferences"`
	InteractionRefs  []Ref        `json:"interactionRefs"`
	DisclosureLabels []string     `json:"disclosureLabels"`
	Uncertainty      string       `json:"uncertainty"`
}

// GrantsAuthority always returns false (matches mater/memory.Relationship).
func (RelationshipEntry) GrantsAuthority() bool { return false }

func (r RelationshipEntry) Validate() error {
	return firstErr(
		validateSchema("relationshipEntry", r.Schema),
		checkIDs([2]string{"relationshipEntry.id", r.ID}, [2]string{"relationshipEntry.counterparty", r.Counterparty}, [2]string{"relationshipEntry.scopeRef", r.ScopeRef}),
		checkLabels([2]string{"relationshipEntry.attributedRole", r.AttributedRole}, [2]string{"relationshipEntry.uncertainty", r.Uncertainty}),
		validateSlice("relationshipEntry.preferences", r.Preferences),
		validateSlice("relationshipEntry.interactionRefs", r.InteractionRefs),
		validateIDSlice("relationshipEntry.disclosureLabels", r.DisclosureLabels),
	)
}

func (r RelationshipEntry) Clone() RelationshipEntry {
	r.Preferences = cloneSlice(r.Preferences)
	r.InteractionRefs = slices.Clone(r.InteractionRefs)
	r.DisclosureLabels = slices.Clone(r.DisclosureLabels)
	return r
}

// CharterRef points to an externally versioned, human-approved charter.
type CharterRef struct {
	Ref        Ref       `json:"ref"`
	Authority  string    `json:"authority"`
	ApprovedAt time.Time `json:"approvedAt"`
}

func (c CharterRef) Validate() error {
	return firstErr(
		wrapField("charterRef.ref", c.Ref.Validate()),
		validateID("charterRef.authority", c.Authority),
		validateRequiredTime("charterRef.approvedAt", c.ApprovedAt),
	)
}

// CharacterRef points to an operator-approved, scope-bound character profile.
type CharacterRef struct {
	Ref        Ref       `json:"ref"`
	ScopeRef   string    `json:"scopeRef"`
	ApprovedBy string    `json:"approvedBy"`
	ApprovedAt time.Time `json:"approvedAt"`
}

func (c CharacterRef) Validate() error {
	return firstErr(
		wrapField("characterRef.ref", c.Ref.Validate()),
		checkIDs([2]string{"characterRef.scopeRef", c.ScopeRef}, [2]string{"characterRef.approvedBy", c.ApprovedBy}),
		validateRequiredTime("characterRef.approvedAt", c.ApprovedAt),
	)
}

// HabitEntry records an evidence-backed developed habit.
type HabitEntry struct {
	ID           string           `json:"id"`
	Summary      string           `json:"summary"`
	ScopeRef     string           `json:"scopeRef"`
	Stage        DevelopmentStage `json:"stage"`
	EvidenceRefs []Ref            `json:"evidenceRefs"`
	AdoptionRef  *Ref             `json:"adoptionRef,omitempty"`
}

func (h HabitEntry) Validate() error {
	return firstErr(
		checkIDs([2]string{"habitEntry.id", h.ID}, [2]string{"habitEntry.scopeRef", h.ScopeRef}),
		validateBoundedText("habitEntry.summary", h.Summary, MaxSummaryLen, false),
		h.Stage.Validate(),
		validateSlice("habitEntry.evidenceRefs", h.EvidenceRefs),
		validateOptRef("habitEntry.adoptionRef", h.AdoptionRef),
	)
}

func (h HabitEntry) Clone() HabitEntry {
	h.EvidenceRefs = slices.Clone(h.EvidenceRefs)
	h.AdoptionRef = h.AdoptionRef.Clone()
	return h
}

// DutyRef references one source-native obligation from the live ledger.
type DutyRef struct {
	ID       string `json:"id"`
	Task     string `json:"task,omitempty"`
	Target   string `json:"target,omitempty"`
	Owner    string `json:"owner"`
	Status   string `json:"status"`
	ScopeRef string `json:"scopeRef"`
}

func (d DutyRef) Validate() error {
	return firstErr(
		checkIDs([2]string{"dutyRef.id", d.ID}, [2]string{"dutyRef.owner", d.Owner}, [2]string{"dutyRef.scopeRef", d.ScopeRef}),
		checkOptIDs([2]string{"dutyRef.task", d.Task}, [2]string{"dutyRef.target", d.Target}),
		validateLabel("dutyRef.status", d.Status),
	)
}

// OperationRef references one owner-tracked pending or completed operation.
type OperationRef struct {
	ID            string    `json:"id"`
	Outcome       string    `json:"outcome"`
	DispatchCount Uint64Str `json:"dispatchCount"`
	Owner         string    `json:"owner,omitempty"`
	ScopeRef      string    `json:"scopeRef,omitempty"`
}

func (o OperationRef) Validate() error {
	return firstErr(
		validateID("operationRef.id", o.ID),
		validateLabel("operationRef.outcome", o.Outcome),
		checkOptIDs([2]string{"operationRef.owner", o.Owner}, [2]string{"operationRef.scopeRef", o.ScopeRef}),
	)
}

// ReceiptRef references one host-verified receipt. Delivery receipts are never
// interchangeable with review receipts.
type ReceiptRef struct {
	Ref     string `json:"ref"`
	Kind    string `json:"kind"`
	For     string `json:"for"`
	Task    string `json:"task,omitempty"`
	Purpose string `json:"purpose,omitempty"`
	Issuer  string `json:"issuer,omitempty"`
}

func (r ReceiptRef) Validate() error {
	return firstErr(
		checkIDs([2]string{"receiptRef.ref", r.Ref}, [2]string{"receiptRef.for", r.For}),
		validateLabel("receiptRef.kind", r.Kind),
		checkOptIDs([2]string{"receiptRef.task", r.Task}, [2]string{"receiptRef.purpose", r.Purpose}, [2]string{"receiptRef.issuer", r.Issuer}),
	)
}

func (r *ReceiptRef) Clone() *ReceiptRef {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

// LiveLedgerSnapshot carries host-bound, audience-isolated operational truth
// overlaid onto every Reading at read time.
type LiveLedgerSnapshot struct {
	Schema            int            `json:"schema"`
	Audience          Audience       `json:"audience"`
	Checkpoint        string         `json:"checkpoint"`
	OpenDuties        []DutyRef      `json:"openDuties"`
	Holds             []string       `json:"holds"`
	Vetoes            []string       `json:"vetoes"`
	Operations        []OperationRef `json:"operations"`
	Delivery          *ReceiptRef    `json:"delivery,omitempty"`
	Review            *ReceiptRef    `json:"review,omitempty"`
	HostStateRevision string         `json:"hostStateRevision"`
	CapturedAt        time.Time      `json:"capturedAt"`
}

func (s LiveLedgerSnapshot) Validate() error {
	return firstErr(
		validateSchema("liveLedgerSnapshot", s.Schema),
		s.Audience.Validate(),
		checkIDs([2]string{"liveLedgerSnapshot.checkpoint", s.Checkpoint}, [2]string{"liveLedgerSnapshot.hostStateRevision", s.HostStateRevision}),
		validateSlice("liveLedgerSnapshot.openDuties", s.OpenDuties),
		validateIDSlice("liveLedgerSnapshot.holds", s.Holds),
		validateReasonSlice("liveLedgerSnapshot.vetoes", s.Vetoes),
		validateSlice("liveLedgerSnapshot.operations", s.Operations),
		condErr(s.Delivery != nil, func() error { return wrapField("liveLedgerSnapshot.delivery", s.Delivery.Validate()) }),
		condErr(s.Review != nil, func() error { return wrapField("liveLedgerSnapshot.review", s.Review.Validate()) }),
		condErr(s.Delivery != nil && s.Review != nil && s.Delivery.Ref == s.Review.Ref, func() error {
			return NewError(DiagConflict, "delivery receipt cannot serve as review receipt", ErrConflict)
		}),
		validateRequiredTime("liveLedgerSnapshot.capturedAt", s.CapturedAt),
	)
}

func (s LiveLedgerSnapshot) Clone() LiveLedgerSnapshot {
	s.OpenDuties = slices.Clone(s.OpenDuties)
	s.Holds = slices.Clone(s.Holds)
	s.Vetoes = slices.Clone(s.Vetoes)
	s.Operations = slices.Clone(s.Operations)
	s.Delivery = s.Delivery.Clone()
	s.Review = s.Review.Clone()
	s.CapturedAt = s.CapturedAt.UTC()
	return s
}

// OperationalSnapshot is the persisted as-of observation payload of the
// Operations facet (never a replacement for the live ledger).
type OperationalSnapshot struct {
	Schema         int              `json:"schema"`
	Subject        Subject          `json:"subject"`
	IncarnationID  string           `json:"incarnationId"`
	ConfigRef      ConfigRef        `json:"configRef"`
	SourceHealth   []SourceCoverage `json:"sourceHealth"`
	UnresolvedRefs []string         `json:"unresolvedRefs"`
	ObservedAt     time.Time        `json:"observedAt"`
}

func (s OperationalSnapshot) Validate() error {
	return firstErr(
		validateSchema("operationalSnapshot", s.Schema),
		s.Subject.Validate(),
		validateID("operationalSnapshot.incarnationId", s.IncarnationID),
		s.ConfigRef.Validate(),
		validateSlice("operationalSnapshot.sourceHealth", s.SourceHealth),
		validateIDSlice("operationalSnapshot.unresolvedRefs", s.UnresolvedRefs),
		validateRequiredTime("operationalSnapshot.observedAt", s.ObservedAt),
	)
}

func (s OperationalSnapshot) Clone() OperationalSnapshot {
	s.SourceHealth = slices.Clone(s.SourceHealth)
	s.UnresolvedRefs = slices.Clone(s.UnresolvedRefs)
	s.ObservedAt = s.ObservedAt.UTC()
	return s
}

// DevelopmentEntry tracks one evidenced transition in the Development facet.
type DevelopmentEntry struct {
	Schema           int              `json:"schema"`
	ID               string           `json:"id"`
	PreviousClaimRef *Ref             `json:"previousClaimRef,omitempty"`
	NextClaimRef     *Ref             `json:"nextClaimRef,omitempty"`
	Stage            DevelopmentStage `json:"stage"`
	ChangeReason     string           `json:"changeReason"`
	TrialRef         *Ref             `json:"trialRef,omitempty"`
	HoldoutRef       *Ref             `json:"holdoutRef,omitempty"`
	AdoptionRef      *Ref             `json:"adoptionRef,omitempty"`
	WithdrawalRef    *Ref             `json:"withdrawalRef,omitempty"`
	ConfigRef        ConfigRef        `json:"configRef"`
	ObservedAt       time.Time        `json:"observedAt"`
}

func (e DevelopmentEntry) Validate() error {
	return firstErr(
		validateSchema("developmentEntry", e.Schema),
		validateID("developmentEntry.id", e.ID),
		e.Stage.Validate(),
		validateReason("developmentEntry.changeReason", e.ChangeReason),
		validateOptRef("developmentEntry.previousClaimRef", e.PreviousClaimRef),
		validateOptRef("developmentEntry.nextClaimRef", e.NextClaimRef),
		validateOptRef("developmentEntry.trialRef", e.TrialRef),
		validateOptRef("developmentEntry.holdoutRef", e.HoldoutRef),
		validateOptRef("developmentEntry.adoptionRef", e.AdoptionRef),
		validateOptRef("developmentEntry.withdrawalRef", e.WithdrawalRef),
		e.ConfigRef.Validate(),
		validateRequiredTime("developmentEntry.observedAt", e.ObservedAt),
	)
}

func (e DevelopmentEntry) Clone() DevelopmentEntry {
	e.PreviousClaimRef = e.PreviousClaimRef.Clone()
	e.NextClaimRef = e.NextClaimRef.Clone()
	e.TrialRef = e.TrialRef.Clone()
	e.HoldoutRef = e.HoldoutRef.Clone()
	e.AdoptionRef = e.AdoptionRef.Clone()
	e.WithdrawalRef = e.WithdrawalRef.Clone()
	e.ObservedAt = e.ObservedAt.UTC()
	return e
}

// Question is an entry in the separate bounded reflection input journal.
type Question struct {
	Schema              int      `json:"schema"`
	ID                  string   `json:"id"`
	Audience            Audience `json:"audience"`
	ObjectiveRef        Ref      `json:"objectiveRef"`
	Topic               string   `json:"topic"`
	TriggerRef          Ref      `json:"triggerRef"`
	Dependencies        []Ref    `json:"dependencies"`
	EstimatedValue      *Decimal `json:"estimatedValue,omitempty"`
	EstimatedCost       *Decimal `json:"estimatedCost,omitempty"`
	ResolutionMethod    string   `json:"resolutionMethod"`
	NextReviewCondition string   `json:"nextReviewCondition"`
	Status              string   `json:"status"`
	DedupKey            string   `json:"dedupKey,omitempty"`
}

func (q Question) Validate() error {
	return firstErr(
		validateSchema("question", q.Schema),
		validateID("question.id", q.ID),
		q.Audience.Validate(),
		wrapField("question.objectiveRef", q.ObjectiveRef.Validate()),
		validateReason("question.topic", q.Topic),
		wrapField("question.triggerRef", q.TriggerRef.Validate()),
		validateSlice("question.dependencies", q.Dependencies),
		validateOptDecimal("question.estimatedValue", q.EstimatedValue),
		validateOptDecimal("question.estimatedCost", q.EstimatedCost),
		checkLabels([2]string{"question.resolutionMethod", q.ResolutionMethod}, [2]string{"question.status", q.Status}),
		validateReason("question.nextReviewCondition", q.NextReviewCondition),
		validateOptionalID("question.dedupKey", q.DedupKey),
	)
}

func (q Question) Clone() Question {
	q.Dependencies = slices.Clone(q.Dependencies)
	q.EstimatedValue = q.EstimatedValue.Clone()
	q.EstimatedCost = q.EstimatedCost.Clone()
	return q
}

// Proposal is an untrusted reflection suggestion. Never a validated claim,
// grant, or trial launch authorization.
type Proposal struct {
	Schema                int              `json:"schema"`
	ID                    string           `json:"id"`
	QuestionRef           Ref              `json:"questionRef"`
	Origin                ProvenanceOrigin `json:"origin"`
	Method                string           `json:"method"`
	EvidenceRefs          []Ref            `json:"evidenceRefs"`
	Hypotheses            []string         `json:"hypotheses"`
	Questions             []string         `json:"questions"`
	CorrectionRequests    []string         `json:"correctionRequests"`
	ExperimentSuggestions []string         `json:"experimentSuggestions"`
}

// Untrusted always returns true.
func (Proposal) Untrusted() bool { return true }

func (p Proposal) Validate() error {
	return firstErr(
		validateSchema("proposal", p.Schema),
		validateID("proposal.id", p.ID),
		wrapField("proposal.questionRef", p.QuestionRef.Validate()),
		p.Origin.Validate(),
		validateLabel("proposal.method", p.Method),
		validateSlice("proposal.evidenceRefs", p.EvidenceRefs),
		validateReasonSlice("proposal.hypotheses", p.Hypotheses),
		validateReasonSlice("proposal.questions", p.Questions),
		validateReasonSlice("proposal.correctionRequests", p.CorrectionRequests),
		validateReasonSlice("proposal.experimentSuggestions", p.ExperimentSuggestions),
	)
}

func (p Proposal) Clone() Proposal {
	p.EvidenceRefs = slices.Clone(p.EvidenceRefs)
	p.Hypotheses = slices.Clone(p.Hypotheses)
	p.Questions = slices.Clone(p.Questions)
	p.CorrectionRequests = slices.Clone(p.CorrectionRequests)
	p.ExperimentSuggestions = slices.Clone(p.ExperimentSuggestions)
	return p
}

// EvidenceTree is the bounded explanation returned by Explainer.Explain.
type EvidenceTree struct {
	Schema     int            `json:"schema"`
	Root       Claim          `json:"root"`
	Supporting []EvidenceRef  `json:"supporting"`
	Contrary   []EvidenceRef  `json:"contrary"`
	Children   []EvidenceTree `json:"children"`
	Depth      int            `json:"depth"`
	Truncated  bool           `json:"truncated"`
}

func (t EvidenceTree) Validate() error { return t.validateDepth(0) }

func (t EvidenceTree) validateDepth(depth int) error {
	if depth > MaxExplanationDepth || t.Depth < 0 || t.Depth > MaxExplanationDepth {
		return NewError(DiagBudgetExceeded, "evidenceTree exceeds MaxExplanationDepth", ErrBudgetExceeded)
	}
	if err := firstErr(
		validateSchema("evidenceTree", t.Schema),
		t.Root.Validate(),
		validateSlice("evidenceTree.supporting", t.Supporting),
		validateSlice("evidenceTree.contrary", t.Contrary),
		condErr(len(t.Children) > MaxListItems, func() error { return NewError(DiagBudgetExceeded, "evidenceTree.children exceeds limit", ErrInvalid) }),
	); err != nil {
		return err
	}
	for i, ch := range t.Children {
		if err := wrapField(fmt.Sprintf("evidenceTree.children[%d]", i), ch.validateDepth(depth+1)); err != nil {
			return err
		}
	}
	return nil
}

func (t EvidenceTree) Clone() EvidenceTree {
	t.Root = t.Root.Clone()
	t.Supporting = cloneSlice(t.Supporting)
	t.Contrary = cloneSlice(t.Contrary)
	t.Children = cloneSlice(t.Children)
	return t
}

// DiffEntry describes one visible field/item change between two generations.
type DiffEntry struct {
	Path   string          `json:"path"`
	Facet  FacetKind       `json:"facet"`
	Op     string          `json:"op"`
	Before json.RawMessage `json:"before,omitempty"`
	After  json.RawMessage `json:"after,omitempty"`
}

func (e DiffEntry) Validate() error {
	return firstErr(
		validateID("diffEntry.path", e.Path),
		e.Facet.Validate(),
		condErr(e.Op != "add" && e.Op != "remove" && e.Op != "replace", func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("unknown diff op %q", e.Op), ErrInvalid)
		}),
		condErr(len(e.Before) > 0, func() error { return validateRawJSON("diffEntry.before", e.Before, MaxReadingBytes) }),
		condErr(len(e.After) > 0, func() error { return validateRawJSON("diffEntry.after", e.After, MaxReadingBytes) }),
	)
}

func (e DiffEntry) Clone() DiffEntry {
	e.Before = slices.Clone(e.Before)
	e.After = slices.Clone(e.After)
	return e
}

// VisibleDiff is the audience-filtered output of Explainer.Compare.
type VisibleDiff struct {
	Schema            int         `json:"schema"`
	Audience          Audience    `json:"audience"`
	LeftGenerationID  string      `json:"leftGenerationId"`
	RightGenerationID string      `json:"rightGenerationId"`
	Entries           []DiffEntry `json:"entries"`
}

func (d VisibleDiff) Validate() error {
	return firstErr(
		validateSchema("visibleDiff", d.Schema),
		d.Audience.Validate(),
		checkIDs([2]string{"visibleDiff.leftGenerationId", d.LeftGenerationID}, [2]string{"visibleDiff.rightGenerationId", d.RightGenerationID}),
		validateSlice("visibleDiff.entries", d.Entries),
	)
}

func (d VisibleDiff) Clone() VisibleDiff {
	d.Entries = cloneSlice(d.Entries)
	return d
}

// Counterfactual is the read-only disposable-overlay output of Explainer.Simulate.
// HeadWrites MUST always be 0.
type Counterfactual struct {
	Schema            int       `json:"schema"`
	Audience          Audience  `json:"audience"`
	BaseGenerationID  string    `json:"baseGenerationId"`
	RemovedRefs       []string  `json:"removedRefs"`
	Unaffected        []string  `json:"unaffected"`
	NewlyAffected     []string  `json:"newlyAffected"`
	Fallbacks         []string  `json:"fallbacks"`
	Revalidation      []string  `json:"revalidation"`
	Unavailable       []string  `json:"unavailable"`
	AffectedQuestions []string  `json:"affectedQuestions"`
	OutstandingDuties []DutyRef `json:"outstandingDuties"`
	HeadWrites        Uint64Str `json:"headWrites"`
}

func (c Counterfactual) Validate() error {
	return firstErr(
		validateSchema("counterfactual", c.Schema),
		c.Audience.Validate(),
		validateID("counterfactual.baseGenerationId", c.BaseGenerationID),
		condErr(c.HeadWrites != 0, func() error {
			return NewError(DiagConflict, "counterfactual simulation must have headWrites == 0", ErrInvalid)
		}),
		validateIDSlice("counterfactual.removedRefs", c.RemovedRefs),
		validateIDSlice("counterfactual.unaffected", c.Unaffected),
		validateIDSlice("counterfactual.newlyAffected", c.NewlyAffected),
		validateIDSlice("counterfactual.fallbacks", c.Fallbacks),
		validateIDSlice("counterfactual.revalidation", c.Revalidation),
		validateIDSlice("counterfactual.unavailable", c.Unavailable),
		validateIDSlice("counterfactual.affectedQuestions", c.AffectedQuestions),
		validateSlice("counterfactual.outstandingDuties", c.OutstandingDuties),
	)
}

func (c Counterfactual) Clone() Counterfactual {
	c.RemovedRefs = slices.Clone(c.RemovedRefs)
	c.Unaffected = slices.Clone(c.Unaffected)
	c.NewlyAffected = slices.Clone(c.NewlyAffected)
	c.Fallbacks = slices.Clone(c.Fallbacks)
	c.Revalidation = slices.Clone(c.Revalidation)
	c.Unavailable = slices.Clone(c.Unavailable)
	c.AffectedQuestions = slices.Clone(c.AffectedQuestions)
	c.OutstandingDuties = slices.Clone(c.OutstandingDuties)
	return c
}

// -----------------------------------------------------------------------------
// Narrow, separate v1 ports (never combine into one god handle).
// -----------------------------------------------------------------------------

// SourceReader opens repeatable, audience-scoped snapshot cuts for one source.
type SourceReader interface {
	OpenSnapshot(ctx context.Context, audience Audience, sourceID string, limits Limits) (SnapshotCut, error)
}

// SnapshotCut iterates immutable pages of a single pinned source snapshot.
type SnapshotCut interface {
	Pin() SourcePin
	NextPage(ctx context.Context, cursor string, pageSize int) (items []json.RawMessage, nextCursor string, done bool, err error)
	Close() error
}

// FacetReducer deterministically computes one immutable facet payload without
// mutable global state.
type FacetReducer interface {
	Kind() FacetKind
	Reduce(ctx context.Context, cut Cut, snapshots map[string][]json.RawMessage, limits Limits) (FacetPayload, error)
}

// ObjectStore persists and reads immutable, content-addressed canonical objects.
type ObjectStore interface {
	Put(ctx context.Context, digest Digest, data []byte) error
	Get(ctx context.Context, digest Digest) ([]byte, error)
	Has(ctx context.Context, digest Digest) (bool, error)
}

// HeadStore reads and conditionally advances one (Subject, Partition) head.
type HeadStore interface {
	GetHead(ctx context.Context, subject Subject, partition string) (HeadValue, bool, error)
	CompareAndSwapHead(ctx context.Context, expected *HeadValue, next HeadValue) (HeadValue, error)
}

// SubjectCoordinator serializes subject-level publication ownership fences
// across partitions without conferring execution authority over work.
type SubjectCoordinator interface {
	CurrentEpoch(ctx context.Context, subject Subject) (Uint64Str, error)
	AcquirePublishFence(ctx context.Context, subject Subject, instanceID string, ttl time.Duration) (epoch Uint64Str, token string, err error)
	ValidatePublishFence(ctx context.Context, subject Subject, epoch Uint64Str, token string) error
}

// ClaimDependencyReader queries scoped dependency edges and affected claim sets.
type ClaimDependencyReader interface {
	AffectedBy(ctx context.Context, subject Subject, rootRefs []Ref, maxDepth int) ([]Ref, error)
	EdgesFor(ctx context.Context, subject Subject, claimRef Ref) ([]ClaimEdge, error)
}

// ExperimentReader is a strictly read-only port over verified development and
// experiment outcomes (never launch, apply, takeover, or rollback).
type ExperimentReader interface {
	ReadDevelopment(ctx context.Context, audience Audience, limits Limits) ([]DevelopmentEntry, SourceCoverage, error)
}

// WakeSink emits deduplicated wake requests for affected subjects without
// scanning or executing work.
type WakeSink interface {
	RequestWake(ctx context.Context, subject Subject, dedupKey string, reason string) error
}

// Builder produces a validated candidate Generation without publishing a head.
type Builder interface {
	Build(ctx context.Context, cut Cut, snapshots map[string]SnapshotCut, limits Limits) (Generation, error)
}

// Publisher atomically advances a partition head for an authorized primary.
// Keep private to the trusted composition root, never expose to a model tool.
type Publisher interface {
	Publish(ctx context.Context, incarnation Incarnation, ownerEpoch Uint64Str, expected *HeadValue, candidate Generation) (HeadValue, error)
}

// Reader compiles one bounded, read-only Reading joined with current ledger truth.
type Reader interface {
	Read(ctx context.Context, binding ReadingBinding, ledger LiveLedgerSnapshot, limits Limits) (Reading, error)
}

// Explainer provides scoped, read-only inspection, diffing, and counterfactual
// simulation without mutating durable state.
type Explainer interface {
	Explain(ctx context.Context, binding ReadingBinding, scopedClaimRef Ref, limits Limits) (EvidenceTree, error)
	Compare(ctx context.Context, binding ReadingBinding, leftID, rightID string, limits Limits) (VisibleDiff, error)
	Simulate(ctx context.Context, binding ReadingBinding, removedRefs []string, limits Limits) (Counterfactual, error)
}

// Proposer returns an untrusted proposal for a Question, or ok=false to abstain.
type Proposer interface {
	Propose(ctx context.Context, reading Reading, question Question) (proposal Proposal, ok bool, err error)
}

// ScopedAuthorizer checks caller read eligibility in the trusted host. It never
// accepts a Generation, Reading, Claim, or CapabilityReading as proof.
type ScopedAuthorizer interface {
	AuthorizeRead(ctx context.Context, audience Audience, profile ReadingProfile, policyRevision string) error
}

// -----------------------------------------------------------------------------
// Strict JSON & validation helpers shared inside package self.
// -----------------------------------------------------------------------------

type validator interface{ Validate() error }
type cloner[T any] interface{ Clone() T }

var (
	timeType            = reflect.TypeFor[time.Time]()
	rawMessageType      = reflect.TypeFor[json.RawMessage]()
	jsonUnmarshalerType = reflect.TypeFor[json.Unmarshaler]()
	textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
)

// DecodeStrictJSON decodes a single UTF-8 JSON value into dst while rejecting
// invalid UTF-8, duplicate object keys, excessive nesting, unknown or
// wrong-case struct JSON tags, wrong fixed-length array counts, unexpected
// nulls for non-pointer values, and trailing data prior to binding.
func DecodeStrictJSON(data []byte, dst any) error {
	rv := reflect.ValueOf(dst)
	if !rv.IsValid() || rv.Kind() != reflect.Pointer || rv.IsNil() {
		return NewError(DiagIncompatible, "DecodeStrictJSON requires a non-nil pointer destination", ErrInvalid)
	}
	if !utf8.Valid(data) {
		return NewError(DiagCorrupt, "invalid UTF-8 in JSON payload", ErrInvalid)
	}
	if err := checkJSONAgainstType(data, MaxJSONNestingDepth, rv.Type().Elem()); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return NewError(DiagIncompatible, fmt.Sprintf("strict JSON decode failed: %v", err), ErrInvalid)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return NewError(DiagIncompatible, "trailing data after JSON value", ErrInvalid)
	}
	return nil
}

func checkJSONStructure(data []byte, maxDepth int) error {
	return checkJSONAgainstType(data, maxDepth, nil)
}

func checkJSONAgainstType(data []byte, maxDepth int, target reflect.Type) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := validateJSONType(dec, 0, maxDepth, target, false); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return NewError(DiagIncompatible, "trailing data after JSON value", ErrInvalid)
	}
	return nil
}

func validateJSONType(dec *json.Decoder, depth, maxDepth int, t reflect.Type, allowNull bool) error {
	tok, err := dec.Token()
	if err != nil {
		return NewError(DiagCorrupt, fmt.Sprintf("malformed JSON: %v", err), ErrInvalid)
	}
	for t != nil && t.Kind() == reflect.Pointer {
		allowNull = true
		t = t.Elem()
	}
	if tok == nil {
		if t == nil || allowNull || t == rawMessageType || t.Kind() == reflect.Slice || t.Kind() == reflect.Map || t.Kind() == reflect.Interface {
			return nil
		}
		return NewError(DiagIncompatible, fmt.Sprintf("unexpected null for %s", t.Kind()), ErrInvalid)
	}
	if t == rawMessageType {
		return validateJSONToken(dec, tok, depth, maxDepth, nil)
	}
	// Custom json.Unmarshaler / TextUnmarshaler types (including time.Time,
	// Audience, Generation, Decimal, CapabilityReading, Uint64Str, Digest, and
	// enums) decode their own inner representation; still enforce duplicate-key
	// and nesting checks here while their UnmarshalJSON enforces exact tags and
	// fixed array lengths on non-unmarshaler alias types.
	if t != nil && (t == timeType || reflect.PointerTo(t).Implements(jsonUnmarshalerType) || reflect.PointerTo(t).Implements(textUnmarshalerType)) {
		return validateJSONToken(dec, tok, depth, maxDepth, nil)
	}
	return validateJSONToken(dec, tok, depth, maxDepth, t)
}

func validateJSONToken(dec *json.Decoder, tok json.Token, depth, maxDepth int, t reflect.Type) error {
	delim, ok := tok.(json.Delim)
	if !ok {
		if t != nil && (t.Kind() == reflect.Struct || t.Kind() == reflect.Map) {
			return NewError(DiagIncompatible, fmt.Sprintf("expected JSON object for %s", t.Kind()), ErrInvalid)
		}
		if t != nil && t.Kind() == reflect.Array {
			return NewError(DiagIncompatible, fmt.Sprintf("expected JSON array of length %d", t.Len()), ErrInvalid)
		}
		return nil
	}
	if depth+1 > maxDepth {
		return NewError(DiagBudgetExceeded, "JSON nesting depth exceeded", ErrInvalid)
	}
	switch delim {
	case '{':
		var fields map[string]reflect.Type
		var mapElem reflect.Type
		isStruct := false
		if t != nil {
			switch t.Kind() {
			case reflect.Struct:
				isStruct = true
				fields = structJSONFields(t)
			case reflect.Map:
				mapElem = t.Elem()
			case reflect.Interface:
				// Generic map/any target.
			default:
				return NewError(DiagIncompatible, fmt.Sprintf("unexpected JSON object for %s", t.Kind()), ErrInvalid)
			}
		}
		seen := make(map[string]struct{})
		for dec.More() {
			kt, err := dec.Token()
			if err != nil {
				return NewError(DiagCorrupt, fmt.Sprintf("malformed JSON key: %v", err), ErrInvalid)
			}
			key, ok := kt.(string)
			if !ok {
				return NewError(DiagCorrupt, "expected JSON object key string", ErrInvalid)
			}
			if _, dup := seen[key]; dup {
				return NewError(DiagIncompatible, fmt.Sprintf("duplicate JSON key %q", key), ErrInvalid)
			}
			seen[key] = struct{}{}
			var elemType reflect.Type
			if isStruct {
				ft, exists := fields[key]
				if !exists {
					return NewError(DiagIncompatible, fmt.Sprintf("unknown or wrong-case JSON key %q", key), ErrInvalid)
				}
				elemType = ft
			} else if mapElem != nil {
				elemType = mapElem
			}
			if err := validateJSONType(dec, depth+1, maxDepth, elemType, false); err != nil {
				return err
			}
		}
	case '[':
		var elemType reflect.Type
		fixedLen := -1
		if t != nil {
			switch t.Kind() {
			case reflect.Array:
				fixedLen = t.Len()
				elemType = t.Elem()
			case reflect.Slice:
				elemType = t.Elem()
			case reflect.Interface:
				// Generic slice/any target.
			default:
				return NewError(DiagIncompatible, fmt.Sprintf("unexpected JSON array for %s", t.Kind()), ErrInvalid)
			}
		}
		count := 0
		for dec.More() {
			if fixedLen >= 0 && count >= fixedLen {
				return NewError(DiagIncompatible, fmt.Sprintf("JSON array length exceeds fixed length %d", fixedLen), ErrInvalid)
			}
			if err := validateJSONType(dec, depth+1, maxDepth, elemType, false); err != nil {
				return err
			}
			count++
		}
		if fixedLen >= 0 && count != fixedLen {
			return NewError(DiagIncompatible, fmt.Sprintf("expected JSON array of length %d, got %d", fixedLen, count), ErrInvalid)
		}
	}
	if _, err := dec.Token(); err != nil {
		return NewError(DiagCorrupt, fmt.Sprintf("unterminated JSON container: %v", err), ErrInvalid)
	}
	return nil
}

func structJSONFields(t reflect.Type) map[string]reflect.Type {
	out := make(map[string]reflect.Type, t.NumField())
	var collect func(reflect.Type)
	collect = func(cur reflect.Type) {
		var embedded []reflect.Type
		for i := 0; i < cur.NumField(); i++ {
			f := cur.Field(i)
			tag := f.Tag.Get("json")
			if tag == "-" {
				continue
			}
			name, _, _ := strings.Cut(tag, ",")
			if f.Anonymous && name == "" {
				ft := f.Type
				if ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if ft.Kind() == reflect.Struct {
					embedded = append(embedded, ft)
					continue
				}
			}
			if !f.IsExported() {
				continue
			}
			if name == "" {
				name = f.Name
			}
			if _, exists := out[name]; !exists {
				out[name] = f.Type
			}
		}
		for _, et := range embedded {
			collect(et)
		}
	}
	collect(t)
	return out
}

func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func condErr(cond bool, fn func() error) error {
	if !cond {
		return nil
	}
	return fn()
}

func wrapField(field string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", field, err)
}

func checkEnum[T ~string](kind string, v T, ok bool) error {
	if !ok {
		return NewError(DiagIncompatible, fmt.Sprintf("unknown %s %q", kind, string(v)), ErrInvalid)
	}
	return nil
}

func marshalEnum(s string, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	return json.Marshal(s)
}

func parseEnum[T ~string](data []byte, dst *T, validate func(T) error) error {
	var s string
	if err := unmarshalStrictString(data, &s); err != nil {
		return err
	}
	v := T(s)
	if err := validate(v); err != nil {
		return err
	}
	*dst = v
	return nil
}

func unmarshalStrictString(data []byte, dst *string) error {
	if !utf8.Valid(data) {
		return NewError(DiagCorrupt, "invalid UTF-8 in JSON string", ErrInvalid)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) < 2 || trimmed[0] != '"' {
		return NewError(DiagIncompatible, "expected JSON string", ErrInvalid)
	}
	return json.Unmarshal(trimmed, dst)
}

func isCanonicalUnsignedDecimal(s string) bool {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isCanonicalSignedDecimal(s string) bool {
	if s == "" {
		return false
	}
	if s[0] == '-' {
		return s[1:] != "0" && isCanonicalUnsignedDecimal(s[1:])
	}
	return isCanonicalUnsignedDecimal(s)
}

func validateSchema(name string, got int) error {
	if got != SchemaVersion {
		return NewError(DiagIncompatible, fmt.Sprintf("%s schema %d != %d", name, got, SchemaVersion), ErrInvalid)
	}
	return nil
}

func validateRequiredTime(field string, t time.Time) error {
	if t.IsZero() {
		return NewError(DiagUnknown, field+" is required", ErrInvalid)
	}
	return nil
}

func checkIDs(pairs ...[2]string) error {
	for _, kv := range pairs {
		if err := validateID(kv[0], kv[1]); err != nil {
			return err
		}
	}
	return nil
}

func checkOptIDs(pairs ...[2]string) error {
	for _, kv := range pairs {
		if err := validateOptionalID(kv[0], kv[1]); err != nil {
			return err
		}
	}
	return nil
}

func checkLabels(pairs ...[2]string) error {
	for _, kv := range pairs {
		if err := validateLabel(kv[0], kv[1]); err != nil {
			return err
		}
	}
	return nil
}

func validateOptRef(field string, r *Ref) error {
	if r == nil {
		return nil
	}
	return wrapField(field, r.Validate())
}

func validateOptDecimal(field string, d *Decimal) error {
	if d == nil {
		return nil
	}
	return wrapField(field, d.Validate())
}

func validateSlice[T validator](field string, xs []T) error {
	if len(xs) > MaxListItems {
		return NewError(DiagBudgetExceeded, fmt.Sprintf("%s count %d exceeds max %d", field, len(xs), MaxListItems), ErrInvalid)
	}
	for i, x := range xs {
		if err := x.Validate(); err != nil {
			return fmt.Errorf("%s[%d]: %w", field, i, err)
		}
	}
	return nil
}

func cloneSlice[T cloner[T]](in []T) []T {
	if in == nil {
		return nil
	}
	out := make([]T, len(in))
	for i, x := range in {
		out[i] = x.Clone()
	}
	return out
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func validateParentLink(name string, seq Uint64Str, id, parent string) error {
	if seq == 1 && parent != "" {
		return NewError(DiagConflict, name+" sequence 1 must not specify parentId", ErrInvalid)
	}
	if seq > 1 && parent == "" {
		return NewError(DiagIncompleteHistory, name+" sequence > 1 requires parentId", ErrInvalid)
	}
	if parent != "" {
		if err := validateID(name+".parentId", parent); err != nil {
			return err
		}
		if parent == id {
			return NewError(DiagConflict, name+".parentId cannot equal generationId", ErrConflict)
		}
	}
	return nil
}

func validateRawJSON(field string, raw json.RawMessage, maxBytes int) error {
	if len(raw) == 0 {
		return NewError(DiagIncompleteHistory, field+" must not be empty", ErrInvalid)
	}
	if len(raw) > maxBytes {
		return NewError(DiagBudgetExceeded, fmt.Sprintf("%s length %d exceeds max %d", field, len(raw), maxBytes), ErrBudgetExceeded)
	}
	if !utf8.Valid(raw) {
		return NewError(DiagCorrupt, field+" contains invalid UTF-8", ErrInvalid)
	}
	return wrapField(field, checkJSONStructure(raw, MaxJSONNestingDepth))
}
