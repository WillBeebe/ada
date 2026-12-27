package self

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// SchemaVersion is the frozen v1 schema revision for all Sui self-model types.
const SchemaVersion = 1

// AudienceTupleDomain is the domain tag hashed by Audience.PartitionKey.
// It matches github.com/WillBeebe/mater/memory.Audience.Key exactly.
const AudienceTupleDomain = "audience/v1"

// SubjectTupleDomain is the domain tag hashed by Subject.Key.
const SubjectTupleDomain = "subject/v1"

// Subject uniquely identifies one persistent Ada across restarts and model
// swaps. It must equal memory.Engine.Identity() and the approved manifest.
// Never reuse a Subject for a permanent fork.
type Subject struct {
	Tenant string `json:"tenant"`
	ID     string `json:"subject"`
}

// Validate checks that Tenant and ID are non-empty, valid, bounded tokens.
func (s Subject) Validate() error {
	if err := validateID("subject.tenant", s.Tenant); err != nil {
		return err
	}
	if err := validateID("subject.subject", s.ID); err != nil {
		return err
	}
	return nil
}

// Equal reports exact equality of tenant and subject ID.
func (s Subject) Equal(other Subject) bool {
	return s.Tenant == other.Tenant && s.ID == other.ID
}

// MatchesIdentity reports whether s equals (tenant, subject) as returned by
// mater/memory.Engine.Identity.
func (s Subject) MatchesIdentity(tenant, subject string) bool {
	return s.Tenant == tenant && s.ID == subject
}

// String returns a human-readable scoped label (not a storage path or credential).
func (s Subject) String() string {
	return s.Tenant + "/" + s.ID
}

// Key returns a lowercase 64-hex SHA-256 digest over ["subject/v1", tenant, id].
func (s Subject) Key() string {
	return tupleDigest(SubjectTupleDomain, s.Tenant, s.ID)
}

// Clone returns a pointer to a copy of s, or nil if s is nil.
func (s *Subject) Clone() *Subject {
	if s == nil {
		return nil
	}
	cp := *s
	return &cp
}

// Lineage records the creation and any permitted origin reference of a Subject.
type Lineage struct {
	Schema        int       `json:"schema"`
	Subject       Subject   `json:"subject"`
	CreatedAt     time.Time `json:"createdAt"`
	OriginRef     *Ref      `json:"originRef,omitempty"`
	OriginSubject *Subject  `json:"originSubject,omitempty"`
}

// NewLineage builds a validated root Lineage with a UTC-normalized timestamp.
func NewLineage(subject Subject, createdAt time.Time, originRef *Ref) (Lineage, error) {
	l := Lineage{
		Schema:    SchemaVersion,
		Subject:   subject,
		CreatedAt: createdAt.UTC(),
		OriginRef: originRef.Clone(),
	}
	if err := l.Validate(); err != nil {
		return Lineage{}, err
	}
	return l, nil
}

// Validate checks schema version, subject, timestamp, and optional origin links.
func (l Lineage) Validate() error {
	if l.Schema != SchemaVersion {
		return NewError(DiagIncompatible, fmt.Sprintf("lineage schema %d != %d", l.Schema, SchemaVersion), ErrInvalid)
	}
	if err := l.Subject.Validate(); err != nil {
		return err
	}
	if l.CreatedAt.IsZero() {
		return NewError(DiagUnknown, "lineage.createdAt is required", ErrInvalid)
	}
	if l.OriginRef != nil {
		if err := l.OriginRef.Validate(); err != nil {
			return fmt.Errorf("lineage.originRef: %w", err)
		}
	}
	if l.OriginSubject != nil {
		if err := l.OriginSubject.Validate(); err != nil {
			return fmt.Errorf("lineage.originSubject: %w", err)
		}
		if l.OriginSubject.Tenant != l.Subject.Tenant {
			return NewError(DiagIncompatible, "lineage.originSubject tenant mismatch", ErrInvalid)
		}
		if l.OriginSubject.Equal(l.Subject) {
			return NewError(DiagConflict, "lineage.originSubject cannot equal subject", ErrInvalid)
		}
	}
	return nil
}

// Clone returns a deep copy of l with CreatedAt normalized to UTC.
func (l Lineage) Clone() Lineage {
	l.CreatedAt = l.CreatedAt.UTC()
	l.OriginRef = l.OriginRef.Clone()
	l.OriginSubject = l.OriginSubject.Clone()
	return l
}

// ForkResult is the output of a permanent subject fork. By construction it
// inherits zero grants, zero live duties, and zero private history. Any later
// transfer requires an explicit decision in the owning system.
type ForkResult struct {
	Schema           int           `json:"schema"`
	Subject          Subject       `json:"subject"`
	Lineage          Lineage       `json:"lineage"`
	InheritedGrants  []string      `json:"inheritedGrants"`
	InheritedDuties  []DutyRef     `json:"inheritedDuties"`
	InheritedHistory []EvidenceRef `json:"inheritedHistory"`
}

// Validate verifies schema, subject/lineage consistency, and that a fork
// carries zero inherited grants, duties, or private history.
func (r ForkResult) Validate() error {
	if r.Schema != SchemaVersion {
		return NewError(DiagIncompatible, fmt.Sprintf("forkResult schema %d != %d", r.Schema, SchemaVersion), ErrInvalid)
	}
	if err := r.Subject.Validate(); err != nil {
		return err
	}
	if err := r.Lineage.Validate(); err != nil {
		return err
	}
	if !r.Lineage.Subject.Equal(r.Subject) {
		return NewError(DiagConflict, "forkResult lineage subject mismatch", ErrInvalid)
	}
	if r.Lineage.OriginSubject == nil || r.Lineage.OriginSubject.Equal(r.Subject) {
		return NewError(DiagConflict, "forkResult requires distinct originSubject", ErrInvalid)
	}
	if len(r.InheritedGrants) != 0 || len(r.InheritedDuties) != 0 || len(r.InheritedHistory) != 0 {
		return NewError(DiagConflict, "forkResult must inherit zero grants, duties, and private history", ErrInvalid)
	}
	return nil
}

// Clone returns a deep copy of r with non-nil empty inherited slices.
func (r ForkResult) Clone() ForkResult {
	return ForkResult{
		Schema:           r.Schema,
		Subject:          r.Subject,
		Lineage:          r.Lineage.Clone(),
		InheritedGrants:  []string{},
		InheritedDuties:  []DutyRef{},
		InheritedHistory: []EvidenceRef{},
	}
}

// Fork creates a permanent fork of parent under newSubjectID within the same
// tenant. It rejects reusing parent.ID, records only the optional permitted
// originRef and origin subject identifier, and returns zero inherited grants,
// duties, or private history.
func Fork(parent Subject, newSubjectID string, createdAt time.Time, originRef *Ref) (ForkResult, error) {
	if err := parent.Validate(); err != nil {
		return ForkResult{}, err
	}
	child := Subject{Tenant: parent.Tenant, ID: newSubjectID}
	if err := child.Validate(); err != nil {
		return ForkResult{}, err
	}
	if child.Equal(parent) {
		return ForkResult{}, NewError(DiagConflict, "fork must allocate a distinct subject id", ErrInvalid)
	}
	origin := parent
	lineage := Lineage{
		Schema:        SchemaVersion,
		Subject:       child,
		CreatedAt:     createdAt.UTC(),
		OriginRef:     originRef.Clone(),
		OriginSubject: &origin,
	}
	if err := lineage.Validate(); err != nil {
		return ForkResult{}, err
	}
	return ForkResult{
		Schema:           SchemaVersion,
		Subject:          child,
		Lineage:          lineage,
		InheritedGrants:  []string{},
		InheritedDuties:  []DutyRef{},
		InheritedHistory: []EvidenceRef{},
	}, nil
}

// Fork delegates to the package-level Fork helper.
func (s Subject) Fork(newSubjectID string, createdAt time.Time, originRef *Ref) (ForkResult, error) {
	return Fork(s, newSubjectID, createdAt, originRef)
}

// Fork creates a permanent fork from l.Subject after validating l.
func (l Lineage) Fork(newSubjectID string, createdAt time.Time, originRef *Ref) (ForkResult, error) {
	if err := l.Validate(); err != nil {
		return ForkResult{}, err
	}
	return Fork(l.Subject, newSubjectID, createdAt, originRef)
}

// IncarnationRole classifies a running instance's declared role.
// Role text itself proves nothing; only a separately authorized primary may
// attempt publication.
type IncarnationRole string

const (
	IncarnationRolePrimary     IncarnationRole = "primary"
	IncarnationRoleStandby     IncarnationRole = "standby"
	IncarnationRoleDelegated   IncarnationRole = "delegated"
	IncarnationRoleSpeculative IncarnationRole = "speculative"
)

// AllIncarnationRoles returns the four frozen v1 incarnation roles.
func AllIncarnationRoles() [4]IncarnationRole {
	return [4]IncarnationRole{
		IncarnationRolePrimary,
		IncarnationRoleStandby,
		IncarnationRoleDelegated,
		IncarnationRoleSpeculative,
	}
}

// Valid reports whether r is one of the four defined v1 incarnation roles.
func (r IncarnationRole) Valid() bool {
	switch r {
	case IncarnationRolePrimary, IncarnationRoleStandby, IncarnationRoleDelegated, IncarnationRoleSpeculative:
		return true
	default:
		return false
	}
}

// Validate rejects unknown incarnation role values.
func (r IncarnationRole) Validate() error {
	if !r.Valid() {
		return NewError(DiagIncompatible, fmt.Sprintf("unknown incarnation role %q", string(r)), ErrInvalid)
	}
	return nil
}

// CanAttemptPublication reports whether r is eligible to attempt publication.
// Callers must still hold a separately authorized host owner epoch/fence.
func (r IncarnationRole) CanAttemptPublication() bool {
	return r == IncarnationRolePrimary
}

// MarshalJSON validates r before serializing as a JSON string.
func (r IncarnationRole) MarshalJSON() ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(string(r))
}

// UnmarshalJSON parses and strictly validates r against the v1 role enum.
func (r *IncarnationRole) UnmarshalJSON(data []byte) error {
	var s string
	if err := unmarshalStrictString(data, &s); err != nil {
		return err
	}
	cand := IncarnationRole(s)
	if err := cand.Validate(); err != nil {
		return err
	}
	*r = cand
	return nil
}

// ConfigRef identifies a cognitive configuration snapshot (model, policy, tool,
// and environment profile). Revision and Digest are validated whenever present.
type ConfigRef struct {
	ID       string `json:"id"`
	Revision string `json:"revision,omitempty"`
	Digest   Digest `json:"digest,omitempty"`
}

// Validate checks ID and any optional Revision or Digest.
func (c ConfigRef) Validate() error {
	if err := validateID("configRef.id", c.ID); err != nil {
		return err
	}
	if c.Revision != "" {
		if err := validateID("configRef.revision", c.Revision); err != nil {
			return err
		}
	}
	if c.Digest != "" {
		if err := c.Digest.Validate(); err != nil {
			return fmt.Errorf("configRef.digest: %w", err)
		}
	}
	return nil
}

// ValidatePinned additionally requires both Revision and Digest to be populated.
func (c ConfigRef) ValidatePinned() error {
	if err := c.Validate(); err != nil {
		return err
	}
	if c.Revision == "" {
		return NewError(DiagIncompleteHistory, "configRef.revision is required when pinned", ErrInvalid)
	}
	if c.Digest == "" {
		return NewError(DiagIncompleteHistory, "configRef.digest is required when pinned", ErrInvalid)
	}
	return nil
}

// IsPinned reports whether Revision and Digest are both set and valid.
func (c ConfigRef) IsPinned() bool {
	return c.ValidatePinned() == nil
}

// Equal reports exact equality of all ConfigRef fields.
func (c ConfigRef) Equal(other ConfigRef) bool {
	return c.ID == other.ID && c.Revision == other.Revision && c.Digest == other.Digest
}

// CognitiveConfig separates the independent dimensions of Ada's configuration so
// changing one dimension does not invalidate unrelated deterministic skills.
type CognitiveConfig struct {
	Schema        int       `json:"schema"`
	Ref           ConfigRef `json:"ref"`
	ModelProfile  string    `json:"modelProfile"`
	Provider      string    `json:"provider,omitempty"`
	PolicyProfile string    `json:"policyProfile"`
	ToolProfile   string    `json:"toolProfile"`
	Environment   string    `json:"environment"`
}

// Validate checks schema version, Ref, and required configuration dimensions.
func (c CognitiveConfig) Validate() error {
	if c.Schema != SchemaVersion {
		return NewError(DiagIncompatible, fmt.Sprintf("cognitiveConfig schema %d != %d", c.Schema, SchemaVersion), ErrInvalid)
	}
	if err := c.Ref.Validate(); err != nil {
		return err
	}
	if err := validateID("cognitiveConfig.modelProfile", c.ModelProfile); err != nil {
		return err
	}
	if c.Provider != "" {
		if err := validateLabel("cognitiveConfig.provider", c.Provider); err != nil {
			return err
		}
	}
	if err := validateID("cognitiveConfig.policyProfile", c.PolicyProfile); err != nil {
		return err
	}
	if err := validateID("cognitiveConfig.toolProfile", c.ToolProfile); err != nil {
		return err
	}
	if err := validateID("cognitiveConfig.environment", c.Environment); err != nil {
		return err
	}
	return nil
}

// WithModelProfile returns a copy updating only ModelProfile, Provider, and Ref.
func (c CognitiveConfig) WithModelProfile(modelProfile, provider string, newRef ConfigRef) (CognitiveConfig, error) {
	next := c
	next.ModelProfile = modelProfile
	next.Provider = provider
	next.Ref = newRef
	if err := next.Validate(); err != nil {
		return CognitiveConfig{}, err
	}
	return next, nil
}

// Incarnation is a host-owned record of one running Ada instance.
// A process restart changes InstanceID; a model/config swap changes ConfigRef;
// neither implicitly creates a new Subject.
type Incarnation struct {
	Schema      int             `json:"schema"`
	Subject     Subject         `json:"subject"`
	InstanceID  string          `json:"instanceId"`
	Predecessor string          `json:"predecessor,omitempty"`
	Role        IncarnationRole `json:"role"`
	ConfigRef   ConfigRef       `json:"configRef"`
	StartedAt   time.Time       `json:"startedAt"`
}

// Validate checks schema version, subject, instance ID, acyclic predecessor,
// role, configRef, and non-zero StartedAt.
func (i Incarnation) Validate() error {
	if i.Schema != SchemaVersion {
		return NewError(DiagIncompatible, fmt.Sprintf("incarnation schema %d != %d", i.Schema, SchemaVersion), ErrInvalid)
	}
	if err := i.Subject.Validate(); err != nil {
		return err
	}
	if err := validateID("incarnation.instanceId", i.InstanceID); err != nil {
		return err
	}
	if i.Predecessor != "" {
		if err := validateID("incarnation.predecessor", i.Predecessor); err != nil {
			return err
		}
		if i.Predecessor == i.InstanceID {
			return NewError(DiagConflict, "incarnation.predecessor cannot equal instanceId", ErrInvalid)
		}
	}
	if err := i.Role.Validate(); err != nil {
		return err
	}
	if err := i.ConfigRef.Validate(); err != nil {
		return err
	}
	if i.StartedAt.IsZero() {
		return NewError(DiagUnknown, "incarnation.startedAt is required", ErrInvalid)
	}
	return nil
}

// Restart performs a process-only incarnation change: Subject, Role, and
// ConfigRef stay unchanged, InstanceID becomes newInstanceID, and Predecessor
// records i.InstanceID.
func (i Incarnation) Restart(newInstanceID string, startedAt time.Time) (Incarnation, error) {
	if err := i.Validate(); err != nil {
		return Incarnation{}, err
	}
	if newInstanceID == i.InstanceID {
		return Incarnation{}, NewError(DiagConflict, "restart requires a new instanceId", ErrInvalid)
	}
	next := i
	next.InstanceID = newInstanceID
	next.Predecessor = i.InstanceID
	next.StartedAt = startedAt.UTC()
	if err := next.Validate(); err != nil {
		return Incarnation{}, err
	}
	return next, nil
}

// WithConfig performs a model/configuration-only change within the same
// incarnation: Subject, InstanceID, Predecessor, Role, and StartedAt remain
// unchanged while ConfigRef updates.
func (i Incarnation) WithConfig(newConfigRef ConfigRef) (Incarnation, error) {
	if err := i.Validate(); err != nil {
		return Incarnation{}, err
	}
	next := i
	next.ConfigRef = newConfigRef
	if err := next.Validate(); err != nil {
		return Incarnation{}, err
	}
	return next, nil
}

// Delegate constructs a delegated incarnation sharing i.Subject with a distinct
// instanceId. Delegated incarnations supply scoped evidence only and cannot
// attempt publication (Role == IncarnationRoleDelegated).
func (i Incarnation) Delegate(delegateInstanceID string, configRef ConfigRef, startedAt time.Time) (Incarnation, error) {
	if err := i.Validate(); err != nil {
		return Incarnation{}, err
	}
	if delegateInstanceID == i.InstanceID {
		return Incarnation{}, NewError(DiagConflict, "delegate requires a distinct instanceId", ErrInvalid)
	}
	next := Incarnation{
		Schema:      SchemaVersion,
		Subject:     i.Subject,
		InstanceID:  delegateInstanceID,
		Predecessor: i.InstanceID,
		Role:        IncarnationRoleDelegated,
		ConfigRef:   configRef,
		StartedAt:   startedAt.UTC(),
	}
	if err := next.Validate(); err != nil {
		return Incarnation{}, err
	}
	return next, nil
}

// SameSubject reports whether i and other represent the same Subject.
func (i Incarnation) SameSubject(other Incarnation) bool {
	return i.Subject.Equal(other.Subject)
}

// Normalized returns a copy of i with StartedAt converted to UTC.
func (i Incarnation) Normalized() Incarnation {
	i.StartedAt = i.StartedAt.UTC()
	return i
}

// Audience binds one caller's scope before retrieval. It mirrors the exact six
// fields of github.com/WillBeebe/mater/memory.Audience.
//
// Empty Task is permitted only for explicitly taskless profiles and NEVER acts
// as a wildcard matching all tasks.
type Audience struct {
	Tenant       string `json:"tenant"`
	Subject      string `json:"subject"`
	Principal    string `json:"principal"`
	Conversation string `json:"conversation"`
	Purpose      string `json:"purpose"`
	Task         string `json:"task,omitempty"`
}

// Validate checks that the five mandatory audience isolation fields are
// populated, valid UTF-8, trimmed, control-char free, and within MaxIDLen.
// If Task is non-empty, it is validated identically.
func (a Audience) Validate() error {
	if err := validateID("audience.tenant", a.Tenant); err != nil {
		return err
	}
	if err := validateID("audience.subject", a.Subject); err != nil {
		return err
	}
	if err := validateID("audience.principal", a.Principal); err != nil {
		return err
	}
	if err := validateID("audience.conversation", a.Conversation); err != nil {
		return err
	}
	if err := validateID("audience.purpose", a.Purpose); err != nil {
		return err
	}
	if a.Task != "" {
		if err := validateID("audience.task", a.Task); err != nil {
			return err
		}
	}
	return nil
}

// ValidateTaskScoped checks Validate and additionally requires a non-empty Task.
func (a Audience) ValidateTaskScoped() error {
	if err := a.Validate(); err != nil {
		return err
	}
	if a.Task == "" {
		return NewError(DiagUnavailable, "audience.task is required for task-scoped reads", ErrInvalid)
	}
	return nil
}

// ValidateForProfile checks Validate, validates profile, and requires a
// non-empty Task when profile.RequiresTask() is true.
func (a Audience) ValidateForProfile(profile ReadingProfile) error {
	if err := profile.Validate(); err != nil {
		return err
	}
	if profile.RequiresTask() {
		return a.ValidateTaskScoped()
	}
	return a.Validate()
}

// PartitionKey returns the immutable v1 visibility partition key for a.
// Per protocol.md, v1 uses the exact github.com/WillBeebe/mater/memory.Audience.Key
// encoding: lowercase 64-hex SHA-256 over the JSON-marshaled tuple
// ["audience/v1", tenant, subject, principal, conversation, purpose, task].
func (a Audience) PartitionKey() string {
	return tupleDigest(AudienceTupleDomain, a.Tenant, a.Subject, a.Principal, a.Conversation, a.Purpose, a.Task)
}

// Key is an alias for PartitionKey matching mater/memory.Audience.Key.
func (a Audience) Key() string {
	return a.PartitionKey()
}

// SubjectID returns the (Tenant, Subject) pair as a Subject value.
func (a Audience) SubjectID() Subject {
	return Subject{Tenant: a.Tenant, ID: a.Subject}
}

// MatchesSubject reports whether a is bound to s.
func (a Audience) MatchesSubject(s Subject) bool {
	return a.Tenant == s.Tenant && a.Subject == s.ID
}

// IsTaskScoped reports whether a names a specific task.
func (a Audience) IsTaskScoped() bool {
	return a.Task != ""
}

// Equal reports exact equality across all six audience fields.
// An empty Task never matches a non-empty Task.
func (a Audience) Equal(other Audience) bool {
	return a == other
}

type audienceAlias Audience

// UnmarshalJSON strictly decodes Audience, rejecting unknown or wrong-case
// keys (such as "Conversation"), duplicate keys, invalid UTF-8, and trailing
// data prior to binding.
func (a *Audience) UnmarshalJSON(data []byte) error {
	var al audienceAlias
	if err := DecodeStrictJSON(data, &al); err != nil {
		return err
	}
	*a = Audience(al)
	return nil
}

// tupleDigest matches github.com/WillBeebe/mater/memory.tupleDigest byte-for-byte.
func tupleDigest(tag string, fields ...string) string {
	parts := make([]string, 0, 1+len(fields))
	parts = append(parts, tag)
	parts = append(parts, fields...)
	b, _ := json.Marshal(parts)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func validateBoundedText(field, s string, maxLen int, requireTrimmed bool) error {
	if s == "" {
		return NewError(DiagUnknown, field+" must not be empty", ErrInvalid)
	}
	if len(s) > maxLen {
		return NewError(DiagBudgetExceeded, fmt.Sprintf("%s length %d exceeds max %d", field, len(s), maxLen), ErrInvalid)
	}
	if !utf8.ValidString(s) {
		return NewError(DiagCorrupt, field+" contains invalid UTF-8", ErrInvalid)
	}
	if requireTrimmed && strings.TrimSpace(s) != s {
		return NewError(DiagIncompatible, field+" must not have leading or trailing whitespace", ErrInvalid)
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return NewError(DiagIncompatible, field+" contains disallowed control character", ErrInvalid)
		}
	}
	return nil
}

func validateID(field, s string) error {
	return validateBoundedText(field, s, MaxIDLen, true)
}

func validateLabel(field, s string) error {
	return validateBoundedText(field, s, MaxLabelLen, true)
}

func validateReason(field, s string) error {
	return validateBoundedText(field, s, MaxReasonLen, false)
}

func validateOptionalID(field, s string) error {
	if s == "" {
		return nil
	}
	return validateID(field, s)
}

func validateIDSlice(field string, xs []string) error {
	if len(xs) > MaxListItems {
		return NewError(DiagBudgetExceeded, fmt.Sprintf("%s count %d exceeds max %d", field, len(xs), MaxListItems), ErrInvalid)
	}
	for i, x := range xs {
		if err := validateID(fmt.Sprintf("%s[%d]", field, i), x); err != nil {
			return err
		}
	}
	return nil
}

func validateReasonSlice(field string, xs []string) error {
	if len(xs) > MaxListItems {
		return NewError(DiagBudgetExceeded, fmt.Sprintf("%s count %d exceeds max %d", field, len(xs), MaxListItems), ErrInvalid)
	}
	for i, x := range xs {
		if err := validateReason(fmt.Sprintf("%s[%d]", field, i), x); err != nil {
			return err
		}
	}
	return nil
}
