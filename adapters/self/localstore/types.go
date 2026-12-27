package localstore

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

// IntentStatus tracks the durable lifecycle of a publication operation ID.
type IntentStatus string

const (
	IntentPending   IntentStatus = "pending"
	IntentCommitted IntentStatus = "committed"
	IntentAborted   IntentStatus = "aborted"
	IntentUncertain IntentStatus = "uncertain"
)

func (s IntentStatus) Valid() bool {
	return slices.Contains([]IntentStatus{IntentPending, IntentCommitted, IntentAborted, IntentUncertain}, s)
}

// PublicationIntent records a durable intent before head replacement so crash
// recovery can reconcile lost acknowledgements without blind second publishes.
type PublicationIntent struct {
	Schema                 int             `json:"schema"`
	OperationID            string          `json:"operationId"`
	Subject                self.Subject    `json:"subject"`
	Partition              string          `json:"partition"`
	ExpectedParentID       string          `json:"expectedParentId,omitempty"`
	ExpectedSequence       self.Uint64Str  `json:"expectedSequence"`
	CandidateGenerationID  string          `json:"candidateGenerationId"`
	CandidateSequence      self.Uint64Str  `json:"candidateSequence"`
	CandidateLogicalDigest self.Digest     `json:"candidateLogicalDigest"`
	CutDigest              self.Digest     `json:"cutDigest"`
	OwnerEpoch             self.Uint64Str  `json:"ownerEpoch"`
	Status                 IntentStatus    `json:"status"`
	CommittedHead          *self.HeadValue `json:"committedHead,omitempty"`
	Reason                 string          `json:"reason,omitempty"`
	CreatedAt              time.Time       `json:"createdAt"`
	UpdatedAt              time.Time       `json:"updatedAt"`
}

func (p PublicationIntent) Validate() error {
	if p.Schema != self.SchemaVersion {
		return invalidErr(fmt.Sprintf("publicationIntent schema %d != %d", p.Schema, self.SchemaVersion))
	}
	if err := validateBoundedID("publicationIntent.operationId", p.OperationID); err != nil {
		return err
	}
	if err := p.Subject.Validate(); err != nil {
		return err
	}
	if err := validateBoundedID("publicationIntent.partition", p.Partition); err != nil {
		return err
	}
	if err := validateBoundedID("publicationIntent.candidateGenerationId", p.CandidateGenerationID); err != nil {
		return err
	}
	if p.CandidateSequence == 0 {
		return invalidErr("publicationIntent.candidateSequence must be >= 1")
	}
	if p.ExpectedSequence == 0 && p.ExpectedParentID != "" {
		return conflictErr("publicationIntent expectedSequence=0 cannot specify expectedParentId")
	}
	if p.ExpectedSequence > 0 && p.ExpectedParentID == "" {
		return invalidErr("publicationIntent expectedSequence > 0 requires expectedParentId")
	}
	if p.CandidateSequence != p.ExpectedSequence+1 {
		return conflictErr("publicationIntent candidateSequence must equal expectedSequence + 1")
	}
	if err := p.CandidateLogicalDigest.Validate(); err != nil {
		return err
	}
	if err := p.CutDigest.Validate(); err != nil {
		return err
	}
	if p.OwnerEpoch == 0 {
		return staleErr("publicationIntent ownerEpoch must be >= 1")
	}
	if !p.Status.Valid() {
		return invalidErr(fmt.Sprintf("unknown intent status %q", p.Status))
	}
	if p.CommittedHead != nil {
		if err := p.CommittedHead.Validate(); err != nil {
			return err
		}
	}
	if p.CreatedAt.IsZero() || p.UpdatedAt.IsZero() {
		return invalidErr("publicationIntent timestamps are required")
	}
	return nil
}

// SameBinding reports whether two intents share the exact logical successor
// binding; changing any input binding requires a new OperationID.
func (p PublicationIntent) SameBinding(other PublicationIntent) bool {
	return p.OperationID == other.OperationID &&
		p.Subject.Equal(other.Subject) &&
		p.Partition == other.Partition &&
		p.ExpectedParentID == other.ExpectedParentID &&
		p.ExpectedSequence == other.ExpectedSequence &&
		p.CandidateGenerationID == other.CandidateGenerationID &&
		p.CandidateSequence == other.CandidateSequence &&
		p.CandidateLogicalDigest == other.CandidateLogicalDigest &&
		p.CutDigest == other.CutDigest
}

func (p PublicationIntent) Clone() PublicationIntent {
	p.CreatedAt = p.CreatedAt.UTC()
	p.UpdatedAt = p.UpdatedAt.UTC()
	if p.CommittedHead != nil {
		cp := *p.CommittedHead
		p.CommittedHead = &cp
	}
	return p
}

// PublicationRecord is one durable entry in a partition's publication index.
type PublicationRecord struct {
	Schema        int            `json:"schema"`
	OperationID   string         `json:"operationId"`
	Subject       self.Subject   `json:"subject"`
	Partition     string         `json:"partition"`
	GenerationID  string         `json:"generationId"`
	ParentID      string         `json:"parentId,omitempty"`
	Sequence      self.Uint64Str `json:"sequence"`
	LogicalDigest self.Digest    `json:"logicalDigest"`
	CutDigest     self.Digest    `json:"cutDigest,omitempty"`
	OwnerEpoch    self.Uint64Str `json:"ownerEpoch"`
	CommittedAt   time.Time      `json:"committedAt"`
}

func (r PublicationRecord) Validate() error {
	if r.Schema != self.SchemaVersion {
		return invalidErr(fmt.Sprintf("publicationRecord schema %d != %d", r.Schema, self.SchemaVersion))
	}
	if err := validateBoundedID("publicationRecord.operationId", r.OperationID); err != nil {
		return err
	}
	if err := r.Subject.Validate(); err != nil {
		return err
	}
	if err := validateBoundedID("publicationRecord.partition", r.Partition); err != nil {
		return err
	}
	if err := validateBoundedID("publicationRecord.generationId", r.GenerationID); err != nil {
		return err
	}
	if r.Sequence == 0 || (r.Sequence == 1 && r.ParentID != "") || (r.Sequence > 1 && r.ParentID == "") {
		return invalidErr("publicationRecord invalid sequence/parentId link")
	}
	if err := r.LogicalDigest.Validate(); err != nil {
		return err
	}
	if r.CutDigest != "" {
		if err := r.CutDigest.Validate(); err != nil {
			return err
		}
	}
	if r.OwnerEpoch == 0 {
		return staleErr("publicationRecord ownerEpoch must be >= 1")
	}
	if r.CommittedAt.IsZero() {
		return invalidErr("publicationRecord.committedAt is required")
	}
	return nil
}

// LookupOutcome classifies reconciliation status for an operation ID.
type LookupOutcome string

const (
	LookupCommitted LookupOutcome = "committed"
	LookupAbsent    LookupOutcome = "absent"
	LookupUncertain LookupOutcome = "uncertain"
)

// PublicationLookup describes the reconciled durable status of an operationID.
type PublicationLookup struct {
	Outcome          LookupOutcome
	OperationID      string
	Head             *self.HeadValue
	Record           *PublicationRecord
	Intent           *PublicationIntent
	ProvenInAncestry bool
	Reason           string
}

// QuarantineKind classifies why a store or partition was quarantined.
type QuarantineKind string

const (
	QuarantineCorruptObject    QuarantineKind = "corrupt_object"
	QuarantineMissingObject    QuarantineKind = "missing_object"
	QuarantineCorruptManifest  QuarantineKind = "corrupt_manifest"
	QuarantineCorruptHead      QuarantineKind = "corrupt_head"
	QuarantineCorruptIntent    QuarantineKind = "corrupt_intent"
	QuarantineUncertainDirSync QuarantineKind = "uncertain_dir_sync"
	QuarantineUncertainIntent  QuarantineKind = "uncertain_intent"
)

func (k QuarantineKind) IsDurabilityUncertain() bool {
	return k == QuarantineUncertainDirSync || k == QuarantineUncertainIntent
}

// QuarantineEntry records one quarantined artifact, partition, or dir-sync event.
type QuarantineEntry struct {
	ID           string         `json:"id"`
	Kind         QuarantineKind `json:"kind"`
	Subject      *self.Subject  `json:"subject,omitempty"`
	Partition    string         `json:"partition,omitempty"`
	PartitionKey string         `json:"partitionKey,omitempty"`
	GenerationID string         `json:"generationId,omitempty"`
	Digest       self.Digest    `json:"digest,omitempty"`
	OperationID  string         `json:"operationId,omitempty"`
	Target       string         `json:"target,omitempty"`
	Phase        string         `json:"phase,omitempty"`
	Reason       string         `json:"reason"`
	DetectedAt   time.Time      `json:"detectedAt"`
}

// QuarantineState is the persisted quarantine ledger for the local store.
type QuarantineState struct {
	Schema    int               `json:"schema"`
	Active    bool              `json:"active"`
	Entries   []QuarantineEntry `json:"entries"`
	UpdatedAt time.Time         `json:"updatedAt"`
}

func (q QuarantineState) Clone() QuarantineState {
	cp := q
	cp.UpdatedAt = q.UpdatedAt.UTC()
	cp.Entries = slices.Clone(q.Entries)
	for i := range cp.Entries {
		cp.Entries[i].Subject = cp.Entries[i].Subject.Clone()
		cp.Entries[i].DetectedAt = cp.Entries[i].DetectedAt.UTC()
	}
	return cp
}

// RevocationRecord persists one durable revocation across restarts and rollbacks.
type RevocationRecord struct {
	Schema      int            `json:"schema"`
	ID          string         `json:"id"`
	Watermark   self.Uint64Str `json:"watermark"`
	Subject     self.Subject   `json:"subject"`
	Partition   string         `json:"partition,omitempty"`
	SourceID    string         `json:"sourceId,omitempty"`
	RecordKey   string         `json:"recordKey,omitempty"`
	AccessLabel string         `json:"accessLabel,omitempty"`
	Reason      string         `json:"reason"`
	RevokedAt   time.Time      `json:"revokedAt"`
}

func (r RevocationRecord) Validate() error {
	if r.Schema != self.SchemaVersion {
		return invalidErr(fmt.Sprintf("revocationRecord schema %d != %d", r.Schema, self.SchemaVersion))
	}
	if err := validateBoundedID("revocationRecord.id", r.ID); err != nil {
		return err
	}
	if err := r.Subject.Validate(); err != nil {
		return err
	}
	if r.Partition != "" {
		if err := validateBoundedID("revocationRecord.partition", r.Partition); err != nil {
			return err
		}
	}
	if r.SourceID == "" && r.RecordKey == "" && r.AccessLabel == "" && r.Partition == "" {
		return invalidErr("revocationRecord must scope at least one of partition, sourceId, recordKey, or accessLabel")
	}
	if strings.TrimSpace(r.Reason) == "" {
		return invalidErr("revocationRecord.reason is required")
	}
	if r.RevokedAt.IsZero() {
		return invalidErr("revocationRecord.revokedAt is required")
	}
	return nil
}

func (r RevocationRecord) MatchesScope(subject self.Subject, partition, sourceID, recordKey, accessLabel string) bool {
	if !r.Subject.Equal(subject) {
		return false
	}
	if r.Partition != "" && partition != "" && r.Partition != partition {
		return false
	}
	if r.Partition != "" && partition == "" {
		return false
	}
	if r.SourceID != "" && r.SourceID != sourceID {
		return false
	}
	if r.RecordKey != "" && r.RecordKey != recordKey {
		return false
	}
	if r.AccessLabel != "" && r.AccessLabel != accessLabel {
		return false
	}
	return true
}

// TombstoneKind classifies what kind of artifact or data was tombstoned.
type TombstoneKind string

const (
	TombstoneGeneration   TombstoneKind = "generation"
	TombstoneObject       TombstoneKind = "object"
	TombstoneOptionalData TombstoneKind = "optional_data"
	TombstoneRevocation   TombstoneKind = "revocation"
)

func (k TombstoneKind) Valid() bool {
	return slices.Contains([]TombstoneKind{TombstoneGeneration, TombstoneObject, TombstoneOptionalData, TombstoneRevocation}, k)
}

// Tombstone prevents old snapshots or deleted optional data from reappearing
// across restores, GC cycles, or cold restarts.
type Tombstone struct {
	Schema          int            `json:"schema"`
	ID              string         `json:"id"`
	Kind            TombstoneKind  `json:"kind"`
	Subject         self.Subject   `json:"subject"`
	Partition       string         `json:"partition,omitempty"`
	GenerationID    string         `json:"generationId,omitempty"`
	TargetDigest    self.Digest    `json:"targetDigest,omitempty"`
	SourceID        string         `json:"sourceId,omitempty"`
	MaxSequence     self.Uint64Str `json:"maxSequence"`
	Reason          string         `json:"reason"`
	CreatedAt       time.Time      `json:"createdAt"`
	ExpiresAt       *time.Time     `json:"expiresAt,omitempty"`
	ReclaimedObject bool           `json:"reclaimedObject,omitempty"`
}

func (t Tombstone) Validate() error {
	if t.Schema != self.SchemaVersion {
		return invalidErr(fmt.Sprintf("tombstone schema %d != %d", t.Schema, self.SchemaVersion))
	}
	if err := validateBoundedID("tombstone.id", t.ID); err != nil {
		return err
	}
	if !t.Kind.Valid() {
		return invalidErr(fmt.Sprintf("unknown tombstone kind %q", t.Kind))
	}
	if err := t.Subject.Validate(); err != nil {
		return err
	}
	if t.GenerationID == "" && t.TargetDigest == "" && t.SourceID == "" && t.Partition == "" {
		return invalidErr("tombstone must identify a generationId, targetDigest, sourceId, or partition")
	}
	if t.TargetDigest != "" {
		if err := t.TargetDigest.Validate(); err != nil {
			return err
		}
	}
	if strings.TrimSpace(t.Reason) == "" {
		return invalidErr("tombstone.reason is required")
	}
	if t.CreatedAt.IsZero() {
		return invalidErr("tombstone.createdAt is required")
	}
	return nil
}

func (t Tombstone) Clone() Tombstone {
	t.CreatedAt = t.CreatedAt.UTC()
	if t.ExpiresAt != nil {
		e := t.ExpiresAt.UTC()
		t.ExpiresAt = &e
	}
	return t
}

// ReaderLease protects an in-progress reader's referenced generation and object
// digests from garbage collection until released or expired.
type ReaderLease struct {
	Schema        int           `json:"schema"`
	LeaseID       string        `json:"leaseId"`
	Subject       self.Subject  `json:"subject"`
	Partition     string        `json:"partition"`
	GenerationID  string        `json:"generationId"`
	PinnedDigests []self.Digest `json:"pinnedDigests"`
	AcquiredAt    time.Time     `json:"acquiredAt"`
	ExpiresAt     time.Time     `json:"expiresAt"`
}

func (l ReaderLease) Validate() error {
	if l.Schema != self.SchemaVersion {
		return invalidErr(fmt.Sprintf("readerLease schema %d != %d", l.Schema, self.SchemaVersion))
	}
	if err := validateBoundedID("readerLease.leaseId", l.LeaseID); err != nil {
		return err
	}
	if err := l.Subject.Validate(); err != nil {
		return err
	}
	if err := validateBoundedID("readerLease.partition", l.Partition); err != nil {
		return err
	}
	if err := validateBoundedID("readerLease.generationId", l.GenerationID); err != nil {
		return err
	}
	for _, d := range l.PinnedDigests {
		if err := d.Validate(); err != nil {
			return err
		}
	}
	if l.AcquiredAt.IsZero() || l.ExpiresAt.IsZero() || l.ExpiresAt.Before(l.AcquiredAt) {
		return invalidErr("readerLease invalid acquiredAt/expiresAt")
	}
	return nil
}

func (l ReaderLease) IsActive(now time.Time) bool {
	return now.Before(l.ExpiresAt)
}

func (l ReaderLease) Clone() ReaderLease {
	l.PinnedDigests = slices.Clone(l.PinnedDigests)
	if l.PinnedDigests == nil {
		l.PinnedDigests = []self.Digest{}
	}
	l.AcquiredAt = l.AcquiredAt.UTC()
	l.ExpiresAt = l.ExpiresAt.UTC()
	return l
}

// RetentionPolicy configures bounded retention and mark-and-sweep GC.
type RetentionPolicy struct {
	MaxRetentionPeriod    time.Duration `json:"maxRetentionPeriod"`
	MaxHistoricalVersions int           `json:"maxHistoricalVersions"`
	ScratchQuotaBytes     int64         `json:"scratchQuotaBytes"`
	PreserveTombstones    bool          `json:"preserveTombstones"`
	RequirePolicy         bool          `json:"requirePolicy"`
	Now                   time.Time     `json:"now"`
}

func (p RetentionPolicy) AllowsPersistence() bool {
	return p.MaxRetentionPeriod > 0 || p.MaxHistoricalVersions > 0
}

// GCReport summarizes one mark-and-sweep pass.
type GCReport struct {
	ProtectedGenerations []string `json:"protectedGenerations"`
	ReclaimedGenerations []string `json:"reclaimedGenerations"`
	ProtectedObjects     int      `json:"protectedObjects"`
	ReclaimedObjects     int      `json:"reclaimedObjects"`
	ReclaimedBytes       int64    `json:"reclaimedBytes"`
	PreservedTombstones  int      `json:"preservedTombstones"`
	ExpiredTombstones    int      `json:"expiredTombstones"`
	OrphanStagingSwept   int      `json:"orphanStagingSwept"`
}

// VerificationReport summarizes integrity verification for one partition.
type VerificationReport struct {
	Subject            self.Subject    `json:"subject"`
	Partition          string          `json:"partition"`
	HasHead            bool            `json:"hasHead"`
	Head               *self.HeadValue `json:"head,omitempty"`
	VerifiedGeneration bool            `json:"verifiedGeneration"`
	VerifiedObjects    int             `json:"verifiedObjects"`
	Quarantined        bool            `json:"quarantined"`
	QuarantineReasons  []string        `json:"quarantineReasons"`
}

// Locker acquires an exclusive advisory lock on a local store directory.
type Locker interface {
	Lock(dir string) (io.Closer, error)
}

type unsupportedLocker struct{}

func (unsupportedLocker) Lock(string) (io.Closer, error) {
	return nil, unavailableErr("exclusive file locking unsupported on this platform", ErrLockUnsupported)
}

// Option configures Store creation/opening.
type Option func(*storeConfig)

type storeConfig struct {
	clock                 func() time.Time
	locker                Locker
	durableFS             durable.FS
	faultHook             FaultHook
	retention             *RetentionPolicy
	requireRetention      bool
	simulateLockUnsupport bool
}

// WithClock overrides the store clock for deterministic testing.
func WithClock(fn func() time.Time) Option {
	return func(c *storeConfig) {
		if fn != nil {
			c.clock = fn
		}
	}
}

// WithLocker overrides the exclusive directory locker (e.g. for fault tests).
func WithLocker(l Locker) Option {
	return func(c *storeConfig) {
		c.locker = l
	}
}

// WithSimulatedUnsupportedLock forces fail-closed unsupported-platform locking.
func WithSimulatedUnsupportedLock() Option {
	return func(c *storeConfig) {
		c.simulateLockUnsupport = true
	}
}

// WithDurableFS injects a custom durable.FS (such as *FaultFS) into Replacer.
func WithDurableFS(fs durable.FS) Option {
	return func(c *storeConfig) {
		c.durableFS = fs
	}
}

// WithFaultHook installs a deterministic lifecycle FaultHook.
func WithFaultHook(fn FaultHook) Option {
	return func(c *storeConfig) {
		c.faultHook = fn
	}
}

// WithRetentionPolicy sets the active retention policy on the store.
func WithRetentionPolicy(p RetentionPolicy) Option {
	return func(c *storeConfig) {
		cp := p
		c.retention = &cp
	}
}

// WithRequireRetentionPolicy causes audience-derived persistence (generations,
// heads) to fail closed when no non-zero retention policy is configured.
func WithRequireRetentionPolicy(require bool) Option {
	return func(c *storeConfig) {
		c.requireRetention = require
	}
}

func validateBoundedID(field, s string) error {
	if s == "" {
		return invalidErr(field + " must not be empty")
	}
	if len(s) > self.MaxIDLen {
		return invalidErr(fmt.Sprintf("%s length %d exceeds max %d", field, len(s), self.MaxIDLen))
	}
	if !utf8.ValidString(s) {
		return corruptErr(field + " contains invalid UTF-8")
	}
	if strings.TrimSpace(s) != s {
		return invalidErr(field + " must not have leading or trailing whitespace")
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return invalidErr(field + " contains control character")
		}
	}
	return nil
}
