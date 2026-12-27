package self

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

// Store-level domain separation labels aligned with protocol.md v1 canonical
// SHA-256 framing ([domain, version, value]).
const (
	storeDomainCut          = "sui.cut/v1"
	storeDomainLogical      = "sui.generation.logical/v1"
	storeDomainPublication  = "sui.generation.publication/v1"
	storeDomainRevocationWM = "sui.revocation.watermark/v1"

	defaultMaxLineageWalk = 256
)

// Sentinel errors specific to durable publication, quarantine, revocation,
// tombstone enforcement, and lineage integrity.
var (
	ErrOutcomeUncertain = errors.New("self: publication outcome uncertain")
	ErrQuarantined      = errors.New("self: partition or object quarantined")
	ErrTombstoned       = errors.New("self: target tombstoned")
	ErrRevoked          = errors.New("self: target revoked")
	ErrBrokenParent     = errors.New("self: parent generation missing or broken")
)

// PartitionScope identifies one (Subject, Partition) visibility unit.
type PartitionScope struct {
	Subject   Subject `json:"subject"`
	Partition string  `json:"partition"`
}

func (s PartitionScope) Validate() error {
	return firstErr(s.Subject.Validate(), validateID("partitionScope.partition", s.Partition))
}

// IntentState tracks the durable lifecycle of a publication attempt.
type IntentState string

const (
	IntentPending   IntentState = "pending"
	IntentCommitted IntentState = "committed"
	IntentAborted   IntentState = "aborted"
	IntentUncertain IntentState = "uncertain"
)

func (s IntentState) Valid() bool {
	return slices.Contains([]IntentState{IntentPending, IntentCommitted, IntentAborted, IntentUncertain}, s)
}
func (s IntentState) Validate() error              { return checkEnum("intent state", s, s.Valid()) }
func (s IntentState) MarshalJSON() ([]byte, error) { return marshalEnum(string(s), s.Validate()) }
func (s *IntentState) UnmarshalJSON(b []byte) error {
	return parseEnum(b, s, IntentState.Validate)
}

// PublicationIntent is persisted BEFORE HeadStore.CompareAndSwapHead so crash
// recovery and reconciliation can distinguish committed ancestry, proven
// absence, and outcome_uncertain holds without blind second publication.
type PublicationIntent struct {
	Schema            int         `json:"schema"`
	OperationID       string      `json:"operationId"`
	Subject           Subject     `json:"subject"`
	Partition         string      `json:"partition"`
	ExpectedParentID  string      `json:"expectedParentId,omitempty"`
	ExpectedSequence  Uint64Str   `json:"expectedSequence"`
	GenerationID      string      `json:"generationId"`
	Sequence          Uint64Str   `json:"sequence"`
	LogicalDigest     Digest      `json:"logicalDigest"`
	PublicationDigest Digest      `json:"publicationDigest"`
	CutDigest         Digest      `json:"cutDigest"`
	ManifestDigest    Digest      `json:"manifestDigest"`
	OwnerEpoch        Uint64Str   `json:"ownerEpoch"`
	InstanceID        string      `json:"instanceId"`
	State             IntentState `json:"state"`
	CommittedHead     *HeadValue  `json:"committedHead,omitempty"`
	ObjectDigests     []Digest    `json:"objectDigests"`
	CreatedAt         time.Time   `json:"createdAt"`
	UpdatedAt         time.Time   `json:"updatedAt"`
	Reason            string      `json:"reason,omitempty"`
}

func (i PublicationIntent) Validate() error {
	err := firstErr(
		validateSchema("publicationIntent", i.Schema),
		checkIDs(
			[2]string{"publicationIntent.operationId", i.OperationID},
			[2]string{"publicationIntent.partition", i.Partition},
			[2]string{"publicationIntent.generationId", i.GenerationID},
			[2]string{"publicationIntent.instanceId", i.InstanceID},
		),
		i.Subject.Validate(),
		condErr(i.Sequence == 0, func() error { return NewError(DiagIncompatible, "publicationIntent.sequence must be >= 1", ErrInvalid) }),
		condErr(i.Sequence != i.ExpectedSequence+1, func() error {
			return NewError(DiagConflict, "publicationIntent.sequence must equal expectedSequence + 1", ErrConflict)
		}),
		validateParentLink("publicationIntent", i.Sequence, i.GenerationID, i.ExpectedParentID),
		wrapField("publicationIntent.logicalDigest", i.LogicalDigest.Validate()),
		wrapField("publicationIntent.publicationDigest", i.PublicationDigest.Validate()),
		wrapField("publicationIntent.cutDigest", i.CutDigest.Validate()),
		wrapField("publicationIntent.manifestDigest", i.ManifestDigest.Validate()),
		condErr(i.OwnerEpoch == 0, func() error {
			return NewError(DiagStaleOwner, "publicationIntent.ownerEpoch must be >= 1", ErrStaleOwner)
		}),
		i.State.Validate(),
		validateDigestSlice("publicationIntent.objectDigests", i.ObjectDigests),
		validateRequiredTime("publicationIntent.createdAt", i.CreatedAt),
		validateRequiredTime("publicationIntent.updatedAt", i.UpdatedAt),
		condErr(i.Reason != "", func() error { return validateReason("publicationIntent.reason", i.Reason) }),
	)
	if err != nil {
		return err
	}
	if i.CommittedHead != nil {
		return wrapField("publicationIntent.committedHead", i.CommittedHead.Validate())
	}
	return nil
}

// SameBinding reports whether two intents target the exact same logical
// successor and cut binding. Changing any input binding requires a new
// operationID (protocol.md).
func (i PublicationIntent) SameBinding(other PublicationIntent) bool {
	return i.OperationID == other.OperationID &&
		i.Subject.Equal(other.Subject) &&
		i.Partition == other.Partition &&
		i.ExpectedParentID == other.ExpectedParentID &&
		i.ExpectedSequence == other.ExpectedSequence &&
		i.GenerationID == other.GenerationID &&
		i.Sequence == other.Sequence &&
		i.LogicalDigest == other.LogicalDigest &&
		i.PublicationDigest == other.PublicationDigest &&
		i.CutDigest == other.CutDigest &&
		i.ManifestDigest == other.ManifestDigest
}

func (i PublicationIntent) Clone() PublicationIntent {
	i.ObjectDigests = cloneDigestsNonNil(i.ObjectDigests)
	i.CreatedAt = i.CreatedAt.UTC()
	i.UpdatedAt = i.UpdatedAt.UTC()
	if i.CommittedHead != nil {
		cp := *i.CommittedHead
		i.CommittedHead = &cp
	}
	return i
}

// IntentStore durably stores and queries publication intents keyed by
// (Subject, Partition, OperationID).
type IntentStore interface {
	PutIntent(ctx context.Context, intent PublicationIntent) error
	GetIntent(ctx context.Context, subject Subject, partition, operationID string) (PublicationIntent, bool, error)
	ListIntents(ctx context.Context, subject Subject, partition string) ([]PublicationIntent, error)
}

// RevocationRecord durably records one source, record, or label denial so the
// active denial set and watermark survive restarts and rollbacks (C20).
type RevocationRecord struct {
	Schema    int       `json:"schema"`
	ID        string    `json:"id"`
	Subject   Subject   `json:"subject"`
	Partition string    `json:"partition,omitempty"`
	SourceID  string    `json:"sourceId,omitempty"`
	RecordID  string    `json:"recordId,omitempty"`
	LabelRef  string    `json:"labelRef,omitempty"`
	Revision  Uint64Str `json:"revision"`
	RevokedAt time.Time `json:"revokedAt"`
	Reason    string    `json:"reason,omitempty"`
}

func (r RevocationRecord) Validate() error {
	return firstErr(
		validateSchema("revocationRecord", r.Schema),
		validateID("revocationRecord.id", r.ID),
		r.Subject.Validate(),
		checkOptIDs(
			[2]string{"revocationRecord.partition", r.Partition},
			[2]string{"revocationRecord.sourceId", r.SourceID},
			[2]string{"revocationRecord.recordId", r.RecordID},
			[2]string{"revocationRecord.labelRef", r.LabelRef},
		),
		condErr(r.SourceID == "" && r.RecordID == "" && r.LabelRef == "", func() error {
			return NewError(DiagIncompatible, "revocationRecord must target at least one of sourceId, recordId, or labelRef", ErrInvalid)
		}),
		condErr(r.Revision == 0, func() error { return NewError(DiagIncompatible, "revocationRecord.revision must be >= 1", ErrInvalid) }),
		validateRequiredTime("revocationRecord.revokedAt", r.RevokedAt),
		condErr(r.Reason != "", func() error { return validateReason("revocationRecord.reason", r.Reason) }),
	)
}

// AppliesTo reports whether r denies the given scoped target. An empty
// Partition applies subject-wide across all partitions of r.Subject.
func (r RevocationRecord) AppliesTo(subject Subject, partition, sourceID, recordID string, labelRefs []string) bool {
	if !r.Subject.Equal(subject) || (r.Partition != "" && r.Partition != partition) {
		return false
	}
	if r.SourceID != "" && r.SourceID != sourceID {
		return false
	}
	if r.RecordID != "" && r.RecordID != recordID {
		return false
	}
	return r.LabelRef == "" || slices.Contains(labelRefs, r.LabelRef)
}

func (r RevocationRecord) Clone() RevocationRecord {
	r.RevokedAt = r.RevokedAt.UTC()
	return r
}

// ComputeRevocationWatermark derives a deterministic, restart-safe durable
// revocation watermark combining highest revision and canonical SHA-256 digest
// of the sorted denial set.
func ComputeRevocationWatermark(records []RevocationRecord) (string, error) {
	sorted := make([]RevocationRecord, len(records))
	var maxRev uint64
	for i, r := range records {
		if err := r.Validate(); err != nil {
			return "", err
		}
		cp := r.Clone()
		sorted[i] = cp
		if uint64(cp.Revision) > maxRev {
			maxRev = uint64(cp.Revision)
		}
	}
	sort.Slice(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		if a.Revision != b.Revision {
			return a.Revision < b.Revision
		}
		for _, pair := range [][2]string{{a.ID, b.ID}, {a.Partition, b.Partition}, {a.SourceID, b.SourceID}, {a.RecordID, b.RecordID}, {a.LabelRef, b.LabelRef}} {
			if pair[0] != pair[1] {
				return pair[0] < pair[1]
			}
		}
		return false
	})
	d, err := storeDomainDigest(storeDomainRevocationWM, SchemaVersion, sorted)
	if err != nil {
		return "", err
	}
	return "rev:v1:" + strconv.FormatUint(maxRev, 10) + ":" + d.Hex(), nil
}

// RevocationStore durably persists and queries the active denial set and its
// restart-safe durable watermark.
type RevocationStore interface {
	PutRevocation(ctx context.Context, rec RevocationRecord) error
	ListRevocations(ctx context.Context, subject Subject, partition string) ([]RevocationRecord, error)
	RevocationWatermark(ctx context.Context, subject Subject, partition string) (string, error)
}

// TombstoneKind classifies what durable artifact a TombstoneRecord suppresses.
type TombstoneKind string

const (
	TombstoneGeneration   TombstoneKind = "generation"
	TombstoneObject       TombstoneKind = "object"
	TombstoneSource       TombstoneKind = "source"
	TombstoneOptionalData TombstoneKind = "optional_data"
)

func (k TombstoneKind) Valid() bool {
	return slices.Contains([]TombstoneKind{TombstoneGeneration, TombstoneObject, TombstoneSource, TombstoneOptionalData}, k)
}
func (k TombstoneKind) Validate() error              { return checkEnum("tombstone kind", k, k.Valid()) }
func (k TombstoneKind) MarshalJSON() ([]byte, error) { return marshalEnum(string(k), k.Validate()) }
func (k *TombstoneKind) UnmarshalJSON(b []byte) error {
	return parseEnum(b, k, TombstoneKind.Validate)
}

// TombstoneRecord durably suppresses deleted or withdrawn content so older
// snapshots, restores, or caches cannot resurrect it across restarts (C20).
type TombstoneRecord struct {
	Schema       int           `json:"schema"`
	ID           string        `json:"id"`
	Kind         TombstoneKind `json:"kind"`
	Subject      Subject       `json:"subject"`
	Partition    string        `json:"partition,omitempty"`
	GenerationID string        `json:"generationId,omitempty"`
	TargetDigest Digest        `json:"targetDigest,omitempty"`
	SourceID     string        `json:"sourceId,omitempty"`
	MaxSequence  Uint64Str     `json:"maxSequence"`
	CreatedAt    time.Time     `json:"createdAt"`
	RetainUntil  time.Time     `json:"retainUntil"`
	Reason       string        `json:"reason,omitempty"`
}

func (t TombstoneRecord) Validate() error {
	return firstErr(
		validateSchema("tombstoneRecord", t.Schema),
		validateID("tombstoneRecord.id", t.ID),
		t.Kind.Validate(),
		t.Subject.Validate(),
		checkOptIDs(
			[2]string{"tombstoneRecord.partition", t.Partition},
			[2]string{"tombstoneRecord.generationId", t.GenerationID},
			[2]string{"tombstoneRecord.sourceId", t.SourceID},
		),
		condErr(t.TargetDigest != "", func() error { return wrapField("tombstoneRecord.targetDigest", t.TargetDigest.Validate()) }),
		condErr(t.GenerationID == "" && t.TargetDigest == "" && t.SourceID == "", func() error {
			return NewError(DiagIncompatible, "tombstoneRecord must identify generationId, targetDigest, or sourceId", ErrInvalid)
		}),
		condErr(t.Kind == TombstoneObject && t.TargetDigest == "", func() error {
			return NewError(DiagIncompatible, "object tombstone requires targetDigest", ErrInvalid)
		}),
		condErr(t.Kind == TombstoneGeneration && t.GenerationID == "", func() error {
			return NewError(DiagIncompatible, "generation tombstone requires generationId", ErrInvalid)
		}),
		condErr(t.Kind == TombstoneSource && t.SourceID == "", func() error {
			return NewError(DiagIncompatible, "source tombstone requires sourceId", ErrInvalid)
		}),
		validateRequiredTime("tombstoneRecord.createdAt", t.CreatedAt),
		validateRequiredTime("tombstoneRecord.retainUntil", t.RetainUntil),
		condErr(t.RetainUntil.Before(t.CreatedAt), func() error {
			return NewError(DiagIncompatible, "tombstoneRecord.retainUntil precedes createdAt", ErrInvalid)
		}),
		condErr(t.Reason != "", func() error { return validateReason("tombstoneRecord.reason", t.Reason) }),
	)
}

func (t TombstoneRecord) matchesScope(subject Subject, partition string) bool {
	return t.Subject.Equal(subject) && (t.Partition == "" || t.Partition == partition)
}
func (t TombstoneRecord) MatchesGeneration(subject Subject, partition, generationID string) bool {
	return t.matchesScope(subject, partition) && t.GenerationID != "" && t.GenerationID == generationID
}
func (t TombstoneRecord) MatchesObject(subject Subject, partition string, digest Digest) bool {
	return t.matchesScope(subject, partition) && t.TargetDigest != "" && t.TargetDigest == digest
}
func (t TombstoneRecord) MatchesSource(subject Subject, partition, sourceID string) bool {
	return t.matchesScope(subject, partition) && t.SourceID != "" && t.SourceID == sourceID
}
func (t TombstoneRecord) Clone() TombstoneRecord {
	t.CreatedAt = t.CreatedAt.UTC()
	t.RetainUntil = t.RetainUntil.UTC()
	return t
}

// TombstoneStore durably persists and queries tombstones across restarts.
type TombstoneStore interface {
	PutTombstone(ctx context.Context, rec TombstoneRecord) error
	ListTombstones(ctx context.Context, subject Subject, partition string) ([]TombstoneRecord, error)
	DeleteTombstone(ctx context.Context, subject Subject, partition, id string) error
}

// RetentionPolicy defines host-supplied bounds for historical generations and
// mark-and-sweep GC. Per protocol.md, no retention policy means no persistent
// audience-derived content.
type RetentionPolicy struct {
	Schema              int           `json:"schema"`
	RetentionPeriod     time.Duration `json:"retentionPeriod"`
	MaxVersions         int           `json:"maxVersions"`
	ScratchQuotaBytes   int64         `json:"scratchQuotaBytes,omitempty"`
	MaxExplanationDepth int           `json:"maxExplanationDepth,omitempty"`
}

// DefaultRetentionPolicy returns a bounded conservative v1 retention policy.
func DefaultRetentionPolicy() RetentionPolicy {
	return RetentionPolicy{
		Schema:              SchemaVersion,
		RetentionPeriod:     30 * 24 * time.Hour,
		MaxVersions:         32,
		ScratchQuotaBytes:   64 << 20,
		MaxExplanationDepth: MaxExplanationDepth,
	}
}

func (p RetentionPolicy) Validate() error {
	switch {
	case p.Schema != SchemaVersion:
		return NewError(DiagIncompatible, fmt.Sprintf("retentionPolicy schema %d != %d", p.Schema, SchemaVersion), ErrInvalid)
	case p.RetentionPeriod <= 0:
		return NewError(DiagIncompatible, "retentionPolicy.retentionPeriod must be > 0", ErrInvalid)
	case p.MaxVersions < 1 || p.MaxVersions > MaxListItems:
		return NewError(DiagIncompatible, "retentionPolicy.maxVersions out of range", ErrInvalid)
	case p.ScratchQuotaBytes < 0:
		return NewError(DiagBudgetExceeded, "retentionPolicy.scratchQuotaBytes must be >= 0", ErrInvalid)
	case p.MaxExplanationDepth < 0 || p.MaxExplanationDepth > MaxExplanationDepth:
		return NewError(DiagBudgetExceeded, "retentionPolicy.maxExplanationDepth out of range", ErrInvalid)
	default:
		return nil
	}
}

// RetainedGeneration indexes one committed immutable generation manifest and
// its content-addressed object digests for lineage lookup, restore-as-successor,
// and mark-and-sweep retention.
type RetainedGeneration struct {
	Schema               int       `json:"schema"`
	Subject              Subject   `json:"subject"`
	Partition            string    `json:"partition"`
	GenerationID         string    `json:"generationId"`
	ParentID             string    `json:"parentId,omitempty"`
	Sequence             Uint64Str `json:"sequence"`
	LogicalDigest        Digest    `json:"logicalDigest"`
	PublicationDigest    Digest    `json:"publicationDigest"`
	ManifestDigest       Digest    `json:"manifestDigest"`
	CutDigest            Digest    `json:"cutDigest"`
	PublicationOperation string    `json:"publicationOperation"`
	OwnerEpoch           Uint64Str `json:"ownerEpoch"`
	PublishedAt          time.Time `json:"publishedAt"`
	ObjectDigests        []Digest  `json:"objectDigests"`
}

func (g RetainedGeneration) Validate() error {
	return firstErr(
		validateSchema("retainedGeneration", g.Schema),
		g.Subject.Validate(),
		checkIDs(
			[2]string{"retainedGeneration.partition", g.Partition},
			[2]string{"retainedGeneration.generationId", g.GenerationID},
			[2]string{"retainedGeneration.publicationOperation", g.PublicationOperation},
		),
		condErr(g.Sequence == 0, func() error {
			return NewError(DiagIncompatible, "retainedGeneration.sequence must be >= 1", ErrInvalid)
		}),
		validateParentLink("retainedGeneration", g.Sequence, g.GenerationID, g.ParentID),
		wrapField("retainedGeneration.logicalDigest", g.LogicalDigest.Validate()),
		wrapField("retainedGeneration.publicationDigest", g.PublicationDigest.Validate()),
		wrapField("retainedGeneration.manifestDigest", g.ManifestDigest.Validate()),
		wrapField("retainedGeneration.cutDigest", g.CutDigest.Validate()),
		condErr(g.OwnerEpoch == 0, func() error {
			return NewError(DiagStaleOwner, "retainedGeneration.ownerEpoch must be >= 1", ErrStaleOwner)
		}),
		validateRequiredTime("retainedGeneration.publishedAt", g.PublishedAt),
		validateDigestSlice("retainedGeneration.objectDigests", g.ObjectDigests),
	)
}

func (g RetainedGeneration) Clone() RetainedGeneration {
	g.PublishedAt = g.PublishedAt.UTC()
	g.ObjectDigests = cloneDigestsNonNil(g.ObjectDigests)
	return g
}

// RetentionStore persists the durable retained generation index for a
// (Subject, Partition).
type RetentionStore interface {
	RecordGeneration(ctx context.Context, rec RetainedGeneration) error
	GetGenerationRecord(ctx context.Context, subject Subject, partition, generationID string) (RetainedGeneration, bool, error)
	ListGenerations(ctx context.Context, subject Subject, partition string) ([]RetainedGeneration, error)
	DeleteGenerationRecord(ctx context.Context, subject Subject, partition, generationID string) error
}

// ReaderLease pins one in-progress read so GC mark-and-sweep never reclaims
// its generation manifest or referenced objects before release or expiry.
type ReaderLease struct {
	Schema        int       `json:"schema"`
	LeaseID       string    `json:"leaseId"`
	Subject       Subject   `json:"subject"`
	Partition     string    `json:"partition"`
	GenerationID  string    `json:"generationId"`
	HolderID      string    `json:"holderId"`
	PinnedDigests []Digest  `json:"pinnedDigests"`
	AcquiredAt    time.Time `json:"acquiredAt"`
	ExpiresAt     time.Time `json:"expiresAt"`
}

func (l ReaderLease) Validate() error {
	return firstErr(
		validateSchema("readerLease", l.Schema),
		checkIDs(
			[2]string{"readerLease.leaseId", l.LeaseID},
			[2]string{"readerLease.partition", l.Partition},
			[2]string{"readerLease.generationId", l.GenerationID},
			[2]string{"readerLease.holderId", l.HolderID},
		),
		l.Subject.Validate(),
		validateDigestSlice("readerLease.pinnedDigests", l.PinnedDigests),
		validateRequiredTime("readerLease.acquiredAt", l.AcquiredAt),
		validateRequiredTime("readerLease.expiresAt", l.ExpiresAt),
		condErr(!l.ExpiresAt.After(l.AcquiredAt), func() error {
			return NewError(DiagIncompatible, "readerLease.expiresAt must follow acquiredAt", ErrInvalid)
		}),
	)
}

func (l ReaderLease) ActiveAt(t time.Time) bool { return t.Before(l.ExpiresAt) }
func (l ReaderLease) Clone() ReaderLease {
	l.PinnedDigests = cloneDigestsNonNil(l.PinnedDigests)
	l.AcquiredAt = l.AcquiredAt.UTC()
	l.ExpiresAt = l.ExpiresAt.UTC()
	return l
}

// LeaseTracker tracks in-progress reader leases protecting generations and
// immutable objects during GC mark-and-sweep.
type LeaseTracker interface {
	AcquireLease(ctx context.Context, lease ReaderLease) error
	ReleaseLease(ctx context.Context, subject Subject, partition, leaseID string) error
	ListActiveLeases(ctx context.Context, subject Subject, partition string, asOf time.Time) ([]ReaderLease, error)
}

// QuarantineKind classifies why a partition, object, or operation was
// quarantined fail-closed.
type QuarantineKind string

const (
	QuarantineCorruptObject      QuarantineKind = "corrupt_object"
	QuarantineMissingObject      QuarantineKind = "missing_object"
	QuarantineCorruptManifest    QuarantineKind = "corrupt_manifest"
	QuarantineCorruptHead        QuarantineKind = "corrupt_head"
	QuarantineUncertainDirSync   QuarantineKind = "uncertain_dir_sync"
	QuarantineUncertainIntent    QuarantineKind = "uncertain_intent"
	QuarantineIncompatibleSchema QuarantineKind = "incompatible_schema"
)

func (k QuarantineKind) Valid() bool {
	return slices.Contains([]QuarantineKind{
		QuarantineCorruptObject, QuarantineMissingObject, QuarantineCorruptManifest,
		QuarantineCorruptHead, QuarantineUncertainDirSync, QuarantineUncertainIntent,
		QuarantineIncompatibleSchema,
	}, k)
}
func (k QuarantineKind) Validate() error              { return checkEnum("quarantine kind", k, k.Valid()) }
func (k QuarantineKind) MarshalJSON() ([]byte, error) { return marshalEnum(string(k), k.Validate()) }
func (k *QuarantineKind) UnmarshalJSON(b []byte) error {
	return parseEnum(b, k, QuarantineKind.Validate)
}

// QuarantineRecord durably marks a corrupt or uncertain state so readers and
// publishers fail closed until verified recovery or reconciliation.
type QuarantineRecord struct {
	Schema        int            `json:"schema"`
	ID            string         `json:"id"`
	Kind          QuarantineKind `json:"kind"`
	Subject       Subject        `json:"subject"`
	Partition     string         `json:"partition"`
	GenerationID  string         `json:"generationId,omitempty"`
	OperationID   string         `json:"operationId,omitempty"`
	ObjectDigest  Digest         `json:"objectDigest,omitempty"`
	Diagnostic    DiagnosticCode `json:"diagnostic"`
	Reason        string         `json:"reason"`
	QuarantinedAt time.Time      `json:"quarantinedAt"`
	Cleared       bool           `json:"cleared,omitempty"`
	ClearedAt     *time.Time     `json:"clearedAt,omitempty"`
}

func (q QuarantineRecord) Validate() error {
	return firstErr(
		validateSchema("quarantineRecord", q.Schema),
		checkIDs([2]string{"quarantineRecord.id", q.ID}, [2]string{"quarantineRecord.partition", q.Partition}),
		q.Kind.Validate(),
		q.Subject.Validate(),
		checkOptIDs([2]string{"quarantineRecord.generationId", q.GenerationID}, [2]string{"quarantineRecord.operationId", q.OperationID}),
		condErr(q.ObjectDigest != "", func() error { return wrapField("quarantineRecord.objectDigest", q.ObjectDigest.Validate()) }),
		q.Diagnostic.Validate(),
		validateReason("quarantineRecord.reason", q.Reason),
		validateRequiredTime("quarantineRecord.quarantinedAt", q.QuarantinedAt),
	)
}

func (q QuarantineRecord) Clone() QuarantineRecord {
	q.QuarantinedAt = q.QuarantinedAt.UTC()
	q.ClearedAt = cloneTimePtr(q.ClearedAt)
	return q
}

// QuarantineStore durably records, queries, and clears quarantine holds.
type QuarantineStore interface {
	PutQuarantine(ctx context.Context, rec QuarantineRecord) error
	ListQuarantines(ctx context.Context, subject Subject, partition string) ([]QuarantineRecord, error)
	ClearQuarantine(ctx context.Context, subject Subject, partition, id string, clearedAt time.Time) error
}

// ObjectReclaimer is an optional narrow extension to ObjectStore supporting
// mark-and-sweep enumeration and deletion of unreachable immutable objects.
type ObjectReclaimer interface {
	ListObjectDigests(ctx context.Context) ([]Digest, error)
	DeleteObject(ctx context.Context, digest Digest) error
}

// PartitionLister is an optional narrow interface implemented by multi-partition
// HeadStore or RetentionStore backends so GC protects sibling partitions' live
// objects when sharing one ObjectStore.
type PartitionLister interface {
	ListPartitions(ctx context.Context) ([]PartitionScope, error)
}

// GenerationReader is a strictly read-only port for loading verified,
// digest-pinned generations without exposing publication or GC methods.
type GenerationReader interface {
	LoadHeadGeneration(ctx context.Context, subject Subject, partition string) (HeadValue, Generation, bool, error)
	LoadGeneration(ctx context.Context, subject Subject, partition, generationID string) (Generation, error)
	LoadObject(ctx context.Context, subject Subject, partition string, digest Digest) ([]byte, error)
}

// ReconcileOutcome classifies the durable state of a publication operationID.
type ReconcileOutcome string

const (
	ReconcileCommitted ReconcileOutcome = "committed"
	ReconcileAbsent    ReconcileOutcome = "absent"
	ReconcileUncertain ReconcileOutcome = "uncertain"
)

// ReconciliationResult describes the reconciled durable status of an operationID.
type ReconciliationResult struct {
	OperationID      string             `json:"operationId"`
	Outcome          ReconcileOutcome   `json:"outcome"`
	Head             *HeadValue         `json:"head,omitempty"`
	Intent           *PublicationIntent `json:"intent,omitempty"`
	ProvenInAncestry bool               `json:"provenInAncestry"`
	Reason           string             `json:"reason,omitempty"`
}

// RestoreAsSuccessorRequest specifies a safe memory rollback / restoration that
// publishes a NEW successor generation with incremented sequence and current
// policy, disclosure, revocations, configuration, and live-ledger reference.
// It NEVER decrements Sequence or restores historic authority.
type RestoreAsSuccessorRequest struct {
	Incarnation            Incarnation            `json:"incarnation"`
	OwnerEpoch             Uint64Str              `json:"ownerEpoch"`
	FenceToken             string                 `json:"fenceToken,omitempty"`
	ExpectedHead           HeadValue              `json:"expectedHead"`
	TargetGenerationID     string                 `json:"targetGenerationId"`
	NewGenerationID        string                 `json:"newGenerationId"`
	OperationID            string                 `json:"operationId"`
	AsOf                   time.Time              `json:"asOf"`
	ApprovedManifestDigest Digest                 `json:"approvedManifestDigest"`
	CurrentMemoryPin       string                 `json:"currentMemoryPin"`
	CurrentPolicyRevision  string                 `json:"currentPolicyRevision"`
	CurrentDisclosureRev   string                 `json:"currentDisclosureRevision"`
	CurrentConfigRef       ConfigRef              `json:"currentConfigRef"`
	CurrentRevocationWM    string                 `json:"currentRevocationWatermark,omitempty"`
	LiveLedgerCheckpoint   string                 `json:"liveLedgerCheckpoint"`
	LiveHostStateRevision  string                 `json:"liveHostStateRevision"`
	EvaluatorVersion       string                 `json:"evaluatorVersion,omitempty"`
	RebuiltFacets          map[FacetKind]FacetRef `json:"-"`
	RebuiltSourceIndex     *Ref                   `json:"-"`
	RebuiltSourcePins      []SourcePin            `json:"-"`
}

// RestoreAsSuccessorResult returns the published successor head, generation,
// live-ledger anchor, and any prior sources excluded by current revocations or
// tombstones.
type RestoreAsSuccessorResult struct {
	Head                 HeadValue  `json:"head"`
	Generation           Generation `json:"generation"`
	RestoredFromID       string     `json:"restoredFromId"`
	RestoredFromSequence Uint64Str  `json:"restoredFromSequence"`
	LiveLedgerCheckpoint string     `json:"liveLedgerCheckpoint"`
	HostStateRevision    string     `json:"hostStateRevision"`
	ExcludedRevoked      []string   `json:"excludedRevoked"`
	ExcludedTombstoned   []string   `json:"excludedTombstoned"`
}

// GCOptions customizes a mark-and-sweep GC pass without relaxing safety roots.
type GCOptions struct {
	PolicyOverride         *RetentionPolicy
	ProtectedGenerationIDs []string
	AdditionalLiveDigests  []Digest
	DryRun                 bool
}

// GCReport summarizes one mark-and-sweep retention and orphan-reclamation pass.
type GCReport struct {
	Subject              Subject  `json:"subject"`
	Partition            string   `json:"partition"`
	ActiveHeadID         string   `json:"activeHeadId,omitempty"`
	GenerationsRetained  int      `json:"generationsRetained"`
	GenerationsReclaimed []string `json:"generationsReclaimed"`
	LeaseProtectedIDs    []string `json:"leaseProtectedIds"`
	ObjectsRetained      int      `json:"objectsRetained"`
	ObjectsReclaimed     []Digest `json:"objectsReclaimed"`
	TombstonesCreated    []string `json:"tombstonesCreated"`
	TombstonesPreserved  int      `json:"tombstonesPreserved"`
	TombstonesReclaimed  []string `json:"tombstonesReclaimed"`
	RevocationsPreserved int      `json:"revocationsPreserved"`
}

// LocalPublisherConfig wires narrow storage and lifecycle ports into
// LocalPublisher. Keep LocalPublisher private to the host composition layer.
type LocalPublisherConfig struct {
	Objects         ObjectStore
	Heads           HeadStore
	Coordinator     SubjectCoordinator
	FenceToken      string // optional default fence token used by Publish when Coordinator is set
	Intents         IntentStore
	Revocations     RevocationStore
	Tombstones      TombstoneStore
	Retention       RetentionStore
	Leases          LeaseTracker
	Quarantine      QuarantineStore
	Reclaimer       ObjectReclaimer
	RetentionPolicy *RetentionPolicy
	MaxLineageWalk  int
	Clock           func() time.Time
}

// LocalPublisher coordinates immutable object verification, durable publication
// intents, expected-parent CAS, operationID reconciliation, restore-as-successor,
// quarantine signaling, and mark-and-sweep GC/retention using pure Go stdlib.
// It holds no mutable in-memory state across calls so restarts are clean.
type LocalPublisher struct {
	objects         ObjectStore
	heads           HeadStore
	coordinator     SubjectCoordinator
	fenceToken      string
	intents         IntentStore
	revocations     RevocationStore
	tombstones      TombstoneStore
	retention       RetentionStore
	leases          LeaseTracker
	quarantine      QuarantineStore
	reclaimer       ObjectReclaimer
	retentionPolicy *RetentionPolicy
	maxLineageWalk  int
	clock           func() time.Time
}

var (
	_ Publisher        = (*LocalPublisher)(nil)
	_ GenerationReader = (*LocalPublisher)(nil)
)

// NewLocalPublisher validates required ports and constructs a stateless
// LocalPublisher. Objects and Heads are required; all other ports are narrow
// optional capabilities.
func NewLocalPublisher(cfg LocalPublisherConfig) (*LocalPublisher, error) {
	if cfg.Objects == nil {
		return nil, NewError(DiagIncompatible, "localPublisher requires ObjectStore", ErrInvalid)
	}
	if cfg.Heads == nil {
		return nil, NewError(DiagIncompatible, "localPublisher requires HeadStore", ErrInvalid)
	}
	var polCopy *RetentionPolicy
	if cfg.RetentionPolicy != nil {
		if err := cfg.RetentionPolicy.Validate(); err != nil {
			return nil, err
		}
		cp := *cfg.RetentionPolicy
		polCopy = &cp
	}
	reclaimer := cfg.Reclaimer
	if reclaimer == nil {
		reclaimer, _ = cfg.Objects.(ObjectReclaimer)
	}
	walk := cfg.MaxLineageWalk
	if walk <= 0 {
		walk = defaultMaxLineageWalk
	}
	clk := cfg.Clock
	if clk == nil {
		clk = func() time.Time { return time.Now().UTC() }
	}
	return &LocalPublisher{
		objects: cfg.Objects, heads: cfg.Heads, coordinator: cfg.Coordinator, fenceToken: cfg.FenceToken,
		intents: cfg.Intents, revocations: cfg.Revocations, tombstones: cfg.Tombstones,
		retention: cfg.Retention, leases: cfg.Leases, quarantine: cfg.Quarantine,
		reclaimer: reclaimer, retentionPolicy: polCopy, maxLineageWalk: walk, clock: clk,
	}, nil
}

// ReadOnly returns a strictly read-only GenerationReader wrapper that cannot be
// type-asserted back to Publisher or *LocalPublisher.
func (p *LocalPublisher) ReadOnly() GenerationReader { return readOnlyGenerationReader{p: p} }

type readOnlyGenerationReader struct{ p *LocalPublisher }

func (r readOnlyGenerationReader) LoadHeadGeneration(ctx context.Context, subject Subject, partition string) (HeadValue, Generation, bool, error) {
	return r.p.LoadHeadGeneration(ctx, subject, partition)
}
func (r readOnlyGenerationReader) LoadGeneration(ctx context.Context, subject Subject, partition, generationID string) (Generation, error) {
	return r.p.LoadGeneration(ctx, subject, partition, generationID)
}
func (r readOnlyGenerationReader) LoadObject(ctx context.Context, subject Subject, partition string, digest Digest) ([]byte, error) {
	return r.p.LoadObject(ctx, subject, partition, digest)
}

func (p *LocalPublisher) now() time.Time { return p.clock().UTC() }

// ComputeGenerationPublicationIdentity returns the canonical cut digest and
// distinct publication identity digest for gen (C03).
func ComputeGenerationPublicationIdentity(gen Generation) (cutDigest Digest, pubDigest Digest, err error) {
	if err := gen.Validate(); err != nil {
		return "", "", err
	}
	cutDigest, err = storeCutDigest(gen.Cut)
	if err != nil {
		return "", "", err
	}
	pubDigest, err = storePublicationDigest(gen.LogicalDigest, gen.ParentID, gen.Sequence, cutDigest, gen.PublicationOperation)
	return cutDigest, pubDigest, err
}

// StageObject canonicalizes raw UTF-8 JSON per RFC 8785, enforces MaxObjectBytes,
// persists it to ObjectStore under its SHA-256 digest, and verifies exact
// digest-pinned read-back before returning.
func (p *LocalPublisher) StageObject(ctx context.Context, rawJSON []byte) (Digest, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	canon, err := storeCanonicalizeRawJSON(rawJSON)
	if err != nil {
		return "", err
	}
	if len(canon) > MaxObjectBytes {
		return "", NewError(DiagBudgetExceeded, fmt.Sprintf("staged object %d bytes exceeds max %d", len(canon), MaxObjectBytes), ErrBudgetExceeded)
	}
	digest := DigestBytes(canon)
	if err := p.objects.Put(ctx, digest, canon); err != nil {
		return "", err
	}
	rb, err := p.objects.Get(ctx, digest)
	if err != nil {
		return "", NewError(DiagCorrupt, "staged object read-back failed", errors.Join(ErrCorrupt, err))
	}
	if !bytes.Equal(rb, canon) || DigestBytes(rb) != digest {
		return "", NewError(DiagCorrupt, "staged object read-back digest mismatch", ErrCorrupt)
	}
	return digest, nil
}

// StageFacetPayload validates payload, encodes it canonically per RFC 8785, and
// stages it into ObjectStore with digest-pinned read-back verification.
func (p *LocalPublisher) StageFacetPayload(ctx context.Context, payload FacetPayload) (Digest, error) {
	if err := payload.Validate(); err != nil {
		return "", err
	}
	cp := payload.Clone()
	canonBody, err := storeCanonicalizeRawJSON(cp.CanonicalJSON)
	if err != nil {
		return "", err
	}
	cp.CanonicalJSON = canonBody
	if cp.InputDependencies == nil {
		cp.InputDependencies = []string{}
	}
	raw, err := storeCanonicalJSON(cp)
	if err != nil {
		return "", err
	}
	return p.StageObject(ctx, raw)
}

// Publish implements self.Publisher using the configured default FenceToken (if any).
func (p *LocalPublisher) Publish(ctx context.Context, incarnation Incarnation, ownerEpoch Uint64Str, expected *HeadValue, candidate Generation) (HeadValue, error) {
	return p.PublishWithFence(ctx, incarnation, ownerEpoch, p.fenceToken, expected, candidate)
}

// PublishWithFence performs the full crash-safe publication pipeline:
// policy & input checks -> owner fence -> canonical publication digest &
// operationID reconciliation -> quarantine/revocation/tombstone guards ->
// staged object & manifest read-back verification -> parent check ->
// durable intent BEFORE head CAS -> fence re-check -> expected-parent CAS ->
// reconciliation on ambiguous failure -> retention & intent commit.
func (p *LocalPublisher) PublishWithFence(
	ctx context.Context,
	incarnation Incarnation,
	ownerEpoch Uint64Str,
	fenceToken string,
	expected *HeadValue,
	candidate Generation,
) (HeadValue, error) {
	if err := ctx.Err(); err != nil {
		return HeadValue{}, err
	}
	if p.retentionPolicy == nil {
		return HeadValue{}, NewError(DiagIncompatible, "retention policy is required to persist audience-derived content", ErrInvalid)
	}
	if err := firstErr(p.retentionPolicy.Validate(), validatePublishInputs(incarnation, ownerEpoch, expected, candidate)); err != nil {
		return HeadValue{}, err
	}
	if err := p.verifyOwnerFence(ctx, candidate.Subject, ownerEpoch, fenceToken); err != nil {
		return HeadValue{}, err
	}

	cand, cutDigest, pubDigest, manifestBytes, manifestDigest, err := prepareCanonicalCandidate(candidate)
	if err != nil {
		return HeadValue{}, err
	}
	allDigests := collectGenerationDigests(cand, manifestDigest)
	intent := buildPendingIntent(cand, expected, cutDigest, pubDigest, manifestDigest, ownerEpoch, incarnation.InstanceID, allDigests, p.now())

	// Step 1: Stable operationID reconciliation before any mutation.
	if head, done, err := p.reconcileExistingIntentForPublish(ctx, &intent); done || err != nil {
		return head, err
	}

	// Step 2: Quarantine, revocation, and tombstone guards.
	if err := firstErr(
		p.checkPartitionNotHeld(ctx, cand.Subject, cand.Partition, cand.PublicationOperation),
		p.checkPublishRevocationsAndTombstones(ctx, cand, allDigests),
	); err != nil {
		return HeadValue{}, err
	}

	// Step 3: Verify all staged facet and source-index objects + scratch quota.
	stagedBytes, err := p.verifyReferencedObjects(ctx, cand, false)
	if err != nil {
		return HeadValue{}, err
	}
	if p.retentionPolicy.ScratchQuotaBytes > 0 && stagedBytes+int64(len(manifestBytes)) > p.retentionPolicy.ScratchQuotaBytes {
		return HeadValue{}, NewError(DiagBudgetExceeded, "candidate staged bytes exceed retentionPolicy.scratchQuotaBytes", ErrBudgetExceeded)
	}

	// Step 4: Verify expected head and parent manifest integrity.
	if err := p.verifyExpectedParentBeforeIntent(ctx, cand.Subject, cand.Partition, expected, ownerEpoch); err != nil {
		return HeadValue{}, err
	}

	// Step 5: Stage canonical Generation manifest with read-back verification.
	if err := p.stageAndVerifyManifest(ctx, cand, manifestDigest, manifestBytes); err != nil {
		return HeadValue{}, err
	}

	// Step 6: Persist durable PublicationIntent BEFORE HeadStore.CompareAndSwapHead.
	if p.intents != nil {
		if err := p.intents.PutIntent(ctx, intent); err != nil {
			return HeadValue{}, NewError(DiagUnavailable, "persist durable publication intent failed", errors.Join(ErrUnavailable, err))
		}
	}

	// Step 7: Re-check owner fence immediately before head CAS.
	if err := p.verifyOwnerFence(ctx, cand.Subject, ownerEpoch, fenceToken); err != nil {
		p.markIntentAbortedBestEffort(ctx, intent, "owner fence expired before head commit")
		return HeadValue{}, err
	}

	// Step 8: Atomic expected-parent head replacement.
	nextHead := HeadValue{
		Schema: SchemaVersion, Subject: cand.Subject, Partition: cand.Partition,
		GenerationID: cand.GenerationID, Sequence: cand.Sequence,
		LogicalDigest: cand.LogicalDigest, OwnerEpoch: ownerEpoch,
		PublicationOperation: cand.PublicationOperation, ParentID: cand.ParentID,
	}
	if err := nextHead.Validate(); err != nil {
		p.markIntentAbortedBestEffort(ctx, intent, "invalid next head")
		return HeadValue{}, err
	}

	committed, casErr := p.heads.CompareAndSwapHead(ctx, expected, nextHead)
	if casErr != nil {
		return p.handleCASFailure(ctx, intent, cand, casErr)
	}
	if committed != nextHead {
		_ = p.markIntentUncertain(ctx, intent, "head store returned mismatched committed head")
		_ = p.recordQuarantine(ctx, QuarantineCorruptHead, cand.Subject, cand.Partition, cand.GenerationID, cand.PublicationOperation, manifestDigest, DiagCorrupt, "head store returned mismatched committed head")
		return HeadValue{}, NewError(DiagCorrupt, "head store returned mismatched committed head", ErrCorrupt)
	}

	// Step 9: Persist durable retention index and mark intent committed.
	if err := p.finalizeCommitted(ctx, intent, committed); err != nil {
		return HeadValue{}, err
	}
	return committed, nil
}

// ReconcileIntent reconciles durable HeadStore, RetentionStore, and ObjectStore
// state for operationID without ever performing a blind second publish.
func (p *LocalPublisher) ReconcileIntent(ctx context.Context, subject Subject, partition, operationID string) (ReconciliationResult, error) {
	if err := firstErr(ctx.Err(), subject.Validate(), validateID("partition", partition), validateID("operationId", operationID)); err != nil {
		return ReconciliationResult{}, err
	}
	if p.intents == nil {
		return ReconciliationResult{}, NewError(DiagUnavailable, "intent store is not configured", ErrUnavailable)
	}
	intent, ok, err := p.intents.GetIntent(ctx, subject, partition, operationID)
	if err != nil {
		if isCorruptStoreErr(err) || isUncertainOutcomeErr(err) {
			reason := "publication intent unreadable due to corrupt or uncertain store state: " + err.Error()
			kind := QuarantineUncertainIntent
			if isCorruptStoreErr(err) {
				kind = QuarantineCorruptManifest
			}
			_ = p.recordQuarantine(ctx, kind, subject, partition, "", operationID, "", DiagOutcomeUncertain, reason)
			return ReconciliationResult{OperationID: operationID, Outcome: ReconcileUncertain, Reason: reason}, nil
		}
		return ReconciliationResult{}, NewError(DiagUnavailable, "failed to load publication intent", errors.Join(ErrUnavailable, err))
	}
	if !ok {
		res, rerr := p.reconcileMissingIntent(ctx, subject, partition, operationID, nil)
		return res.result, rerr
	}
	if err := validateFetchedIntent(intent, subject, partition, operationID); err != nil {
		reason := "fetched intent failed validation or scope/operationId match: " + err.Error()
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, "", operationID, "", DiagOutcomeUncertain, reason)
		return ReconciliationResult{OperationID: operationID, Outcome: ReconcileUncertain, Reason: reason}, nil
	}
	return p.reconcileIntentRecord(ctx, intent)
}

// ReconcilePending reconciles every pending or uncertain intent in a partition.
func (p *LocalPublisher) ReconcilePending(ctx context.Context, subject Subject, partition string) ([]ReconciliationResult, error) {
	if err := firstErr(ctx.Err(), subject.Validate(), validateID("partition", partition)); err != nil {
		return nil, err
	}
	if p.intents == nil {
		return nil, NewError(DiagUnavailable, "intent store is not configured", ErrUnavailable)
	}
	intents, err := p.intents.ListIntents(ctx, subject, partition)
	if err != nil {
		return nil, NewError(DiagUnavailable, "failed to list publication intents", errors.Join(ErrUnavailable, err))
	}
	for _, intent := range intents {
		if err := intent.Validate(); err != nil || !intent.Subject.Equal(subject) || intent.Partition != partition {
			reason := "listed intent failed validation or scope match"
			_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, "", "", "", DiagOutcomeUncertain, reason)
			return nil, NewError(DiagOutcomeUncertain, reason, ErrCorrupt)
		}
	}
	sort.Slice(intents, func(i, j int) bool {
		if intents[i].Sequence != intents[j].Sequence {
			return intents[i].Sequence < intents[j].Sequence
		}
		return intents[i].OperationID < intents[j].OperationID
	})
	results := make([]ReconciliationResult, 0)
	for _, intent := range intents {
		if intent.State != IntentPending && intent.State != IntentUncertain {
			continue
		}
		res, err := p.reconcileIntentRecord(ctx, intent)
		if err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

// LoadObject reads an immutable canonical object by digest, rejecting
// tombstoned digests and verifying exact SHA-256 digest pinning and RFC 8785
// canonical JSON bytes. Corruption triggers quarantine signaling.
func (p *LocalPublisher) LoadObject(ctx context.Context, subject Subject, partition string, digest Digest) ([]byte, error) {
	if err := firstErr(ctx.Err(), subject.Validate(), validateID("partition", partition), digest.Validate()); err != nil {
		return nil, err
	}
	if err := p.checkObjectNotTombstoned(ctx, subject, partition, digest); err != nil {
		return nil, err
	}
	raw, err := p.objects.Get(ctx, digest)
	if err != nil {
		if isNotFoundStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineMissingObject, subject, partition, "", "", digest, DiagCorrupt, "referenced immutable object missing")
			return nil, NewError(DiagCorrupt, "referenced immutable object missing", errors.Join(ErrCorrupt, err))
		}
		if isCorruptStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineCorruptObject, subject, partition, "", "", digest, DiagCorrupt, "referenced immutable object corrupt on read-back")
			return nil, NewError(DiagCorrupt, "referenced immutable object corrupt on read-back", errors.Join(ErrCorrupt, err))
		}
		return nil, err
	}
	if err := verifyCanonicalObjectBytes(digest, raw); err != nil {
		_ = p.recordQuarantine(ctx, QuarantineCorruptObject, subject, partition, "", "", digest, DiagCorrupt, err.Error())
		return nil, err
	}
	return slices.Clone(raw), nil
}

// LoadHeadGeneration loads and verifies the active committed head generation,
// checking active quarantines, unresolved uncertain intents, manifest & facet
// digest pinning, header consistency, and active revocations of required sources.
func (p *LocalPublisher) LoadHeadGeneration(ctx context.Context, subject Subject, partition string) (HeadValue, Generation, bool, error) {
	if err := firstErr(ctx.Err(), subject.Validate(), validateID("partition", partition)); err != nil {
		return HeadValue{}, Generation{}, false, err
	}
	if err := p.checkPartitionNotHeld(ctx, subject, partition, ""); err != nil {
		return HeadValue{}, Generation{}, false, err
	}
	head, ok, err := p.heads.GetHead(ctx, subject, partition)
	if err != nil {
		if isCorruptStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineCorruptHead, subject, partition, "", "", "", DiagCorrupt, "head state corrupt on read-back")
			return HeadValue{}, Generation{}, false, NewError(DiagCorrupt, "head state corrupt on read-back", errors.Join(ErrCorrupt, err))
		}
		if isUncertainOutcomeErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineUncertainDirSync, subject, partition, "", "", "", DiagOutcomeUncertain, "head durability uncertain")
			return HeadValue{}, Generation{}, false, NewError(DiagOutcomeUncertain, "head durability uncertain", errors.Join(ErrOutcomeUncertain, err))
		}
		return HeadValue{}, Generation{}, false, err
	}
	if !ok {
		if reason, kind, regressed := p.detectHeadRegression(ctx, subject, partition, nil); regressed {
			_ = p.recordQuarantine(ctx, kind, subject, partition, "", "", "", DiagOutcomeUncertain, reason)
			return HeadValue{}, Generation{}, false, NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
		}
		return HeadValue{}, Generation{}, false, nil
	}
	if err := head.Validate(); err != nil || !head.Subject.Equal(subject) || head.Partition != partition {
		_ = p.recordQuarantine(ctx, QuarantineCorruptHead, subject, partition, head.GenerationID, head.PublicationOperation, "", DiagCorrupt, "head value failed validation or scope match")
		return HeadValue{}, Generation{}, false, NewError(DiagCorrupt, "head value failed validation or scope match", ErrCorrupt)
	}
	gen, err := p.loadVerifiedGenerationByHint(ctx, subject, partition, head.GenerationID, head.PublicationOperation)
	if err != nil {
		if isNotFoundStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineMissingObject, subject, partition, head.GenerationID, head.PublicationOperation, "", DiagCorrupt, "active head generation manifest missing")
			return HeadValue{}, Generation{}, false, NewError(DiagCorrupt, "active head generation manifest missing", errors.Join(ErrCorrupt, err))
		}
		return HeadValue{}, Generation{}, false, err
	}
	if !generationMatchesHead(gen, head) {
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, head.GenerationID, head.PublicationOperation, "", DiagCorrupt, "manifest fields disagree with head pointer")
		return HeadValue{}, Generation{}, false, NewError(DiagCorrupt, "manifest fields disagree with head pointer", ErrCorrupt)
	}
	if reason, kind, regressed := p.detectHeadRegression(ctx, subject, partition, &head); regressed {
		_ = p.recordQuarantine(ctx, kind, subject, partition, head.GenerationID, head.PublicationOperation, "", DiagOutcomeUncertain, reason)
		return HeadValue{}, Generation{}, false, NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
	}
	if err := p.checkGenerationEligibleUnderRevocations(ctx, gen); err != nil {
		return HeadValue{}, Generation{}, false, err
	}
	return head, gen, true, nil
}

// LoadGeneration loads and verifies a specific generation by ID, rejecting
// tombstoned generations and quarantining missing/corrupt manifests or facets.
func (p *LocalPublisher) LoadGeneration(ctx context.Context, subject Subject, partition, generationID string) (Generation, error) {
	if err := firstErr(ctx.Err(), subject.Validate(), validateID("partition", partition), validateID("generationId", generationID)); err != nil {
		return Generation{}, err
	}
	if err := p.checkPartitionNotHeld(ctx, subject, partition, ""); err != nil {
		return Generation{}, err
	}
	return p.loadVerifiedGenerationByHint(ctx, subject, partition, generationID, "")
}

// VerifyGeneration verifies all seven facet objects and the source index object
// referenced by gen with digest pinning and canonical JSON checks.
func (p *LocalPublisher) VerifyGeneration(ctx context.Context, gen Generation) error {
	if err := firstErr(ctx.Err(), gen.Validate()); err != nil {
		return err
	}
	_, err := p.verifyReferencedObjects(ctx, gen, true)
	return err
}

// CheckGenerationRevocations evaluates gen's source pins against durable
// RevocationStore entries, returning revoked source IDs and whether any
// required source is revoked.
func (p *LocalPublisher) CheckGenerationRevocations(ctx context.Context, gen Generation) ([]string, bool, error) {
	if err := firstErr(ctx.Err(), gen.Validate()); err != nil {
		return nil, false, err
	}
	if p.revocations == nil {
		return []string{}, false, nil
	}
	recs, err := p.loadValidatedRevocations(ctx, gen.Subject, gen.Partition)
	if err != nil {
		return nil, false, err
	}
	revSet := make(map[string]struct{})
	requiredRevoked := false
	for _, pin := range gen.Cut.SourcePins {
		for _, r := range recs {
			if r.AppliesTo(gen.Subject, gen.Partition, pin.SourceID, "", nil) {
				revSet[pin.SourceID] = struct{}{}
				if pin.Required {
					requiredRevoked = true
				}
			}
		}
	}
	return mapKeysSorted(revSet), requiredRevoked, nil
}

// IsRevoked checks whether the given scoped (sourceID, recordID, labelRefs)
// tuple is denied by any durable RevocationStore entry (fail-closed on error).
func (p *LocalPublisher) IsRevoked(ctx context.Context, subject Subject, partition, sourceID, recordID string, labelRefs []string) (bool, error) {
	if err := firstErr(ctx.Err(), subject.Validate(), validateOptionalID("partition", partition)); err != nil {
		return false, err
	}
	if p.revocations == nil {
		return false, nil
	}
	recs, err := p.loadValidatedRevocations(ctx, subject, partition)
	if err != nil {
		return false, err
	}
	for _, r := range recs {
		if r.AppliesTo(subject, partition, sourceID, recordID, labelRefs) {
			return true, nil
		}
	}
	return false, nil
}

// RecordRevocation validates and durably persists rec and returns the updated
// durable revocation watermark.
func (p *LocalPublisher) RecordRevocation(ctx context.Context, rec RevocationRecord) (string, error) {
	if err := firstErr(ctx.Err(), rec.Validate()); err != nil {
		return "", err
	}
	if p.revocations == nil {
		return "", NewError(DiagUnavailable, "revocation store is not configured", ErrUnavailable)
	}
	if err := p.revocations.PutRevocation(ctx, rec.Clone()); err != nil {
		return "", NewError(DiagUnavailable, "persist revocation failed", errors.Join(ErrUnavailable, err))
	}
	wm, err := p.revocations.RevocationWatermark(ctx, rec.Subject, rec.Partition)
	if err != nil {
		return "", NewError(DiagUnavailable, "compute revocation watermark failed", errors.Join(ErrUnavailable, err))
	}
	if wm == "" {
		return "", NewError(DiagCorrupt, "revocation store returned empty watermark", ErrCorrupt)
	}
	return wm, nil
}

// RecordTombstone validates and durably persists rec so deleted or withdrawn
// content cannot be reconstructed from older snapshots or caches (C20).
func (p *LocalPublisher) RecordTombstone(ctx context.Context, rec TombstoneRecord) error {
	if err := firstErr(ctx.Err(), rec.Validate()); err != nil {
		return err
	}
	if p.tombstones == nil {
		return NewError(DiagUnavailable, "tombstone store is not configured", ErrUnavailable)
	}
	return p.tombstones.PutTombstone(ctx, rec.Clone())
}

// AcquireReaderLease pins generationID and its known object digests against GC
// reclamation until released or ttl expires.
func (p *LocalPublisher) AcquireReaderLease(ctx context.Context, subject Subject, partition, generationID, leaseID, holderID string, ttl time.Duration) (ReaderLease, error) {
	if err := firstErr(
		ctx.Err(),
		subject.Validate(),
		checkIDs(
			[2]string{"readerLease.partition", partition},
			[2]string{"readerLease.generationId", generationID},
			[2]string{"readerLease.leaseId", leaseID},
			[2]string{"readerLease.holderId", holderID},
		),
	); err != nil {
		return ReaderLease{}, err
	}
	if p.leases == nil {
		return ReaderLease{}, NewError(DiagUnavailable, "lease tracker is not configured", ErrUnavailable)
	}
	if ttl <= 0 {
		return ReaderLease{}, NewError(DiagIncompatible, "reader lease ttl must be > 0", ErrInvalid)
	}
	if err := p.checkGenerationNotTombstoned(ctx, subject, partition, generationID); err != nil {
		return ReaderLease{}, err
	}
	pinned := []Digest{}
	foundRecord := false
	if p.retention != nil {
		if rec, ok, err := p.retention.GetGenerationRecord(ctx, subject, partition, generationID); err != nil {
			if isCorruptStoreErr(err) {
				_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, "", "", DiagCorrupt, "retention record corrupt during lease acquisition")
				return ReaderLease{}, NewError(DiagCorrupt, "retention record corrupt during lease acquisition", errors.Join(ErrCorrupt, err))
			}
			return ReaderLease{}, err
		} else if ok {
			if err := validateRetainedScopeAndID(rec, subject, partition, generationID); err != nil {
				_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, "", rec.ManifestDigest, DiagCorrupt, "retention record failed scope/id check during lease acquisition")
				return ReaderLease{}, err
			}
			pinned = uniqueSortedDigests(append(slices.Clone(rec.ObjectDigests), rec.ManifestDigest))
			foundRecord = true
		}
	}
	if !foundRecord && p.intents != nil {
		intents, err := p.intents.ListIntents(ctx, subject, partition)
		if err != nil {
			return ReaderLease{}, NewError(DiagUnavailable, "failed to inspect intents during lease acquisition", errors.Join(ErrUnavailable, err))
		}
		for _, in := range intents {
			if err := in.Validate(); err != nil || !in.Subject.Equal(subject) || in.Partition != partition {
				_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, "", "", DiagCorrupt, "corrupt or foreign-scope intent detected during lease acquisition")
				return ReaderLease{}, NewError(DiagCorrupt, "corrupt or foreign-scope intent detected during lease acquisition", ErrCorrupt)
			}
			if in.GenerationID == generationID && in.State != IntentAborted {
				pinned = uniqueSortedDigests(append(slices.Clone(in.ObjectDigests), in.ManifestDigest))
				foundRecord = true
				break
			}
		}
	}
	if !foundRecord && (p.retention != nil || p.intents != nil) {
		return ReaderLease{}, NewError(DiagIncompleteHistory, fmt.Sprintf("generation %q not found for reader lease", generationID), ErrNotFound)
	}
	now := p.now()
	lease := ReaderLease{
		Schema: SchemaVersion, LeaseID: leaseID, Subject: subject, Partition: partition,
		GenerationID: generationID, HolderID: holderID, PinnedDigests: pinned,
		AcquiredAt: now, ExpiresAt: now.Add(ttl),
	}
	if err := lease.Validate(); err != nil {
		return ReaderLease{}, err
	}
	if err := p.leases.AcquireLease(ctx, lease); err != nil {
		return ReaderLease{}, err
	}
	return lease, nil
}

// ReleaseReaderLease releases an active reader lease.
func (p *LocalPublisher) ReleaseReaderLease(ctx context.Context, subject Subject, partition, leaseID string) error {
	if err := firstErr(ctx.Err(), subject.Validate(), validateID("partition", partition), validateID("leaseId", leaseID)); err != nil {
		return err
	}
	if p.leases == nil {
		return NewError(DiagUnavailable, "lease tracker is not configured", ErrUnavailable)
	}
	return p.leases.ReleaseLease(ctx, subject, partition, leaseID)
}

// ClearQuarantine marks a quarantine record cleared after host-verified recovery.
func (p *LocalPublisher) ClearQuarantine(ctx context.Context, subject Subject, partition, id string) error {
	if err := firstErr(ctx.Err(), subject.Validate(), validateID("partition", partition), validateID("quarantineId", id)); err != nil {
		return err
	}
	if p.quarantine == nil {
		return NewError(DiagUnavailable, "quarantine store is not configured", ErrUnavailable)
	}
	return p.quarantine.ClearQuarantine(ctx, subject, partition, id, p.now())
}

// RestoreAsSuccessor publishes a NEW successor generation referencing permitted
// prior content from req.TargetGenerationID while binding the current policy,
// disclosure, revocations, configuration, and live-ledger reference. It NEVER
// decrements Sequence or restores historic authority (C20).
func (p *LocalPublisher) RestoreAsSuccessor(ctx context.Context, req RestoreAsSuccessorRequest) (RestoreAsSuccessorResult, error) {
	if err := firstErr(ctx.Err(), validateRestoreRequest(req)); err != nil {
		return RestoreAsSuccessorResult{}, err
	}
	subject, partition := req.ExpectedHead.Subject, req.ExpectedHead.Partition
	if err := p.checkPartitionNotHeld(ctx, subject, partition, req.OperationID); err != nil {
		return RestoreAsSuccessorResult{}, err
	}

	targetGen, err := p.loadVerifiedGenerationByHint(ctx, subject, partition, req.TargetGenerationID, "")
	if err != nil {
		return RestoreAsSuccessorResult{}, err
	}
	if !targetGen.Subject.Equal(subject) || targetGen.Partition != partition {
		return RestoreAsSuccessorResult{}, NewError(DiagConflict, "restore target subject/partition mismatch", ErrConflict)
	}
	if targetGen.Sequence > req.ExpectedHead.Sequence {
		return RestoreAsSuccessorResult{}, NewError(DiagConflict, "cannot restore from a generation newer than expectedHead", ErrConflict)
	}

	revWM, activeRevocations, err := p.loadCurrentRevocationsForRestore(ctx, subject, partition, req.CurrentRevocationWM)
	if err != nil {
		return RestoreAsSuccessorResult{}, err
	}
	var activeTombstones []TombstoneRecord
	if p.tombstones != nil {
		activeTombstones, err = p.loadValidatedTombstones(ctx, subject, partition)
		if err != nil {
			return RestoreAsSuccessorResult{}, err
		}
	}

	basePins := targetGen.Cut.SourcePins
	if len(req.RebuiltSourcePins) > 0 {
		basePins = req.RebuiltSourcePins
	}
	nextPins, nextCoverage, revokedSet, tombstonedSet, err := filterRestorePins(subject, partition, basePins, activeRevocations, activeTombstones)
	if err != nil {
		return RestoreAsSuccessorResult{}, err
	}
	nextFacets, err := selectRestoreFacets(subject, partition, targetGen.Facets, req.RebuiltFacets, revokedSet, tombstonedSet, activeTombstones)
	if err != nil {
		return RestoreAsSuccessorResult{}, err
	}

	nextSourceIdx := targetGen.SourceIndexRef
	if req.RebuiltSourceIndex != nil {
		nextSourceIdx = *req.RebuiltSourceIndex
	}
	evalVer := req.EvaluatorVersion
	if evalVer == "" {
		evalVer = targetGen.EvaluatorVersion
	}

	nextCut := Cut{
		Subject: subject, Partition: partition, ApprovedManifestDigest: req.ApprovedManifestDigest,
		MemoryPin: req.CurrentMemoryPin, PolicyRevision: req.CurrentPolicyRevision,
		DisclosureRevision: req.CurrentDisclosureRev, ConfigRef: req.CurrentConfigRef,
		AsOf: req.AsOf.UTC(), SourcePins: nextPins, RevocationWatermark: revWM,
	}
	nextCoverage = storeNormalizeCoverage(nextCoverage)
	nextConflicts := storeNormalizeConflicts(targetGen.Conflicts)
	logicalDigest, err := storeLogicalDigest(subject, partition, req.CurrentPolicyRevision, req.CurrentConfigRef, nextFacets, nextCoverage, nextConflicts)
	if err != nil {
		return RestoreAsSuccessorResult{}, err
	}

	successor := Generation{
		Schema: SchemaVersion, Subject: subject, Partition: partition,
		Sequence: req.ExpectedHead.Sequence + 1, GenerationID: req.NewGenerationID,
		ParentID: req.ExpectedHead.GenerationID, LogicalDigest: logicalDigest,
		Cut: nextCut, Facets: nextFacets, Coverage: nextCoverage, Conflicts: nextConflicts,
		SourceIndexRef: nextSourceIdx, EvaluatorVersion: evalVer, PublicationOperation: req.OperationID,
	}
	_, pubDigest, err := ComputeGenerationPublicationIdentity(successor)
	if err != nil {
		return RestoreAsSuccessorResult{}, err
	}
	successor.PublicationDigest = pubDigest

	committedHead, err := p.PublishWithFence(ctx, req.Incarnation, req.OwnerEpoch, req.FenceToken, &req.ExpectedHead, successor)
	if err != nil {
		return RestoreAsSuccessorResult{}, err
	}
	return RestoreAsSuccessorResult{
		Head: committedHead, Generation: successor,
		RestoredFromID: targetGen.GenerationID, RestoredFromSequence: targetGen.Sequence,
		LiveLedgerCheckpoint: req.LiveLedgerCheckpoint, HostStateRevision: req.LiveHostStateRevision,
		ExcludedRevoked: mapKeysSorted(revokedSet), ExcludedTombstoned: mapKeysSorted(tombstonedSet),
	}, nil
}

// RunGC executes mark-and-sweep retention and orphan reclamation for
// (subject, partition) at timestamp now using the configured RetentionPolicy.
func (p *LocalPublisher) RunGC(ctx context.Context, subject Subject, partition string, now time.Time) (GCReport, error) {
	return p.RunGCWithOptions(ctx, subject, partition, now, GCOptions{})
}

// RunGCWithOptions executes mark-and-sweep GC respecting active head, reader
// leases, pending/uncertain intents, rollback anchors, retention bounds,
// sibling partitions, tombstones, and revocations.
func (p *LocalPublisher) RunGCWithOptions(ctx context.Context, subject Subject, partition string, now time.Time, opts GCOptions) (GCReport, error) {
	if err := firstErr(ctx.Err(), subject.Validate(), validateID("partition", partition)); err != nil {
		return GCReport{}, err
	}
	if now.IsZero() {
		now = p.now()
	}
	now = now.UTC()
	policy := opts.PolicyOverride
	if policy == nil {
		policy = p.retentionPolicy
	}
	if policy == nil {
		return GCReport{}, NewError(DiagIncompatible, "retention policy is required for GC", ErrInvalid)
	}
	if err := policy.Validate(); err != nil {
		return GCReport{}, err
	}
	if err := p.checkQuarantineClearForGC(ctx, subject, partition); err != nil {
		return GCReport{}, err
	}

	report := GCReport{
		Subject: subject, Partition: partition,
		GenerationsReclaimed: []string{}, LeaseProtectedIDs: []string{},
		ObjectsReclaimed: []Digest{}, TombstonesCreated: []string{}, TombstonesReclaimed: []string{},
	}
	liveDigests := make(map[Digest]bool)
	for _, d := range opts.AdditionalLiveDigests {
		if err := d.Validate(); err != nil {
			return GCReport{}, err
		}
		liveDigests[d] = true
	}

	head, hasHead, err := p.heads.GetHead(ctx, subject, partition)
	if err != nil {
		if isCorruptStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineCorruptHead, subject, partition, "", "", "", DiagCorrupt, "head state corrupt during GC")
			return GCReport{}, NewError(DiagCorrupt, "head state corrupt during GC", errors.Join(ErrCorrupt, err))
		}
		if isUncertainOutcomeErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineUncertainDirSync, subject, partition, "", "", "", DiagOutcomeUncertain, "head durability uncertain during GC")
			return GCReport{}, NewError(DiagOutcomeUncertain, "head durability uncertain during GC", errors.Join(ErrOutcomeUncertain, err))
		}
		return GCReport{}, NewError(DiagUnavailable, "failed to read head for GC", errors.Join(ErrUnavailable, err))
	}
	var headPtr *HeadValue
	if hasHead {
		if err := head.Validate(); err != nil || !head.Subject.Equal(subject) || head.Partition != partition {
			_ = p.recordQuarantine(ctx, QuarantineCorruptHead, subject, partition, head.GenerationID, head.PublicationOperation, "", DiagCorrupt, "head value failed validation or scope match during GC")
			return GCReport{}, NewError(DiagCorrupt, "head value failed validation or scope match during GC", ErrCorrupt)
		}
		headPtr = &head
		report.ActiveHeadID = head.GenerationID
	}
	if reason, kind, regressed := p.detectHeadRegression(ctx, subject, partition, headPtr); regressed {
		_ = p.recordQuarantine(ctx, kind, subject, partition, head.GenerationID, head.PublicationOperation, "", DiagOutcomeUncertain, reason)
		return GCReport{}, NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
	}

	activeLeases, leaseProtectedGens, err := p.collectLeaseRoots(ctx, subject, partition, now, liveDigests)
	if err != nil {
		return GCReport{}, err
	}
	report.LeaseProtectedIDs = boolMapKeysSorted(leaseProtectedGens)

	allIntents, intentProtectedGens, err := p.collectIntentRoots(ctx, subject, partition, liveDigests)
	if err != nil {
		return GCReport{}, err
	}
	rollbackProtected := make(map[string]bool, len(opts.ProtectedGenerationIDs))
	for _, id := range opts.ProtectedGenerationIDs {
		rollbackProtected[id] = true
	}

	var activeRevocations []RevocationRecord
	if p.revocations != nil {
		activeRevocations, err = p.loadValidatedRevocations(ctx, subject, partition)
		if err != nil {
			return GCReport{}, err
		}
		report.RevocationsPreserved = len(activeRevocations)
	}
	var preExistingTombstones []TombstoneRecord
	if p.tombstones != nil {
		preExistingTombstones, err = p.loadValidatedTombstones(ctx, subject, partition)
		if err != nil {
			return GCReport{}, err
		}
	}

	retainedGens, expiredGens, headSeenInRetention, err := p.classifyRetainedGenerations(
		ctx, subject, partition, now, *policy, hasHead, head.GenerationID,
		leaseProtectedGens, intentProtectedGens, rollbackProtected,
	)
	if err != nil {
		return GCReport{}, err
	}
	for _, g := range retainedGens {
		liveDigests[g.ManifestDigest] = true
		for _, d := range g.ObjectDigests {
			liveDigests[d] = true
		}
	}
	report.GenerationsRetained = len(retainedGens)

	if hasHead && !headSeenInRetention {
		manifestDigest, gen, err := p.resolveHeadObjectsForGC(ctx, head, allIntents)
		if err != nil {
			return GCReport{}, NewError(DiagIncompleteHistory, "cannot verify active head objects for GC; aborting sweep", err)
		}
		for _, d := range collectGenerationDigests(gen, manifestDigest) {
			liveDigests[d] = true
		}
	}
	if err := p.protectSiblingPartitions(ctx, subject, partition, now, liveDigests); err != nil {
		return GCReport{}, err
	}

	for _, g := range expiredGens {
		if !opts.DryRun {
			if p.tombstones != nil {
				ts := TombstoneRecord{
					Schema: SchemaVersion, ID: generationTombstoneID(g.GenerationID),
					Kind: TombstoneGeneration, Subject: g.Subject, Partition: g.Partition,
					GenerationID: g.GenerationID, TargetDigest: g.ManifestDigest, MaxSequence: g.Sequence,
					CreatedAt: now, RetainUntil: now.Add(policy.RetentionPeriod), Reason: "retention_expired",
				}
				if err := p.tombstones.PutTombstone(ctx, ts); err != nil {
					return report, err
				}
				report.TombstonesCreated = append(report.TombstonesCreated, ts.ID)
			}
			if err := p.retention.DeleteGenerationRecord(ctx, subject, partition, g.GenerationID); err != nil {
				return report, err
			}
		}
		report.GenerationsReclaimed = append(report.GenerationsReclaimed, g.GenerationID)
	}

	if p.reclaimer != nil {
		allDigests, err := p.reclaimer.ListObjectDigests(ctx)
		if err != nil {
			return report, NewError(DiagUnavailable, "failed to list object digests for GC", errors.Join(ErrUnavailable, err))
		}
		sort.Slice(allDigests, func(i, j int) bool { return allDigests[i] < allDigests[j] })
		for _, d := range allDigests {
			if liveDigests[d] {
				report.ObjectsRetained++
				continue
			}
			if !opts.DryRun {
				if err := p.reclaimer.DeleteObject(ctx, d); err != nil {
					return report, err
				}
			}
			report.ObjectsReclaimed = append(report.ObjectsReclaimed, d)
		}
	}

	oldestActive, minActiveSeq := computeOldestActiveBounds(retainedGens, activeLeases, hasHead, head.Sequence)
	for _, ts := range preExistingTombstones {
		if shouldPreserveTombstone(ts, now, oldestActive, minActiveSeq, activeRevocations) {
			report.TombstonesPreserved++
			continue
		}
		if !opts.DryRun && p.tombstones != nil {
			if err := p.tombstones.DeleteTombstone(ctx, subject, partition, ts.ID); err != nil {
				return report, err
			}
		}
		report.TombstonesReclaimed = append(report.TombstonesReclaimed, ts.ID)
	}
	report.TombstonesPreserved += len(report.TombstonesCreated)
	return report, nil
}

// -----------------------------------------------------------------------------
// Internal validation, publication, reconciliation, restore, and GC helpers
// -----------------------------------------------------------------------------

func validatePublishInputs(incarnation Incarnation, ownerEpoch Uint64Str, expected *HeadValue, candidate Generation) error {
	if err := firstErr(
		incarnation.Validate(),
		condErr(!incarnation.Role.CanAttemptPublication(), func() error {
			return NewError(DiagStaleOwner, fmt.Sprintf("incarnation role %q cannot attempt publication", incarnation.Role), ErrUnauthorized)
		}),
		condErr(ownerEpoch == 0, func() error { return NewError(DiagStaleOwner, "ownerEpoch must be >= 1", ErrStaleOwner) }),
		candidate.Validate(),
		condErr(!incarnation.Subject.Equal(candidate.Subject), func() error {
			return NewError(DiagConflict, "incarnation subject does not match candidate subject", ErrUnauthorized)
		}),
	); err != nil {
		return err
	}
	for _, c := range candidate.Conflicts {
		if c.Blocking {
			return NewError(DiagConflict, fmt.Sprintf("candidate has blocking conflict %q", c.ID), ErrConflict)
		}
	}
	for _, cov := range candidate.Coverage {
		if cov.Required && cov.Status != CoverageComplete {
			return NewError(DiagIncompleteHistory, fmt.Sprintf("required source %q has non-complete coverage %q", cov.SourceID, cov.Status), ErrUnavailable)
		}
	}
	for _, pin := range candidate.Cut.SourcePins {
		if pin.Required && pin.Coverage != CoverageComplete {
			return NewError(DiagIncompleteHistory, fmt.Sprintf("required sourcePin %q has non-complete coverage %q", pin.SourceID, pin.Coverage), ErrUnavailable)
		}
	}
	if expected == nil {
		if candidate.Sequence != 1 || candidate.ParentID != "" {
			return NewError(DiagConflict, "initial publication without expected head must have sequence 1 and empty parentId", ErrInvalid)
		}
		return nil
	}
	return firstErr(
		wrapField("expectedHead", expected.Validate()),
		condErr(!expected.Subject.Equal(candidate.Subject) || expected.Partition != candidate.Partition, func() error {
			return NewError(DiagConflict, "expected head subject/partition mismatch", ErrConflict)
		}),
		condErr(candidate.Sequence != expected.Sequence+1, func() error {
			return NewError(DiagConflict, fmt.Sprintf("candidate sequence %d must equal expected sequence %d + 1", candidate.Sequence, expected.Sequence), ErrConflict)
		}),
		condErr(candidate.ParentID != expected.GenerationID, func() error {
			return NewError(DiagConflict, fmt.Sprintf("candidate parentId %q != expected generationId %q", candidate.ParentID, expected.GenerationID), ErrBrokenParent)
		}),
		condErr(ownerEpoch < expected.OwnerEpoch, func() error {
			return NewError(DiagStaleOwner, fmt.Sprintf("ownerEpoch %d < expected head ownerEpoch %d", ownerEpoch, expected.OwnerEpoch), ErrStaleOwner)
		}),
	)
}

func validateRestoreRequest(req RestoreAsSuccessorRequest) error {
	if err := firstErr(
		req.Incarnation.Validate(),
		condErr(!req.Incarnation.Role.CanAttemptPublication(), func() error {
			return NewError(DiagStaleOwner, fmt.Sprintf("incarnation role %q cannot restore", req.Incarnation.Role), ErrUnauthorized)
		}),
		condErr(req.OwnerEpoch == 0, func() error { return NewError(DiagStaleOwner, "restore ownerEpoch must be >= 1", ErrStaleOwner) }),
		req.ExpectedHead.Validate(),
		condErr(!req.Incarnation.Subject.Equal(req.ExpectedHead.Subject), func() error {
			return NewError(DiagConflict, "restore incarnation subject mismatch", ErrUnauthorized)
		}),
		condErr(req.OwnerEpoch < req.ExpectedHead.OwnerEpoch, func() error {
			return NewError(DiagStaleOwner, "restore ownerEpoch precedes expectedHead ownerEpoch", ErrStaleOwner)
		}),
		checkIDs(
			[2]string{"restore.targetGenerationId", req.TargetGenerationID},
			[2]string{"restore.newGenerationId", req.NewGenerationID},
			[2]string{"restore.operationId", req.OperationID},
			[2]string{"restore.currentMemoryPin", req.CurrentMemoryPin},
			[2]string{"restore.currentPolicyRevision", req.CurrentPolicyRevision},
			[2]string{"restore.currentDisclosureRevision", req.CurrentDisclosureRev},
			[2]string{"restore.liveLedgerCheckpoint", req.LiveLedgerCheckpoint},
			[2]string{"restore.liveHostStateRevision", req.LiveHostStateRevision},
		),
		checkOptIDs([2]string{"restore.currentRevocationWatermark", req.CurrentRevocationWM}, [2]string{"restore.evaluatorVersion", req.EvaluatorVersion}),
		condErr(req.NewGenerationID == req.ExpectedHead.GenerationID || req.NewGenerationID == req.TargetGenerationID, func() error {
			return NewError(DiagConflict, "restore must allocate a distinct newGenerationId", ErrConflict)
		}),
		wrapField("restore.approvedManifestDigest", req.ApprovedManifestDigest.Validate()),
		req.CurrentConfigRef.Validate(),
		validateRequiredTime("restore.asOf", req.AsOf),
		validateSlice("restore.rebuiltSourcePins", req.RebuiltSourcePins),
		validateOptRef("restore.rebuiltSourceIndex", req.RebuiltSourceIndex),
	); err != nil {
		return err
	}
	for k, f := range req.RebuiltFacets {
		if err := firstErr(k.Validate(), f.Validate()); err != nil {
			return err
		}
	}
	return nil
}

func prepareCanonicalCandidate(candidate Generation) (Generation, Digest, Digest, []byte, Digest, error) {
	cand := candidate.Clone()
	if cand.Cut.SourcePins == nil {
		cand.Cut.SourcePins = []SourcePin{}
	}
	if cand.Coverage == nil {
		cand.Coverage = []SourceCoverage{}
	}
	if cand.Conflicts == nil {
		cand.Conflicts = []Conflict{}
	}
	for i := range cand.Facets {
		if cand.Facets[i].InputDependencies == nil {
			cand.Facets[i].InputDependencies = []string{}
		}
	}
	cutDigest, pubDigest, err := ComputeGenerationPublicationIdentity(cand)
	if err != nil {
		return Generation{}, "", "", nil, "", err
	}
	if cand.PublicationDigest != "" && cand.PublicationDigest != pubDigest {
		return Generation{}, "", "", nil, "", NewError(DiagConflict, "candidate publicationDigest does not match canonical publication identity", ErrConflict)
	}
	cand.PublicationDigest = pubDigest
	manifestBytes, err := storeCanonicalJSON(cand)
	if err != nil {
		return Generation{}, "", "", nil, "", err
	}
	if len(manifestBytes) > MaxObjectBytes {
		return Generation{}, "", "", nil, "", NewError(DiagBudgetExceeded, "serialized generation manifest exceeds MaxObjectBytes", ErrBudgetExceeded)
	}
	return cand, cutDigest, pubDigest, manifestBytes, DigestBytes(manifestBytes), nil
}

func buildPendingIntent(cand Generation, expected *HeadValue, cutDigest, pubDigest, manifestDigest Digest, ownerEpoch Uint64Str, instanceID string, allDigests []Digest, now time.Time) PublicationIntent {
	var expParent string
	var expSeq Uint64Str
	if expected != nil {
		expParent, expSeq = expected.GenerationID, expected.Sequence
	}
	return PublicationIntent{
		Schema: SchemaVersion, OperationID: cand.PublicationOperation, Subject: cand.Subject,
		Partition: cand.Partition, ExpectedParentID: expParent, ExpectedSequence: expSeq,
		GenerationID: cand.GenerationID, Sequence: cand.Sequence, LogicalDigest: cand.LogicalDigest,
		PublicationDigest: pubDigest, CutDigest: cutDigest, ManifestDigest: manifestDigest,
		OwnerEpoch: ownerEpoch, InstanceID: instanceID, State: IntentPending,
		ObjectDigests: allDigests, CreatedAt: now, UpdatedAt: now,
	}
}

func (p *LocalPublisher) reconcileExistingIntentForPublish(ctx context.Context, intent *PublicationIntent) (HeadValue, bool, error) {
	if p.intents == nil {
		res, err := p.reconcileMissingIntent(ctx, intent.Subject, intent.Partition, intent.OperationID, intent)
		return p.applyMissingIntentForPublish(res, err)
	}
	existing, found, err := p.intents.GetIntent(ctx, intent.Subject, intent.Partition, intent.OperationID)
	if err != nil {
		if isCorruptStoreErr(err) || isUncertainOutcomeErr(err) {
			reason := "read existing publication intent failed due to corrupt or uncertain state: " + err.Error()
			kind := QuarantineUncertainIntent
			if isCorruptStoreErr(err) {
				kind = QuarantineCorruptManifest
			}
			_ = p.recordQuarantine(ctx, kind, intent.Subject, intent.Partition, intent.GenerationID, intent.OperationID, intent.ManifestDigest, DiagOutcomeUncertain, reason)
			return HeadValue{}, true, NewError(DiagOutcomeUncertain, reason, errors.Join(ErrOutcomeUncertain, err))
		}
		return HeadValue{}, false, NewError(DiagUnavailable, "read existing publication intent failed", errors.Join(ErrUnavailable, err))
	}
	if !found {
		res, rerr := p.reconcileMissingIntent(ctx, intent.Subject, intent.Partition, intent.OperationID, intent)
		return p.applyMissingIntentForPublish(res, rerr)
	}
	if err := validateFetchedIntent(existing, intent.Subject, intent.Partition, intent.OperationID); err != nil {
		reason := "existing intent failed validation or scope/operationId match: " + err.Error()
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, intent.Subject, intent.Partition, intent.GenerationID, intent.OperationID, intent.ManifestDigest, DiagOutcomeUncertain, reason)
		return HeadValue{}, true, NewError(DiagOutcomeUncertain, reason, ErrCorrupt)
	}
	if !existing.SameBinding(*intent) {
		return HeadValue{}, false, NewError(DiagConflict, "operationId reused with changed input binding", ErrConflict)
	}
	switch existing.State {
	case IntentCommitted:
		if existing.CommittedHead != nil && !headMatchesIntent(*existing.CommittedHead, existing) {
			reason := "stored committedHead disagrees with intent"
			_ = p.recordQuarantine(ctx, QuarantineCorruptHead, existing.Subject, existing.Partition, existing.GenerationID, existing.OperationID, existing.ManifestDigest, DiagOutcomeUncertain, reason)
			return HeadValue{}, true, NewError(DiagCorrupt, reason, ErrCorrupt)
		}
		res, rerr := p.reconcileIntentRecord(ctx, existing)
		if rerr != nil {
			return HeadValue{}, true, rerr
		}
		if res.Outcome == ReconcileCommitted && res.Head != nil {
			return *res.Head, true, nil
		}
		return HeadValue{}, true, NewError(DiagOutcomeUncertain, "committed intent could not verify durable head; hold active", ErrOutcomeUncertain)
	case IntentPending, IntentUncertain:
		res, rerr := p.reconcileIntentRecord(ctx, existing)
		if rerr != nil {
			return HeadValue{}, true, rerr
		}
		switch res.Outcome {
		case ReconcileCommitted:
			if res.Head != nil {
				return *res.Head, true, nil
			}
			return HeadValue{}, true, NewError(DiagOutcomeUncertain, "reconciled commit missing head value", ErrOutcomeUncertain)
		case ReconcileUncertain:
			return HeadValue{}, true, NewError(DiagOutcomeUncertain, "publication outcome uncertain; hold active", ErrOutcomeUncertain)
		case ReconcileAbsent:
			intent.CreatedAt = existing.CreatedAt
			return HeadValue{}, false, nil
		}
	case IntentAborted:
		if existing.CommittedHead != nil {
			reason := "aborted intent carries contradictory committedHead proof"
			_ = p.recordQuarantine(ctx, QuarantineCorruptHead, existing.Subject, existing.Partition, existing.GenerationID, existing.OperationID, existing.ManifestDigest, DiagOutcomeUncertain, reason)
			return HeadValue{}, true, NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
		}
		head, hasHead, herr := p.heads.GetHead(ctx, existing.Subject, existing.Partition)
		if herr != nil {
			if isCorruptStoreErr(herr) || isUncertainOutcomeErr(herr) {
				kind := QuarantineCorruptHead
				if isUncertainOutcomeErr(herr) {
					kind = QuarantineUncertainDirSync
				}
				_ = p.recordQuarantine(ctx, kind, existing.Subject, existing.Partition, existing.GenerationID, existing.OperationID, existing.ManifestDigest, DiagOutcomeUncertain, "head corrupt or uncertain while verifying aborted intent")
			}
			return HeadValue{}, true, NewError(DiagOutcomeUncertain, "head unreadable while verifying aborted intent", errors.Join(ErrOutcomeUncertain, herr))
		}
		var headPtr *HeadValue
		if hasHead {
			if err := head.Validate(); err != nil || !head.Subject.Equal(existing.Subject) || head.Partition != existing.Partition {
				reason := "head invalid or scope mismatched while verifying aborted intent"
				_ = p.recordQuarantine(ctx, QuarantineCorruptHead, existing.Subject, existing.Partition, existing.GenerationID, existing.OperationID, existing.ManifestDigest, DiagOutcomeUncertain, reason)
				return HeadValue{}, true, NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
			}
			headPtr = &head
		}
		if reason, contradicted := p.detectContradictoryCommitEvidence(ctx, existing, headPtr); contradicted {
			_ = p.recordQuarantine(ctx, QuarantineCorruptHead, existing.Subject, existing.Partition, existing.GenerationID, existing.OperationID, existing.ManifestDigest, DiagOutcomeUncertain, reason)
			return HeadValue{}, true, NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
		}
		intent.CreatedAt = existing.CreatedAt
	}
	return HeadValue{}, false, nil
}

func (p *LocalPublisher) applyMissingIntentForPublish(res missingIntentResult, err error) (HeadValue, bool, error) {
	if err != nil {
		return HeadValue{}, true, err
	}
	if res.holdErr != nil {
		return HeadValue{}, true, res.holdErr
	}
	switch res.result.Outcome {
	case ReconcileCommitted:
		if res.result.Head != nil {
			return *res.result.Head, true, nil
		}
		return HeadValue{}, true, NewError(DiagOutcomeUncertain, "reconciled commit missing head value", ErrOutcomeUncertain)
	case ReconcileUncertain:
		cause := error(ErrOutcomeUncertain)
		if res.bindingMismatch {
			cause = errors.Join(ErrOutcomeUncertain, ErrConflict)
		}
		if res.parentErr != nil {
			cause = errors.Join(cause, res.parentErr)
		}
		msg := res.result.Reason
		if msg == "" {
			msg = "publication outcome uncertain; hold active"
		}
		return HeadValue{}, true, NewError(DiagOutcomeUncertain, msg, cause)
	case ReconcileAbsent:
		return HeadValue{}, false, nil
	default:
		return HeadValue{}, true, NewError(DiagOutcomeUncertain, "unexpected missing-intent reconciliation outcome", ErrOutcomeUncertain)
	}
}

func (p *LocalPublisher) stageAndVerifyManifest(ctx context.Context, cand Generation, manifestDigest Digest, manifestBytes []byte) error {
	if err := p.objects.Put(ctx, manifestDigest, manifestBytes); err != nil {
		return err
	}
	rbManifest, err := p.objects.Get(ctx, manifestDigest)
	if err != nil {
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, cand.Subject, cand.Partition, cand.GenerationID, cand.PublicationOperation, manifestDigest, DiagCorrupt, "staged manifest read-back failed")
		return NewError(DiagCorrupt, "staged manifest read-back failed", errors.Join(ErrCorrupt, err))
	}
	if !bytes.Equal(rbManifest, manifestBytes) || DigestBytes(rbManifest) != manifestDigest {
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, cand.Subject, cand.Partition, cand.GenerationID, cand.PublicationOperation, manifestDigest, DiagCorrupt, "staged manifest digest mismatch on read-back")
		return NewError(DiagCorrupt, "staged manifest digest mismatch on read-back", ErrCorrupt)
	}
	return nil
}

func (p *LocalPublisher) verifyOwnerFence(ctx context.Context, subject Subject, ownerEpoch Uint64Str, token string) error {
	if p.coordinator == nil {
		return nil
	}
	cur, err := p.coordinator.CurrentEpoch(ctx, subject)
	if err != nil {
		return NewError(DiagStaleOwner, "owner epoch check failed", errors.Join(ErrStaleOwner, err))
	}
	if cur != ownerEpoch {
		return NewError(DiagStaleOwner, fmt.Sprintf("ownerEpoch %d != current epoch %d", ownerEpoch, cur), ErrStaleOwner)
	}
	if token == "" {
		return NewError(DiagStaleOwner, "publish fence token is required when SubjectCoordinator is configured", ErrStaleOwner)
	}
	if err := p.coordinator.ValidatePublishFence(ctx, subject, ownerEpoch, token); err != nil {
		return NewError(DiagStaleOwner, "publish fence validation failed", errors.Join(ErrStaleOwner, err))
	}
	return nil
}

func (p *LocalPublisher) checkPartitionNotHeld(ctx context.Context, subject Subject, partition, excludeOpID string) error {
	if p.quarantine != nil {
		qs, err := p.loadValidatedQuarantines(ctx, subject, partition)
		if err != nil {
			return err
		}
		for _, q := range qs {
			if !q.Cleared {
				if q.Diagnostic == DiagOutcomeUncertain {
					return NewError(q.Diagnostic, "partition quarantined: "+q.Reason, errors.Join(ErrQuarantined, ErrOutcomeUncertain))
				}
				return NewError(q.Diagnostic, "partition quarantined: "+q.Reason, ErrQuarantined)
			}
		}
	}
	if p.intents != nil {
		intents, err := p.intents.ListIntents(ctx, subject, partition)
		if err != nil {
			return NewError(DiagUnavailable, "failed to inspect pending intents", errors.Join(ErrUnavailable, err))
		}
		for _, in := range intents {
			if err := in.Validate(); err != nil || !in.Subject.Equal(subject) || in.Partition != partition {
				_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, "", "", "", DiagOutcomeUncertain, "corrupt or foreign-scope intent found during hold check")
				return NewError(DiagOutcomeUncertain, "corrupt or foreign-scope intent found during hold check", ErrCorrupt)
			}
			if in.State == IntentUncertain && in.OperationID != excludeOpID {
				return NewError(DiagOutcomeUncertain, fmt.Sprintf("partition held by uncertain operation %q", in.OperationID), ErrOutcomeUncertain)
			}
		}
	}
	return nil
}

func (p *LocalPublisher) checkGenerationEligibleUnderRevocations(ctx context.Context, gen Generation) error {
	if p.revocations == nil {
		return nil
	}
	recs, err := p.loadValidatedRevocations(ctx, gen.Subject, gen.Partition)
	if err != nil {
		return err
	}
	isSourceRevoked := func(sourceID string) bool {
		return slices.ContainsFunc(recs, func(r RevocationRecord) bool {
			return r.AppliesTo(gen.Subject, gen.Partition, sourceID, "", nil)
		})
	}
	for _, pin := range gen.Cut.SourcePins {
		if isSourceRevoked(pin.SourceID) {
			if pin.Required {
				return NewError(DiagPinChanged, fmt.Sprintf("required source %q is revoked", pin.SourceID), ErrRevoked)
			}
			if pin.Coverage != CoverageRevoked {
				return NewError(DiagPinChanged, fmt.Sprintf("optional source %q is revoked and cannot remain %q", pin.SourceID, pin.Coverage), ErrRevoked)
			}
		}
	}
	for _, cov := range gen.Coverage {
		if isSourceRevoked(cov.SourceID) && cov.Status != CoverageRevoked {
			return NewError(DiagPinChanged, fmt.Sprintf("coverage for revoked source %q cannot remain %q", cov.SourceID, cov.Status), ErrRevoked)
		}
	}
	for _, f := range gen.Facets {
		for _, dep := range f.InputDependencies {
			if isSourceRevoked(dep) {
				return NewError(DiagPinChanged, fmt.Sprintf("facet %q still depends on revoked source %q", f.Kind, dep), ErrRevoked)
			}
		}
	}
	return nil
}

func (p *LocalPublisher) checkPublishRevocationsAndTombstones(ctx context.Context, cand Generation, allDigests []Digest) error {
	if p.revocations != nil {
		curWM, err := p.revocations.RevocationWatermark(ctx, cand.Subject, cand.Partition)
		if err != nil {
			return NewError(DiagUnavailable, "failed to verify current revocation watermark", errors.Join(ErrUnavailable, err))
		}
		if curWM == "" {
			return NewError(DiagCorrupt, "revocation store returned empty watermark", ErrCorrupt)
		}
		if cand.Cut.RevocationWatermark != curWM {
			return NewError(DiagPinChanged, "candidate revocationWatermark is stale", ErrRevoked)
		}
		if err := p.checkGenerationEligibleUnderRevocations(ctx, cand); err != nil {
			return err
		}
	}
	if p.tombstones != nil {
		tsList, err := p.loadValidatedTombstones(ctx, cand.Subject, cand.Partition)
		if err != nil {
			return err
		}
		for _, ts := range tsList {
			if ts.MatchesGeneration(cand.Subject, cand.Partition, cand.GenerationID) {
				return NewError(DiagConflict, "candidate generationId is tombstoned", ErrTombstoned)
			}
			for _, d := range allDigests {
				if ts.MatchesObject(cand.Subject, cand.Partition, d) {
					return NewError(DiagUnavailable, fmt.Sprintf("candidate references tombstoned object %s", d), ErrTombstoned)
				}
			}
			for _, pin := range cand.Cut.SourcePins {
				if ts.MatchesSource(cand.Subject, cand.Partition, pin.SourceID) {
					if pin.Required || pin.Coverage != CoverageUnavailable {
						return NewError(DiagUnavailable, fmt.Sprintf("candidate references tombstoned source %q", pin.SourceID), ErrTombstoned)
					}
				}
			}
			for _, f := range cand.Facets {
				for _, dep := range f.InputDependencies {
					if ts.MatchesSource(cand.Subject, cand.Partition, dep) {
						return NewError(DiagUnavailable, fmt.Sprintf("facet %q depends on tombstoned source %q", f.Kind, dep), ErrTombstoned)
					}
				}
			}
		}
	}
	return nil
}

func (p *LocalPublisher) verifyExpectedParentBeforeIntent(ctx context.Context, subject Subject, partition string, expected *HeadValue, ownerEpoch Uint64Str) error {
	curHead, exists, err := p.heads.GetHead(ctx, subject, partition)
	if err != nil {
		if isCorruptStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineCorruptHead, subject, partition, "", "", "", DiagCorrupt, "current head corrupt before publication")
			return NewError(DiagCorrupt, "current head corrupt before publication", errors.Join(ErrCorrupt, err))
		}
		if isUncertainOutcomeErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineUncertainDirSync, subject, partition, "", "", "", DiagOutcomeUncertain, "current head durability uncertain before publication")
			return NewError(DiagOutcomeUncertain, "current head durability uncertain before publication", errors.Join(ErrOutcomeUncertain, err))
		}
		return NewError(DiagUnavailable, "failed to read current head", errors.Join(ErrUnavailable, err))
	}
	if expected == nil {
		if exists {
			if err := curHead.Validate(); err != nil || !curHead.Subject.Equal(subject) || curHead.Partition != partition {
				_ = p.recordQuarantine(ctx, QuarantineCorruptHead, subject, partition, curHead.GenerationID, curHead.PublicationOperation, "", DiagCorrupt, "existing head invalid or scope mismatched")
				return NewError(DiagCorrupt, "existing head invalid or scope mismatched", ErrCorrupt)
			}
			return NewError(DiagConflict, "head already exists for initial publication", ErrConflict)
		}
		if reason, kind, regressed := p.detectHeadRegression(ctx, subject, partition, nil); regressed {
			_ = p.recordQuarantine(ctx, kind, subject, partition, "", "", "", DiagOutcomeUncertain, reason)
			return NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
		}
		return nil
	}
	if !exists {
		if reason, kind, regressed := p.detectHeadRegression(ctx, subject, partition, nil); regressed {
			_ = p.recordQuarantine(ctx, kind, subject, partition, "", "", "", DiagOutcomeUncertain, reason)
			return NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
		}
		return NewError(DiagIncompleteHistory, "expected parent head does not exist", ErrBrokenParent)
	}
	if err := curHead.Validate(); err != nil || !curHead.Subject.Equal(subject) || curHead.Partition != partition {
		_ = p.recordQuarantine(ctx, QuarantineCorruptHead, subject, partition, curHead.GenerationID, curHead.PublicationOperation, "", DiagCorrupt, "current head invalid or scope mismatched")
		return NewError(DiagCorrupt, "current head invalid or scope mismatched", ErrCorrupt)
	}
	if curHead != *expected {
		return NewError(DiagConflict, "expected head mismatch", ErrConflict)
	}
	if reason, kind, regressed := p.detectHeadRegression(ctx, subject, partition, &curHead); regressed {
		_ = p.recordQuarantine(ctx, kind, subject, partition, curHead.GenerationID, curHead.PublicationOperation, "", DiagOutcomeUncertain, reason)
		return NewError(DiagOutcomeUncertain, reason, ErrOutcomeUncertain)
	}
	if ownerEpoch < curHead.OwnerEpoch {
		return NewError(DiagStaleOwner, "ownerEpoch precedes current head ownerEpoch", ErrStaleOwner)
	}
	if p.retention == nil {
		return nil
	}
	rec, ok, err := p.retention.GetGenerationRecord(ctx, subject, partition, expected.GenerationID)
	if err != nil {
		if isCorruptStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, expected.GenerationID, "", "", DiagCorrupt, "parent generation record corrupt")
			return NewError(DiagCorrupt, "parent generation record corrupt", errors.Join(ErrBrokenParent, ErrCorrupt, err))
		}
		return NewError(DiagUnavailable, "failed to verify parent generation record", errors.Join(ErrUnavailable, err))
	}
	if !ok {
		return NewError(DiagIncompleteHistory, fmt.Sprintf("parent generation %q missing from retention index", expected.GenerationID), ErrBrokenParent)
	}
	if err := validateRetainedRecordAgainstHead(rec, subject, partition, *expected); err != nil {
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, expected.GenerationID, "", rec.ManifestDigest, DiagCorrupt, "parent generation record disagrees with head: "+err.Error())
		return NewError(DiagCorrupt, "parent generation record disagrees with head", errors.Join(ErrBrokenParent, ErrCorrupt))
	}
	if _, err := p.verifyRetainedRecordWithManifest(ctx, subject, partition, expected.GenerationID, expected.Sequence, rec); err != nil {
		kind := QuarantineCorruptManifest
		diag := DiagCorrupt
		if isNotFoundStoreErr(err) {
			kind = QuarantineMissingObject
			diag = DiagIncompleteHistory
		}
		_ = p.recordQuarantine(ctx, kind, subject, partition, expected.GenerationID, "", rec.ManifestDigest, DiagCorrupt, "parent generation manifest verification failed")
		return NewError(diag, "parent generation manifest verification failed", errors.Join(ErrBrokenParent, err))
	}
	return nil
}

func (p *LocalPublisher) verifyReferencedObjects(ctx context.Context, gen Generation, committedReadBack bool) (int64, error) {
	var totalBytes int64
	seen := make(map[Digest]bool, FacetCount+1)
	checkDigest := func(label string, digest Digest) error {
		if seen[digest] {
			return nil
		}
		seen[digest] = true
		if err := p.checkObjectNotTombstoned(ctx, gen.Subject, gen.Partition, digest); err != nil {
			return err
		}
		raw, err := p.objects.Get(ctx, digest)
		if err != nil {
			if isNotFoundStoreErr(err) {
				if committedReadBack {
					_ = p.recordQuarantine(ctx, QuarantineMissingObject, gen.Subject, gen.Partition, gen.GenerationID, gen.PublicationOperation, digest, DiagCorrupt, label+" object missing")
					return NewError(DiagCorrupt, label+" object missing", errors.Join(ErrCorrupt, err))
				}
				return NewError(DiagIncompleteHistory, label+" object not staged", errors.Join(ErrNotFound, err))
			}
			if isCorruptStoreErr(err) {
				_ = p.recordQuarantine(ctx, QuarantineCorruptObject, gen.Subject, gen.Partition, gen.GenerationID, gen.PublicationOperation, digest, DiagCorrupt, label+" object corrupt on read-back")
				return NewError(DiagCorrupt, label+" object corrupt on read-back", errors.Join(ErrCorrupt, err))
			}
			return err
		}
		if err := verifyCanonicalObjectBytes(digest, raw); err != nil {
			_ = p.recordQuarantine(ctx, QuarantineCorruptObject, gen.Subject, gen.Partition, gen.GenerationID, gen.PublicationOperation, digest, DiagCorrupt, label+" "+err.Error())
			return err
		}
		totalBytes += int64(len(raw))
		return nil
	}
	for _, f := range gen.Facets {
		if err := checkDigest("facet "+string(f.Kind), f.ObjectRef.Digest); err != nil {
			return 0, err
		}
	}
	if err := checkDigest("sourceIndex", gen.SourceIndexRef.Digest); err != nil {
		return 0, err
	}
	return totalBytes, nil
}

func (p *LocalPublisher) handleCASFailure(ctx context.Context, intent PublicationIntent, cand Generation, casErr error) (HeadValue, error) {
	// Uncertain directory durability (e.g., rename succeeded, dir fsync failed):
	// NEVER treat page-cache visibility as clean commitment — quarantine & hold.
	if isUncertainOutcomeErr(casErr) {
		_ = p.markIntentUncertain(ctx, intent, "uncertain head commit durability")
		_ = p.recordQuarantine(ctx, QuarantineUncertainDirSync, cand.Subject, cand.Partition, cand.GenerationID, cand.PublicationOperation, intent.ManifestDigest, DiagOutcomeUncertain, "uncertain directory durability on head commit")
		return HeadValue{}, NewError(DiagOutcomeUncertain, "head commit outcome uncertain; partition quarantined", errors.Join(ErrOutcomeUncertain, casErr))
	}
	res, recErr := p.reconcileIntentRecord(ctx, intent)
	if recErr != nil {
		return HeadValue{}, recErr
	}
	switch res.Outcome {
	case ReconcileCommitted:
		if res.Head != nil {
			return *res.Head, nil
		}
		return HeadValue{}, NewError(DiagOutcomeUncertain, "reconciled commit missing head value", ErrOutcomeUncertain)
	case ReconcileUncertain:
		return HeadValue{}, NewError(DiagOutcomeUncertain, "head commit outcome uncertain; hold active", errors.Join(ErrOutcomeUncertain, casErr))
	case ReconcileAbsent:
		if isStaleOwnerErr(casErr) {
			return HeadValue{}, NewError(DiagStaleOwner, "head commit rejected: stale owner", errors.Join(ErrStaleOwner, casErr))
		}
		if isConflictStoreErr(casErr) {
			return HeadValue{}, NewError(DiagConflict, "head commit conflict: expected parent changed", errors.Join(ErrConflict, casErr))
		}
		return HeadValue{}, NewError(DiagUnavailable, "head commit failed; proven absent and retry-eligible", casErr)
	default:
		return HeadValue{}, NewError(DiagOutcomeUncertain, "unexpected reconciliation state", ErrOutcomeUncertain)
	}
}

func (p *LocalPublisher) reconcileIntentRecord(ctx context.Context, intent PublicationIntent) (ReconciliationResult, error) {
	if err := intent.Validate(); err != nil {
		return p.reconcileUncertain(ctx, intent, nil, QuarantineUncertainIntent, DiagOutcomeUncertain, "invalid publication intent during reconciliation"), nil
	}
	// Active durability or corruption quarantines cannot be auto-cleared by
	// reading visible state; host verification & explicit ClearQuarantine are required.
	if reason, blocked := p.activeBlockingQuarantine(ctx, intent.Subject, intent.Partition, intent.OperationID); blocked {
		uncertain := p.markIntentUncertain(ctx, intent, reason)
		return ReconciliationResult{
			OperationID: intent.OperationID, Outcome: ReconcileUncertain,
			Intent: ptrIntent(uncertain), Reason: reason,
		}, nil
	}

	snap, sReason, sKind, sBad := p.loadAndValidatePartitionSnapshot(ctx, intent.Subject, intent.Partition, "")
	if sBad {
		return p.reconcileUncertain(ctx, intent, nil, sKind, DiagOutcomeUncertain, sReason), nil
	}

	head, hasHead, err := p.heads.GetHead(ctx, intent.Subject, intent.Partition)
	if err != nil {
		return p.reconcileUncertain(ctx, intent, nil, QuarantineUncertainIntent, DiagOutcomeUncertain, "head unreadable during reconciliation"), nil
	}
	if !hasHead {
		// Disappearance of a previously established head is NEVER proof of absence.
		if intent.Sequence > 1 || intent.ExpectedSequence > 0 || intent.ExpectedParentID != "" {
			return p.reconcileUncertain(ctx, intent, nil, QuarantineCorruptHead, DiagOutcomeUncertain, "established non-genesis head disappeared during reconciliation"), nil
		}
		if len(snap.retainedList) > 0 || len(snap.committedByGen) > 0 || len(snap.genTombstones) > 0 {
			return p.reconcileUncertain(ctx, intent, nil, QuarantineCorruptHead, DiagOutcomeUncertain, "established head disappeared while durable partition history exists"), nil
		}
		return p.reconcileAbsent(ctx, intent, nil, "no head exists for genesis operation; proven absent"), nil
	}

	// Validate head structure and scope before trusting any head field.
	if err := head.Validate(); err != nil || !head.Subject.Equal(intent.Subject) || head.Partition != intent.Partition {
		return p.reconcileUncertain(ctx, intent, nil, QuarantineCorruptHead, DiagOutcomeUncertain, "head invalid or scope mismatched during reconciliation"), nil
	}
	if reason, kind, inconsistent := p.verifyLinearSnapshotAgainstHead(ctx, intent.Subject, intent.Partition, head, &snap); inconsistent {
		return p.reconcileUncertain(ctx, intent, &head, kind, DiagOutcomeUncertain, reason), nil
	}

	if headMatchesIntent(head, intent) {
		if intent.CommittedHead != nil && *intent.CommittedHead != head {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptHead, DiagOutcomeUncertain, "stored committedHead disagrees with current durable head"), nil
		}
		if _, _, err := p.verifyHeadPointMatchesList(ctx, intent.Subject, intent.Partition, head, &snap, ""); err != nil {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, err.Error()), nil
		}
		if _, err := p.verifyIntentManifest(ctx, intent, head); err != nil {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, "committed head manifest failed verification"), nil
		}
		if err := p.ensureCommittedFinalized(ctx, intent, head); err != nil {
			if isCorruptStoreErr(err) {
				return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, err.Error()), nil
			}
			return ReconciliationResult{}, err
		}
		p.clearUncertainIntentQuarantines(ctx, intent.Subject, intent.Partition, intent.OperationID)
		committed := intent.Clone()
		committed.State, committed.CommittedHead = IntentCommitted, &head
		return ReconciliationResult{OperationID: intent.OperationID, Outcome: ReconcileCommitted, Head: &head, Intent: &committed, Reason: "matched current durable head"}, nil
	}

	if head.Sequence < intent.Sequence {
		if head.Sequence < intent.ExpectedSequence {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptHead, DiagOutcomeUncertain, "established head regressed below expected parent sequence"), nil
		}
		if head.GenerationID != intent.ExpectedParentID {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptHead, DiagOutcomeUncertain, "head at expected parent sequence disagrees with durable parent"), nil
		}
		if _, _, err := p.verifyHeadPointMatchesList(ctx, intent.Subject, intent.Partition, head, &snap, ""); err != nil {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, err.Error()), nil
		}
		if _, _, err := p.verifyHeadWithManifest(ctx, intent.Subject, intent.Partition, head); err != nil {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, "expected parent head failed manifest verification"), nil
		}
		return p.reconcileAbsent(ctx, intent, &head, "verified current head remains at expected parent"), nil
	}

	if head.Sequence == intent.Sequence {
		if head.GenerationID == intent.GenerationID || head.PublicationOperation == intent.OperationID {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptHead, DiagOutcomeUncertain, "head collides with intent identity but disagrees on digest or parent"), nil
		}
		if head.ParentID != intent.ExpectedParentID {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptHead, DiagOutcomeUncertain, "head at target sequence has divergent parent linkage"), nil
		}
		if _, _, err := p.verifyHeadPointMatchesList(ctx, intent.Subject, intent.Partition, head, &snap, ""); err != nil {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, err.Error()), nil
		}
		if _, _, err := p.verifyHeadWithManifest(ctx, intent.Subject, intent.Partition, head); err != nil {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, "sibling head at target sequence failed manifest verification"), nil
		}
		return p.reconcileAbsent(ctx, intent, &head, "verified sibling publication committed at target sequence"), nil
	}

	// Head advanced beyond intent.Sequence -> strictly walk and verify every
	// ancestor step by exact sequence decrement against immutable manifests.
	if p.retention == nil {
		return p.reconcileUncertain(ctx, intent, &head, QuarantineUncertainIntent, DiagOutcomeUncertain, "head advanced without retention index to prove ancestry"), nil
	}
	if _, _, err := p.verifyHeadPointMatchesList(ctx, intent.Subject, intent.Partition, head, &snap, ""); err != nil {
		return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, err.Error()), nil
	}
	headGen, _, err := p.verifyHeadWithManifest(ctx, intent.Subject, intent.Partition, head)
	if err != nil {
		return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, "advanced head failed manifest verification"), nil
	}

	expectedID := headGen.ParentID
	expectedSeq := headGen.Sequence - 1
	visited := map[string]bool{headGen.GenerationID: true}
	for steps := 0; steps < p.maxLineageWalk; steps++ {
		if expectedSeq < intent.Sequence || expectedSeq == 0 || expectedID == "" || visited[expectedID] {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, "malformed or cyclic ancestry chain before target sequence"), nil
		}
		visited[expectedID] = true

		rec, ok, perr := p.verifyRetentionPointMatchesList(ctx, intent.Subject, intent.Partition, expectedID, &snap)
		if perr != nil {
			kind := QuarantineUncertainIntent
			if isCorruptStoreErr(perr) {
				kind = QuarantineCorruptManifest
			}
			return p.reconcileUncertain(ctx, intent, &head, kind, DiagOutcomeUncertain, perr.Error()), nil
		}
		if !ok {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineUncertainIntent, DiagOutcomeUncertain, "missing ancestor record while reconciling advanced head"), nil
		}
		recGen, err := p.verifyRetainedRecordWithManifest(ctx, intent.Subject, intent.Partition, expectedID, expectedSeq, rec)
		if err != nil {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, "inconsistent or skipped ancestor record: "+err.Error()), nil
		}

		if rec.Sequence == intent.Sequence {
			if retainedMatchesIntent(rec, intent) {
				committedHead := headFromRetained(rec)
				if intent.CommittedHead != nil && *intent.CommittedHead != committedHead {
					return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptHead, DiagOutcomeUncertain, "stored committedHead disagrees with verified committed ancestor"), nil
				}
				if intent.State != IntentCommitted || intent.CommittedHead == nil {
					if err := p.markIntentCommitted(ctx, intent, committedHead); err != nil {
						return ReconciliationResult{}, err
					}
				}
				p.clearUncertainIntentQuarantines(ctx, intent.Subject, intent.Partition, intent.OperationID)
				committed := intent.Clone()
				committed.State, committed.CommittedHead = IntentCommitted, &committedHead
				return ReconciliationResult{
					OperationID: intent.OperationID, Outcome: ReconcileCommitted,
					Head: &committedHead, Intent: &committed, ProvenInAncestry: true,
					Reason: "proven in verified durable committed ancestry",
				}, nil
			}
			if rec.GenerationID == intent.GenerationID || rec.PublicationOperation == intent.OperationID || rec.ParentID != intent.ExpectedParentID {
				return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, "inconsistent ancestor linkage or identity at target sequence"), nil
			}
			return p.reconcileAbsent(ctx, intent, &head, "verified committed lineage contains a different sibling generation at target sequence"), nil
		}
		if rec.PublicationOperation == intent.OperationID || rec.GenerationID == intent.GenerationID {
			return p.reconcileUncertain(ctx, intent, &head, QuarantineCorruptManifest, DiagOutcomeUncertain, "ancestor at unexpected sequence collides with intent operationId or generationId"), nil
		}
		expectedID = recGen.ParentID
		expectedSeq = recGen.Sequence - 1
	}
	return p.reconcileUncertain(ctx, intent, &head, QuarantineUncertainIntent, DiagOutcomeUncertain, "lineage walk limit exceeded before reaching target sequence"), nil
}

type missingIntentResult struct {
	result          ReconciliationResult
	bindingMismatch bool
	holdErr         error
	parentErr       error
}

// reconcileMissingIntent is the single shared reconciliation path invoked by
// ReconcileIntent, Publish/PublishWithFence, and RestoreAsSuccessor whenever
// GetIntent returns !ok (or IntentStore is nil). It NEVER infers absence from
// a negative intent lookup alone: it inspects quarantines, intent/retention/
// tombstone metadata, the scoped head, and intact verified ancestry back to
// genesis, failing closed (quarantine + ReconcileUncertain) on any unreadable,
// corrupt, truncated, regressed, or binding-mismatched evidence.
func (p *LocalPublisher) reconcileMissingIntent(
	ctx context.Context,
	subject Subject,
	partition string,
	operationID string,
	candidate *PublicationIntent,
) (missingIntentResult, error) {
	var candGenID string
	var candManifest Digest
	if candidate != nil {
		candGenID = candidate.GenerationID
		candManifest = candidate.ManifestDigest
		// Preserve pre-existing partition holds without recording duplicate holds.
		if err := p.checkPartitionNotHeld(ctx, subject, partition, operationID); err != nil {
			return missingIntentResult{
				result:  ReconciliationResult{OperationID: operationID, Outcome: ReconcileUncertain, Reason: err.Error()},
				holdErr: err,
			}, nil
		}
	} else {
		if reason, blocked := p.activeBlockingQuarantineForMissingIntent(ctx, subject, partition, operationID); blocked {
			return missingIntentResult{
				result: ReconciliationResult{OperationID: operationID, Outcome: ReconcileUncertain, Reason: reason},
			}, nil
		}
	}

	// Read secondary metadata snapshots BEFORE HeadStore.GetHead so concurrent
	// forward publication cannot look like a head regression.
	snap, sReason, sKind, sBad := p.loadAndValidatePartitionSnapshot(ctx, subject, partition, operationID)
	if sBad {
		return p.missingIntentUncertain(ctx, subject, partition, candGenID, operationID, candManifest, sKind, sReason, false), nil
	}

	head, hasHead, err := p.heads.GetHead(ctx, subject, partition)
	if err != nil {
		kind := QuarantineUncertainIntent
		if isCorruptStoreErr(err) {
			kind = QuarantineCorruptHead
		} else if isUncertainOutcomeErr(err) {
			kind = QuarantineUncertainDirSync
		}
		return p.missingIntentUncertain(ctx, subject, partition, candGenID, operationID, candManifest, kind, "head unreadable during missing-intent reconciliation", false), nil
	}
	if !hasHead {
		if len(snap.retainedList) > 0 || len(snap.committedByGen) > 0 || len(snap.genTombstones) > 0 {
			return p.missingIntentUncertain(ctx, subject, partition, candGenID, operationID, candManifest, QuarantineCorruptHead, "established head disappeared while durable partition history exists", false), nil
		}
		return missingIntentResult{
			result: ReconciliationResult{
				OperationID: operationID, Outcome: ReconcileAbsent,
				Reason: "no head or committed history exists in partition; proven absent",
			},
		}, nil
	}

	if err := head.Validate(); err != nil || !head.Subject.Equal(subject) || head.Partition != partition {
		return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, "", QuarantineCorruptHead, "head invalid or scope mismatched during missing-intent reconciliation", false), nil
	}
	if reason, kind, inconsistent := p.verifyLinearSnapshotAgainstHead(ctx, subject, partition, head, &snap); inconsistent {
		return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, "", kind, reason, false), nil
	}

	headGen, headManifestDigest, verr := p.verifyHeadWithManifest(ctx, subject, partition, head)
	if verr != nil {
		kind := QuarantineCorruptManifest
		if isNotFoundStoreErr(verr) {
			kind = QuarantineMissingObject
		}
		res := p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, "", kind, "current head failed manifest verification during missing-intent reconciliation: "+verr.Error(), false)
		if candidate != nil && head.GenerationID == candidate.ExpectedParentID && head.Sequence == candidate.ExpectedSequence {
			res.parentErr = errors.Join(ErrBrokenParent, verr)
		}
		return res, nil
	}
	headCutDigest, headPubDigest, cerr := ComputeGenerationPublicationIdentity(headGen)
	if cerr != nil {
		return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineCorruptManifest, "current head publication identity computation failed", false), nil
	}
	if headRec, hasHeadRec, verr := p.verifyHeadPointMatchesList(ctx, subject, partition, head, &snap, operationID); verr != nil {
		return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineCorruptManifest, verr.Error(), false), nil
	} else if hasHeadRec && (headRec.ManifestDigest != headManifestDigest || headRec.CutDigest != headCutDigest || headRec.PublicationDigest != headPubDigest) {
		return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineCorruptManifest, "current head disagrees with retained generation index", false), nil
	}

	var matchedHead bool
	var matchedAncestor *HeadValue
	if head.PublicationOperation == operationID {
		if _, oerr := p.verifyReferencedObjects(ctx, headGen, true); oerr != nil {
			return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineCorruptObject, "current head referenced object verification failed: "+oerr.Error(), false), nil
		}
		if candidate != nil && !durableMatchesCandidate(head, headCutDigest, headPubDigest, headManifestDigest, *candidate) {
			return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineUncertainIntent, "missing intent for committed operationId on current head reused with mismatched binding", true), nil
		}
		matchedHead = true
	} else if candidate != nil && head.GenerationID == candidate.GenerationID {
		return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineCorruptManifest, "candidate generationId already committed under a different operationId on current head", true), nil
	}

	// Always walk and verify every ancestor step back to genesis, checking
	// unique sequence coverage and list-vs-point agreement across all stores
	// before declaring either commit or absence.
	expectedID := headGen.ParentID
	expectedSeq := headGen.Sequence - 1
	visited := map[string]bool{headGen.GenerationID: true}
	visitedBySeq := map[Uint64Str]string{headGen.Sequence: headGen.GenerationID}
	for steps := 0; expectedSeq > 0; steps++ {
		if steps >= p.maxLineageWalk {
			return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineUncertainIntent, "lineage walk limit exceeded before proving absence for missing intent", false), nil
		}
		if expectedID == "" || visited[expectedID] {
			return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineCorruptManifest, "malformed or cyclic ancestry chain during missing-intent reconciliation", false), nil
		}
		visited[expectedID] = true
		visitedBySeq[expectedSeq] = expectedID

		if p.retention != nil {
			rec, ok, gerr := p.verifyRetentionPointMatchesList(ctx, subject, partition, expectedID, &snap)
			if gerr != nil {
				kind := QuarantineUncertainIntent
				if isCorruptStoreErr(gerr) {
					kind = QuarantineCorruptManifest
				}
				return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, "", kind, gerr.Error(), false), nil
			}
			if ok {
				recGen, verr := p.verifyRetainedRecordWithManifest(ctx, subject, partition, expectedID, expectedSeq, rec)
				if verr != nil {
					kind := QuarantineCorruptManifest
					if isNotFoundStoreErr(verr) {
						kind = QuarantineMissingObject
					}
					return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, rec.ManifestDigest, kind, "inconsistent or unverifiable ancestor record during missing-intent reconciliation: "+verr.Error(), false), nil
				}
				if in, hasIn := snap.committedByGen[expectedID]; hasIn {
					if err := p.verifyCommittedIntentPointMatchesList(ctx, subject, partition, in, operationID); err != nil {
						return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, rec.ManifestDigest, QuarantineCorruptManifest, err.Error(), false), nil
					}
					if !retainedMatchesIntent(rec, in) || in.OwnerEpoch != rec.OwnerEpoch {
						return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, rec.ManifestDigest, QuarantineCorruptManifest, "retained ancestor disagrees with committed intent binding", false), nil
					}
				}
				if rec.PublicationOperation == operationID {
					if candidate != nil && !retainedMatchesIntent(rec, *candidate) {
						return p.missingIntentUncertain(ctx, subject, partition, rec.GenerationID, operationID, rec.ManifestDigest, QuarantineUncertainIntent, "missing intent for committed ancestor operationId reused with mismatched binding", true), nil
					}
					ch := headFromRetained(rec)
					matchedAncestor = &ch
				} else if candidate != nil && rec.GenerationID == candidate.GenerationID {
					return p.missingIntentUncertain(ctx, subject, partition, rec.GenerationID, operationID, rec.ManifestDigest, QuarantineCorruptManifest, "candidate generationId already committed under a different operationId in ancestry", true), nil
				}
				expectedID = recGen.ParentID
				expectedSeq = recGen.Sequence - 1
				continue
			}

			// Missing from RetentionStore: bridge ONLY a legitimately GC-reclaimed
			// ancestor backed by BOTH a matching generation tombstone AND a valid
			// committed intent (verified list-vs-point) proving expectedSeq.
			ts, hasTS := snap.genTombstones[expectedID]
			in, hasIn := snap.committedByGen[expectedID]
			if hasTS && ts.MaxSequence == expectedSeq && hasIn && in.State == IntentCommitted && in.Sequence == expectedSeq &&
				in.CommittedHead != nil && headMatchesIntent(*in.CommittedHead, in) &&
				(ts.TargetDigest == "" || ts.TargetDigest == in.ManifestDigest) {
				if err := p.verifyCommittedIntentPointMatchesList(ctx, subject, partition, in, operationID); err != nil {
					return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, in.ManifestDigest, QuarantineCorruptManifest, err.Error(), false), nil
				}
				if candidate != nil && in.GenerationID == candidate.GenerationID {
					return p.missingIntentUncertain(ctx, subject, partition, in.GenerationID, operationID, in.ManifestDigest, QuarantineCorruptManifest, "candidate generationId was already committed and tombstoned under a different operationId", true), nil
				}
				expectedID = in.ExpectedParentID
				expectedSeq = in.Sequence - 1
				continue
			}
			return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, "", QuarantineUncertainIntent, "missing ancestor record while reconciling missing intent", false), nil
		}

		// RetentionStore not configured: step across verified committed intents (checked list-vs-point).
		in, hasIn := snap.committedByGen[expectedID]
		if !hasIn || in.State != IntentCommitted || in.Sequence != expectedSeq || in.CommittedHead == nil || !headMatchesIntent(*in.CommittedHead, in) {
			return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, "", QuarantineUncertainIntent, "head advanced without retention index to prove absence for missing intent", false), nil
		}
		if err := p.verifyCommittedIntentPointMatchesList(ctx, subject, partition, in, operationID); err != nil {
			return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, in.ManifestDigest, QuarantineCorruptManifest, err.Error(), false), nil
		}
		if _, verr := p.verifyIntentManifest(ctx, in, *in.CommittedHead); verr != nil {
			return p.missingIntentUncertain(ctx, subject, partition, expectedID, operationID, in.ManifestDigest, QuarantineCorruptManifest, "committed ancestor intent failed manifest verification during missing-intent reconciliation", false), nil
		}
		if candidate != nil && in.GenerationID == candidate.GenerationID {
			return p.missingIntentUncertain(ctx, subject, partition, in.GenerationID, operationID, in.ManifestDigest, QuarantineCorruptManifest, "candidate generationId already committed under a different operationId in ancestry", true), nil
		}
		expectedID = in.ExpectedParentID
		expectedSeq = in.Sequence - 1
	}

	if expectedID != "" {
		return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, QuarantineCorruptManifest, "genesis ancestor has non-empty parentId during missing-intent reconciliation", false), nil
	}
	if reason, kind, unlinked := verifyFullLineageCoverage(visited, visitedBySeq, &snap); unlinked {
		return p.missingIntentUncertain(ctx, subject, partition, head.GenerationID, operationID, headManifestDigest, kind, reason, false), nil
	}

	if matchedHead {
		headCopy := head
		return missingIntentResult{
			result: ReconciliationResult{
				OperationID: operationID, Outcome: ReconcileCommitted, Head: &headCopy,
				ProvenInAncestry: false, Reason: "matched verified current durable head without intent record",
			},
		}, nil
	}
	if matchedAncestor != nil {
		return missingIntentResult{
			result: ReconciliationResult{
				OperationID: operationID, Outcome: ReconcileCommitted, Head: matchedAncestor,
				ProvenInAncestry: true, Reason: "matched verified durable committed ancestor without intent record",
			},
		}, nil
	}
	headCopy := head
	return missingIntentResult{
		result: ReconciliationResult{
			OperationID: operationID, Outcome: ReconcileAbsent, Head: &headCopy,
			Reason: "verified intact head and committed ancestry conclusively prove operationId absent",
		},
	}, nil
}

func (p *LocalPublisher) missingIntentUncertain(
	ctx context.Context,
	subject Subject,
	partition, generationID, operationID string,
	manifestDigest Digest,
	kind QuarantineKind,
	reason string,
	bindingMismatch bool,
) missingIntentResult {
	_ = p.recordQuarantine(ctx, kind, subject, partition, generationID, operationID, manifestDigest, DiagOutcomeUncertain, reason)
	return missingIntentResult{
		result: ReconciliationResult{
			OperationID: operationID,
			Outcome:     ReconcileUncertain,
			Reason:      reason,
		},
		bindingMismatch: bindingMismatch,
	}
}

type partitionHistorySnapshot struct {
	committedByGen     map[string]PublicationIntent
	committedByOp      map[string]PublicationIntent
	committedBySeq     map[Uint64Str]PublicationIntent
	retainedList       []RetainedGeneration
	retainedByGen      map[string]RetainedGeneration
	retainedByOp       map[string]RetainedGeneration
	retainedBySeq      map[Uint64Str]RetainedGeneration
	genTombstones      map[string]TombstoneRecord
	genTombstonesBySeq map[Uint64Str]TombstoneRecord
}

func (p *LocalPublisher) loadAndValidatePartitionSnapshot(ctx context.Context, subject Subject, partition, missingOpID string) (partitionHistorySnapshot, string, QuarantineKind, bool) {
	snap := partitionHistorySnapshot{
		committedByGen:     make(map[string]PublicationIntent),
		committedByOp:      make(map[string]PublicationIntent),
		committedBySeq:     make(map[Uint64Str]PublicationIntent),
		retainedByGen:      make(map[string]RetainedGeneration),
		retainedByOp:       make(map[string]RetainedGeneration),
		retainedBySeq:      make(map[Uint64Str]RetainedGeneration),
		genTombstones:      make(map[string]TombstoneRecord),
		genTombstonesBySeq: make(map[Uint64Str]TombstoneRecord),
	}
	if p.intents != nil {
		allIntents, err := p.intents.ListIntents(ctx, subject, partition)
		if err != nil {
			return snap, "intent store unreadable during history verification", QuarantineUncertainIntent, true
		}
		for _, in := range allIntents {
			if err := in.Validate(); err != nil || !in.Subject.Equal(subject) || in.Partition != partition {
				return snap, "corrupt or foreign-scope intent found during history verification", QuarantineCorruptManifest, true
			}
			if missingOpID != "" && in.OperationID == missingOpID {
				return snap, "intent store inconsistency: GetIntent missed record present in ListIntents", QuarantineCorruptManifest, true
			}
			if in.State != IntentCommitted && in.CommittedHead == nil {
				continue
			}
			if in.CommittedHead == nil || !headMatchesIntent(*in.CommittedHead, in) {
				return snap, "corrupt committed intent head proof found during history verification", QuarantineCorruptHead, true
			}
			if _, dup := snap.committedByGen[in.GenerationID]; dup {
				return snap, "duplicate committed intents claim the same generationId", QuarantineCorruptManifest, true
			}
			if _, dup := snap.committedByOp[in.OperationID]; dup {
				return snap, "duplicate committed intents claim the same operationId", QuarantineCorruptHead, true
			}
			if prev, dup := snap.committedBySeq[in.Sequence]; dup {
				return snap, fmt.Sprintf("conflicting committed intents at sequence %d (%q vs %q)", in.Sequence, prev.GenerationID, in.GenerationID), QuarantineCorruptHead, true
			}
			snap.committedByGen[in.GenerationID] = in
			snap.committedByOp[in.OperationID] = in
			snap.committedBySeq[in.Sequence] = in
		}
	}
	if p.retention != nil {
		list, err := p.retention.ListGenerations(ctx, subject, partition)
		if err != nil {
			return snap, "retention store unreadable during history verification", QuarantineUncertainIntent, true
		}
		snap.retainedList = list
		for _, g := range list {
			if err := g.Validate(); err != nil || !g.Subject.Equal(subject) || g.Partition != partition {
				return snap, "corrupt or foreign-scope retained generation found during history verification", QuarantineCorruptManifest, true
			}
			if _, dup := snap.retainedByGen[g.GenerationID]; dup {
				return snap, "duplicate retained generation record detected during history verification", QuarantineCorruptManifest, true
			}
			if prev, dup := snap.retainedByOp[g.PublicationOperation]; dup {
				return snap, fmt.Sprintf("multiple retained generations claim the same operationId %q (%q vs %q)", g.PublicationOperation, prev.GenerationID, g.GenerationID), QuarantineCorruptManifest, true
			}
			if prev, dup := snap.retainedBySeq[g.Sequence]; dup {
				return snap, fmt.Sprintf("conflicting retained generations at sequence %d (%q vs %q)", g.Sequence, prev.GenerationID, g.GenerationID), QuarantineCorruptManifest, true
			}
			snap.retainedByGen[g.GenerationID] = g
			snap.retainedByOp[g.PublicationOperation] = g
			snap.retainedBySeq[g.Sequence] = g
		}
	}
	if p.tombstones != nil {
		tsList, err := p.loadValidatedTombstones(ctx, subject, partition)
		if err != nil {
			kind := QuarantineUncertainIntent
			if isCorruptStoreErr(err) {
				kind = QuarantineCorruptManifest
			}
			return snap, "tombstone store unreadable or corrupt during history verification: " + err.Error(), kind, true
		}
		for _, ts := range tsList {
			if ts.Kind != TombstoneGeneration || ts.GenerationID == "" {
				continue
			}
			merged := ts
			if prev, dup := snap.genTombstones[ts.GenerationID]; dup {
				if prev.MaxSequence > 0 && merged.MaxSequence > 0 && prev.MaxSequence != merged.MaxSequence {
					return snap, fmt.Sprintf("conflicting maxSequence on tombstones for generation %q", ts.GenerationID), QuarantineCorruptManifest, true
				}
				if merged.MaxSequence == 0 {
					merged.MaxSequence = prev.MaxSequence
				}
				if prev.TargetDigest != "" && merged.TargetDigest != "" && prev.TargetDigest != merged.TargetDigest {
					return snap, fmt.Sprintf("conflicting targetDigest on tombstones for generation %q", ts.GenerationID), QuarantineCorruptManifest, true
				}
				if merged.TargetDigest == "" {
					merged.TargetDigest = prev.TargetDigest
				}
			}
			if merged.MaxSequence > 0 {
				if prevBySeq, dupSeq := snap.genTombstonesBySeq[merged.MaxSequence]; dupSeq {
					if prevBySeq.GenerationID != merged.GenerationID {
						return snap, fmt.Sprintf("conflicting generation tombstones at sequence %d (%q vs %q)", merged.MaxSequence, prevBySeq.GenerationID, merged.GenerationID), QuarantineCorruptHead, true
					}
					if prevBySeq.TargetDigest != "" && merged.TargetDigest != "" && prevBySeq.TargetDigest != merged.TargetDigest {
						return snap, fmt.Sprintf("conflicting generation tombstone digests at sequence %d for %q", merged.MaxSequence, merged.GenerationID), QuarantineCorruptManifest, true
					}
					if merged.TargetDigest == "" {
						merged.TargetDigest = prevBySeq.TargetDigest
					}
				}
				snap.genTombstonesBySeq[merged.MaxSequence] = merged
			}
			snap.genTombstones[merged.GenerationID] = merged
		}
	}
	return snap, "", "", false
}

func (p *LocalPublisher) verifyLinearSnapshotAgainstHead(ctx context.Context, subject Subject, partition string, head HeadValue, snap *partitionHistorySnapshot) (string, QuarantineKind, bool) {
	if reason, regressed := p.checkSnapshotHeadRegression(ctx, subject, partition, head, snap.retainedList, snap.committedByGen, snap.genTombstones); regressed {
		return reason, QuarantineCorruptHead, true
	}
	if rec, ok := snap.retainedBySeq[head.Sequence]; ok && rec.GenerationID != head.GenerationID {
		return fmt.Sprintf("conflicting retained generation %q at current head sequence %d", rec.GenerationID, head.Sequence), QuarantineCorruptHead, true
	}
	if rec, ok := snap.retainedByGen[head.GenerationID]; ok {
		if err := validateRetainedRecordAgainstHead(rec, subject, partition, head); err != nil {
			return "current head disagrees with retained generation index: " + err.Error(), QuarantineCorruptHead, true
		}
	}
	if in, ok := snap.committedBySeq[head.Sequence]; ok && (in.GenerationID != head.GenerationID || !headMatchesIntent(head, in) || *in.CommittedHead != head) {
		return fmt.Sprintf("conflicting committed intent %q at current head sequence %d", in.OperationID, head.Sequence), QuarantineCorruptHead, true
	}
	if in, ok := snap.committedByGen[head.GenerationID]; ok && (in.Sequence != head.Sequence || !headMatchesIntent(head, in) || *in.CommittedHead != head) {
		return "committed intent for current head generation disagrees with head", QuarantineCorruptHead, true
	}
	if ts, ok := snap.genTombstonesBySeq[head.Sequence]; ok && ts.GenerationID != head.GenerationID {
		return fmt.Sprintf("conflicting generation tombstone %q at current head sequence %d", ts.GenerationID, head.Sequence), QuarantineCorruptHead, true
	}
	for seq, rec := range snap.retainedBySeq {
		if in, ok := snap.committedBySeq[seq]; ok {
			if !retainedMatchesIntent(rec, in) || in.OwnerEpoch != rec.OwnerEpoch {
				return fmt.Sprintf("retained generation %q disagrees with committed intent %q at sequence %d", rec.GenerationID, in.OperationID, seq), QuarantineCorruptManifest, true
			}
		}
		if in, ok := snap.committedByGen[rec.GenerationID]; ok && (!retainedMatchesIntent(rec, in) || in.OwnerEpoch != rec.OwnerEpoch) {
			return fmt.Sprintf("retained generation %q disagrees with committed intent %q", rec.GenerationID, in.OperationID), QuarantineCorruptManifest, true
		}
		if ts, ok := snap.genTombstonesBySeq[seq]; ok && (ts.GenerationID != rec.GenerationID || (ts.TargetDigest != "" && ts.TargetDigest != rec.ManifestDigest)) {
			return fmt.Sprintf("retained generation %q conflicts with tombstone %q at sequence %d", rec.GenerationID, ts.GenerationID, seq), QuarantineCorruptManifest, true
		}
		if ts, ok := snap.genTombstones[rec.GenerationID]; ok && ((ts.MaxSequence > 0 && ts.MaxSequence != seq) || (ts.TargetDigest != "" && ts.TargetDigest != rec.ManifestDigest)) {
			return fmt.Sprintf("retained generation %q disagrees with generation tombstone", rec.GenerationID), QuarantineCorruptManifest, true
		}
	}
	for seq, in := range snap.committedBySeq {
		if ts, ok := snap.genTombstonesBySeq[seq]; ok && (ts.GenerationID != in.GenerationID || (ts.TargetDigest != "" && ts.TargetDigest != in.ManifestDigest)) {
			return fmt.Sprintf("committed intent %q conflicts with tombstone %q at sequence %d", in.GenerationID, ts.GenerationID, seq), QuarantineCorruptManifest, true
		}
		if ts, ok := snap.genTombstones[in.GenerationID]; ok && ((ts.MaxSequence > 0 && ts.MaxSequence != seq) || (ts.TargetDigest != "" && ts.TargetDigest != in.ManifestDigest)) {
			return fmt.Sprintf("committed intent %q disagrees with generation tombstone", in.GenerationID), QuarantineCorruptManifest, true
		}
	}
	return "", "", false
}

func (p *LocalPublisher) verifyRetentionPointMatchesList(ctx context.Context, subject Subject, partition, genID string, snap *partitionHistorySnapshot) (RetainedGeneration, bool, error) {
	if p.retention == nil {
		return RetainedGeneration{}, false, nil
	}
	ptRec, ptOK, ptErr := p.retention.GetGenerationRecord(ctx, subject, partition, genID)
	if ptErr != nil {
		if isCorruptStoreErr(ptErr) {
			return RetainedGeneration{}, false, NewError(DiagCorrupt, "retention GetGenerationRecord corrupt", errors.Join(ErrCorrupt, ptErr))
		}
		return RetainedGeneration{}, false, NewError(DiagOutcomeUncertain, "retention GetGenerationRecord failed", errors.Join(ErrOutcomeUncertain, ptErr))
	}
	listRec, inList := snap.retainedByGen[genID]
	if ptOK != inList {
		return RetainedGeneration{}, false, NewError(DiagCorrupt, fmt.Sprintf("retention ListGenerations and GetGenerationRecord disagree on presence of %q", genID), ErrCorrupt)
	}
	if ptOK && !retainedRecordsEqual(ptRec, listRec) {
		return RetainedGeneration{}, false, NewError(DiagCorrupt, fmt.Sprintf("retention ListGenerations disagrees with GetGenerationRecord for %q", genID), ErrCorrupt)
	}
	return ptRec, ptOK, nil
}

func (p *LocalPublisher) verifyCommittedIntentPointMatchesList(ctx context.Context, subject Subject, partition string, listIn PublicationIntent, missingOpID string) error {
	if p.intents == nil {
		return nil
	}
	if missingOpID != "" && listIn.OperationID == missingOpID {
		return NewError(DiagCorrupt, "intent store inconsistency: GetIntent missed record present in ListIntents", ErrCorrupt)
	}
	ptIn, ptOK, ptErr := p.intents.GetIntent(ctx, subject, partition, listIn.OperationID)
	if ptErr != nil {
		return NewError(DiagCorrupt, "intent point lookup failed while cross-checking list record", errors.Join(ErrCorrupt, ptErr))
	}
	if !ptOK || !intentsEqual(ptIn, listIn) {
		return NewError(DiagCorrupt, fmt.Sprintf("intent ListIntents disagrees with GetIntent for operation %q", listIn.OperationID), ErrCorrupt)
	}
	return nil
}

func (p *LocalPublisher) verifyHeadPointMatchesList(ctx context.Context, subject Subject, partition string, head HeadValue, snap *partitionHistorySnapshot, missingOpID string) (RetainedGeneration, bool, error) {
	var headRec RetainedGeneration
	var hasHeadRec bool
	if p.retention != nil {
		var err error
		headRec, hasHeadRec, err = p.verifyRetentionPointMatchesList(ctx, subject, partition, head.GenerationID, snap)
		if err != nil {
			return RetainedGeneration{}, false, err
		}
		if hasHeadRec {
			if err := validateRetainedRecordAgainstHead(headRec, subject, partition, head); err != nil {
				return RetainedGeneration{}, false, err
			}
		}
	}
	if in, ok := snap.committedByGen[head.GenerationID]; ok {
		if err := p.verifyCommittedIntentPointMatchesList(ctx, subject, partition, in, missingOpID); err != nil {
			return RetainedGeneration{}, false, err
		}
	}
	return headRec, hasHeadRec, nil
}

func verifyFullLineageCoverage(visited map[string]bool, visitedBySeq map[Uint64Str]string, snap *partitionHistorySnapshot) (string, QuarantineKind, bool) {
	for genID, rec := range snap.retainedByGen {
		if !visited[genID] || visitedBySeq[rec.Sequence] != genID {
			return fmt.Sprintf("unlinked or competing retained generation %q (seq %d) outside verified linear lineage", genID, rec.Sequence), QuarantineCorruptHead, true
		}
	}
	for genID, in := range snap.committedByGen {
		if !visited[genID] || visitedBySeq[in.Sequence] != genID {
			return fmt.Sprintf("unlinked or competing committed intent %q (gen %q seq %d) outside verified linear lineage", in.OperationID, genID, in.Sequence), QuarantineCorruptHead, true
		}
	}
	for genID, ts := range snap.genTombstones {
		if ts.MaxSequence > 0 && (!visited[genID] || visitedBySeq[ts.MaxSequence] != genID) {
			return fmt.Sprintf("unlinked or competing generation tombstone %q (seq %d) outside verified linear lineage", genID, ts.MaxSequence), QuarantineCorruptHead, true
		}
	}
	return "", "", false
}

func retainedRecordsEqual(a, b RetainedGeneration) bool {
	return a.Schema == b.Schema &&
		a.Subject.Equal(b.Subject) &&
		a.Partition == b.Partition &&
		a.GenerationID == b.GenerationID &&
		a.ParentID == b.ParentID &&
		a.Sequence == b.Sequence &&
		a.LogicalDigest == b.LogicalDigest &&
		a.PublicationDigest == b.PublicationDigest &&
		a.ManifestDigest == b.ManifestDigest &&
		a.CutDigest == b.CutDigest &&
		a.PublicationOperation == b.PublicationOperation &&
		a.OwnerEpoch == b.OwnerEpoch &&
		a.PublishedAt.UTC().Equal(b.PublishedAt.UTC()) &&
		slices.Equal(a.ObjectDigests, b.ObjectDigests)
}

func intentsEqual(a, b PublicationIntent) bool {
	if !a.SameBinding(b) || a.Schema != b.Schema || a.OwnerEpoch != b.OwnerEpoch ||
		a.InstanceID != b.InstanceID || a.State != b.State ||
		!slices.Equal(a.ObjectDigests, b.ObjectDigests) {
		return false
	}
	if (a.CommittedHead == nil) != (b.CommittedHead == nil) {
		return false
	}
	if a.CommittedHead != nil && *a.CommittedHead != *b.CommittedHead {
		return false
	}
	return true
}

func (p *LocalPublisher) checkSnapshotHeadRegression(
	ctx context.Context,
	subject Subject,
	partition string,
	head HeadValue,
	retainedList []RetainedGeneration,
	committedIntents map[string]PublicationIntent,
	genTombstones map[string]TombstoneRecord,
) (string, bool) {
	var maxSeq Uint64Str
	var reason string
	for _, g := range retainedList {
		if g.Sequence > head.Sequence && g.Sequence > maxSeq {
			maxSeq = g.Sequence
			reason = fmt.Sprintf("established head regressed below retained generation %q (seq %d)", g.GenerationID, g.Sequence)
		}
	}
	for _, in := range committedIntents {
		if in.Sequence > head.Sequence && in.Sequence > maxSeq {
			maxSeq = in.Sequence
			reason = fmt.Sprintf("established head regressed below committed intent %q (seq %d)", in.OperationID, in.Sequence)
		}
	}
	for _, ts := range genTombstones {
		if ts.MaxSequence > head.Sequence && ts.MaxSequence > maxSeq {
			maxSeq = ts.MaxSequence
			reason = fmt.Sprintf("established head regressed below tombstoned generation sequence %d", ts.MaxSequence)
		}
	}
	if maxSeq == 0 {
		return "", false
	}
	if p.confirmHeadAdvancedPast(ctx, subject, partition, maxSeq) {
		return "", false
	}
	return reason, true
}

func (p *LocalPublisher) confirmHeadAdvancedPast(ctx context.Context, subject Subject, partition string, minSeq Uint64Str) bool {
	cur, ok, err := p.heads.GetHead(ctx, subject, partition)
	return err == nil && ok && cur.Validate() == nil && cur.Subject.Equal(subject) && cur.Partition == partition && cur.Sequence >= minSeq
}

func durableMatchesCandidate(head HeadValue, cutDigest, pubDigest, manifestDigest Digest, cand PublicationIntent) bool {
	return headMatchesIntent(head, cand) &&
		cutDigest == cand.CutDigest &&
		pubDigest == cand.PublicationDigest &&
		manifestDigest == cand.ManifestDigest
}

func headFromRetained(rec RetainedGeneration) HeadValue {
	return HeadValue{
		Schema: SchemaVersion, Subject: rec.Subject, Partition: rec.Partition,
		GenerationID: rec.GenerationID, Sequence: rec.Sequence, LogicalDigest: rec.LogicalDigest,
		OwnerEpoch: rec.OwnerEpoch, PublicationOperation: rec.PublicationOperation, ParentID: rec.ParentID,
	}
}

// reconcileAbsent enforces a hard final invariant before ever declaring
// ReconcileAbsent: if ANY contradictory durable commit evidence exists
// (IntentCommitted / CommittedHead, retained candidate record, newer retained
// generation, newer committed intent, or generation tombstone), it preserves
// commit proof intact, quarantines, and returns ReconcileUncertain.
func (p *LocalPublisher) reconcileAbsent(ctx context.Context, intent PublicationIntent, head *HeadValue, reason string) ReconciliationResult {
	if contradiction, found := p.detectContradictoryCommitEvidence(ctx, intent, head); found {
		return p.reconcileUncertain(ctx, intent, head, QuarantineCorruptHead, DiagOutcomeUncertain, contradiction)
	}
	aborted := p.markIntentAbortedBestEffort(ctx, intent, reason)
	p.clearUncertainIntentQuarantines(ctx, intent.Subject, intent.Partition, intent.OperationID)
	return ReconciliationResult{OperationID: intent.OperationID, Outcome: ReconcileAbsent, Head: head, Intent: ptrIntent(aborted), Reason: reason}
}

func (p *LocalPublisher) reconcileUncertain(ctx context.Context, intent PublicationIntent, head *HeadValue, kind QuarantineKind, diag DiagnosticCode, reason string) ReconciliationResult {
	var outIntent PublicationIntent
	if intent.State == IntentCommitted || intent.CommittedHead != nil {
		// Preserve durable commit proof intact; never downgrade IntentCommitted or clear CommittedHead.
		outIntent = intent.Clone()
	} else {
		outIntent = p.markIntentUncertain(ctx, intent, reason)
	}
	_ = p.recordQuarantine(ctx, kind, intent.Subject, intent.Partition, intent.GenerationID, intent.OperationID, intent.ManifestDigest, diag, reason)
	return ReconciliationResult{OperationID: intent.OperationID, Outcome: ReconcileUncertain, Head: head, Intent: ptrIntent(outIntent), Reason: reason}
}

func (p *LocalPublisher) detectContradictoryCommitEvidence(ctx context.Context, intent PublicationIntent, head *HeadValue) (string, bool) {
	if intent.State == IntentCommitted || intent.CommittedHead != nil {
		return "contradictory durable commit proof in intent record; head regressed or diverged", true
	}
	if head != nil && (head.PublicationOperation == intent.OperationID || head.GenerationID == intent.GenerationID) {
		return fmt.Sprintf("contradictory durable head exists for operation %q or generation %q", intent.OperationID, intent.GenerationID), true
	}
	snap, sReason, _, sBad := p.loadAndValidatePartitionSnapshot(ctx, intent.Subject, intent.Partition, "")
	if sBad {
		return sReason, true
	}
	if head != nil {
		if reason, _, inconsistent := p.verifyLinearSnapshotAgainstHead(ctx, intent.Subject, intent.Partition, *head, &snap); inconsistent {
			return reason, true
		}
	}
	if p.retention != nil {
		if _, _, perr := p.verifyRetentionPointMatchesList(ctx, intent.Subject, intent.Partition, intent.GenerationID, &snap); perr != nil {
			return perr.Error(), true
		}
		if _, ok := snap.retainedByGen[intent.GenerationID]; ok {
			return fmt.Sprintf("contradictory retained generation record exists for candidate %q", intent.GenerationID), true
		}
		if _, ok := snap.retainedByOp[intent.OperationID]; ok {
			return fmt.Sprintf("contradictory retained commit evidence for operation %q", intent.OperationID), true
		}
	}
	if _, ok := snap.committedByGen[intent.GenerationID]; ok {
		return fmt.Sprintf("contradictory committed intent exists for generation %q", intent.GenerationID), true
	}
	if _, ok := snap.committedByOp[intent.OperationID]; ok {
		return fmt.Sprintf("contradictory committed intent exists for operation %q", intent.OperationID), true
	}
	if _, ok := snap.genTombstones[intent.GenerationID]; ok {
		return fmt.Sprintf("candidate generation %q was previously committed and tombstoned", intent.GenerationID), true
	}
	return "", false
}

func (p *LocalPublisher) detectHeadRegression(ctx context.Context, subject Subject, partition string, head *HeadValue) (string, QuarantineKind, bool) {
	snap, reason, kind, bad := p.loadAndValidatePartitionSnapshot(ctx, subject, partition, "")
	if bad {
		return reason, kind, true
	}
	if head == nil {
		for _, g := range snap.retainedList {
			if !p.confirmHeadAdvancedPast(ctx, subject, partition, g.Sequence) {
				return fmt.Sprintf("head regressed or disappeared below retained generation %q (seq %d)", g.GenerationID, g.Sequence), QuarantineCorruptHead, true
			}
		}
		for _, in := range snap.committedByGen {
			if !p.confirmHeadAdvancedPast(ctx, subject, partition, in.Sequence) {
				return fmt.Sprintf("head regressed or disappeared below committed intent %q (seq %d)", in.OperationID, in.Sequence), QuarantineCorruptHead, true
			}
		}
		for _, ts := range snap.genTombstones {
			minSeq := ts.MaxSequence
			if minSeq == 0 {
				minSeq = 1
			}
			if !p.confirmHeadAdvancedPast(ctx, subject, partition, minSeq) {
				return fmt.Sprintf("head regressed or disappeared below tombstoned generation sequence %d", ts.MaxSequence), QuarantineCorruptHead, true
			}
		}
		return "", "", false
	}
	return p.verifyLinearSnapshotAgainstHead(ctx, subject, partition, *head, &snap)
}

func (p *LocalPublisher) ensureCommittedFinalized(ctx context.Context, intent PublicationIntent, committed HeadValue) error {
	needRetention := false
	if p.retention != nil {
		rec, ok, err := p.retention.GetGenerationRecord(ctx, committed.Subject, committed.Partition, committed.GenerationID)
		if err != nil {
			if isCorruptStoreErr(err) {
				return NewError(DiagCorrupt, "retention record corrupt during commit finalization", errors.Join(ErrCorrupt, err))
			}
			return NewError(DiagUnavailable, "failed to verify retention record during commit finalization", errors.Join(ErrUnavailable, err))
		}
		if !ok {
			needRetention = true
		} else if err := validateRetainedRecordAgainstHead(rec, committed.Subject, committed.Partition, committed); err != nil || !retainedMatchesIntent(rec, intent) {
			return NewError(DiagCorrupt, "existing retention record disagrees with committed head or intent", ErrCorrupt)
		}
	}
	needIntent := intent.State != IntentCommitted || intent.CommittedHead == nil || *intent.CommittedHead != committed
	if !needRetention && !needIntent {
		return nil
	}
	return p.finalizeCommitted(ctx, intent, committed)
}

func validateFetchedIntent(intent PublicationIntent, subject Subject, partition, operationID string) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	if !intent.Subject.Equal(subject) || intent.Partition != partition {
		return NewError(DiagCorrupt, "fetched intent subject/partition mismatch", ErrCorrupt)
	}
	if intent.OperationID != operationID {
		return NewError(DiagCorrupt, fmt.Sprintf("fetched intent operationId %q != requested %q", intent.OperationID, operationID), ErrCorrupt)
	}
	return nil
}

func (p *LocalPublisher) activeBlockingQuarantine(ctx context.Context, subject Subject, partition, opID string) (string, bool) {
	if p.quarantine == nil {
		return "", false
	}
	qs, err := p.loadValidatedQuarantines(ctx, subject, partition)
	if err != nil {
		return "quarantine state unreadable or corrupt; fail-closed hold active", true
	}
	for _, q := range qs {
		if q.Cleared || q.Kind == QuarantineUncertainIntent {
			continue
		}
		if q.OperationID == "" || q.OperationID == opID {
			return "active quarantine hold (" + string(q.Kind) + "): " + q.Reason, true
		}
	}
	return "", false
}

func (p *LocalPublisher) activeBlockingQuarantineForMissingIntent(ctx context.Context, subject Subject, partition, opID string) (string, bool) {
	if p.quarantine == nil {
		return "", false
	}
	qs, err := p.loadValidatedQuarantines(ctx, subject, partition)
	if err != nil {
		return "quarantine state unreadable or corrupt; fail-closed hold active", true
	}
	for _, q := range qs {
		if q.Cleared {
			continue
		}
		if q.Kind != QuarantineUncertainIntent || q.OperationID == "" || q.OperationID == opID {
			return "active quarantine hold (" + string(q.Kind) + "): " + q.Reason, true
		}
	}
	return "", false
}

func (p *LocalPublisher) finalizeCommitted(ctx context.Context, intent PublicationIntent, committed HeadValue) error {
	if p.retention != nil {
		rec := RetainedGeneration{
			Schema: SchemaVersion, Subject: committed.Subject, Partition: committed.Partition,
			GenerationID: committed.GenerationID, ParentID: committed.ParentID, Sequence: committed.Sequence,
			LogicalDigest: committed.LogicalDigest, PublicationDigest: intent.PublicationDigest,
			ManifestDigest: intent.ManifestDigest, CutDigest: intent.CutDigest,
			PublicationOperation: committed.PublicationOperation, OwnerEpoch: committed.OwnerEpoch,
			PublishedAt: p.now(), ObjectDigests: slices.Clone(intent.ObjectDigests),
		}
		if err := p.retention.RecordGeneration(ctx, rec); err != nil {
			return NewError(DiagUnavailable, "head committed but retention index write failed; reconcile required", err)
		}
	}
	if err := p.markIntentCommitted(ctx, intent, committed); err != nil {
		return NewError(DiagUnavailable, "head committed but intent commit update failed; reconcile required", err)
	}
	return nil
}

func (p *LocalPublisher) markIntentCommitted(ctx context.Context, intent PublicationIntent, head HeadValue) error {
	if p.intents == nil {
		return nil
	}
	cp := intent.Clone()
	cp.State, cp.UpdatedAt, cp.CommittedHead, cp.Reason = IntentCommitted, p.now(), &head, ""
	return p.intents.PutIntent(ctx, cp)
}

func (p *LocalPublisher) markIntentAbortedBestEffort(ctx context.Context, intent PublicationIntent, reason string) PublicationIntent {
	if intent.State == IntentCommitted || intent.CommittedHead != nil {
		return intent.Clone()
	}
	cp := intent.Clone()
	cp.State, cp.UpdatedAt, cp.Reason = IntentAborted, p.now(), reason
	if p.intents != nil {
		_ = p.intents.PutIntent(ctx, cp)
	}
	return cp
}

func (p *LocalPublisher) markIntentUncertain(ctx context.Context, intent PublicationIntent, reason string) PublicationIntent {
	if intent.State == IntentCommitted || intent.CommittedHead != nil {
		// Preserve durable commit proof intact; never downgrade IntentCommitted or clear CommittedHead.
		return intent.Clone()
	}
	cp := intent.Clone()
	cp.State, cp.UpdatedAt, cp.Reason = IntentUncertain, p.now(), reason
	if p.intents != nil {
		_ = p.intents.PutIntent(ctx, cp)
	}
	return cp
}

func (p *LocalPublisher) recordQuarantine(ctx context.Context, kind QuarantineKind, subject Subject, partition, generationID, operationID string, digest Digest, diag DiagnosticCode, reason string) error {
	if p.quarantine == nil {
		return nil
	}
	if validateID("quarantineRecord.generationId", generationID) != nil {
		generationID = ""
	}
	if validateID("quarantineRecord.operationId", operationID) != nil {
		operationID = ""
	}
	if digest != "" && digest.Validate() != nil {
		digest = ""
	}
	reason = sanitizeQuarantineReason(reason)
	idSeed := fmt.Sprintf("%s|%s|%s|%s|%s|%s", kind, subject.Key(), partition, generationID, operationID, digest)
	return p.quarantine.PutQuarantine(ctx, QuarantineRecord{
		Schema: SchemaVersion, ID: "q-" + DigestBytes([]byte(idSeed)).Hex()[:24],
		Kind: kind, Subject: subject, Partition: partition, GenerationID: generationID,
		OperationID: operationID, ObjectDigest: digest, Diagnostic: diag,
		Reason: reason, QuarantinedAt: p.now(),
	})
}

func sanitizeQuarantineReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return "quarantined fail-closed"
	}
	if len(reason) <= MaxReasonLen {
		return reason
	}
	// Truncate on a valid UTF-8 rune boundary within MaxReasonLen bytes.
	b := []byte(reason)
	n := MaxReasonLen
	for n > 0 && !utf8.RuneStart(b[n]) {
		n--
	}
	if n == 0 {
		return "quarantined fail-closed"
	}
	return string(b[:n])
}

func (p *LocalPublisher) loadValidatedRevocations(ctx context.Context, subject Subject, partition string) ([]RevocationRecord, error) {
	recs, err := p.revocations.ListRevocations(ctx, subject, partition)
	if err != nil {
		return nil, NewError(DiagUnavailable, "failed to load active revocations", errors.Join(ErrUnavailable, err))
	}
	for _, r := range recs {
		if err := r.Validate(); err != nil || !r.Subject.Equal(subject) || (partition != "" && r.Partition != "" && r.Partition != partition) {
			return nil, NewError(DiagCorrupt, "corrupt or foreign-scope revocation record detected", ErrCorrupt)
		}
	}
	return recs, nil
}

func (p *LocalPublisher) loadValidatedTombstones(ctx context.Context, subject Subject, partition string) ([]TombstoneRecord, error) {
	list, err := p.tombstones.ListTombstones(ctx, subject, partition)
	if err != nil {
		return nil, NewError(DiagUnavailable, "failed to load tombstones", errors.Join(ErrUnavailable, err))
	}
	for _, ts := range list {
		if err := ts.Validate(); err != nil || !ts.matchesScope(subject, partition) {
			return nil, NewError(DiagCorrupt, "corrupt or foreign-scope tombstone record detected", ErrCorrupt)
		}
	}
	return list, nil
}

func (p *LocalPublisher) loadValidatedQuarantines(ctx context.Context, subject Subject, partition string) ([]QuarantineRecord, error) {
	qs, err := p.quarantine.ListQuarantines(ctx, subject, partition)
	if err != nil {
		return nil, NewError(DiagUnavailable, "failed to check quarantine state", errors.Join(ErrUnavailable, err))
	}
	for _, q := range qs {
		if err := q.Validate(); err != nil || !q.Subject.Equal(subject) || q.Partition != partition {
			return nil, NewError(DiagCorrupt, "corrupt or foreign-scope quarantine record detected", ErrCorrupt)
		}
	}
	return qs, nil
}

func (p *LocalPublisher) clearUncertainIntentQuarantines(ctx context.Context, subject Subject, partition, opID string) {
	if p.quarantine == nil || opID == "" {
		return
	}
	qs, err := p.quarantine.ListQuarantines(ctx, subject, partition)
	if err != nil {
		return
	}
	now := p.now()
	for _, q := range qs {
		if !q.Cleared && q.OperationID == opID && q.Kind == QuarantineUncertainIntent {
			_ = p.quarantine.ClearQuarantine(ctx, subject, partition, q.ID, now)
		}
	}
}

func (p *LocalPublisher) verifyIntentManifest(ctx context.Context, intent PublicationIntent, head HeadValue) (Generation, error) {
	raw, err := p.objects.Get(ctx, intent.ManifestDigest)
	if err != nil {
		return Generation{}, err
	}
	if err := verifyCanonicalObjectBytes(intent.ManifestDigest, raw); err != nil {
		return Generation{}, err
	}
	var gen Generation
	if err := DecodeStrictJSON(raw, &gen); err != nil {
		return Generation{}, err
	}
	if err := gen.Validate(); err != nil {
		return Generation{}, err
	}
	if !generationMatchesHead(gen, head) {
		return Generation{}, NewError(DiagCorrupt, "intent manifest disagrees with head", ErrCorrupt)
	}
	cutDig, pubDig, err := ComputeGenerationPublicationIdentity(gen)
	if err != nil {
		return Generation{}, err
	}
	if cutDig != intent.CutDigest || pubDig != intent.PublicationDigest {
		return Generation{}, NewError(DiagCorrupt, "intent manifest publication identity mismatch", ErrCorrupt)
	}
	if gen.PublicationDigest != "" && gen.PublicationDigest != pubDig {
		return Generation{}, NewError(DiagCorrupt, "manifest publicationDigest mismatch", ErrCorrupt)
	}
	return gen, nil
}

func validateRetainedScopeAndID(rec RetainedGeneration, subject Subject, partition, expectedID string) error {
	if err := rec.Validate(); err != nil {
		return err
	}
	if !rec.Subject.Equal(subject) || rec.Partition != partition {
		return NewError(DiagCorrupt, "retained generation scope mismatch", ErrCorrupt)
	}
	if rec.GenerationID != expectedID {
		return NewError(DiagCorrupt, fmt.Sprintf("retained generationId %q != requested %q", rec.GenerationID, expectedID), ErrCorrupt)
	}
	return nil
}

func validateRetainedRecordAgainstHead(rec RetainedGeneration, subject Subject, partition string, head HeadValue) error {
	if err := validateRetainedScopeAndID(rec, subject, partition, head.GenerationID); err != nil {
		return err
	}
	if rec.Sequence != head.Sequence || rec.ParentID != head.ParentID || rec.LogicalDigest != head.LogicalDigest ||
		rec.PublicationOperation != head.PublicationOperation || rec.OwnerEpoch != head.OwnerEpoch {
		return NewError(DiagCorrupt, "retained generation record disagrees with head", ErrCorrupt)
	}
	return nil
}

func (p *LocalPublisher) verifyRetainedRecordWithManifest(ctx context.Context, subject Subject, partition, expectedID string, expectedSeq Uint64Str, rec RetainedGeneration) (Generation, error) {
	if err := validateRetainedScopeAndID(rec, subject, partition, expectedID); err != nil {
		return Generation{}, err
	}
	if expectedSeq > 0 && rec.Sequence != expectedSeq {
		return Generation{}, NewError(DiagCorrupt, fmt.Sprintf("retained sequence %d != expected %d", rec.Sequence, expectedSeq), ErrCorrupt)
	}
	raw, err := p.objects.Get(ctx, rec.ManifestDigest)
	if err != nil {
		return Generation{}, err
	}
	if err := verifyCanonicalObjectBytes(rec.ManifestDigest, raw); err != nil {
		return Generation{}, err
	}
	var gen Generation
	if err := DecodeStrictJSON(raw, &gen); err != nil {
		return Generation{}, err
	}
	if err := gen.Validate(); err != nil {
		return Generation{}, err
	}
	if !gen.Subject.Equal(rec.Subject) || gen.Partition != rec.Partition || gen.GenerationID != rec.GenerationID ||
		gen.ParentID != rec.ParentID || gen.Sequence != rec.Sequence || gen.LogicalDigest != rec.LogicalDigest ||
		gen.PublicationOperation != rec.PublicationOperation {
		return Generation{}, NewError(DiagCorrupt, "manifest body disagrees with retained generation record", ErrCorrupt)
	}
	cutDig, pubDig, err := ComputeGenerationPublicationIdentity(gen)
	if err != nil {
		return Generation{}, err
	}
	if cutDig != rec.CutDigest || pubDig != rec.PublicationDigest {
		return Generation{}, NewError(DiagCorrupt, "manifest cut/publication digest disagrees with retained record", ErrCorrupt)
	}
	if gen.PublicationDigest != "" && gen.PublicationDigest != pubDig {
		return Generation{}, NewError(DiagCorrupt, "manifest publicationDigest disagrees with canonical digest", ErrCorrupt)
	}
	return gen, nil
}

func (p *LocalPublisher) verifyHeadWithManifest(ctx context.Context, subject Subject, partition string, head HeadValue) (Generation, Digest, error) {
	if err := head.Validate(); err != nil || !head.Subject.Equal(subject) || head.Partition != partition {
		return Generation{}, "", NewError(DiagCorrupt, "head invalid or scope mismatched", ErrCorrupt)
	}
	if p.retention != nil {
		rec, ok, err := p.retention.GetGenerationRecord(ctx, subject, partition, head.GenerationID)
		if err != nil {
			return Generation{}, "", err
		}
		if ok {
			if err := validateRetainedRecordAgainstHead(rec, subject, partition, head); err != nil {
				return Generation{}, "", err
			}
			gen, err := p.verifyRetainedRecordWithManifest(ctx, subject, partition, head.GenerationID, head.Sequence, rec)
			if err != nil {
				return Generation{}, "", err
			}
			return gen, rec.ManifestDigest, nil
		}
	}
	if p.intents != nil {
		in, ok, err := p.intents.GetIntent(ctx, subject, partition, head.PublicationOperation)
		if err != nil {
			return Generation{}, "", err
		}
		if ok {
			if err := validateFetchedIntent(in, subject, partition, head.PublicationOperation); err != nil || !headMatchesIntent(head, in) {
				return Generation{}, "", NewError(DiagCorrupt, "intent record disagrees with head", ErrCorrupt)
			}
			gen, err := p.verifyIntentManifest(ctx, in, head)
			if err != nil {
				return Generation{}, "", err
			}
			return gen, in.ManifestDigest, nil
		}
	}
	if d, err := ParseDigest(head.GenerationID); err == nil {
		raw, gerr := p.objects.Get(ctx, d)
		if gerr != nil {
			return Generation{}, "", gerr
		}
		if verr := verifyCanonicalObjectBytes(d, raw); verr != nil {
			return Generation{}, "", verr
		}
		var gen Generation
		if derr := DecodeStrictJSON(raw, &gen); derr != nil {
			return Generation{}, "", NewError(DiagCorrupt, "manifest decode failed", errors.Join(ErrCorrupt, derr))
		}
		if verr := gen.Validate(); verr != nil || !generationMatchesHead(gen, head) {
			return Generation{}, "", NewError(DiagCorrupt, "manifest disagrees with head", ErrCorrupt)
		}
		if _, pubDig, perr := ComputeGenerationPublicationIdentity(gen); perr != nil || (gen.PublicationDigest != "" && gen.PublicationDigest != pubDig) {
			return Generation{}, "", NewError(DiagCorrupt, "manifest publicationDigest mismatch", ErrCorrupt)
		}
		return gen, d, nil
	}
	return Generation{}, "", NewError(DiagIncompleteHistory, fmt.Sprintf("head generation %q missing verified manifest record", head.GenerationID), ErrNotFound)
}

func (p *LocalPublisher) loadVerifiedGenerationByHint(ctx context.Context, subject Subject, partition, generationID, opHint string) (Generation, error) {
	if err := p.checkGenerationNotTombstoned(ctx, subject, partition, generationID); err != nil {
		return Generation{}, err
	}
	manifestDigest, err := p.resolveManifestDigest(ctx, subject, partition, generationID, opHint)
	if err != nil {
		return Generation{}, err
	}
	if err := p.checkObjectNotTombstoned(ctx, subject, partition, manifestDigest); err != nil {
		return Generation{}, err
	}
	raw, err := p.objects.Get(ctx, manifestDigest)
	if err != nil {
		if isNotFoundStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineMissingObject, subject, partition, generationID, opHint, manifestDigest, DiagCorrupt, "generation manifest missing from object store")
			return Generation{}, NewError(DiagCorrupt, "generation manifest missing", errors.Join(ErrCorrupt, err))
		}
		if isCorruptStoreErr(err) {
			_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, manifestDigest, DiagCorrupt, "generation manifest corrupt on read-back")
			return Generation{}, NewError(DiagCorrupt, "generation manifest corrupt on read-back", errors.Join(ErrCorrupt, err))
		}
		return Generation{}, err
	}
	if err := verifyCanonicalObjectBytes(manifestDigest, raw); err != nil {
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, manifestDigest, DiagCorrupt, "generation manifest corrupt: "+err.Error())
		return Generation{}, err
	}
	var gen Generation
	if err := DecodeStrictJSON(raw, &gen); err != nil {
		kind, diag := QuarantineCorruptManifest, DiagCorrupt
		if hasDiagCode(err, DiagIncompatible) {
			kind, diag = QuarantineIncompatibleSchema, DiagIncompatible
		}
		_ = p.recordQuarantine(ctx, kind, subject, partition, generationID, opHint, manifestDigest, diag, "generation manifest failed strict decode")
		return Generation{}, err
	}
	if gen.Schema != SchemaVersion {
		_ = p.recordQuarantine(ctx, QuarantineIncompatibleSchema, subject, partition, generationID, opHint, manifestDigest, DiagIncompatible, fmt.Sprintf("incompatible generation schema %d", gen.Schema))
		return Generation{}, NewError(DiagIncompatible, fmt.Sprintf("incompatible generation schema %d != %d", gen.Schema, SchemaVersion), ErrInvalid)
	}
	if err := gen.Validate(); err != nil {
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, manifestDigest, DiagCorrupt, "generation manifest failed validation")
		return Generation{}, err
	}
	if !gen.Subject.Equal(subject) || gen.Partition != partition || gen.GenerationID != generationID {
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, manifestDigest, DiagCorrupt, "generation manifest identity mismatch")
		return Generation{}, NewError(DiagCorrupt, "generation manifest identity mismatch", ErrCorrupt)
	}
	if _, expectedPubDigest, err := ComputeGenerationPublicationIdentity(gen); err != nil {
		return Generation{}, err
	} else if gen.PublicationDigest != "" && gen.PublicationDigest != expectedPubDigest {
		_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, manifestDigest, DiagCorrupt, "generation publicationDigest mismatch")
		return Generation{}, NewError(DiagCorrupt, "generation publicationDigest mismatch", ErrCorrupt)
	}
	if _, err := p.verifyReferencedObjects(ctx, gen, true); err != nil {
		return Generation{}, err
	}
	return gen, nil
}

func (p *LocalPublisher) resolveManifestDigest(ctx context.Context, subject Subject, partition, generationID, opHint string) (Digest, error) {
	if p.retention != nil {
		rec, ok, err := p.retention.GetGenerationRecord(ctx, subject, partition, generationID)
		if err != nil {
			if isUncertainOutcomeErr(err) {
				_ = p.recordQuarantine(ctx, QuarantineUncertainIntent, subject, partition, generationID, opHint, "", DiagOutcomeUncertain, "retention record outcome uncertain")
				return "", NewError(DiagOutcomeUncertain, "retention record outcome uncertain", errors.Join(ErrOutcomeUncertain, err))
			}
			if isCorruptStoreErr(err) {
				_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, "", DiagCorrupt, "retention record corrupt")
				return "", NewError(DiagCorrupt, "retention record corrupt", errors.Join(ErrCorrupt, err))
			}
			return "", NewError(DiagUnavailable, "failed to look up generation record", errors.Join(ErrUnavailable, err))
		}
		if ok {
			if err := validateRetainedScopeAndID(rec, subject, partition, generationID); err != nil {
				_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, rec.ManifestDigest, DiagCorrupt, "retention record scope/id mismatch")
				return "", err
			}
			return rec.ManifestDigest, nil
		}
	}
	if p.intents != nil {
		if opHint != "" {
			in, ok, err := p.intents.GetIntent(ctx, subject, partition, opHint)
			if err != nil {
				if isUncertainOutcomeErr(err) {
					_ = p.recordQuarantine(ctx, QuarantineUncertainIntent, subject, partition, generationID, opHint, "", DiagOutcomeUncertain, "intent record outcome uncertain")
					return "", NewError(DiagOutcomeUncertain, "intent record outcome uncertain", errors.Join(ErrOutcomeUncertain, err))
				}
				if isCorruptStoreErr(err) {
					_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, "", DiagCorrupt, "intent record corrupt")
					return "", NewError(DiagCorrupt, "intent record corrupt", errors.Join(ErrCorrupt, err))
				}
				return "", NewError(DiagUnavailable, "failed to look up intent record", errors.Join(ErrUnavailable, err))
			}
			if ok {
				if err := validateFetchedIntent(in, subject, partition, opHint); err != nil {
					_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, in.ManifestDigest, DiagCorrupt, "intent record scope or operationId mismatch")
					return "", NewError(DiagCorrupt, "intent record scope or operationId mismatch", ErrCorrupt)
				}
				if in.GenerationID != generationID {
					_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, in.ManifestDigest, DiagCorrupt, "intent record generationId disagrees with head")
					return "", NewError(DiagCorrupt, "intent record generationId disagrees with head", ErrCorrupt)
				}
				return in.ManifestDigest, nil
			}
		}
		intents, err := p.intents.ListIntents(ctx, subject, partition)
		if err != nil {
			return "", NewError(DiagUnavailable, "failed to list intents for manifest resolution", errors.Join(ErrUnavailable, err))
		}
		for _, in := range intents {
			if err := in.Validate(); err != nil || !in.Subject.Equal(subject) || in.Partition != partition {
				_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, "", DiagCorrupt, "corrupt or foreign-scope intent found during manifest resolution")
				return "", NewError(DiagCorrupt, "corrupt or foreign-scope intent found during manifest resolution", ErrCorrupt)
			}
			if opHint != "" && in.OperationID == opHint {
				_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, generationID, opHint, in.ManifestDigest, DiagCorrupt, "intent store inconsistency: GetIntent missed record present in ListIntents")
				return "", NewError(DiagCorrupt, "intent store inconsistency: GetIntent missed record present in ListIntents", ErrCorrupt)
			}
			if in.State == IntentAborted {
				continue
			}
			if in.GenerationID == generationID && (opHint == "" || in.OperationID == opHint) {
				return in.ManifestDigest, nil
			}
		}
	}
	if d, err := ParseDigest(generationID); err == nil {
		return d, nil
	}
	return "", NewError(DiagIncompleteHistory, fmt.Sprintf("generation %q not found in retention or intent index", generationID), ErrNotFound)
}

func (p *LocalPublisher) loadCurrentRevocationsForRestore(ctx context.Context, subject Subject, partition, reqWM string) (string, []RevocationRecord, error) {
	revWM := reqWM
	var active []RevocationRecord
	if p.revocations != nil {
		var err error
		active, err = p.loadValidatedRevocations(ctx, subject, partition)
		if err != nil {
			return "", nil, err
		}
		curWM, err := p.revocations.RevocationWatermark(ctx, subject, partition)
		if err != nil {
			return "", nil, NewError(DiagUnavailable, "failed to read current revocation watermark", errors.Join(ErrUnavailable, err))
		}
		if curWM == "" {
			return "", nil, NewError(DiagCorrupt, "revocation store returned empty watermark", ErrCorrupt)
		}
		if revWM != "" && revWM != curWM {
			return "", nil, NewError(DiagPinChanged, "restore request revocationWatermark is stale", ErrRevoked)
		}
		revWM = curWM
	}
	if revWM == "" {
		return "", nil, NewError(DiagUnknown, "restore requires current revocationWatermark", ErrInvalid)
	}
	return revWM, active, nil
}

func filterRestorePins(subject Subject, partition string, basePins []SourcePin, revocations []RevocationRecord, tombstones []TombstoneRecord) ([]SourcePin, []SourceCoverage, map[string]struct{}, map[string]struct{}, error) {
	nextPins := make([]SourcePin, len(basePins))
	nextCov := make([]SourceCoverage, 0, len(basePins))
	revSet, tombSet := make(map[string]struct{}), make(map[string]struct{})
	for i, cp := range basePins {
		isRev := slices.ContainsFunc(revocations, func(r RevocationRecord) bool { return r.AppliesTo(subject, partition, cp.SourceID, "", nil) })
		isTomb := slices.ContainsFunc(tombstones, func(t TombstoneRecord) bool { return t.MatchesSource(subject, partition, cp.SourceID) })
		switch {
		case isRev:
			if cp.Required {
				return nil, nil, nil, nil, NewError(DiagPinChanged, fmt.Sprintf("required source %q is currently revoked", cp.SourceID), ErrRevoked)
			}
			cp.Coverage = CoverageRevoked
			revSet[cp.SourceID] = struct{}{}
			nextCov = append(nextCov, SourceCoverage{SourceID: cp.SourceID, Required: false, Status: CoverageRevoked, Reason: "excluded by current revocation set", Diagnostic: DiagPinChanged})
		case isTomb:
			if cp.Required {
				return nil, nil, nil, nil, NewError(DiagUnavailable, fmt.Sprintf("required source %q is tombstoned", cp.SourceID), ErrTombstoned)
			}
			cp.Coverage = CoverageUnavailable
			tombSet[cp.SourceID] = struct{}{}
			nextCov = append(nextCov, SourceCoverage{SourceID: cp.SourceID, Required: false, Status: CoverageUnavailable, Reason: "excluded by durable tombstone", Diagnostic: DiagUnavailable})
		default:
			nextCov = append(nextCov, SourceCoverage{SourceID: cp.SourceID, Required: cp.Required, Status: cp.Coverage})
		}
		nextPins[i] = cp
	}
	return nextPins, nextCov, revSet, tombSet, nil
}

func selectRestoreFacets(subject Subject, partition string, priorFacets [FacetCount]FacetRef, rebuilt map[FacetKind]FacetRef, revSet, tombSet map[string]struct{}, tombstones []TombstoneRecord) ([FacetCount]FacetRef, error) {
	var out [FacetCount]FacetRef
	for i, prior := range priorFacets {
		chosen := prior.Clone()
		if r, ok := rebuilt[prior.Kind]; ok {
			if r.Kind != prior.Kind {
				return out, NewError(DiagConflict, fmt.Sprintf("rebuilt facet kind %q != %q", r.Kind, prior.Kind), ErrInvalid)
			}
			chosen = r.Clone()
		}
		for _, dep := range chosen.InputDependencies {
			if _, rev := revSet[dep]; rev {
				return out, NewError(DiagPinChanged, fmt.Sprintf("facet %q depends on revoked source %q and must be rebuilt without it", chosen.Kind, dep), ErrRevoked)
			}
			if _, tomb := tombSet[dep]; tomb {
				return out, NewError(DiagUnavailable, fmt.Sprintf("facet %q depends on tombstoned source %q and must be rebuilt without it", chosen.Kind, dep), ErrTombstoned)
			}
		}
		for _, ts := range tombstones {
			if ts.MatchesObject(subject, partition, chosen.ObjectRef.Digest) {
				return out, NewError(DiagUnavailable, fmt.Sprintf("facet %q object is tombstoned and cannot be reconstructed", chosen.Kind), ErrTombstoned)
			}
		}
		out[i] = chosen
	}
	return out, nil
}

func (p *LocalPublisher) checkQuarantineClearForGC(ctx context.Context, subject Subject, partition string) error {
	if p.quarantine == nil {
		return nil
	}
	qs, err := p.loadValidatedQuarantines(ctx, subject, partition)
	if err != nil {
		return err
	}
	for _, q := range qs {
		if !q.Cleared {
			return NewError(q.Diagnostic, "GC blocked by active quarantine: "+q.Reason, ErrQuarantined)
		}
	}
	return nil
}

func (p *LocalPublisher) collectLeaseRoots(ctx context.Context, subject Subject, partition string, now time.Time, liveDigests map[Digest]bool) ([]ReaderLease, map[string]bool, error) {
	protected := make(map[string]bool)
	if p.leases == nil {
		return nil, protected, nil
	}
	ls, err := p.leases.ListActiveLeases(ctx, subject, partition, now)
	if err != nil {
		return nil, nil, NewError(DiagUnavailable, "failed to read active leases for GC", errors.Join(ErrUnavailable, err))
	}
	var active []ReaderLease
	for _, l := range ls {
		if err := l.Validate(); err != nil || !l.Subject.Equal(subject) || l.Partition != partition {
			return nil, nil, NewError(DiagCorrupt, "corrupt or foreign-scope reader lease detected during GC", ErrCorrupt)
		}
		if l.ActiveAt(now) {
			active = append(active, l)
			protected[l.GenerationID] = true
			for _, d := range l.PinnedDigests {
				liveDigests[d] = true
			}
		}
	}
	return active, protected, nil
}

func (p *LocalPublisher) collectIntentRoots(ctx context.Context, subject Subject, partition string, liveDigests map[Digest]bool) ([]PublicationIntent, map[string]bool, error) {
	protected := make(map[string]bool)
	if p.intents == nil {
		return nil, protected, nil
	}
	all, err := p.intents.ListIntents(ctx, subject, partition)
	if err != nil {
		return nil, nil, NewError(DiagUnavailable, "failed to read intents for GC", errors.Join(ErrUnavailable, err))
	}
	for _, in := range all {
		if err := in.Validate(); err != nil || !in.Subject.Equal(subject) || in.Partition != partition {
			return nil, nil, NewError(DiagCorrupt, "corrupt or foreign-scope intent detected during GC", ErrCorrupt)
		}
		if in.State == IntentPending || in.State == IntentUncertain {
			protected[in.GenerationID] = true
			if in.ExpectedParentID != "" {
				protected[in.ExpectedParentID] = true
			}
			liveDigests[in.ManifestDigest] = true
			for _, d := range in.ObjectDigests {
				liveDigests[d] = true
			}
		}
	}
	return all, protected, nil
}

func (p *LocalPublisher) classifyRetainedGenerations(
	ctx context.Context,
	subject Subject,
	partition string,
	now time.Time,
	policy RetentionPolicy,
	hasHead bool,
	headGenID string,
	leaseProtected, intentProtected, rollbackProtected map[string]bool,
) (retained, expired []RetainedGeneration, headSeen bool, err error) {
	if p.retention == nil {
		return nil, nil, false, nil
	}
	gens, err := p.retention.ListGenerations(ctx, subject, partition)
	if err != nil {
		return nil, nil, false, NewError(DiagUnavailable, "failed to list retained generations for GC", errors.Join(ErrUnavailable, err))
	}
	for _, g := range gens {
		if err := g.Validate(); err != nil || !g.Subject.Equal(subject) || g.Partition != partition {
			_ = p.recordQuarantine(ctx, QuarantineCorruptManifest, subject, partition, g.GenerationID, g.PublicationOperation, g.ManifestDigest, DiagCorrupt, "corrupt or foreign-scope retention record detected during GC")
			return nil, nil, false, NewError(DiagCorrupt, "corrupt or foreign-scope retention record detected during GC", ErrCorrupt)
		}
	}
	sort.Slice(gens, func(i, j int) bool {
		if gens[i].Sequence != gens[j].Sequence {
			return gens[i].Sequence > gens[j].Sequence
		}
		return gens[i].GenerationID < gens[j].GenerationID
	})
	withinWindowKept := 0
	for _, g := range gens {
		isHead := hasHead && g.GenerationID == headGenID
		if isHead {
			headSeen = true
		}
		mustProtect := isHead || leaseProtected[g.GenerationID] || intentProtected[g.GenerationID] || rollbackProtected[g.GenerationID]
		withinAge := !g.PublishedAt.UTC().Add(policy.RetentionPeriod).Before(now)
		if mustProtect {
			retained = append(retained, g)
			if withinAge {
				withinWindowKept++
			}
			continue
		}
		if withinAge && withinWindowKept < policy.MaxVersions {
			retained = append(retained, g)
			withinWindowKept++
		} else {
			expired = append(expired, g)
		}
	}
	return retained, expired, headSeen, nil
}

func (p *LocalPublisher) resolveHeadObjectsForGC(ctx context.Context, head HeadValue, intents []PublicationIntent) (Digest, Generation, error) {
	var manifestDigest Digest
	for _, in := range intents {
		if in.OperationID == head.PublicationOperation && in.GenerationID == head.GenerationID {
			manifestDigest = in.ManifestDigest
			break
		}
	}
	if manifestDigest == "" {
		var err error
		manifestDigest, err = p.resolveManifestDigest(ctx, head.Subject, head.Partition, head.GenerationID, head.PublicationOperation)
		if err != nil {
			return "", Generation{}, err
		}
	}
	raw, err := p.objects.Get(ctx, manifestDigest)
	if err != nil {
		return "", Generation{}, err
	}
	if err := verifyCanonicalObjectBytes(manifestDigest, raw); err != nil {
		return "", Generation{}, err
	}
	var gen Generation
	if err := DecodeStrictJSON(raw, &gen); err != nil {
		return "", Generation{}, err
	}
	if err := gen.Validate(); err != nil || !generationMatchesHead(gen, head) {
		return "", Generation{}, NewError(DiagCorrupt, "active head manifest invalid or disagrees with head during GC", ErrCorrupt)
	}
	return manifestDigest, gen, nil
}

func (p *LocalPublisher) protectSiblingPartitions(ctx context.Context, subject Subject, partition string, now time.Time, liveDigests map[Digest]bool) error {
	lister, ok := p.retention.(PartitionLister)
	if !ok {
		lister, _ = p.heads.(PartitionLister)
	}
	if lister == nil {
		return nil
	}
	scopes, err := lister.ListPartitions(ctx)
	if err != nil {
		return NewError(DiagUnavailable, "failed to enumerate sibling partitions for GC", errors.Join(ErrUnavailable, err))
	}
	for _, sc := range scopes {
		if sc.Subject.Equal(subject) && sc.Partition == partition {
			continue
		}
		if err := sc.Validate(); err != nil {
			return NewError(DiagCorrupt, "corrupt sibling partition scope during GC", ErrCorrupt)
		}
		siblingHead, siblingHasHead, herr := p.heads.GetHead(ctx, sc.Subject, sc.Partition)
		if herr != nil {
			return NewError(DiagUnavailable, "failed to read sibling partition head for GC", errors.Join(ErrUnavailable, herr))
		}
		siblingHeadSeen := false
		if p.retention != nil {
			gens, err := p.retention.ListGenerations(ctx, sc.Subject, sc.Partition)
			if err != nil {
				return NewError(DiagUnavailable, "failed to list sibling partition generations for GC", errors.Join(ErrUnavailable, err))
			}
			for _, g := range gens {
				if err := g.Validate(); err != nil || !g.Subject.Equal(sc.Subject) || g.Partition != sc.Partition {
					return NewError(DiagCorrupt, "corrupt or foreign-scope sibling retained generation during GC", ErrCorrupt)
				}
				if siblingHasHead && g.GenerationID == siblingHead.GenerationID {
					siblingHeadSeen = true
				}
				liveDigests[g.ManifestDigest] = true
				for _, d := range g.ObjectDigests {
					liveDigests[d] = true
				}
			}
		}
		siblingIntents, _, err := p.collectIntentRoots(ctx, sc.Subject, sc.Partition, liveDigests)
		if err != nil {
			return err
		}
		if siblingHasHead {
			if err := siblingHead.Validate(); err != nil || !siblingHead.Subject.Equal(sc.Subject) || siblingHead.Partition != sc.Partition {
				return NewError(DiagCorrupt, "corrupt or foreign-scope sibling head during GC", ErrCorrupt)
			}
			if !siblingHeadSeen {
				manifestDigest, gen, err := p.resolveHeadObjectsForGC(ctx, siblingHead, siblingIntents)
				if err != nil {
					return NewError(DiagIncompleteHistory, "cannot verify sibling partition active head objects for GC; aborting sweep", err)
				}
				for _, d := range collectGenerationDigests(gen, manifestDigest) {
					liveDigests[d] = true
				}
			}
		}
		if _, _, err := p.collectLeaseRoots(ctx, sc.Subject, sc.Partition, now, liveDigests); err != nil {
			return err
		}
	}
	return nil
}

func (p *LocalPublisher) checkObjectNotTombstoned(ctx context.Context, subject Subject, partition string, digest Digest) error {
	if p.tombstones == nil {
		return nil
	}
	list, err := p.loadValidatedTombstones(ctx, subject, partition)
	if err != nil {
		return err
	}
	for _, ts := range list {
		if ts.MatchesObject(subject, partition, digest) {
			return NewError(DiagUnavailable, "object is tombstoned and cannot be reconstructed", ErrTombstoned)
		}
	}
	return nil
}

func (p *LocalPublisher) checkGenerationNotTombstoned(ctx context.Context, subject Subject, partition, generationID string) error {
	if p.tombstones == nil {
		return nil
	}
	list, err := p.loadValidatedTombstones(ctx, subject, partition)
	if err != nil {
		return err
	}
	for _, ts := range list {
		if ts.MatchesGeneration(subject, partition, generationID) {
			return NewError(DiagUnavailable, "generation is tombstoned and unavailable", ErrTombstoned)
		}
	}
	return nil
}

func computeOldestActiveBounds(retained []RetainedGeneration, leases []ReaderLease, hasHead bool, headSeq Uint64Str) (time.Time, Uint64Str) {
	var oldest time.Time
	var minSeq Uint64Str
	if hasHead && headSeq > 0 {
		minSeq = headSeq
	}
	for _, g := range retained {
		t := g.PublishedAt.UTC()
		if oldest.IsZero() || t.Before(oldest) {
			oldest = t
		}
		if minSeq == 0 || g.Sequence < minSeq {
			minSeq = g.Sequence
		}
	}
	for _, l := range leases {
		t := l.AcquiredAt.UTC()
		if oldest.IsZero() || t.Before(oldest) {
			oldest = t
		}
	}
	return oldest, minSeq
}

func shouldPreserveTombstone(ts TombstoneRecord, now, oldestActive time.Time, minActiveSeq Uint64Str, revocations []RevocationRecord) bool {
	if now.Before(ts.RetainUntil) {
		return true
	}
	if !oldestActive.IsZero() && !oldestActive.After(ts.CreatedAt.UTC()) {
		return true
	}
	if ts.MaxSequence > 0 && minActiveSeq > 0 && minActiveSeq <= ts.MaxSequence {
		return true
	}
	return ts.SourceID != "" && slices.ContainsFunc(revocations, func(r RevocationRecord) bool { return r.SourceID == ts.SourceID })
}

func generationTombstoneID(genID string) string {
	id := "ts-gen-" + genID
	if len(id) > MaxIDLen {
		return "ts-gen-" + DigestBytes([]byte(genID)).Hex()[:32]
	}
	return id
}

func verifyCanonicalObjectBytes(expected Digest, raw []byte) error {
	if len(raw) == 0 {
		return NewError(DiagCorrupt, "object payload is empty/truncated", ErrCorrupt)
	}
	if len(raw) > MaxObjectBytes {
		return NewError(DiagBudgetExceeded, "object payload exceeds MaxObjectBytes", ErrBudgetExceeded)
	}
	if DigestBytes(raw) != expected {
		return NewError(DiagCorrupt, "object SHA-256 digest mismatch", ErrCorrupt)
	}
	canon, err := storeCanonicalizeRawJSON(raw)
	if err != nil {
		return NewError(DiagCorrupt, "object payload is not valid JSON: "+err.Error(), ErrCorrupt)
	}
	if !bytes.Equal(raw, canon) {
		return NewError(DiagCorrupt, "object payload is not RFC 8785 canonical JSON", ErrCorrupt)
	}
	return nil
}

func collectGenerationDigests(gen Generation, manifestDigest Digest) []Digest {
	out := make([]Digest, 0, FacetCount+2)
	for _, f := range gen.Facets {
		out = append(out, f.ObjectRef.Digest)
	}
	out = append(out, gen.SourceIndexRef.Digest)
	if manifestDigest != "" {
		out = append(out, manifestDigest)
	}
	return uniqueSortedDigests(out)
}

func uniqueSortedDigests(in []Digest) []Digest {
	if len(in) == 0 {
		return []Digest{}
	}
	out := slices.Clone(in)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return slices.Compact(out)
}

func cloneDigestsNonNil(in []Digest) []Digest {
	out := slices.Clone(in)
	if out == nil {
		return []Digest{}
	}
	return out
}

func headMatchesIntent(head HeadValue, intent PublicationIntent) bool {
	return head.Subject.Equal(intent.Subject) && head.Partition == intent.Partition &&
		head.GenerationID == intent.GenerationID && head.Sequence == intent.Sequence &&
		head.ParentID == intent.ExpectedParentID && head.LogicalDigest == intent.LogicalDigest &&
		head.PublicationOperation == intent.OperationID
}

func retainedMatchesIntent(rec RetainedGeneration, intent PublicationIntent) bool {
	return rec.Subject.Equal(intent.Subject) && rec.Partition == intent.Partition &&
		rec.GenerationID == intent.GenerationID && rec.Sequence == intent.Sequence &&
		rec.ParentID == intent.ExpectedParentID && rec.LogicalDigest == intent.LogicalDigest &&
		rec.PublicationDigest == intent.PublicationDigest && rec.CutDigest == intent.CutDigest &&
		rec.ManifestDigest == intent.ManifestDigest && rec.PublicationOperation == intent.OperationID
}

func generationMatchesHead(gen Generation, head HeadValue) bool {
	return gen.Subject.Equal(head.Subject) && gen.Partition == head.Partition &&
		gen.GenerationID == head.GenerationID && gen.Sequence == head.Sequence &&
		gen.ParentID == head.ParentID && gen.LogicalDigest == head.LogicalDigest &&
		gen.PublicationOperation == head.PublicationOperation
}

func validateDigestSlice(field string, xs []Digest) error {
	if len(xs) > MaxListItems {
		return NewError(DiagBudgetExceeded, fmt.Sprintf("%s count %d exceeds max %d", field, len(xs), MaxListItems), ErrInvalid)
	}
	for i, d := range xs {
		if err := d.Validate(); err != nil {
			return fmt.Errorf("%s[%d]: %w", field, i, err)
		}
	}
	return nil
}

func ptrIntent(in PublicationIntent) *PublicationIntent { cp := in.Clone(); return &cp }

func hasDiagCode(err error, code DiagnosticCode) bool {
	var se *SuiError
	return errors.As(err, &se) && se.Code == code
}

func hasErrOrDiag(err, sentinel error, diag DiagnosticCode) bool {
	return errors.Is(err, sentinel) || hasDiagCode(err, diag)
}

func isUncertainOutcomeErr(err error) bool {
	return hasErrOrDiag(err, ErrOutcomeUncertain, DiagOutcomeUncertain)
}
func isCorruptStoreErr(err error) bool  { return hasErrOrDiag(err, ErrCorrupt, DiagCorrupt) }
func isStaleOwnerErr(err error) bool    { return hasErrOrDiag(err, ErrStaleOwner, DiagStaleOwner) }
func isConflictStoreErr(err error) bool { return hasErrOrDiag(err, ErrConflict, DiagConflict) }
func isNotFoundStoreErr(err error) bool { return errors.Is(err, ErrNotFound) }

func mapKeysSorted(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func boolMapKeysSorted(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		if v {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// -----------------------------------------------------------------------------
// Self-contained RFC 8785 JCS canonicalization & domain-separated digests
// (bit-for-bit compatible with protocol.md v1 without cross-lane dependency).
// -----------------------------------------------------------------------------

type storeNormalizedCut struct {
	Subject                Subject     `json:"subject"`
	Partition              string      `json:"partition"`
	ApprovedManifestDigest Digest      `json:"approvedManifestDigest"`
	MemoryPin              string      `json:"memoryPin"`
	PolicyRevision         string      `json:"policyRevision"`
	DisclosureRevision     string      `json:"disclosureRevision"`
	ConfigRef              ConfigRef   `json:"configRef"`
	AsOf                   string      `json:"asOf"`
	SourcePins             []SourcePin `json:"sourcePins"`
	RevocationWatermark    string      `json:"revocationWatermark"`
}

func storeCutDigest(cut Cut) (Digest, error) {
	if err := cut.Validate(); err != nil {
		return "", err
	}
	pins := slices.Clone(cut.SourcePins)
	if pins == nil {
		pins = []SourcePin{}
	}
	sort.Slice(pins, func(i, j int) bool {
		if pins[i].SourceID != pins[j].SourceID {
			return pins[i].SourceID < pins[j].SourceID
		}
		return pins[i].Placement < pins[j].Placement
	})
	return storeDomainDigest(storeDomainCut, SchemaVersion, storeNormalizedCut{
		Subject: cut.Subject, Partition: cut.Partition, ApprovedManifestDigest: cut.ApprovedManifestDigest,
		MemoryPin: cut.MemoryPin, PolicyRevision: cut.PolicyRevision, DisclosureRevision: cut.DisclosureRevision,
		ConfigRef: cut.ConfigRef, AsOf: cut.AsOf.UTC().Format("2006-01-02T15:04:05.999999999Z"),
		SourcePins: pins, RevocationWatermark: cut.RevocationWatermark,
	})
}

type storeLogicalFacet struct {
	Kind          FacetKind `json:"kind"`
	Schema        int       `json:"schema"`
	LogicalDigest Digest    `json:"logicalDigest"`
}

type storeLogicalInput struct {
	Schema         int                 `json:"schema"`
	Subject        Subject             `json:"subject"`
	Partition      string              `json:"partition"`
	PolicyRevision string              `json:"policyRevision"`
	ConfigRef      ConfigRef           `json:"configRef"`
	Facets         []storeLogicalFacet `json:"facets"`
	Coverage       []SourceCoverage    `json:"coverage"`
	Conflicts      []Conflict          `json:"conflicts"`
}

func storeLogicalDigest(subject Subject, partition, policyRevision string, configRef ConfigRef, facets [FacetCount]FacetRef, coverage []SourceCoverage, conflicts []Conflict) (Digest, error) {
	entries := make([]storeLogicalFacet, 0, FacetCount)
	var seen [FacetCount]bool
	for i, f := range facets {
		if err := wrapField(fmt.Sprintf("facets[%d]", i), f.Validate()); err != nil {
			return "", err
		}
		if seen[f.Kind.Index()] {
			return "", NewError(DiagConflict, fmt.Sprintf("duplicate facet kind %q", f.Kind), ErrInvalid)
		}
		seen[f.Kind.Index()] = true
		entries = append(entries, storeLogicalFacet{Kind: f.Kind, Schema: f.Schema, LogicalDigest: f.LogicalDigest})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Kind < entries[j].Kind })
	return storeDomainDigest(storeDomainLogical, SchemaVersion, storeLogicalInput{
		Schema: SchemaVersion, Subject: subject, Partition: partition, PolicyRevision: policyRevision,
		ConfigRef: configRef, Facets: entries, Coverage: storeNormalizeCoverage(coverage), Conflicts: storeNormalizeConflicts(conflicts),
	})
}

type storePublicationInput struct {
	LogicalDigest        Digest    `json:"logicalDigest"`
	ParentID             string    `json:"parentId"`
	Sequence             Uint64Str `json:"sequence"`
	CutDigest            Digest    `json:"cutDigest"`
	PublicationOperation string    `json:"publicationOperation"`
}

func storePublicationDigest(logicalDigest Digest, parentID string, sequence Uint64Str, cutDigest Digest, publicationOperation string) (Digest, error) {
	if err := firstErr(
		wrapField("logicalDigest", logicalDigest.Validate()),
		validateOptionalID("parentId", parentID),
		condErr(sequence == 0, func() error { return NewError(DiagIncompatible, "sequence must be >= 1", ErrInvalid) }),
		wrapField("cutDigest", cutDigest.Validate()),
		validateID("publicationOperation", publicationOperation),
	); err != nil {
		return "", err
	}
	return storeDomainDigest(storeDomainPublication, SchemaVersion, storePublicationInput{
		LogicalDigest: logicalDigest, ParentID: parentID, Sequence: sequence,
		CutDigest: cutDigest, PublicationOperation: publicationOperation,
	})
}

func storeDomainDigest(domain string, version int, value any) (Digest, error) {
	raw, err := storeCanonicalJSON([]any{domain, version, value})
	if err != nil {
		return "", err
	}
	return DigestBytes(raw), nil
}

func storeCanonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, NewError(DiagIncompatible, fmt.Sprintf("canonical JSON encode failed: %v", err), ErrInvalid)
	}
	return storeCanonicalizeRawJSON(bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}))
}

func storeCanonicalizeRawJSON(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, NewError(DiagCorrupt, "empty JSON payload", ErrCorrupt)
	}
	if !utf8.Valid(raw) {
		return nil, NewError(DiagCorrupt, "invalid UTF-8 in JSON payload", ErrCorrupt)
	}
	if err := checkJSONStructure(raw, MaxJSONNestingDepth); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out bytes.Buffer
	if err := storeEmitCanonical(dec, &out, 0); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, NewError(DiagIncompatible, "trailing data after JSON value", ErrInvalid)
	}
	return out.Bytes(), nil
}

func storeEmitCanonical(dec *json.Decoder, out *bytes.Buffer, depth int) error {
	tok, err := dec.Token()
	if err != nil {
		return NewError(DiagCorrupt, fmt.Sprintf("malformed JSON token: %v", err), ErrCorrupt)
	}
	switch v := tok.(type) {
	case nil:
		out.WriteString("null")
	case bool:
		out.WriteString(strconv.FormatBool(v))
	case string:
		storeWriteCanonicalString(out, v)
	case json.Number:
		return storeWriteCanonicalNumber(out, v.String())
	case json.Delim:
		if depth+1 > MaxJSONNestingDepth {
			return NewError(DiagBudgetExceeded, "JSON nesting depth exceeded", ErrBudgetExceeded)
		}
		switch v {
		case '[':
			out.WriteByte('[')
			for i := 0; dec.More(); i++ {
				if i > 0 {
					out.WriteByte(',')
				}
				if err := storeEmitCanonical(dec, out, depth+1); err != nil {
					return err
				}
			}
			if _, err := dec.Token(); err != nil {
				return NewError(DiagCorrupt, "unterminated JSON array", ErrCorrupt)
			}
			out.WriteByte(']')
		case '{':
			type kv struct {
				key string
				val []byte
			}
			var entries []kv
			seen := make(map[string]struct{})
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return NewError(DiagCorrupt, "malformed JSON object key", ErrCorrupt)
				}
				k, ok := kt.(string)
				if !ok {
					return NewError(DiagCorrupt, "JSON object key must be string", ErrCorrupt)
				}
				if _, dup := seen[k]; dup {
					return NewError(DiagIncompatible, fmt.Sprintf("duplicate JSON key %q", k), ErrInvalid)
				}
				seen[k] = struct{}{}
				var vbuf bytes.Buffer
				if err := storeEmitCanonical(dec, &vbuf, depth+1); err != nil {
					return err
				}
				entries = append(entries, kv{key: k, val: vbuf.Bytes()})
			}
			if _, err := dec.Token(); err != nil {
				return NewError(DiagCorrupt, "unterminated JSON object", ErrCorrupt)
			}
			sort.Slice(entries, func(i, j int) bool { return storeCompareUTF16(entries[i].key, entries[j].key) < 0 })
			out.WriteByte('{')
			for i, e := range entries {
				if i > 0 {
					out.WriteByte(',')
				}
				storeWriteCanonicalString(out, e.key)
				out.WriteByte(':')
				out.Write(e.val)
			}
			out.WriteByte('}')
		}
	default:
		return NewError(DiagIncompatible, fmt.Sprintf("unsupported JSON token %T", tok), ErrInvalid)
	}
	return nil
}

func storeWriteCanonicalString(out *bytes.Buffer, s string) {
	out.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			out.WriteString(`\"`)
		case '\\':
			out.WriteString(`\\`)
		case '\b':
			out.WriteString(`\b`)
		case '\f':
			out.WriteString(`\f`)
		case '\n':
			out.WriteString(`\n`)
		case '\r':
			out.WriteString(`\r`)
		case '\t':
			out.WriteString(`\t`)
		default:
			if r >= 0 && r < 0x20 {
				fmt.Fprintf(out, `\u%04x`, r)
			} else {
				out.WriteRune(r)
			}
		}
	}
	out.WriteByte('"')
}

func storeWriteCanonicalNumber(out *bytes.Buffer, s string) error {
	if strings.ContainsAny(s, ".eE") {
		return NewError(DiagIncompatible, fmt.Sprintf("non-integer JSON number %q disallowed in canonical v1", s), ErrInvalid)
	}
	if s == "-0" {
		out.WriteByte('0')
		return nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		out.WriteString(strconv.FormatInt(n, 10))
		return nil
	}
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		out.WriteString(strconv.FormatUint(u, 10))
		return nil
	}
	return NewError(DiagIncompatible, fmt.Sprintf("invalid JSON integer %q", s), ErrInvalid)
}

func storeCompareUTF16(a, b string) int {
	ua, ub := utf16.Encode([]rune(a)), utf16.Encode([]rune(b))
	for i := 0; i < min(len(ua), len(ub)); i++ {
		if ua[i] != ub[i] {
			if ua[i] < ub[i] {
				return -1
			}
			return 1
		}
	}
	if len(ua) < len(ub) {
		return -1
	}
	if len(ua) > len(ub) {
		return 1
	}
	return 0
}

func storeNormalizeCoverage(in []SourceCoverage) []SourceCoverage {
	out := slices.Clone(in)
	if out == nil {
		return []SourceCoverage{}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.SourceID != b.SourceID {
			return a.SourceID < b.SourceID
		}
		if a.Facet != b.Facet {
			return a.Facet < b.Facet
		}
		if a.Status != b.Status {
			return a.Status < b.Status
		}
		if a.Required != b.Required {
			return a.Required
		}
		if a.Diagnostic != b.Diagnostic {
			return a.Diagnostic < b.Diagnostic
		}
		return a.Reason < b.Reason
	})
	return out
}

func storeNormalizeConflicts(in []Conflict) []Conflict {
	if len(in) == 0 {
		return []Conflict{}
	}
	out := make([]Conflict, len(in))
	for i, c := range in {
		cp := c.Clone()
		if cp.Refs == nil {
			cp.Refs = []Ref{}
		}
		sort.Slice(cp.Refs, func(a, b int) bool {
			ra, rb := cp.Refs[a], cp.Refs[b]
			if ra.ID != rb.ID {
				return ra.ID < rb.ID
			}
			if ra.Revision != rb.Revision {
				return ra.Revision < rb.Revision
			}
			return ra.Digest < rb.Digest
		})
		out[i] = cp
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.ID != b.ID {
			return a.ID < b.ID
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.SourceID != b.SourceID {
			return a.SourceID < b.SourceID
		}
		if a.Facet != b.Facet {
			return a.Facet < b.Facet
		}
		if a.Blocking != b.Blocking {
			return a.Blocking
		}
		return a.Reason < b.Reason
	})
	return out
}
