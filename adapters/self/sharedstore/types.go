package sharedstore

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/ada/self"
)

// Default and maximum bounds enforcing a strictly bounded single-key subject
// coordinator record (protocol.md §Identity and scopes #5).
const (
	DefaultNamespace      = "sui/v1"
	DefaultMaxPartitions  = 64
	MaxPartitionsCap      = 4096
	DefaultMaxLineage     = 128
	MaxLineageCap         = 8192
	DefaultMaxIntents     = 64
	MaxIntentsCap         = 4096
	DefaultMaxQuarantines = 64
	MaxQuarantinesCap     = 4096
	DefaultMaxRevocations = 256
	MaxRevocationsCap     = 16384
	DefaultMaxRecordBytes = 512 << 10 // 512 KiB
	DefaultMaxLeaseTTL    = 24 * time.Hour

	maxNamespaceLen = 128
	maxTokenLen     = 512
)

// Store-level sentinel errors returned wrapped inside *self.SuiError.
var (
	ErrDisabled          = errors.New("sharedstore: feature flag sharedStore is disabled")
	ErrQuarantined       = errors.New("sharedstore: partition is quarantined pending reconciliation or recovery")
	ErrDigestMismatch    = errors.New("sharedstore: SHA-256 digest mismatch or truncated object")
	ErrIntentConflict    = errors.New("sharedstore: publication intent conflicts with existing operation binding")
	ErrPostCommitAckLoss = errors.New("sharedstore: post-commit acknowledgement lost or uncertain")
	ErrLeaseExpired      = errors.New("sharedstore: publish lease expired or invalid")
	ErrRecordTooLarge    = errors.New("sharedstore: single-key subject record exceeds maxRecordBytes")
	ErrBoundExceeded     = errors.New("sharedstore: subject coordinator map bound exceeded")
)

// Config configures a Store instance. Zero-value Flags keeps SharedStore
// disabled (New fails closed with ErrDisabled).
type Config struct {
	Flags                  self.FeatureFlags
	Namespace              string
	Clock                  func() time.Time
	MaxPartitions          int
	MaxLineage             int
	MaxIntents             int
	MaxQuarantines         int
	MaxRevocations         int
	MaxRecordBytes         int
	MaxObjectBytes         int
	MaxLeaseTTL            time.Duration
	RetentionPolicy        *self.RetentionPolicy
	RequireRetentionPolicy bool
}

// ReconcileRequest describes a read-only reconciliation lookup for a single
// (Subject, Partition, OperationID) after an uncertain or lost acknowledgement.
// Candidate is optional; when supplied, any binding mismatch returns DiagConflict.
type ReconcileRequest struct {
	Subject      self.Subject
	Partition    string
	OperationID  string
	ExpectedHead *self.HeadValue
	Candidate    *self.Generation
}

type heldLease struct {
	epoch     self.Uint64Str
	token     string
	owner     string
	expiresAt time.Time
}

// uncertainHold binds a partition-local uncertain-CAS hold to the exact
// original sequence, expected parent head, and candidate identity attempted at
// CAS time so contradictory ReconcileOperation hints cannot clear it.
type uncertainHold struct {
	opID              string
	subject           self.Subject
	partition         string
	generationID      string
	sequence          self.Uint64Str
	expectedHead      *self.HeadValue // nil only for genesis (expectedSequence == 0)
	expectedParentID  string
	expectedSequence  self.Uint64Str
	logicalDigest     self.Digest
	manifestDigest    self.Digest
	publicationDigest self.Digest
	cutDigest         self.Digest
}

func newUncertainHold(expected *self.HeadValue, next self.HeadValue, prep *preparedCandidate) uncertainHold {
	h := uncertainHold{
		opID:             next.PublicationOperation,
		subject:          next.Subject,
		partition:        next.Partition,
		generationID:     next.GenerationID,
		sequence:         next.Sequence,
		expectedParentID: next.ParentID,
		expectedSequence: next.Sequence - 1,
		logicalDigest:    next.LogicalDigest,
	}
	if expected != nil {
		cp := *expected
		h.expectedHead = &cp
	}
	if prep != nil {
		h.manifestDigest = prep.manifestDigest
		h.publicationDigest = prep.pubDigest
		h.cutDigest = prep.cutDigest
	}
	return h
}

func (h uncertainHold) clone() uncertainHold {
	if h.expectedHead != nil {
		cp := *h.expectedHead
		h.expectedHead = &cp
	}
	return h
}

func (h uncertainHold) equal(other uncertainHold) bool {
	if (h.expectedHead == nil) != (other.expectedHead == nil) {
		return false
	}
	if h.expectedHead != nil && *h.expectedHead != *other.expectedHead {
		return false
	}
	return h.opID == other.opID &&
		h.subject.Equal(other.subject) &&
		h.partition == other.partition &&
		h.generationID == other.generationID &&
		h.sequence == other.sequence &&
		h.expectedParentID == other.expectedParentID &&
		h.expectedSequence == other.expectedSequence &&
		h.logicalDigest == other.logicalDigest &&
		h.manifestDigest == other.manifestDigest &&
		h.publicationDigest == other.publicationDigest &&
		h.cutDigest == other.cutDigest
}

// lineageEntry records one committed head inside the bounded per-subject ring.
type lineageEntry struct {
	Head              self.HeadValue `json:"head"`
	ManifestDigest    self.Digest    `json:"manifestDigest,omitempty"`
	PublicationDigest self.Digest    `json:"publicationDigest,omitempty"`
	CutDigest         self.Digest    `json:"cutDigest,omitempty"`
	CommittedAt       time.Time      `json:"committedAt"`
}

// subjectRecord is the single-key atomic subject-and-partition coordinator
// record persisted under <namespace>/subject/<subject.Key()>.
// All partition heads, owner epoch, lease expiry, bounded lineage ring,
// intents, quarantines, and revocations share one conditional CAS record so
// cross-partition takeover cannot bypass advancing SubjectOwnerEpoch.
type subjectRecord struct {
	Schema            int                               `json:"schema"`
	Subject           self.Subject                      `json:"subject"`
	SubjectOwnerEpoch self.Uint64Str                    `json:"subjectOwnerEpoch"`
	OwnerID           string                            `json:"ownerId"`
	LeaseExpiry       time.Time                         `json:"leaseExpiry"`
	LeaseTokenDigest  string                            `json:"leaseTokenDigest"`
	UpdatedAt         time.Time                         `json:"updatedAt"`
	Partitions        map[string]self.HeadValue         `json:"partitions"`
	HeadManifests     map[string]self.Digest            `json:"headManifests"`
	Lineage           []lineageEntry                    `json:"lineage"`
	LineageFloor      map[string]self.Uint64Str         `json:"lineageFloor"`
	Intents           map[string]self.PublicationIntent `json:"intents"`
	Quarantines       map[string]self.QuarantineRecord  `json:"quarantines"`
	Revocations       map[string]self.RevocationRecord  `json:"revocations"`
}

func newSubjectRecord(subject self.Subject, epoch self.Uint64Str, ownerID string, expiry time.Time, tokDigest string, now time.Time) subjectRecord {
	return subjectRecord{
		Schema:            self.SchemaVersion,
		Subject:           subject,
		SubjectOwnerEpoch: epoch,
		OwnerID:           ownerID,
		LeaseExpiry:       expiry.UTC(),
		LeaseTokenDigest:  tokDigest,
		UpdatedAt:         now.UTC(),
		Partitions:        make(map[string]self.HeadValue),
		HeadManifests:     make(map[string]self.Digest),
		Lineage:           make([]lineageEntry, 0),
		LineageFloor:      make(map[string]self.Uint64Str),
		Intents:           make(map[string]self.PublicationIntent),
		Quarantines:       make(map[string]self.QuarantineRecord),
		Revocations:       make(map[string]self.RevocationRecord),
	}
}

func normalizeConfig(cfg Config) (Config, error) {
	if !cfg.Flags.SharedStore {
		return Config{}, unavailableErr("sharedstore is disabled by feature flag", ErrDisabled)
	}
	if cfg.Namespace == "" {
		cfg.Namespace = DefaultNamespace
	} else if err := validateNamespace(cfg.Namespace); err != nil {
		return Config{}, err
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}
	var err error
	if cfg.MaxPartitions, err = resolveBound("maxPartitions", cfg.MaxPartitions, DefaultMaxPartitions, MaxPartitionsCap); err != nil {
		return Config{}, err
	}
	if cfg.MaxLineage, err = resolveBound("maxLineage", cfg.MaxLineage, DefaultMaxLineage, MaxLineageCap); err != nil {
		return Config{}, err
	}
	if cfg.MaxIntents, err = resolveBound("maxIntents", cfg.MaxIntents, DefaultMaxIntents, MaxIntentsCap); err != nil {
		return Config{}, err
	}
	if cfg.MaxQuarantines, err = resolveBound("maxQuarantines", cfg.MaxQuarantines, DefaultMaxQuarantines, MaxQuarantinesCap); err != nil {
		return Config{}, err
	}
	if cfg.MaxRevocations, err = resolveBound("maxRevocations", cfg.MaxRevocations, DefaultMaxRevocations, MaxRevocationsCap); err != nil {
		return Config{}, err
	}
	if cfg.MaxRecordBytes, err = resolveBound("maxRecordBytes", cfg.MaxRecordBytes, DefaultMaxRecordBytes, self.MaxObjectBytes); err != nil {
		return Config{}, err
	}
	if cfg.MaxObjectBytes, err = resolveBound("maxObjectBytes", cfg.MaxObjectBytes, self.MaxObjectBytes, self.MaxObjectBytes); err != nil {
		return Config{}, err
	}
	if cfg.MaxLeaseTTL == 0 {
		cfg.MaxLeaseTTL = DefaultMaxLeaseTTL
	} else if cfg.MaxLeaseTTL < 0 || cfg.MaxLeaseTTL > 7*24*time.Hour {
		return Config{}, invalidErr("maxLeaseTTL must be in (0, 168h]")
	}
	if cfg.RequireRetentionPolicy && cfg.RetentionPolicy == nil {
		return Config{}, invalidErr("retentionPolicy is required to persist audience-derived content")
	}
	if cfg.RetentionPolicy != nil {
		cp := *cfg.RetentionPolicy
		if err := cp.Validate(); err != nil {
			return Config{}, err
		}
		cfg.RetentionPolicy = &cp
	}
	return cfg, nil
}

func resolveBound(name string, v, def, capVal int) (int, error) {
	if v == 0 {
		return def, nil
	}
	if v < 0 || v > capVal {
		return 0, invalidErr(fmt.Sprintf("%s must be in [1, %d]", name, capVal))
	}
	return v, nil
}

func validateNamespace(ns string) error {
	if len(ns) > maxNamespaceLen || !utf8.ValidString(ns) || strings.TrimSpace(ns) != ns {
		return invalidErr("invalid namespace")
	}
	if strings.HasPrefix(ns, "/") || strings.HasSuffix(ns, "/") || strings.Contains(ns, "//") || strings.Contains(ns, "..") {
		return invalidErr("invalid namespace path")
	}
	for _, r := range ns {
		if r <= 0x20 || r == 0x7f || r == '\\' {
			return invalidErr("namespace contains disallowed character")
		}
	}
	return nil
}

func validateID(field, s string) error {
	if s == "" || len(s) > self.MaxIDLen || !utf8.ValidString(s) || strings.TrimSpace(s) != s {
		return invalidErr(field + " is invalid")
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return invalidErr(field + " contains control character")
		}
	}
	return nil
}

func validateToken(token string) error {
	if token == "" || len(token) > maxTokenLen || !utf8.ValidString(token) {
		return staleErr("invalid fence token", ErrLeaseExpired)
	}
	if strings.IndexByte(token, 0) >= 0 {
		return staleErr("invalid fence token", ErrLeaseExpired)
	}
	return nil
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func tupleHex(domain string, parts ...string) string {
	arr := make([]string, 0, 1+len(parts))
	arr = append(arr, domain)
	arr = append(arr, parts...)
	b, _ := json.Marshal(arr)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func partitionKeyHex(subject self.Subject, partition string) string {
	return tupleHex("sui.partition/v1", subject.Key(), partition)
}

func intentKeyHex(subject self.Subject, partition, opID string) string {
	return tupleHex("sui.intent/v1", subject.Key(), partition, opID)
}

func quarantineKeyHex(subject self.Subject, partition, id string) string {
	return tupleHex("sui.quarantine/v1", subject.Key(), partition, id)
}

func tokenDigest(token string) string {
	return tupleHex("sui.lease-token/v1", token)
}

func tokenDigestMatches(wantDigest, token string) bool {
	if !isLowerHex64(wantDigest) || token == "" {
		return false
	}
	got := tokenDigest(token)
	return subtle.ConstantTimeCompare([]byte(wantDigest), []byte(got)) == 1
}

// SubjectKey returns the single CAS key guarding all partitions of subject.
func (s *Store) SubjectKey(subject self.Subject) string {
	return s.cfg.Namespace + "/subject/" + subject.Key()
}

// ObjectKey returns the content-addressed CAS key storing digest.
func (s *Store) ObjectKey(digest self.Digest) string {
	return s.cfg.Namespace + "/object/" + digest.Hex()
}

func (s *Store) decodeAndValidateRecord(expectedKey string, expectedSubject self.Subject, entry CASEntry) (subjectRecord, error) {
	if entry.Key != expectedKey || entry.Version == 0 {
		return subjectRecord{}, corruptErr("subject coordinator entry key or version mismatch")
	}
	if len(entry.Value) == 0 || len(entry.Value) > s.cfg.MaxRecordBytes {
		return subjectRecord{}, corruptErr("subject coordinator record empty or exceeds maxRecordBytes")
	}
	var rec subjectRecord
	if err := self.DecodeStrictJSON(entry.Value, &rec); err != nil {
		return subjectRecord{}, corruptErr("subject coordinator record failed strict decode", err)
	}
	if rec.Schema != self.SchemaVersion {
		return subjectRecord{}, corruptErr("subject coordinator record schema mismatch")
	}
	if err := rec.Subject.Validate(); err != nil || !rec.Subject.Equal(expectedSubject) {
		return subjectRecord{}, corruptErr("subject coordinator record subject mismatch")
	}
	if rec.SubjectOwnerEpoch == 0 || entry.Epoch < uint64(rec.SubjectOwnerEpoch) {
		return subjectRecord{}, corruptErr("subject coordinator record epoch invariant violated")
	}
	if err := validateID("subjectRecord.ownerId", rec.OwnerID); err != nil {
		return subjectRecord{}, corruptErr("subject coordinator record invalid ownerId")
	}
	if rec.LeaseExpiry.IsZero() || rec.UpdatedAt.IsZero() || !isLowerHex64(rec.LeaseTokenDigest) {
		return subjectRecord{}, corruptErr("subject coordinator record invalid lease metadata")
	}
	if rec.Partitions == nil || rec.HeadManifests == nil || rec.Lineage == nil ||
		rec.LineageFloor == nil || rec.Intents == nil || rec.Quarantines == nil || rec.Revocations == nil {
		return subjectRecord{}, corruptErr("subject coordinator record contains nil collection")
	}
	if len(rec.Partitions) > s.cfg.MaxPartitions || len(rec.Lineage) > s.cfg.MaxLineage ||
		len(rec.Intents) > s.cfg.MaxIntents || len(rec.Quarantines) > s.cfg.MaxQuarantines ||
		len(rec.Revocations) > s.cfg.MaxRevocations {
		return subjectRecord{}, corruptErr("subject coordinator record exceeds configured bounds")
	}

	for pk, h := range rec.Partitions {
		if err := h.Validate(); err != nil || !h.Subject.Equal(rec.Subject) || partitionKeyHex(rec.Subject, h.Partition) != pk {
			return subjectRecord{}, corruptErr("subject coordinator partition head mismatch")
		}
		if h.OwnerEpoch > rec.SubjectOwnerEpoch {
			return subjectRecord{}, corruptErr("subject coordinator partition head epoch exceeds owner epoch")
		}
	}
	type partSeq struct {
		pk  string
		seq self.Uint64Str
	}
	seenManifests := make(map[self.Digest]partSeq, len(rec.HeadManifests)+len(rec.Lineage))
	for pk, d := range rec.HeadManifests {
		h, ok := rec.Partitions[pk]
		if !ok {
			return subjectRecord{}, corruptErr("subject coordinator headManifest without partition head")
		}
		if err := d.Validate(); err != nil {
			return subjectRecord{}, corruptErr("subject coordinator invalid headManifest digest")
		}
		loc := partSeq{pk: pk, seq: h.Sequence}
		if prev, dup := seenManifests[d]; dup && prev != loc {
			return subjectRecord{}, corruptErr("subject coordinator duplicate manifest digest across partitions")
		}
		seenManifests[d] = loc
	}
	for pk, floor := range rec.LineageFloor {
		if !isLowerHex64(pk) || floor == 0 {
			return subjectRecord{}, corruptErr("subject coordinator invalid lineageFloor entry")
		}
		h, ok := rec.Partitions[pk]
		if !ok || floor > h.Sequence {
			return subjectRecord{}, corruptErr("subject coordinator lineageFloor exceeds partition head")
		}
	}

	type partTrack struct {
		last  self.HeadValue
		count int
	}
	tracks := make(map[string]partTrack, len(rec.Partitions))
	seenOps := make(map[string]lineageEntry, len(rec.Lineage))
	seenGens := make(map[string]struct{}, len(rec.Lineage))
	lineageBySeq := make(map[string]map[self.Uint64Str]lineageEntry, len(rec.Partitions))

	for i := range rec.Lineage {
		le := rec.Lineage[i]
		if err := le.Head.Validate(); err != nil || !le.Head.Subject.Equal(rec.Subject) {
			return subjectRecord{}, corruptErr("subject coordinator lineage head mismatch")
		}
		if le.Head.OwnerEpoch > rec.SubjectOwnerEpoch || le.CommittedAt.IsZero() {
			return subjectRecord{}, corruptErr("subject coordinator lineage metadata invalid")
		}
		for _, d := range []self.Digest{le.ManifestDigest, le.PublicationDigest, le.CutDigest} {
			if d != "" {
				if err := d.Validate(); err != nil {
					return subjectRecord{}, corruptErr("subject coordinator lineage digest invalid")
				}
			}
		}
		pk := partitionKeyHex(rec.Subject, le.Head.Partition)
		head, ok := rec.Partitions[pk]
		if !ok || le.Head.Sequence > head.Sequence || le.Head.Sequence <= rec.LineageFloor[pk] {
			return subjectRecord{}, corruptErr("subject coordinator lineage sequence out of range")
		}
		opKey := intentKeyHex(rec.Subject, le.Head.Partition, le.Head.PublicationOperation)
		if _, dup := seenOps[opKey]; dup {
			return subjectRecord{}, corruptErr("subject coordinator duplicate operation in lineage")
		}
		seenOps[opKey] = le
		genKey := intentKeyHex(rec.Subject, le.Head.Partition, le.Head.GenerationID)
		if _, dup := seenGens[genKey]; dup {
			return subjectRecord{}, corruptErr("subject coordinator duplicate generationId in lineage")
		}
		seenGens[genKey] = struct{}{}
		if le.ManifestDigest != "" {
			loc := partSeq{pk: pk, seq: le.Head.Sequence}
			if prev, dup := seenManifests[le.ManifestDigest]; dup && prev != loc {
				return subjectRecord{}, corruptErr("subject coordinator duplicate manifest digest in lineage")
			}
			seenManifests[le.ManifestDigest] = loc
		}

		tr := tracks[pk]
		if tr.count == 0 {
			wantSeq := rec.LineageFloor[pk] + 1
			if le.Head.Sequence != wantSeq {
				return subjectRecord{}, corruptErr("subject coordinator lineage gap at partition start")
			}
		} else {
			if le.Head.Sequence != tr.last.Sequence+1 || le.Head.ParentID != tr.last.GenerationID || le.Head.OwnerEpoch < tr.last.OwnerEpoch {
				return subjectRecord{}, corruptErr("subject coordinator lineage contiguity broken")
			}
		}
		tracks[pk] = partTrack{last: le.Head, count: tr.count + 1}
		if lineageBySeq[pk] == nil {
			lineageBySeq[pk] = make(map[self.Uint64Str]lineageEntry)
		}
		lineageBySeq[pk][le.Head.Sequence] = le
	}
	for pk, h := range rec.Partitions {
		tr := tracks[pk]
		if tr.count == 0 {
			if rec.LineageFloor[pk] != h.Sequence {
				return subjectRecord{}, corruptErr("subject coordinator missing partition head in lineage")
			}
			continue
		}
		if tr.last != h {
			return subjectRecord{}, corruptErr("subject coordinator lineage tip mismatches partition head")
		}
		tip := lineageBySeq[pk][h.Sequence]
		if rec.HeadManifests[pk] != tip.ManifestDigest {
			return subjectRecord{}, corruptErr("subject coordinator headManifest mismatches lineage tip")
		}
	}

	for ik, it := range rec.Intents {
		if err := it.Validate(); err != nil || !it.Subject.Equal(rec.Subject) || intentKeyHex(rec.Subject, it.Partition, it.OperationID) != ik {
			return subjectRecord{}, corruptErr("subject coordinator intent mismatch")
		}
		if it.OwnerEpoch > rec.SubjectOwnerEpoch {
			return subjectRecord{}, corruptErr("subject coordinator intent epoch exceeds owner epoch")
		}
		pk := partitionKeyHex(rec.Subject, it.Partition)
		if it.CommittedHead != nil {
			if it.State != self.IntentCommitted || !intentMatchesHead(it, *it.CommittedHead) || it.CommittedHead.OwnerEpoch != it.OwnerEpoch || it.CommittedHead.OwnerEpoch > rec.SubjectOwnerEpoch {
				return subjectRecord{}, corruptErr("subject coordinator intent committedHead mismatch")
			}
		}
		if it.State == self.IntentCommitted {
			if it.CommittedHead == nil {
				return subjectRecord{}, corruptErr("subject coordinator committed intent missing committedHead")
			}
			h, ok := rec.Partitions[pk]
			if !ok || it.Sequence > h.Sequence {
				return subjectRecord{}, corruptErr("subject coordinator committed intent exceeds partition head")
			}
			if it.Sequence == h.Sequence {
				if *it.CommittedHead != h {
					return subjectRecord{}, corruptErr("subject coordinator committed intent mismatches head")
				}
				if md, hasMD := rec.HeadManifests[pk]; hasMD && md != it.ManifestDigest {
					return subjectRecord{}, corruptErr("subject coordinator committed intent mismatches headManifest")
				}
			}
			if it.Sequence > rec.LineageFloor[pk] {
				le, exists := lineageBySeq[pk][it.Sequence]
				if !exists || le.Head != *it.CommittedHead {
					return subjectRecord{}, corruptErr("subject coordinator committed intent mismatches lineage")
				}
			}
		}
		if le, ok := seenOps[ik]; ok {
			if !intentMatchesHead(it, le.Head) ||
				(le.ManifestDigest != "" && le.ManifestDigest != it.ManifestDigest) ||
				(le.PublicationDigest != "" && le.PublicationDigest != it.PublicationDigest) ||
				(le.CutDigest != "" && le.CutDigest != it.CutDigest) {
				return subjectRecord{}, corruptErr("subject coordinator intent contradicts lineage")
			}
		}
	}

	for qk, q := range rec.Quarantines {
		if err := q.Validate(); err != nil || !q.Subject.Equal(rec.Subject) || quarantineKeyHex(rec.Subject, q.Partition, q.ID) != qk {
			return subjectRecord{}, corruptErr("subject coordinator quarantine mismatch")
		}
		if q.Cleared && (q.ClearedAt == nil || q.ClearedAt.IsZero()) {
			return subjectRecord{}, corruptErr("subject coordinator cleared quarantine missing clearedAt")
		}
		if !q.Cleared && q.ClearedAt != nil {
			return subjectRecord{}, corruptErr("subject coordinator uncleared quarantine sets clearedAt")
		}
	}
	for rk, r := range rec.Revocations {
		if err := r.Validate(); err != nil || !r.Subject.Equal(rec.Subject) || r.ID != rk {
			return subjectRecord{}, corruptErr("subject coordinator revocation mismatch")
		}
	}
	return rec, nil
}

func (s *Store) encodeRecord(rec subjectRecord) ([]byte, error) {
	if len(rec.Partitions) > s.cfg.MaxPartitions || len(rec.Lineage) > s.cfg.MaxLineage ||
		len(rec.Intents) > s.cfg.MaxIntents || len(rec.Quarantines) > s.cfg.MaxQuarantines ||
		len(rec.Revocations) > s.cfg.MaxRevocations {
		return nil, wrapSuiErr(self.DiagBudgetExceeded, "subject coordinator bound exceeded", self.ErrBudgetExceeded, ErrBoundExceeded)
	}
	raw, err := self.CanonicalJSON(rec)
	if err != nil {
		return nil, invalidErr("encode subject coordinator record failed", err)
	}
	if len(raw) > s.cfg.MaxRecordBytes {
		return nil, wrapSuiErr(self.DiagBudgetExceeded, "subject coordinator record exceeds maxRecordBytes", self.ErrBudgetExceeded, ErrRecordTooLarge)
	}
	return raw, nil
}

func pruneLineage(rec *subjectRecord, maxLen int) {
	for len(rec.Lineage) > maxLen {
		evicted := rec.Lineage[0]
		rec.Lineage = rec.Lineage[1:]
		pk := partitionKeyHex(rec.Subject, evicted.Head.Partition)
		if evicted.Head.Sequence > rec.LineageFloor[pk] {
			rec.LineageFloor[pk] = evicted.Head.Sequence
		}
	}
}

func pruneTerminalIntents(rec *subjectRecord, maxLen int, keepKey string) error {
	if len(rec.Intents) <= maxLen {
		return nil
	}
	type candidate struct {
		key       string
		updatedAt time.Time
		seq       self.Uint64Str
	}
	var terminal []candidate
	for k, it := range rec.Intents {
		if k == keepKey {
			continue
		}
		if it.State == self.IntentCommitted || it.State == self.IntentAborted {
			terminal = append(terminal, candidate{key: k, updatedAt: it.UpdatedAt.UTC(), seq: it.Sequence})
		}
	}
	sort.Slice(terminal, func(i, j int) bool {
		if !terminal[i].updatedAt.Equal(terminal[j].updatedAt) {
			return terminal[i].updatedAt.Before(terminal[j].updatedAt)
		}
		if terminal[i].seq != terminal[j].seq {
			return terminal[i].seq < terminal[j].seq
		}
		return terminal[i].key < terminal[j].key
	})
	for _, c := range terminal {
		if len(rec.Intents) <= maxLen {
			return nil
		}
		delete(rec.Intents, c.key)
	}
	if len(rec.Intents) > maxLen {
		return wrapSuiErr(self.DiagBudgetExceeded, "intent map full of active pending or uncertain intents", self.ErrBudgetExceeded, ErrBoundExceeded)
	}
	return nil
}

func pruneClearedQuarantines(rec *subjectRecord, maxLen int, keepKey string) error {
	if len(rec.Quarantines) <= maxLen {
		return nil
	}
	type candidate struct {
		key       string
		clearedAt time.Time
	}
	var cleared []candidate
	for k, q := range rec.Quarantines {
		if k == keepKey || !q.Cleared || q.ClearedAt == nil {
			continue
		}
		cleared = append(cleared, candidate{key: k, clearedAt: q.ClearedAt.UTC()})
	}
	sort.Slice(cleared, func(i, j int) bool {
		if !cleared[i].clearedAt.Equal(cleared[j].clearedAt) {
			return cleared[i].clearedAt.Before(cleared[j].clearedAt)
		}
		return cleared[i].key < cleared[j].key
	})
	for _, c := range cleared {
		if len(rec.Quarantines) <= maxLen {
			return nil
		}
		delete(rec.Quarantines, c.key)
	}
	if len(rec.Quarantines) > maxLen {
		return wrapSuiErr(self.DiagBudgetExceeded, "quarantine map full of active holds", self.ErrBudgetExceeded, ErrBoundExceeded)
	}
	return nil
}

func isDurabilityUncertainKind(k self.QuarantineKind) bool {
	return k == self.QuarantineUncertainDirSync || k == self.QuarantineUncertainIntent
}

func intentMatchesHead(it self.PublicationIntent, h self.HeadValue) bool {
	return it.Subject.Equal(h.Subject) &&
		it.Partition == h.Partition &&
		it.OperationID == h.PublicationOperation &&
		it.GenerationID == h.GenerationID &&
		it.Sequence == h.Sequence &&
		it.ExpectedParentID == h.ParentID &&
		it.LogicalDigest == h.LogicalDigest
}

type preparedCandidate struct {
	gen            self.Generation
	cutDigest      self.Digest
	pubDigest      self.Digest
	manifestBytes  []byte
	manifestDigest self.Digest
	objectDigests  []self.Digest
}

func prepareCandidate(candidate self.Generation, maxObjectBytes int) (preparedCandidate, error) {
	cand := candidate.Clone()
	if cand.Cut.SourcePins == nil {
		cand.Cut.SourcePins = []self.SourcePin{}
	}
	if cand.Coverage == nil {
		cand.Coverage = []self.SourceCoverage{}
	}
	if cand.Conflicts == nil {
		cand.Conflicts = []self.Conflict{}
	}
	for i := range cand.Facets {
		if cand.Facets[i].InputDependencies == nil {
			cand.Facets[i].InputDependencies = []string{}
		}
	}
	cutDigest, pubDigest, err := self.ComputeGenerationPublicationIdentity(cand)
	if err != nil {
		return preparedCandidate{}, err
	}
	if cand.PublicationDigest != "" && cand.PublicationDigest != pubDigest {
		return preparedCandidate{}, conflictErr("candidate publicationDigest mismatch")
	}
	cand.PublicationDigest = pubDigest
	manifestBytes, err := self.CanonicalJSON(cand)
	if err != nil {
		return preparedCandidate{}, err
	}
	if len(manifestBytes) == 0 || len(manifestBytes) > maxObjectBytes {
		return preparedCandidate{}, wrapSuiErr(self.DiagBudgetExceeded, "generation manifest exceeds maxObjectBytes", self.ErrBudgetExceeded)
	}
	manifestDigest := self.DigestBytes(manifestBytes)
	seen := make(map[self.Digest]struct{}, self.FacetCount+2)
	digests := make([]self.Digest, 0, self.FacetCount+2)
	add := func(d self.Digest) {
		if _, ok := seen[d]; !ok {
			seen[d] = struct{}{}
			digests = append(digests, d)
		}
	}
	for _, f := range cand.Facets {
		add(f.ObjectRef.Digest)
	}
	add(cand.SourceIndexRef.Digest)
	add(manifestDigest)
	sort.Slice(digests, func(i, j int) bool { return digests[i] < digests[j] })
	return preparedCandidate{
		gen:            cand,
		cutDigest:      cutDigest,
		pubDigest:      pubDigest,
		manifestBytes:  manifestBytes,
		manifestDigest: manifestDigest,
		objectDigests:  digests,
	}, nil
}

func verifyCanonicalObject(expected self.Digest, raw []byte, maxBytes int) error {
	if len(raw) == 0 {
		return corruptErr("object payload is empty or truncated", ErrDigestMismatch)
	}
	if len(raw) > maxBytes {
		return wrapSuiErr(self.DiagBudgetExceeded, "object payload exceeds maxObjectBytes", self.ErrBudgetExceeded)
	}
	if self.DigestBytes(raw) != expected {
		return corruptErr("object SHA-256 digest mismatch", ErrDigestMismatch)
	}
	canon, err := self.CanonicalizeRawJSON(raw)
	if err != nil || !bytes.Equal(raw, canon) {
		return corruptErr("object payload is not RFC 8785 canonical JSON", ErrDigestMismatch)
	}
	return nil
}

func activePartitionQuarantine(rec subjectRecord, subject self.Subject, partition string) (self.QuarantineRecord, bool) {
	var corruptHit, uncertainHit *self.QuarantineRecord
	for _, q := range rec.Quarantines {
		if q.Cleared || !q.Subject.Equal(subject) || q.Partition != partition {
			continue
		}
		cp := q
		if !isDurabilityUncertainKind(q.Kind) {
			if corruptHit == nil || cp.ID < corruptHit.ID {
				corruptHit = &cp
			}
		} else if uncertainHit == nil || cp.ID < uncertainHit.ID {
			uncertainHit = &cp
		}
	}
	if corruptHit != nil {
		return *corruptHit, true
	}
	if uncertainHit != nil {
		return *uncertainHit, true
	}
	return self.QuarantineRecord{}, false
}

func quarantineError(q self.QuarantineRecord) error {
	if isDurabilityUncertainKind(q.Kind) {
		return uncertainErr("partition quarantined pending reconciliation", ErrQuarantined)
	}
	return corruptErr("partition quarantined due to corrupt state", ErrQuarantined)
}

func matchingRevocations(rec subjectRecord, subject self.Subject, partition string) []self.RevocationRecord {
	out := make([]self.RevocationRecord, 0)
	for _, r := range rec.Revocations {
		if !r.Subject.Equal(subject) {
			continue
		}
		if r.Partition != "" && r.Partition != partition {
			continue
		}
		out = append(out, r.Clone())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Revision != out[j].Revision {
			return out[i].Revision < out[j].Revision
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func wrapSuiErr(code self.DiagnosticCode, msg string, causes ...error) error {
	var nonNil []error
	for _, c := range causes {
		if c != nil {
			nonNil = append(nonNil, c)
		}
	}
	var cause error
	switch len(nonNil) {
	case 1:
		cause = nonNil[0]
	default:
		if len(nonNil) > 1 {
			cause = errors.Join(nonNil...)
		}
	}
	return self.NewError(code, msg, cause)
}

func invalidErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagIncompatible, msg, append(causes, self.ErrInvalid)...)
}

func corruptErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagCorrupt, msg, append(causes, self.ErrCorrupt)...)
}

func staleErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagStaleOwner, msg, append(causes, self.ErrStaleOwner)...)
}

func conflictErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagConflict, msg, append(causes, self.ErrConflict)...)
}

func uncertainErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagOutcomeUncertain, msg, append(causes, self.ErrOutcomeUncertain)...)
}

func unavailableErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagUnavailable, msg, append(causes, self.ErrUnavailable)...)
}
