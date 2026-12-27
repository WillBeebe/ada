package self_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
)

// -----------------------------------------------------------------------------
// Fault-injecting, restartable in-memory backing store double for S1b tests.
// -----------------------------------------------------------------------------

type memBackingStore struct {
	mu sync.Mutex

	objects      map[self.Digest][]byte
	heads        map[string]self.HeadValue
	intents      map[string]map[string]self.PublicationIntent
	revocations  map[string][]self.RevocationRecord
	tombstones   map[string]map[string]self.TombstoneRecord
	retained     map[string]map[string]self.RetainedGeneration
	leases       map[string]map[string]self.ReaderLease
	quarantines  map[string]map[string]self.QuarantineRecord
	epochs       map[string]self.Uint64Str
	tokens       map[string]string
	fenceExpires map[string]time.Time
	clock        func() time.Time
	partitions   map[string]self.PartitionScope

	// Fault injection knobs & call counters.
	objPutCalls    atomic.Int64
	casCalls       atomic.Int64
	intentPutCalls atomic.Int64
	recordGenCalls atomic.Int64

	failObjPutAt           int64 // 1-based call count to fail (0 = disabled)
	failObjPutErr          error
	corruptObjPutAt        int64 // 1-based Put call to store truncated bytes
	failPutIntentAt        int64
	failPutIntent          error
	failRecordGenAt        int64
	failRecordGen          error
	failGetHeadErr         error
	failListLeases         error
	failGetIntentErr       error
	failListIntentsErr     error
	omitGetIntentOp        string // GetIntent returns !ok while ListIntents still includes it
	overrideListGen        map[string]self.RetainedGeneration
	omitListGenID          string
	overrideListIntent     map[string]self.PublicationIntent
	overrideTombstoneOrder []self.TombstoneRecord
	forceEmptyRevWM        bool

	casBeforeHook   func()
	intentAfterHook func()
	casMode         string // "", "pre_err", "lost_ack", "uncertain_dir_sync", "stale_owner", "mismatch_return"
	casInjectErr    error
	casOnce         bool
}

func newMemBackingStore() *memBackingStore {
	return &memBackingStore{
		objects:      make(map[self.Digest][]byte),
		heads:        make(map[string]self.HeadValue),
		intents:      make(map[string]map[string]self.PublicationIntent),
		revocations:  make(map[string][]self.RevocationRecord),
		tombstones:   make(map[string]map[string]self.TombstoneRecord),
		retained:     make(map[string]map[string]self.RetainedGeneration),
		leases:       make(map[string]map[string]self.ReaderLease),
		quarantines:  make(map[string]map[string]self.QuarantineRecord),
		epochs:       make(map[string]self.Uint64Str),
		tokens:       make(map[string]string),
		fenceExpires: make(map[string]time.Time),
		clock:        func() time.Time { return time.Now().UTC() },
		partitions:   make(map[string]self.PartitionScope),
	}
}

func scopeKey(subject self.Subject, partition string) string {
	return subject.Key() + "|" + partition
}

// reopen constructs a brand-new stateless LocalPublisher over the same durable
// backing state (zero heap carryover across restarts).
func (m *memBackingStore) reopen(t *testing.T, clock func() time.Time, pol *self.RetentionPolicy) *self.LocalPublisher {
	t.Helper()
	m.mu.Lock()
	if clock != nil {
		m.clock = clock
	}
	m.mu.Unlock()
	pub, err := self.NewLocalPublisher(self.LocalPublisherConfig{
		Objects:         m,
		Heads:           m,
		Intents:         m,
		Revocations:     m,
		Tombstones:      m,
		Retention:       m,
		Leases:          m,
		Quarantine:      m,
		Reclaimer:       m,
		RetentionPolicy: pol,
		Clock:           clock,
	})
	if err != nil {
		t.Fatalf("NewLocalPublisher: %v", err)
	}
	return pub
}

func (m *memBackingStore) reopenWithCoordinator(t *testing.T, clock func() time.Time, pol *self.RetentionPolicy, defaultToken string) *self.LocalPublisher {
	t.Helper()
	m.mu.Lock()
	if clock != nil {
		m.clock = clock
	}
	m.mu.Unlock()
	pub, err := self.NewLocalPublisher(self.LocalPublisherConfig{
		Objects:         m,
		Heads:           m,
		Coordinator:     m,
		FenceToken:      defaultToken,
		Intents:         m,
		Revocations:     m,
		Tombstones:      m,
		Retention:       m,
		Leases:          m,
		Quarantine:      m,
		Reclaimer:       m,
		RetentionPolicy: pol,
		Clock:           clock,
	})
	if err != nil {
		t.Fatalf("NewLocalPublisher(withCoordinator): %v", err)
	}
	return pub
}

// ObjectStore + ObjectReclaimer

func (m *memBackingStore) Put(_ context.Context, digest self.Digest, data []byte) error {
	n := m.objPutCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failObjPutAt > 0 && n == m.failObjPutAt {
		return m.failObjPutErr
	}
	if m.corruptObjPutAt > 0 && n == m.corruptObjPutAt {
		m.objects[digest] = slices.Clone(data[:len(data)/2])
		return nil
	}
	m.objects[digest] = slices.Clone(data)
	return nil
}

func (m *memBackingStore) Get(_ context.Context, digest self.Digest) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objects[digest]
	if !ok {
		return nil, self.ErrNotFound
	}
	return slices.Clone(b), nil
}

func (m *memBackingStore) Has(_ context.Context, digest self.Digest) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.objects[digest]
	return ok, nil
}

func (m *memBackingStore) ListObjectDigests(_ context.Context) ([]self.Digest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]self.Digest, 0, len(m.objects))
	for d := range m.objects {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func (m *memBackingStore) DeleteObject(_ context.Context, digest self.Digest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, digest)
	return nil
}

// HeadStore + PartitionLister

func (m *memBackingStore) GetHead(_ context.Context, subject self.Subject, partition string) (self.HeadValue, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failGetHeadErr != nil {
		return self.HeadValue{}, false, m.failGetHeadErr
	}
	h, ok := m.heads[scopeKey(subject, partition)]
	return h, ok, nil
}

func (m *memBackingStore) CompareAndSwapHead(_ context.Context, expected *self.HeadValue, next self.HeadValue) (self.HeadValue, error) {
	m.casCalls.Add(1)
	m.mu.Lock()
	hook := m.casBeforeHook
	m.mu.Unlock()
	if hook != nil {
		hook()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	mode := m.casMode
	injErr := m.casInjectErr
	if m.casOnce {
		m.casMode = ""
		m.casInjectErr = nil
		m.casOnce = false
	}

	switch mode {
	case "pre_err":
		return self.HeadValue{}, injErr
	case "stale_owner":
		return self.HeadValue{}, self.NewError(self.DiagStaleOwner, "injected stale owner", self.ErrStaleOwner)
	}

	k := scopeKey(next.Subject, next.Partition)
	cur, exists := m.heads[k]
	if expected == nil {
		if exists {
			return self.HeadValue{}, self.NewError(self.DiagConflict, "head exists", self.ErrConflict)
		}
	} else {
		if !exists || cur != *expected {
			return self.HeadValue{}, self.NewError(self.DiagConflict, "expected head mismatch", self.ErrConflict)
		}
	}

	m.heads[k] = next
	m.partitions[k] = self.PartitionScope{Subject: next.Subject, Partition: next.Partition}

	switch mode {
	case "lost_ack":
		if injErr == nil {
			injErr = errors.New("simulated lost acknowledgement after durable rename")
		}
		return self.HeadValue{}, injErr
	case "uncertain_dir_sync":
		return self.HeadValue{}, self.NewError(self.DiagOutcomeUncertain, "dir.Sync failed after rename", self.ErrOutcomeUncertain)
	case "mismatch_return":
		wrong := next
		wrong.GenerationID = "wrong-gen-id"
		return wrong, nil
	}
	return next, nil
}

func (m *memBackingStore) ListPartitions(_ context.Context) ([]self.PartitionScope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]self.PartitionScope, 0, len(m.partitions))
	for _, sc := range m.partitions {
		out = append(out, sc)
	}
	return out, nil
}

// SubjectCoordinator

func (m *memBackingStore) CurrentEpoch(_ context.Context, subject self.Subject) (self.Uint64Str, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ep := m.epochs[subject.Key()]
	if ep == 0 {
		ep = 1
		m.epochs[subject.Key()] = ep
	}
	return ep, nil
}

func (m *memBackingStore) AcquirePublishFence(_ context.Context, subject self.Subject, instanceID string, ttl time.Duration) (self.Uint64Str, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ep := m.epochs[subject.Key()] + 1
	tok := fmt.Sprintf("fence-%s-%d", instanceID, ep)
	m.epochs[subject.Key()] = ep
	m.tokens[subject.Key()] = tok
	m.fenceExpires[subject.Key()] = m.clock().UTC().Add(ttl)
	return ep, tok, nil
}

func (m *memBackingStore) ValidatePublishFence(_ context.Context, subject self.Subject, epoch self.Uint64Str, token string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	exp, ok := m.fenceExpires[subject.Key()]
	if !ok || m.epochs[subject.Key()] != epoch || m.tokens[subject.Key()] != token {
		return self.NewError(self.DiagStaleOwner, "fence token invalid or mismatched", self.ErrStaleOwner)
	}
	if !m.clock().UTC().Before(exp) {
		return self.NewError(self.DiagStaleOwner, "fence lease expired", self.ErrStaleOwner)
	}
	return nil
}

// IntentStore

func (m *memBackingStore) PutIntent(_ context.Context, intent self.PublicationIntent) error {
	n := m.intentPutCalls.Add(1)
	m.mu.Lock()
	if m.failPutIntentAt > 0 && n == m.failPutIntentAt {
		err := m.failPutIntent
		m.mu.Unlock()
		return err
	}
	k := scopeKey(intent.Subject, intent.Partition)
	if m.intents[k] == nil {
		m.intents[k] = make(map[string]self.PublicationIntent)
	}
	m.intents[k][intent.OperationID] = intent.Clone()
	hook := m.intentAfterHook
	m.intentAfterHook = nil
	m.mu.Unlock()
	if hook != nil {
		hook()
	}
	return nil
}

func (m *memBackingStore) GetIntent(_ context.Context, subject self.Subject, partition, operationID string) (self.PublicationIntent, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failGetIntentErr != nil {
		return self.PublicationIntent{}, false, m.failGetIntentErr
	}
	if m.omitGetIntentOp != "" && operationID == m.omitGetIntentOp {
		return self.PublicationIntent{}, false, nil
	}
	byOp := m.intents[scopeKey(subject, partition)]
	in, ok := byOp[operationID]
	if !ok {
		return self.PublicationIntent{}, false, nil
	}
	return in.Clone(), true, nil
}

func (m *memBackingStore) ListIntents(_ context.Context, subject self.Subject, partition string) ([]self.PublicationIntent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failListIntentsErr != nil {
		return nil, m.failListIntentsErr
	}
	byOp := m.intents[scopeKey(subject, partition)]
	out := make([]self.PublicationIntent, 0, len(byOp))
	for _, in := range byOp {
		if ov, hasOv := m.overrideListIntent[in.OperationID]; hasOv {
			out = append(out, ov.Clone())
			continue
		}
		out = append(out, in.Clone())
	}
	return out, nil
}

// RevocationStore

func (m *memBackingStore) PutRevocation(_ context.Context, rec self.RevocationRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	sk := rec.Subject.Key()
	m.revocations[sk] = append(m.revocations[sk], rec.Clone())
	return nil
}

func (m *memBackingStore) ListRevocations(_ context.Context, subject self.Subject, partition string) ([]self.RevocationRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []self.RevocationRecord
	for _, r := range m.revocations[subject.Key()] {
		if r.Partition == "" || r.Partition == partition {
			out = append(out, r.Clone())
		}
	}
	return out, nil
}

func (m *memBackingStore) RevocationWatermark(ctx context.Context, subject self.Subject, partition string) (string, error) {
	m.mu.Lock()
	empty := m.forceEmptyRevWM
	m.mu.Unlock()
	if empty {
		return "", nil
	}
	recs, err := m.ListRevocations(ctx, subject, partition)
	if err != nil {
		return "", err
	}
	return self.ComputeRevocationWatermark(recs)
}

// TombstoneStore

func (m *memBackingStore) PutTombstone(_ context.Context, rec self.TombstoneRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(rec.Subject, rec.Partition)
	if m.tombstones[k] == nil {
		m.tombstones[k] = make(map[string]self.TombstoneRecord)
	}
	m.tombstones[k][rec.ID] = rec.Clone()
	return nil
}

func (m *memBackingStore) ListTombstones(_ context.Context, subject self.Subject, partition string) ([]self.TombstoneRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.overrideTombstoneOrder != nil {
		out := make([]self.TombstoneRecord, 0, len(m.overrideTombstoneOrder))
		for _, ts := range m.overrideTombstoneOrder {
			if ts.Subject.Equal(subject) && (ts.Partition == "" || ts.Partition == partition) {
				out = append(out, ts.Clone())
			}
		}
		return out, nil
	}
	var out []self.TombstoneRecord
	for _, k := range []string{scopeKey(subject, ""), scopeKey(subject, partition)} {
		for _, ts := range m.tombstones[k] {
			out = append(out, ts.Clone())
		}
	}
	return out, nil
}

func (m *memBackingStore) DeleteTombstone(_ context.Context, subject self.Subject, partition, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tombstones[scopeKey(subject, partition)], id)
	delete(m.tombstones[scopeKey(subject, "")], id)
	return nil
}

// RetentionStore

func (m *memBackingStore) RecordGeneration(_ context.Context, rec self.RetainedGeneration) error {
	n := m.recordGenCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failRecordGenAt > 0 && n == m.failRecordGenAt {
		return m.failRecordGen
	}
	k := scopeKey(rec.Subject, rec.Partition)
	if m.retained[k] == nil {
		m.retained[k] = make(map[string]self.RetainedGeneration)
	}
	m.retained[k][rec.GenerationID] = rec.Clone()
	m.partitions[k] = self.PartitionScope{Subject: rec.Subject, Partition: rec.Partition}
	return nil
}

func (m *memBackingStore) GetGenerationRecord(_ context.Context, subject self.Subject, partition, generationID string) (self.RetainedGeneration, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.retained[scopeKey(subject, partition)][generationID]
	if !ok {
		return self.RetainedGeneration{}, false, nil
	}
	return rec.Clone(), true, nil
}

func (m *memBackingStore) ListGenerations(_ context.Context, subject self.Subject, partition string) ([]self.RetainedGeneration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byID := m.retained[scopeKey(subject, partition)]
	out := make([]self.RetainedGeneration, 0, len(byID))
	for _, rec := range byID {
		if m.omitListGenID != "" && rec.GenerationID == m.omitListGenID {
			continue
		}
		if ov, hasOv := m.overrideListGen[rec.GenerationID]; hasOv {
			out = append(out, ov.Clone())
			continue
		}
		out = append(out, rec.Clone())
	}
	return out, nil
}

func (m *memBackingStore) DeleteGenerationRecord(_ context.Context, subject self.Subject, partition, generationID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.retained[scopeKey(subject, partition)], generationID)
	return nil
}

// LeaseTracker

func (m *memBackingStore) AcquireLease(_ context.Context, lease self.ReaderLease) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(lease.Subject, lease.Partition)
	if m.leases[k] == nil {
		m.leases[k] = make(map[string]self.ReaderLease)
	}
	m.leases[k][lease.LeaseID] = lease.Clone()
	return nil
}

func (m *memBackingStore) ReleaseLease(_ context.Context, subject self.Subject, partition, leaseID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.leases[scopeKey(subject, partition)], leaseID)
	return nil
}

func (m *memBackingStore) ListActiveLeases(_ context.Context, subject self.Subject, partition string, asOf time.Time) ([]self.ReaderLease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failListLeases != nil {
		return nil, m.failListLeases
	}
	var out []self.ReaderLease
	for _, l := range m.leases[scopeKey(subject, partition)] {
		if l.ActiveAt(asOf) {
			out = append(out, l.Clone())
		}
	}
	return out, nil
}

// QuarantineStore

func (m *memBackingStore) PutQuarantine(_ context.Context, rec self.QuarantineRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(rec.Subject, rec.Partition)
	if m.quarantines[k] == nil {
		m.quarantines[k] = make(map[string]self.QuarantineRecord)
	}
	m.quarantines[k][rec.ID] = rec.Clone()
	return nil
}

func (m *memBackingStore) ListQuarantines(_ context.Context, subject self.Subject, partition string) ([]self.QuarantineRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byID := m.quarantines[scopeKey(subject, partition)]
	out := make([]self.QuarantineRecord, 0, len(byID))
	for _, q := range byID {
		out = append(out, q.Clone())
	}
	return out, nil
}

func (m *memBackingStore) ClearQuarantine(_ context.Context, subject self.Subject, partition, id string, clearedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(subject, partition)
	q, ok := m.quarantines[k][id]
	if !ok {
		return self.ErrNotFound
	}
	t := clearedAt.UTC()
	q.Cleared = true
	q.ClearedAt = &t
	m.quarantines[k][id] = q
	return nil
}

// Direct raw store helpers for corruption & fault tests.

func (m *memBackingStore) tamperObject(digest self.Digest, raw []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[digest] = slices.Clone(raw)
}

func (m *memBackingStore) deleteRawObject(digest self.Digest) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, digest)
}

func (m *memBackingStore) deleteHead(subject self.Subject, partition string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.heads, scopeKey(subject, partition))
}

func (m *memBackingStore) setRawHead(head self.HeadValue) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(head.Subject, head.Partition)
	m.heads[k] = head
	m.partitions[k] = self.PartitionScope{Subject: head.Subject, Partition: head.Partition}
}

func (m *memBackingStore) setRawRetained(subject self.Subject, partition, lookupKey string, rec self.RetainedGeneration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(subject, partition)
	if m.retained[k] == nil {
		m.retained[k] = make(map[string]self.RetainedGeneration)
	}
	m.retained[k][lookupKey] = rec.Clone()
}

func (m *memBackingStore) setRawIntent(subject self.Subject, partition, lookupOpID string, intent self.PublicationIntent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(subject, partition)
	if m.intents[k] == nil {
		m.intents[k] = make(map[string]self.PublicationIntent)
	}
	m.intents[k][lookupOpID] = intent.Clone()
}

func (m *memBackingStore) deleteIntent(subject self.Subject, partition, operationID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.intents[scopeKey(subject, partition)], operationID)
}

func (m *memBackingStore) injectRawRevocation(subject self.Subject, rec self.RevocationRecord) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.revocations[subject.Key()] = append(m.revocations[subject.Key()], rec.Clone())
}

func (m *memBackingStore) injectRawTombstone(subject self.Subject, partition string, rec self.TombstoneRecord) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(subject, partition)
	if m.tombstones[k] == nil {
		m.tombstones[k] = make(map[string]self.TombstoneRecord)
	}
	m.tombstones[k][rec.ID] = rec.Clone()
}

func (m *memBackingStore) injectRawQuarantine(subject self.Subject, partition string, rec self.QuarantineRecord) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scopeKey(subject, partition)
	if m.quarantines[k] == nil {
		m.quarantines[k] = make(map[string]self.QuarantineRecord)
	}
	m.quarantines[k][rec.ID] = rec.Clone()
}

// -----------------------------------------------------------------------------
// Synthetic fixture builders (demo / ada-01 / operator-01 / alpha / cfg-a / cfg-b)
// -----------------------------------------------------------------------------

func storeTestClock(base time.Time) (func() time.Time, func(d time.Duration)) {
	var mu sync.Mutex
	cur := base.UTC()
	return func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return cur
		}, func(d time.Duration) {
			mu.Lock()
			defer mu.Unlock()
			cur = cur.Add(d)
		}
}

func storeTestPrimary(now time.Time, cfgID string) self.Incarnation {
	aud := testAudience()
	return self.Incarnation{
		Schema:     self.SchemaVersion,
		Subject:    aud.SubjectID(),
		InstanceID: "i-41",
		Role:       self.IncarnationRolePrimary,
		ConfigRef:  self.ConfigRef{ID: cfgID},
		StartedAt:  now.UTC(),
	}
}

type stagedCandidateOpts struct {
	aud              self.Audience
	seq              self.Uint64Str
	genID            string
	parentID         string
	opID             string
	cfgID            string
	policyRev        string
	disclosureRev    string
	revWM            string
	asOf             time.Time
	includeOptional  bool
	sharedIdentity   bool
	uniqueTag        string
	blockingConflict bool
}

func stageSyntheticCandidate(t *testing.T, ctx context.Context, pub *self.LocalPublisher, opts stagedCandidateOpts) self.Generation {
	t.Helper()
	if opts.aud.Tenant == "" {
		opts.aud = testAudience()
	}
	if opts.cfgID == "" {
		opts.cfgID = "cfg-a"
	}
	if opts.policyRev == "" {
		opts.policyRev = "policy-1"
	}
	if opts.disclosureRev == "" {
		opts.disclosureRev = "disc-1"
	}
	if opts.revWM == "" {
		wm, err := self.ComputeRevocationWatermark(nil)
		if err != nil {
			t.Fatalf("empty watermark: %v", err)
		}
		opts.revWM = wm
	}
	if opts.uniqueTag == "" {
		opts.uniqueTag = opts.genID
	}

	subject := opts.aud.SubjectID()
	partition := opts.aud.PartitionKey()

	pins := []self.SourcePin{{
		SourceID: "builds", Placement: "main", Lineage: "lin-1",
		Role: "primary", Schema: "build/v1", Boundary: "seq:18",
		Revision: "r18", Digest: testDigest("builds-" + opts.uniqueTag),
		Required: true, Coverage: self.CoverageComplete,
	}}
	coverage := []self.SourceCoverage{{SourceID: "builds", Required: true, Status: self.CoverageComplete}}
	if opts.includeOptional {
		pins = append(pins, self.SourcePin{
			SourceID: "statements", Placement: "main", Lineage: "lin-2",
			Role: "primary", Schema: "stmt/v1", Boundary: "seq:1",
			Revision: "r1", Digest: testDigest("statements-" + opts.uniqueTag),
			Required: false, Coverage: self.CoverageComplete,
		})
		coverage = append(coverage, self.SourceCoverage{SourceID: "statements", Required: false, Status: self.CoverageComplete})
	}

	var facets [self.FacetCount]self.FacetRef
	for i, kind := range self.AllFacetKinds() {
		tag := opts.uniqueTag
		if opts.sharedIdentity && kind == self.FacetIdentity {
			tag = "shared-identity-v1"
		}
		deps := []string{"builds"}
		if opts.includeOptional && kind == self.FacetKnowledge {
			deps = []string{"builds", "statements"}
		}
		rawBody := []byte(fmt.Sprintf(`{"facet":%q,"tag":%q}`, string(kind), tag))
		logicalDig := self.DigestBytes(rawBody)
		payload := self.FacetPayload{
			Schema:            self.SchemaVersion,
			Kind:              kind,
			Subject:           subject,
			Partition:         partition,
			LogicalDigest:     logicalDig,
			CanonicalJSON:     rawBody,
			InputDependencies: deps,
		}
		objDigest, err := pub.StageFacetPayload(ctx, payload)
		if err != nil {
			t.Fatalf("StageFacetPayload(%s): %v", kind, err)
		}
		facets[i] = self.FacetRef{
			Kind:              kind,
			Schema:            self.SchemaVersion,
			LogicalDigest:     logicalDig,
			ObjectRef:         self.Ref{ID: "facet-" + string(kind) + "-" + tag, Revision: "r1", Digest: objDigest},
			InputDependencies: deps,
		}
	}

	srcIdxRaw := []byte(fmt.Sprintf(`{"sources":["builds"],"tag":%q}`, opts.uniqueTag))
	srcIdxDigest, err := pub.StageObject(ctx, srcIdxRaw)
	if err != nil {
		t.Fatalf("StageObject(sourceIndex): %v", err)
	}

	conflicts := []self.Conflict{}
	if opts.blockingConflict {
		conflicts = append(conflicts, self.Conflict{
			ID: "conf-block-1", Kind: "placement_fork", SourceID: "builds",
			Refs: []self.Ref{{ID: "b1", Revision: "r1", Digest: testDigest("b1")}}, Blocking: true, Reason: "fork detected",
		})
	}

	cut := self.Cut{
		Subject:                subject,
		Partition:              partition,
		ApprovedManifestDigest: testDigest("manifest-" + opts.policyRev),
		MemoryPin:              "pin-" + opts.uniqueTag,
		PolicyRevision:         opts.policyRev,
		DisclosureRevision:     opts.disclosureRev,
		ConfigRef:              self.ConfigRef{ID: opts.cfgID},
		AsOf:                   opts.asOf.UTC(),
		SourcePins:             pins,
		RevocationWatermark:    opts.revWM,
	}
	logicalDigest := testDigest("logical-" + opts.uniqueTag + "-" + opts.policyRev + "-" + opts.cfgID)
	gen := self.Generation{
		Schema:               self.SchemaVersion,
		Subject:              subject,
		Partition:            partition,
		Sequence:             opts.seq,
		GenerationID:         opts.genID,
		ParentID:             opts.parentID,
		LogicalDigest:        logicalDigest,
		Cut:                  cut,
		Facets:               facets,
		Coverage:             coverage,
		Conflicts:            conflicts,
		SourceIndexRef:       self.Ref{ID: "srcidx-" + opts.uniqueTag, Revision: "r1", Digest: srcIdxDigest},
		EvaluatorVersion:     "eval-v1",
		PublicationOperation: opts.opID,
	}
	_, pubDigest, err := self.ComputeGenerationPublicationIdentity(gen)
	if err != nil {
		t.Fatalf("ComputeGenerationPublicationIdentity: %v", err)
	}
	gen.PublicationDigest = pubDigest
	return gen
}

func assertDiagCode(t *testing.T, err error, want self.DiagnosticCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with diagnostic %q, got nil", want)
	}
	var se *self.SuiError
	if !errors.As(err, &se) {
		t.Fatalf("expected *self.SuiError(%q), got %T: %v", want, err, err)
	}
	if se.Code != want {
		t.Fatalf("diagnostic code = %q, want %q (err=%v)", se.Code, want, err)
	}
}

// -----------------------------------------------------------------------------
// Tests: Port contracts, read-only isolation, and policy fail-closed guards
// -----------------------------------------------------------------------------

func TestStorePortValidationAndReadOnlySeparation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	clk, _ := storeTestClock(now)
	store := newMemBackingStore()
	pol := self.DefaultRetentionPolicy()

	// Constructor validation.
	if _, err := self.NewLocalPublisher(self.LocalPublisherConfig{Heads: store}); err == nil {
		t.Fatal("expected error when ObjectStore is nil")
	}
	if _, err := self.NewLocalPublisher(self.LocalPublisherConfig{Objects: store}); err == nil {
		t.Fatal("expected error when HeadStore is nil")
	}
	badPol := self.RetentionPolicy{Schema: self.SchemaVersion, RetentionPeriod: 0, MaxVersions: 1}
	if _, err := self.NewLocalPublisher(self.LocalPublisherConfig{Objects: store, Heads: store, RetentionPolicy: &badPol}); err == nil {
		t.Fatal("expected error for invalid RetentionPolicy")
	}

	// No retention policy => Publish and RunGC must fail closed (protocol.md).
	noPolPub := store.reopen(t, clk, nil)
	gen1 := stageSyntheticCandidate(t, ctx, noPolPub, stagedCandidateOpts{seq: 1, genID: "gen-1", opID: "op-1", asOf: now})
	if _, err := noPolPub.Publish(ctx, storeTestPrimary(now, "cfg-a"), 1, nil, gen1); err == nil {
		t.Fatal("Publish succeeded without RetentionPolicy")
	} else {
		assertDiagCode(t, err, self.DiagIncompatible)
	}
	if _, err := noPolPub.RunGC(ctx, gen1.Subject, gen1.Partition, now); err == nil {
		t.Fatal("RunGC succeeded without RetentionPolicy")
	} else {
		assertDiagCode(t, err, self.DiagIncompatible)
	}

	// ReadOnly() wrapper must not be type-assertable back to Publisher.
	pub := store.reopen(t, clk, &pol)
	ro := pub.ReadOnly()
	if _, ok := any(ro).(self.Publisher); ok {
		t.Fatal("ReadOnly GenerationReader must never implement self.Publisher")
	}
	if _, ok := any(ro).(*self.LocalPublisher); ok {
		t.Fatal("ReadOnly GenerationReader must never be type-assertable to *LocalPublisher")
	}

	// Non-primary roles cannot attempt publication (C02).
	for _, role := range []self.IncarnationRole{self.IncarnationRoleStandby, self.IncarnationRoleDelegated, self.IncarnationRoleSpeculative} {
		inc := storeTestPrimary(now, "cfg-a")
		inc.Role = role
		_, err := pub.Publish(ctx, inc, 1, nil, gen1)
		assertDiagCode(t, err, self.DiagStaleOwner)
	}

	// Blocking conflict blocks publication.
	conflictGen := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-conf", opID: "op-conf", asOf: now, blockingConflict: true})
	if _, err := pub.Publish(ctx, storeTestPrimary(now, "cfg-a"), 1, nil, conflictGen); err == nil {
		t.Fatal("Publish accepted candidate with blocking conflict")
	} else {
		assertDiagCode(t, err, self.DiagConflict)
	}

	// ScratchQuotaBytes enforced.
	tinyPol := self.RetentionPolicy{Schema: self.SchemaVersion, RetentionPeriod: time.Hour, MaxVersions: 4, ScratchQuotaBytes: 32}
	tinyPub := store.reopen(t, clk, &tinyPol)
	if _, err := tinyPub.Publish(ctx, storeTestPrimary(now, "cfg-a"), 1, nil, gen1); err == nil {
		t.Fatal("Publish exceeded ScratchQuotaBytes")
	} else {
		assertDiagCode(t, err, self.DiagBudgetExceeded)
	}

	// Enum JSON strict validation for store enums.
	var is self.IntentState
	if err := json.Unmarshal([]byte(`"bogus"`), &is); err == nil {
		t.Fatal("IntentState accepted invalid enum")
	}
	var tk self.TombstoneKind
	if err := json.Unmarshal([]byte(`"bogus"`), &tk); err == nil {
		t.Fatal("TombstoneKind accepted invalid enum")
	}
	var qk self.QuarantineKind
	if err := json.Unmarshal([]byte(`"bogus"`), &qk); err == nil {
		t.Fatal("QuarantineKind accepted invalid enum")
	}
}

// -----------------------------------------------------------------------------
// Tests: C03 — Canonical encoding, digest pinning & distinct publication identity
// -----------------------------------------------------------------------------

func TestC03PublicationIdentityAndCanonicalDeterminism(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	clk, _ := storeTestClock(now)
	store := newMemBackingStore()
	pol := self.DefaultRetentionPolicy()
	pub := store.reopen(t, clk, &pol)

	// Required SourcePin with non-complete coverage is rejected fail-closed.
	badPinGen := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-badpin", opID: "op-badpin", asOf: now})
	badPinGen.Cut.SourcePins[0].Coverage = self.CoverageStale
	badPinGen.PublicationDigest = ""
	if _, err := pub.Publish(ctx, storeTestPrimary(now, "cfg-a"), 1, nil, badPinGen); err == nil {
		t.Fatal("Publish accepted required sourcePin with non-complete coverage")
	} else {
		assertDiagCode(t, err, self.DiagIncompleteHistory)
	}

	// StageObject RFC 8785 UTF-16 code unit ordering: U+1F600 (0xD83D 0xDE00) sorts BEFORE U+E000 (0xE000)!
	utf16Dig, err := pub.StageObject(ctx, []byte("{\"\\uE000\":1,\"\U0001F600\":2}"))
	if err != nil {
		t.Fatalf("StageObject UTF-16: %v", err)
	}
	utf16Raw, _ := store.Get(ctx, utf16Dig)
	if string(utf16Raw) != "{\"\U0001F600\":2,\"\uE000\":1}" {
		t.Fatalf("UTF-16 key sort mismatch: got %q", string(utf16Raw))
	}

	// StageObject canonicalizes pretty/unsorted keys identically.
	d1, err := pub.StageObject(ctx, []byte(`{ "b": 2, "a": [1, 2], "c": "<ok&good>" }`))
	if err != nil {
		t.Fatalf("StageObject pretty: %v", err)
	}
	d2, err := pub.StageObject(ctx, []byte(`{"a":[1,2],"b":2,"c":"<ok&good>"}`))
	if err != nil {
		t.Fatalf("StageObject compact: %v", err)
	}
	if d1 != d2 {
		t.Fatalf("canonical digest mismatch: %s != %s", d1, d2)
	}
	raw, err := store.Get(ctx, d1)
	if err != nil {
		t.Fatalf("store.Get: %v", err)
	}
	if string(raw) != `{"a":[1,2],"b":2,"c":"<ok&good>"}` {
		t.Fatalf("unexpected RFC 8785 bytes: %s", string(raw))
	}

	// Reject non-integer floats, duplicate keys, trailing garbage, invalid UTF-8.
	for _, bad := range [][]byte{
		[]byte(`{"x":1.5}`),
		[]byte(`{"a":1,"a":2}`),
		[]byte(`{"a":1}{"b":2}`),
		{0xff, 0xfe},
		[]byte(``),
	} {
		if _, err := pub.StageObject(ctx, bad); err == nil {
			t.Fatalf("StageObject accepted invalid JSON %q", string(bad))
		}
	}

	// Deterministic RFC 8785 cut & publication identity across SourcePin order and timezone offset.
	genA := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
		seq: 2, genID: "gen-2", parentID: "gen-1", opID: "op-2", asOf: now, includeOptional: true,
	})
	cutDigA, pubDigA, err := self.ComputeGenerationPublicationIdentity(genA)
	if err != nil {
		t.Fatalf("ComputeGenerationPublicationIdentity(A): %v", err)
	}
	if err := cutDigA.Validate(); err != nil {
		t.Fatalf("invalid cutDigest: %v", err)
	}
	if err := pubDigA.Validate(); err != nil {
		t.Fatalf("invalid publicationDigest: %v", err)
	}
	if cutDigA == pubDigA || pubDigA == genA.LogicalDigest {
		t.Fatalf("domain-separated digests must stay distinct: cut=%s pub=%s logical=%s", cutDigA, pubDigA, genA.LogicalDigest)
	}

	// Shuffle SourcePins + non-UTC timezone for same UTC instant -> IDENTICAL digests!
	genShuffled := genA.Clone()
	slices.Reverse(genShuffled.Cut.SourcePins)
	genShuffled.Cut.AsOf = now.In(time.FixedZone("EST", -5*3600))
	cutDigS, pubDigS, err := self.ComputeGenerationPublicationIdentity(genShuffled)
	if err != nil {
		t.Fatalf("ComputeGenerationPublicationIdentity(shuffled): %v", err)
	}
	if cutDigS != cutDigA || pubDigS != pubDigA {
		t.Fatalf("order/timezone perturbed digests: cut=(%s vs %s) pub=(%s vs %s)", cutDigS, cutDigA, pubDigS, pubDigA)
	}

	// C03: Distinct parent, sequence, disclosure epoch, or operationID -> distinct publication identity even with identical LogicalDigest.
	genDiffParent := genA.Clone()
	genDiffParent.ParentID = "gen-1-alt"
	_, pubDiffParent, _ := self.ComputeGenerationPublicationIdentity(genDiffParent)
	if pubDiffParent == pubDigA {
		t.Fatal("different parentId produced identical publicationDigest")
	}

	genDiffSeq := genA.Clone()
	genDiffSeq.Sequence = 3
	_, pubDiffSeq, _ := self.ComputeGenerationPublicationIdentity(genDiffSeq)
	if pubDiffSeq == pubDigA {
		t.Fatal("different sequence produced identical publicationDigest")
	}

	genDiffDisc := genA.Clone()
	genDiffDisc.Cut.DisclosureRevision = "disc-2"
	_, pubDiffDisc, _ := self.ComputeGenerationPublicationIdentity(genDiffDisc)
	if pubDiffDisc == pubDigA {
		t.Fatal("different disclosureRevision produced identical publicationDigest")
	}

	genDiffOp := genA.Clone()
	genDiffOp.PublicationOperation = "op-2-retry"
	_, pubDiffOp, _ := self.ComputeGenerationPublicationIdentity(genDiffOp)
	if pubDiffOp == pubDigA {
		t.Fatal("different operationId produced identical publicationDigest")
	}

	// Forged publicationDigest rejected on Publish.
	forged := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-forged", opID: "op-forged", asOf: now})
	forged.PublicationDigest = testDigest("forged-pub-digest")
	if _, err := pub.Publish(ctx, storeTestPrimary(now, "cfg-a"), 1, nil, forged); err == nil {
		t.Fatal("Publish accepted mismatched PublicationDigest")
	} else {
		assertDiagCode(t, err, self.DiagConflict)
	}
}

// -----------------------------------------------------------------------------
// Tests: C18 — Expected-parent CAS race, broken parents & mid-build fence expiry
// -----------------------------------------------------------------------------

func TestC18ExpectedParentCASRaceBrokenParentsAndFenceExpiry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	clk, advance := storeTestClock(now)
	store := newMemBackingStore()
	pol := self.DefaultRetentionPolicy()
	pubA := store.reopenWithCoordinator(t, clk, &pol, "")
	pubB := store.reopenWithCoordinator(t, clk, &pol, "")

	inc := storeTestPrimary(now, "cfg-a")
	epoch, tok, err := store.AcquirePublishFence(ctx, inc.Subject, inc.InstanceID, time.Minute)
	if err != nil {
		t.Fatalf("AcquirePublishFence: %v", err)
	}

	// Missing fence token when SubjectCoordinator is configured must fail closed!
	genNoTok := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 1, genID: "gen-notok", opID: "op-notok", asOf: now})
	if _, err := pubA.Publish(ctx, inc, epoch, nil, genNoTok); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("expected ErrStaleOwner when Coordinator is configured and token is empty, got %v", err)
	}

	// Reject broken/missing parents before any head exists.
	genNoParent := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: "gen-missing", opID: "op-orphan", asOf: now})
	fakeExpected := self.HeadValue{
		Schema: self.SchemaVersion, Subject: genNoParent.Subject, Partition: genNoParent.Partition,
		GenerationID: "gen-missing", Sequence: 1, LogicalDigest: testDigest("missing"),
		OwnerEpoch: epoch, PublicationOperation: "op-0",
	}
	if _, err := pubA.PublishWithFence(ctx, inc, epoch, tok, &fakeExpected, genNoParent); !errors.Is(err, self.ErrBrokenParent) {
		t.Fatalf("expected ErrBrokenParent for missing parent head, got %v", err)
	}

	// Publish seq 1 cleanly.
	gen1 := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 1, genID: "gen-1", opID: "op-1", asOf: now})
	head1, err := pubA.PublishWithFence(ctx, inc, epoch, tok, nil, gen1)
	if err != nil {
		t.Fatalf("publish gen-1: %v", err)
	}

	// Reject sequence decrement, repeat, skip, and wrong parentId.
	badSeq := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 3, genID: "gen-skip", parentID: "gen-1", opID: "op-skip", asOf: now})
	if _, err := pubA.PublishWithFence(ctx, inc, epoch, tok, &head1, badSeq); err == nil {
		t.Fatal("expected error for skipped sequence")
	} else {
		assertDiagCode(t, err, self.DiagConflict)
	}
	badParent := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 2, genID: "gen-badp", parentID: "gen-other", opID: "op-badp", asOf: now})
	if _, err := pubA.PublishWithFence(ctx, inc, epoch, tok, &head1, badParent); !errors.Is(err, self.ErrBrokenParent) {
		t.Fatalf("expected ErrBrokenParent for mismatched parentId, got %v", err)
	}

	// Concurrent race from parent head1 with explicit barrier (no sleep!).
	candA := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 2, genID: "gen-2a", parentID: head1.GenerationID, opID: "op-2a", asOf: now, uniqueTag: "branch-a"})
	candB := stageSyntheticCandidate(t, ctx, pubB, stagedCandidateOpts{seq: 2, genID: "gen-2b", parentID: head1.GenerationID, opID: "op-2b", asOf: now, uniqueTag: "branch-b"})

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, 2)
	heads := make([]self.HeadValue, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		heads[0], errs[0] = pubA.PublishWithFence(ctx, inc, epoch, tok, &head1, candA)
	}()
	go func() {
		defer wg.Done()
		<-start
		heads[1], errs[1] = pubB.PublishWithFence(ctx, inc, epoch, tok, &head1, candB)
	}()
	close(start)
	wg.Wait()

	successes := 0
	var winner self.HeadValue
	for i := range 2 {
		if errs[i] == nil {
			successes++
			winner = heads[i]
		} else {
			assertDiagCode(t, errs[i], self.DiagConflict)
		}
	}
	if successes != 1 {
		t.Fatalf("expected exactly 1 race winner, got %d (errs=%v)", successes, errs)
	}
	loadedHead, loadedGen, ok, err := pubA.ReadOnly().LoadHeadGeneration(ctx, inc.Subject, candA.Partition)
	if err != nil || !ok {
		t.Fatalf("LoadHeadGeneration after race: ok=%v err=%v", ok, err)
	}
	if loadedHead != winner || loadedGen.GenerationID != winner.GenerationID {
		t.Fatalf("loaded head %+v != winner %+v", loadedHead, winner)
	}

	// Mid-build TTL fence expiry (even without any epoch bump!): initial check passes,
	// intent is written, then clock advances past TTL right before Step 7 pre-CAS fence re-check!
	cand3 := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 3, genID: "gen-3", parentID: winner.GenerationID, opID: "op-3-stale", asOf: now})
	casBeforeMidBuild := store.casCalls.Load()
	store.mu.Lock()
	store.intentAfterHook = func() {
		advance(2 * time.Minute) // expires 1-minute fence TTL without changing CurrentEpoch!
	}
	store.mu.Unlock()
	if _, err := pubA.PublishWithFence(ctx, inc, epoch, tok, &winner, cand3); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("expected ErrStaleOwner on mid-build TTL fence expiry, got %v", err)
	}
	if store.casCalls.Load() != casBeforeMidBuild {
		t.Fatal("CompareAndSwapHead must not be called after mid-build TTL fence expiry")
	}
	if in, ok, _ := store.GetIntent(ctx, inc.Subject, cand3.Partition, "op-3-stale"); !ok || in.State != self.IntentAborted {
		t.Fatalf("expected aborted intent after mid-build fence expiry, got ok=%v state=%q", ok, in.State)
	}
	// Acquire a fresh fence epoch and verify publish succeeds cleanly with same operationID after proven absence.
	newEpoch, newTok, err := store.AcquirePublishFence(ctx, inc.Subject, "i-42", time.Minute)
	if err != nil {
		t.Fatalf("AcquirePublishFence new primary: %v", err)
	}
	inc2, err := inc.Restart("i-42", clk())
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	head3, err := pubA.PublishWithFence(ctx, inc2, newEpoch, newTok, &winner, cand3)
	if err != nil {
		t.Fatalf("publish with new owner epoch: %v", err)
	}
	if head3.Sequence != 3 || head3.OwnerEpoch != newEpoch {
		t.Fatalf("unexpected head3: %+v", head3)
	}

	// Unstaged facet object rejects Publish with DiagIncompleteHistory WITHOUT quarantining the partition.
	candMissing := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 4, genID: "gen-4-unstaged", parentID: head3.GenerationID, opID: "op-4-unstaged", asOf: now})
	unstagedFacet, _ := candMissing.Facet(self.FacetDevelopment)
	store.deleteRawObject(unstagedFacet.ObjectRef.Digest)
	if _, err := pubA.PublishWithFence(ctx, inc2, newEpoch, newTok, &head3, candMissing); err == nil {
		t.Fatal("expected Publish to reject missing staged facet object")
	} else {
		assertDiagCode(t, err, self.DiagIncompleteHistory)
	}
	if qs, _ := store.ListQuarantines(ctx, inc2.Subject, candMissing.Partition); len(qs) != 0 {
		t.Fatalf("unstaged candidate must not quarantine healthy partition, got %+v", qs)
	}

	// Corrupt parent manifest blocks child publish and quarantines.
	rec3, ok, _ := store.GetGenerationRecord(ctx, inc2.Subject, cand3.Partition, head3.GenerationID)
	if !ok {
		t.Fatal("missing gen-3 retention record")
	}
	store.tamperObject(rec3.ManifestDigest, []byte(`{"truncated":`))
	cand4 := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{seq: 4, genID: "gen-4", parentID: head3.GenerationID, opID: "op-4", asOf: now})
	if _, err := pubA.PublishWithFence(ctx, inc2, newEpoch, newTok, &head3, cand4); !errors.Is(err, self.ErrBrokenParent) {
		t.Fatalf("expected ErrBrokenParent on corrupt parent manifest, got %v", err)
	}
}

// -----------------------------------------------------------------------------
// Tests: C18 — Crash/fault injection before/after every step + reconciliation
// -----------------------------------------------------------------------------

func TestC18CrashBeforeAfterEveryStepAndReconciliation(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	pol := self.DefaultRetentionPolicy()

	setupBase := func(t *testing.T) (*memBackingStore, *self.LocalPublisher, self.Incarnation, self.HeadValue) {
		t.Helper()
		ctx := context.Background()
		clk, _ := storeTestClock(now)
		store := newMemBackingStore()
		pub := store.reopen(t, clk, &pol)
		inc := storeTestPrimary(now, "cfg-a")
		gen1 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-1", opID: "op-1", asOf: now})
		h1, err := pub.Publish(ctx, inc, 1, nil, gen1)
		if err != nil {
			t.Fatalf("seed gen-1: %v", err)
		}
		return store, pub, inc, h1
	}

	t.Run("crash_during_manifest_put_leaves_old_head_intact", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", asOf: now})
		store.failObjPutAt = store.objPutCalls.Load() + 1
		store.failObjPutErr = errors.New("disk full during manifest put")
		if _, err := pub.Publish(ctx, inc, 1, &h1, cand2); err == nil {
			t.Fatal("expected manifest put failure")
		}
		h, g, ok, err := pub.LoadHeadGeneration(ctx, inc.Subject, h1.Partition)
		if err != nil || !ok || h != h1 || g.GenerationID != "gen-1" {
			t.Fatalf("old head damaged after manifest put crash: ok=%v h=%+v err=%v", ok, h, err)
		}
	})

	t.Run("truncated_manifest_readback_quarantines_before_cas", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", asOf: now})
		casBefore := store.casCalls.Load()
		store.corruptObjPutAt = store.objPutCalls.Load() + 1
		_, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		assertDiagCode(t, err, self.DiagCorrupt)
		if store.casCalls.Load() != casBefore {
			t.Fatal("CompareAndSwapHead must not run after corrupt manifest read-back")
		}
		qs, _ := store.ListQuarantines(ctx, inc.Subject, h1.Partition)
		if len(qs) == 0 || qs[0].Kind != self.QuarantineCorruptManifest {
			t.Fatalf("expected QuarantineCorruptManifest, got %+v", qs)
		}
	})

	t.Run("crash_before_intent_put_never_calls_cas", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", asOf: now})
		casBefore := store.casCalls.Load()
		store.failPutIntentAt = store.intentPutCalls.Load() + 1
		store.failPutIntent = errors.New("crash writing intent")
		_, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		assertDiagCode(t, err, self.DiagUnavailable)
		if store.casCalls.Load() != casBefore {
			t.Fatal("CompareAndSwapHead must not run when durable intent write fails")
		}
		// Reopen and verify old head intact and orphaned staged manifest is reclaimable by GC.
		clk, _ := storeTestClock(now)
		pub2 := store.reopen(t, clk, &pol)
		rep, err := pub2.RunGC(ctx, inc.Subject, h1.Partition, now)
		if err != nil {
			t.Fatalf("RunGC: %v", err)
		}
		if len(rep.ObjectsReclaimed) == 0 {
			t.Fatal("expected orphaned staged objects from crashed publish to be reclaimed")
		}
	})

	t.Run("failed_rename_before_head_commit_is_proven_absent_and_retry_eligible", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", asOf: now})
		store.casMode = "pre_err"
		store.casInjectErr = errors.New("rename failed before visibility")
		store.casOnce = true
		_, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		assertDiagCode(t, err, self.DiagUnavailable)
		in, ok, _ := store.GetIntent(ctx, inc.Subject, h1.Partition, "op-2")
		if !ok || in.State != self.IntentAborted {
			t.Fatalf("expected aborted intent after proven absence, got ok=%v state=%q", ok, in.State)
		}
		// Retry with the exact same operationID & binding succeeds cleanly.
		h2, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		if err != nil || h2.GenerationID != "gen-2" || h2.Sequence != 2 {
			t.Fatalf("retry after proven absence failed: h2=%+v err=%v", h2, err)
		}
	})

	t.Run("crash_after_head_commit_before_retention_index_heals_on_reopen", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", asOf: now})
		store.failRecordGenAt = store.recordGenCalls.Load() + 1
		store.failRecordGen = errors.New("crash after head CAS before retention write")
		if _, err := pub.Publish(ctx, inc, 1, &h1, cand2); err == nil {
			t.Fatal("expected error when post-CAS retention write crashed")
		}
		// Reopen fresh publisher: reader MUST see complete committed gen-2 via intent fallback!
		clk, _ := storeTestClock(now)
		pub2 := store.reopen(t, clk, &pol)
		h, g, ok, err := pub2.LoadHeadGeneration(ctx, inc.Subject, h1.Partition)
		if err != nil || !ok || h.GenerationID != "gen-2" || g.GenerationID != "gen-2" {
			t.Fatalf("reopened reader failed to see committed successor: ok=%v h=%+v err=%v", ok, h, err)
		}
		// ReconcilePending proves commit, heals RetentionStore, and marks intent committed.
		results, err := pub2.ReconcilePending(ctx, inc.Subject, h1.Partition)
		if err != nil || len(results) != 1 || results[0].Outcome != self.ReconcileCommitted {
			t.Fatalf("ReconcilePending = %+v, err=%v", results, err)
		}
		if _, ok, _ := store.GetGenerationRecord(ctx, inc.Subject, h1.Partition, "gen-2"); !ok {
			t.Fatal("expected ReconcilePending to heal missing RetentionStore record")
		}
	})

	t.Run("lost_ack_reconciles_to_success_and_idempotent_retry_never_double_publishes", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2-lostack", asOf: now})
		store.casMode = "lost_ack"
		store.casOnce = true

		h2, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		if err != nil || h2.GenerationID != "gen-2" {
			t.Fatalf("lost ack should reconcile to committed success: h2=%+v err=%v", h2, err)
		}
		casAfterFirst := store.casCalls.Load()

		// Reopen and retry same operationID + binding -> idempotent success, ZERO extra CAS calls!
		clk, _ := storeTestClock(now)
		pub2 := store.reopen(t, clk, &pol)
		h2Retry, err := pub2.Publish(ctx, inc, 1, &h1, cand2)
		if err != nil || h2Retry != h2 {
			t.Fatalf("idempotent retry mismatch: got %+v err=%v want %+v", h2Retry, err, h2)
		}
		if store.casCalls.Load() != casAfterFirst {
			t.Fatalf("idempotent retry called CompareAndSwapHead again (%d -> %d)", casAfterFirst, store.casCalls.Load())
		}

		// Reusing same operationID with CHANGED input binding MUST fail with DiagConflict!
		changed := cand2.Clone()
		changed.Cut.DisclosureRevision = "disc-changed"
		changed.PublicationDigest = ""
		if _, err := pub2.Publish(ctx, inc, 1, &h1, changed); !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrConflict when reusing operationId with changed binding, got %v", err)
		}
	})

	t.Run("head_advances_before_lookup_proves_ancestry_absence_or_uncertain_hold", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)

		// Commit gen-2, gen-3, gen-4 cleanly.
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", asOf: now})
		h2, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		if err != nil {
			t.Fatalf("publish gen-2: %v", err)
		}
		cand3 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 3, genID: "gen-3", parentID: h2.GenerationID, opID: "op-3", asOf: now})
		h3, err := pub.Publish(ctx, inc, 1, &h2, cand3)
		if err != nil {
			t.Fatalf("publish gen-3: %v", err)
		}
		cand4 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 4, genID: "gen-4", parentID: h3.GenerationID, opID: "op-4", asOf: now})
		if _, err := pub.Publish(ctx, inc, 1, &h3, cand4); err != nil {
			t.Fatalf("publish gen-4: %v", err)
		}

		// Simulate op-2 still pending after lost ack while head is already at gen-4 -> PROVEN ANCESTRY!
		in2, _, _ := store.GetIntent(ctx, inc.Subject, h1.Partition, "op-2")
		in2.State = self.IntentPending
		in2.CommittedHead = nil
		_ = store.PutIntent(ctx, in2)

		res, err := pub.ReconcileIntent(ctx, inc.Subject, h1.Partition, "op-2")
		if err != nil || res.Outcome != self.ReconcileCommitted || !res.ProvenInAncestry || res.Head == nil || res.Head.GenerationID != "gen-2" {
			t.Fatalf("expected proven ancestry commit for op-2, got %+v err=%v", res, err)
		}

		// Simulate competing op-2-loser still pending while head is at gen-4 (through gen-2) -> PROVEN ABSENT!
		loserIntent := in2.Clone()
		loserIntent.OperationID = "op-2-loser"
		loserIntent.GenerationID = "gen-2-loser"
		loserIntent.State = self.IntentPending
		_ = store.PutIntent(ctx, loserIntent)

		resLoser, err := pub.ReconcileIntent(ctx, inc.Subject, h1.Partition, "op-2-loser")
		if err != nil || resLoser.Outcome != self.ReconcileAbsent {
			t.Fatalf("expected proven absence for op-2-loser, got %+v err=%v", resLoser, err)
		}

		// Now truncate lineage by deleting gen-3 retention record -> outcome for op-2-unk is UNKNOWABLE -> outcome_uncertain hold!
		_ = store.DeleteGenerationRecord(ctx, inc.Subject, h1.Partition, "gen-3")
		unkIntent := in2.Clone()
		unkIntent.OperationID = "op-2-unk"
		unkIntent.State = self.IntentPending
		_ = store.PutIntent(ctx, unkIntent)

		resUnk, err := pub.ReconcileIntent(ctx, inc.Subject, h1.Partition, "op-2-unk")
		if err != nil || resUnk.Outcome != self.ReconcileUncertain {
			t.Fatalf("expected ReconcileUncertain on broken lineage, got %+v err=%v", resUnk, err)
		}

		// Blind second publish while held MUST fail with DiagOutcomeUncertain!
		h4, _, _ := store.GetHead(ctx, inc.Subject, h1.Partition)
		cand5 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 5, genID: "gen-5", parentID: h4.GenerationID, opID: "op-5", asOf: now})
		_, err = pub.Publish(ctx, inc, 1, &h4, cand5)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
	})

	t.Run("uncertain_dir_sync_quarantines_and_never_auto_clears_from_page_cache", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2-dirsync", asOf: now})

		// Rename makes head visible, then dir.Sync fails -> ErrOutcomeUncertain.
		store.casMode = "uncertain_dir_sync"
		store.casOnce = true
		_, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)

		// ReconcileIntent BEFORE host clears dir-sync quarantine MUST stay ReconcileUncertain!
		res, err := pub.ReconcileIntent(ctx, inc.Subject, h1.Partition, "op-2-dirsync")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("dir-sync quarantine must stay ReconcileUncertain until cleared, got %+v err=%v", res, err)
		}
		// LoadHeadGeneration and RunGC are both blocked fail-closed!
		if _, _, _, err := pub.LoadHeadGeneration(ctx, inc.Subject, h1.Partition); err == nil {
			t.Fatal("LoadHeadGeneration succeeded under active dir-sync quarantine")
		} else {
			assertDiagCode(t, err, self.DiagOutcomeUncertain)
		}
		if _, err := pub.RunGC(ctx, inc.Subject, h1.Partition, now); err == nil {
			t.Fatal("RunGC succeeded under active dir-sync quarantine")
		}

		// Host verifies durability on disk and explicitly clears the quarantine.
		qs, _ := store.ListQuarantines(ctx, inc.Subject, h1.Partition)
		if len(qs) != 1 || qs[0].Kind != self.QuarantineUncertainDirSync {
			t.Fatalf("expected 1 QuarantineUncertainDirSync, got %+v", qs)
		}
		if err := pub.ClearQuarantine(ctx, inc.Subject, h1.Partition, qs[0].ID); err != nil {
			t.Fatalf("ClearQuarantine: %v", err)
		}
		// Now ReconcileIntent resolves cleanly to ReconcileCommitted and read-back succeeds!
		res2, err := pub.ReconcileIntent(ctx, inc.Subject, h1.Partition, "op-2-dirsync")
		if err != nil || res2.Outcome != self.ReconcileCommitted {
			t.Fatalf("expected ReconcileCommitted after host cleared dir-sync quarantine, got %+v err=%v", res2, err)
		}
		h, g, ok, err := pub.LoadHeadGeneration(ctx, inc.Subject, h1.Partition)
		if err != nil || !ok || h.GenerationID != "gen-2" || g.GenerationID != "gen-2" {
			t.Fatalf("LoadHeadGeneration after clear failed: ok=%v h=%+v err=%v", ok, h, err)
		}
	})

	t.Run("unreadable_head_during_reconcile_holds_uncertain_and_blocks_blind_publish", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2-unreadable", asOf: now})
		store.casMode = "pre_err"
		store.casInjectErr = errors.New("transient head write error")
		store.casOnce = true
		store.casBeforeHook = func() {
			store.mu.Lock()
			store.failGetHeadErr = errors.New("head store unreadable during reconcile")
			store.casBeforeHook = nil
			store.mu.Unlock()
		}
		_, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		in, ok, _ := store.GetIntent(ctx, inc.Subject, h1.Partition, "op-2-unreadable")
		if !ok || in.State != self.IntentUncertain {
			t.Fatalf("expected IntentUncertain, got ok=%v state=%q", ok, in.State)
		}
		// Blind publish of a different operation while held MUST fail with DiagOutcomeUncertain!
		candBlind := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2-blind", parentID: h1.GenerationID, opID: "op-2-blind", asOf: now})
		_, err = pub.Publish(ctx, inc, 1, &h1, candBlind)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)

		// Once head becomes readable again (still at h1), ReconcileIntent proves absence and clears uncertain intent quarantine.
		store.mu.Lock()
		store.failGetHeadErr = nil
		store.mu.Unlock()
		res, err := pub.ReconcileIntent(ctx, inc.Subject, h1.Partition, "op-2-unreadable")
		if err != nil || res.Outcome != self.ReconcileAbsent {
			t.Fatalf("expected ReconcileAbsent once head readable, got %+v err=%v", res, err)
		}
		// Now retry succeeds cleanly.
		if h2, err := pub.Publish(ctx, inc, 1, &h1, cand2); err != nil || h2.GenerationID != "gen-2" {
			t.Fatalf("retry after reconciled absence failed: h2=%+v err=%v", h2, err)
		}
	})

	t.Run("mismatched_cas_return_quarantines_corrupt_head", func(t *testing.T) {
		ctx := context.Background()
		store, pub, inc, h1 := setupBase(t)
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2-mismatch", asOf: now})
		store.casMode = "mismatch_return"
		store.casOnce = true
		_, err := pub.Publish(ctx, inc, 1, &h1, cand2)
		assertDiagCode(t, err, self.DiagCorrupt)
		qs, _ := store.ListQuarantines(ctx, inc.Subject, h1.Partition)
		if len(qs) == 0 || qs[0].Kind != self.QuarantineCorruptHead {
			t.Fatalf("expected QuarantineCorruptHead, got %+v", qs)
		}
	})
}

func TestC18RestartMalformedAncestryAndMissingHeadHold(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	pol := self.DefaultRetentionPolicy()

	seedChain := func(t *testing.T, n int) (*memBackingStore, func() time.Time, self.Incarnation, []self.HeadValue, []self.Generation) {
		t.Helper()
		ctx := context.Background()
		clk, advance := storeTestClock(now)
		store := newMemBackingStore()
		pub := store.reopen(t, clk, &pol)
		inc := storeTestPrimary(now, "cfg-a")
		heads := make([]self.HeadValue, 0, n)
		gens := make([]self.Generation, 0, n)
		var prev *self.HeadValue
		for i := 1; i <= n; i++ {
			parent := ""
			if prev != nil {
				parent = prev.GenerationID
			}
			g := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
				seq: self.Uint64Str(i), genID: fmt.Sprintf("gen-%d", i), parentID: parent,
				opID: fmt.Sprintf("op-%d", i), asOf: clk(),
			})
			h, err := pub.Publish(ctx, inc, 1, prev, g)
			if err != nil {
				t.Fatalf("seed gen-%d: %v", i, err)
			}
			heads = append(heads, h)
			gens = append(gens, g)
			cp := h
			prev = &cp
			advance(time.Minute)
		}
		return store, clk, inc, heads, gens
	}

	assertHoldIntactAndNoSecondCAS := func(t *testing.T, ctx context.Context, store *memBackingStore, clk func() time.Time, inc self.Incarnation, part string, preHoldID string, retryExpected *self.HeadValue, retryCand self.Generation, wantKind self.QuarantineKind) {
		t.Helper()
		qs, err := store.ListQuarantines(ctx, inc.Subject, part)
		if err != nil {
			t.Fatalf("ListQuarantines: %v", err)
		}
		sawPreHoldActive := false
		sawWantKindActive := false
		for _, q := range qs {
			if q.ID == preHoldID && !q.Cleared {
				sawPreHoldActive = true
			}
			if q.Kind == wantKind && !q.Cleared {
				sawWantKindActive = true
			}
		}
		if preHoldID != "" && !sawPreHoldActive {
			t.Fatalf("pre-existing hold %q was improperly cleared: %+v", preHoldID, qs)
		}
		if !sawWantKindActive {
			t.Fatalf("expected active quarantine %q, got %+v", wantKind, qs)
		}

		// Cold reopen and verify retry Publish (same opID) + blind new Publish both stay held with ZERO CAS calls!
		pubAfterReopen := store.reopen(t, clk, &pol)
		casBefore := store.casCalls.Load()
		_, err = pubAfterReopen.Publish(ctx, inc, 1, retryExpected, retryCand)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if store.casCalls.Load() != casBefore {
			t.Fatalf("retry Publish executed unexpected CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}
		blindSeq := retryCand.Sequence
		blindParent := retryCand.ParentID
		if curH, ok, _ := store.GetHead(ctx, inc.Subject, part); ok {
			blindSeq = curH.Sequence + 1
			blindParent = curH.GenerationID
			retryExpected = &curH
		}
		blindCand := stageSyntheticCandidate(t, ctx, pubAfterReopen, stagedCandidateOpts{
			seq: blindSeq, genID: "gen-blind-after-hold", parentID: blindParent, opID: "op-blind-after-hold", asOf: clk(),
		})
		_, err = pubAfterReopen.Publish(ctx, inc, 1, retryExpected, blindCand)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if store.casCalls.Load() != casBefore {
			t.Fatalf("blind Publish executed unexpected CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}

		// Confirm holds are STILL active after retry attempt.
		qsAfter, _ := store.ListQuarantines(ctx, inc.Subject, part)
		for _, q := range qsAfter {
			if (q.ID == preHoldID || q.Kind == wantKind) && q.Cleared {
				t.Fatalf("hold %+v was cleared during failed retry", q)
			}
		}
	}

	t.Run("skipped_sequence_head_5_to_3_pending_op_4_holds_across_restart", func(t *testing.T) {
		ctx := context.Background()
		store, clk, inc, heads, gens := seedChain(t, 4)
		part := heads[0].Partition

		// Put op-4 into pending state with an existing uncertain-intent hold.
		in4, ok, _ := store.GetIntent(ctx, inc.Subject, part, "op-4")
		if !ok {
			t.Fatal("missing op-4 intent")
		}
		in4.State = self.IntentPending
		in4.CommittedHead = nil
		_ = store.PutIntent(ctx, in4)
		preHoldID := "q-pre-op4"
		_ = store.PutQuarantine(ctx, self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: preHoldID, Kind: self.QuarantineUncertainIntent,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-4", OperationID: "op-4",
			Diagnostic: self.DiagOutcomeUncertain, Reason: "prior uncertain hold", QuarantinedAt: clk(),
		})

		// Inject malformed head 5 whose ParentID skips directly to gen-3 (seq 5 -> 3, skipping seq 4!).
		pubTmp := store.reopen(t, clk, &pol)
		malformedGen5 := stageSyntheticCandidate(t, ctx, pubTmp, stagedCandidateOpts{
			seq: 5, genID: "gen-5-skip", parentID: "gen-3", opID: "op-5-skip", asOf: clk(),
		})
		cut5, pub5, err := self.ComputeGenerationPublicationIdentity(malformedGen5)
		if err != nil {
			t.Fatalf("ComputeGenerationPublicationIdentity(gen-5-skip): %v", err)
		}
		malformedGen5.PublicationDigest = pub5
		raw5, err := json.Marshal(malformedGen5)
		if err != nil {
			t.Fatalf("marshal gen-5-skip: %v", err)
		}
		dig5, err := pubTmp.StageObject(ctx, raw5)
		if err != nil {
			t.Fatalf("stage gen-5-skip: %v", err)
		}
		head5 := self.HeadValue{
			Schema: self.SchemaVersion, Subject: inc.Subject, Partition: part,
			GenerationID: "gen-5-skip", Sequence: 5, LogicalDigest: malformedGen5.LogicalDigest,
			OwnerEpoch: 1, PublicationOperation: "op-5-skip", ParentID: "gen-3",
		}
		store.setRawHead(head5)
		store.setRawRetained(inc.Subject, part, "gen-5-skip", self.RetainedGeneration{
			Schema: self.SchemaVersion, Subject: inc.Subject, Partition: part,
			GenerationID: "gen-5-skip", ParentID: "gen-3", Sequence: 5,
			LogicalDigest: malformedGen5.LogicalDigest, PublicationDigest: pub5,
			ManifestDigest: dig5, CutDigest: cut5, PublicationOperation: "op-5-skip",
			OwnerEpoch: 1, PublishedAt: clk(), ObjectDigests: []self.Digest{dig5},
		})

		// Cold restart and reconcile op-4 -> MUST return ReconcileUncertain (NOT ReconcileAbsent!).
		pubReopened := store.reopen(t, clk, &pol)
		res, err := pubReopened.ReconcileIntent(ctx, inc.Subject, part, "op-4")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("skipped sequence 5->3 must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		if gotIn, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-4"); gotIn.State != self.IntentUncertain {
			t.Fatalf("op-4 intent state = %q, want uncertain", gotIn.State)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store, clk, inc, part, preHoldID, &heads[2], gens[3], self.QuarantineCorruptManifest)
	})

	t.Run("skipped_sequence_in_retention_record_holds_across_restart", func(t *testing.T) {
		ctx := context.Background()
		store, clk, inc, heads, gens := seedChain(t, 5)
		part := heads[0].Partition

		in4, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-4")
		in4.State = self.IntentPending
		in4.CommittedHead = nil
		_ = store.PutIntent(ctx, in4)
		preHoldID := "q-pre-ret-skip"
		_ = store.PutQuarantine(ctx, self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: preHoldID, Kind: self.QuarantineUncertainIntent,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-4", OperationID: "op-4",
			Diagnostic: self.DiagOutcomeUncertain, Reason: "prior uncertain hold", QuarantinedAt: clk(),
		})

		// Tamper retained record for gen-4 to report sequence 3 instead of 4.
		rec4, _, _ := store.GetGenerationRecord(ctx, inc.Subject, part, "gen-4")
		rec4.Sequence = 3
		store.setRawRetained(inc.Subject, part, "gen-4", rec4)

		pubReopened := store.reopen(t, clk, &pol)
		res, err := pubReopened.ReconcileIntent(ctx, inc.Subject, part, "op-4")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("tampered retained sequence must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store, clk, inc, part, preHoldID, &heads[2], gens[3], self.QuarantineCorruptManifest)
	})

	t.Run("wrong_retained_id_and_foreign_scope_hold_across_restart", func(t *testing.T) {
		ctx := context.Background()
		store, clk, inc, heads, gens := seedChain(t, 5)
		part := heads[0].Partition

		in4, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-4")
		in4.State = self.IntentPending
		in4.CommittedHead = nil
		_ = store.PutIntent(ctx, in4)
		preHoldID := "q-pre-wrong-id"
		_ = store.PutQuarantine(ctx, self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: preHoldID, Kind: self.QuarantineUncertainIntent,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-4", OperationID: "op-4",
			Diagnostic: self.DiagOutcomeUncertain, Reason: "prior uncertain hold", QuarantinedAt: clk(),
		})

		// RetentionStore lookup for "gen-4" returns gen-3's record (wrong retained GenerationID!).
		rec3, _, _ := store.GetGenerationRecord(ctx, inc.Subject, part, "gen-3")
		store.setRawRetained(inc.Subject, part, "gen-4", rec3)

		pubReopened := store.reopen(t, clk, &pol)
		res, err := pubReopened.ReconcileIntent(ctx, inc.Subject, part, "op-4")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("wrong retained ID must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store, clk, inc, part, preHoldID, &heads[2], gens[3], self.QuarantineCorruptManifest)

		// Also verify wrong Partition scope returned by RetentionStore fails closed.
		store2, clk2, inc2, heads2, gens2 := seedChain(t, 5)
		part2 := heads2[0].Partition
		in4b, _, _ := store2.GetIntent(ctx, inc2.Subject, part2, "op-4")
		in4b.State = self.IntentPending
		in4b.CommittedHead = nil
		_ = store2.PutIntent(ctx, in4b)
		rec4b, _, _ := store2.GetGenerationRecord(ctx, inc2.Subject, part2, "gen-4")
		rec4b.Partition = "foreign-partition"
		store2.setRawRetained(inc2.Subject, part2, "gen-4", rec4b)

		res2, err := store2.reopen(t, clk2, &pol).ReconcileIntent(ctx, inc2.Subject, part2, "op-4")
		if err != nil || res2.Outcome != self.ReconcileUncertain {
			t.Fatalf("foreign-scope retained record must yield ReconcileUncertain, got %+v err=%v", res2, err)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store2, clk2, inc2, part2, "", &heads2[2], gens2[3], self.QuarantineCorruptManifest)
	})

	t.Run("missing_non_genesis_head_quarantines_and_blocks_second_cas_after_restart", func(t *testing.T) {
		ctx := context.Background()
		store, clk, inc, heads, gens := seedChain(t, 2)
		part := heads[0].Partition

		// Revert op-2 intent to pending with an active uncertain hold, then delete head from HeadStore.
		in2, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-2")
		in2.State = self.IntentPending
		in2.CommittedHead = nil
		_ = store.PutIntent(ctx, in2)
		preHoldID := "q-pre-missing-head"
		_ = store.PutQuarantine(ctx, self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: preHoldID, Kind: self.QuarantineUncertainIntent,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-2", OperationID: "op-2",
			Diagnostic: self.DiagOutcomeUncertain, Reason: "prior uncertain hold", QuarantinedAt: clk(),
		})
		store.deleteHead(inc.Subject, part)

		// Cold restart and reconcile non-genesis op-2 -> MUST NOT treat missing head as ReconcileAbsent!
		pubReopened := store.reopen(t, clk, &pol)
		res, err := pubReopened.ReconcileIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("missing non-genesis head must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		if gotIn, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-2"); gotIn.State != self.IntentUncertain {
			t.Fatalf("op-2 intent state = %q, want uncertain", gotIn.State)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store, clk, inc, part, preHoldID, &heads[0], gens[1], self.QuarantineCorruptHead)
	})

	t.Run("missing_genesis_head_with_retained_history_and_head_regression_both_hold", func(t *testing.T) {
		ctx := context.Background()
		// Case A: Genesis intent op-1 pending, head deleted while gen-1 still exists in RetentionStore.
		storeA, clkA, incA, headsA, gensA := seedChain(t, 1)
		partA := headsA[0].Partition
		in1, _, _ := storeA.GetIntent(ctx, incA.Subject, partA, "op-1")
		in1.State = self.IntentPending
		in1.CommittedHead = nil
		_ = storeA.PutIntent(ctx, in1)
		storeA.deleteHead(incA.Subject, partA)

		resA, err := storeA.reopen(t, clkA, &pol).ReconcileIntent(ctx, incA.Subject, partA, "op-1")
		if err != nil || resA.Outcome != self.ReconcileUncertain {
			t.Fatalf("missing genesis head with retained history must yield ReconcileUncertain, got %+v err=%v", resA, err)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, storeA, clkA, incA, partA, "", nil, gensA[0], self.QuarantineCorruptHead)

		// Case B: Non-genesis op-4 expects parent gen-3 (seq 3), but head regressed to gen-2 (seq 2).
		storeB, clkB, incB, headsB, gensB := seedChain(t, 4)
		partB := headsB[0].Partition
		in4, _, _ := storeB.GetIntent(ctx, incB.Subject, partB, "op-4")
		in4.State = self.IntentPending
		in4.CommittedHead = nil
		_ = storeB.PutIntent(ctx, in4)
		storeB.setRawHead(headsB[1]) // regressed from seq 4/3 down to seq 2!

		resB, err := storeB.reopen(t, clkB, &pol).ReconcileIntent(ctx, incB.Subject, partB, "op-4")
		if err != nil || resB.Outcome != self.ReconcileUncertain {
			t.Fatalf("regressed head below expected parent must yield ReconcileUncertain, got %+v err=%v", resB, err)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, storeB, clkB, incB, partB, "", &headsB[2], gensB[3], self.QuarantineCorruptHead)
	})

	t.Run("tampered_retained_record_disagreeing_with_manifest_holds_across_restart", func(t *testing.T) {
		ctx := context.Background()
		store, clk, inc, heads, gens := seedChain(t, 5)
		part := heads[0].Partition

		in4, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-4")
		in4.State = self.IntentPending
		in4.CommittedHead = nil
		_ = store.PutIntent(ctx, in4)
		preHoldID := "q-pre-tampered-rec"
		_ = store.PutQuarantine(ctx, self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: preHoldID, Kind: self.QuarantineUncertainIntent,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-4", OperationID: "op-4",
			Diagnostic: self.DiagOutcomeUncertain, Reason: "prior uncertain hold", QuarantinedAt: clk(),
		})

		// Tamper retained record LogicalDigest so it disagrees with the immutable canonical manifest in ObjectStore.
		rec4, _, _ := store.GetGenerationRecord(ctx, inc.Subject, part, "gen-4")
		rec4.LogicalDigest = testDigest("tampered-logical-digest")
		store.setRawRetained(inc.Subject, part, "gen-4", rec4)

		res, err := store.reopen(t, clk, &pol).ReconcileIntent(ctx, inc.Subject, part, "op-4")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("tampered retained record must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store, clk, inc, part, preHoldID, &heads[2], gens[3], self.QuarantineCorruptManifest)
	})

	t.Run("exact_parent_regression_with_committed_intent_preserves_commit_proof_and_blocks_retry_cas", func(t *testing.T) {
		ctx := context.Background()
		store, clk, inc, heads, gens := seedChain(t, 2)
		part := heads[0].Partition

		// Both gen-1 and gen-2 committed cleanly; op-2 has IntentCommitted + CommittedHead == heads[1].
		in2Before, ok, _ := store.GetIntent(ctx, inc.Subject, part, "op-2")
		if !ok || in2Before.State != self.IntentCommitted || in2Before.CommittedHead == nil || *in2Before.CommittedHead != heads[1] {
			t.Fatalf("expected durable IntentCommitted proof before regression, got %+v", in2Before)
		}
		preHoldID := "q-pre-exact-parent-reg"
		_ = store.PutQuarantine(ctx, self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: preHoldID, Kind: self.QuarantineUncertainIntent,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-2", OperationID: "op-2",
			Diagnostic: self.DiagOutcomeUncertain, Reason: "prior uncertain hold", QuarantinedAt: clk(),
		})

		// Restore ONLY the head pointer back to valid gen-1 (exact expected parent of op-2!).
		store.setRawHead(heads[0])

		// Cold reopen -> ReconcileIntent(op-2) MUST return ReconcileUncertain (NOT ReconcileAbsent),
		// preserve IntentCommitted + CommittedHead intact, quarantine, and block retry/blind CAS!
		pubReopened := store.reopen(t, clk, &pol)
		res, err := pubReopened.ReconcileIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("exact-parent regression with committed intent must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		in2After, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-2")
		if in2After.State != self.IntentCommitted || in2After.CommittedHead == nil || *in2After.CommittedHead != heads[1] {
			t.Fatalf("commit proof was not preserved after reconciliation: got state=%q committedHead=%+v", in2After.State, in2After.CommittedHead)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store, clk, inc, part, preHoldID, &heads[0], gens[1], self.QuarantineCorruptHead)

		// Verify commit proof STILL preserved after failed retry attempts and LoadHeadGeneration also fails closed.
		in2Final, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-2")
		if in2Final.State != self.IntentCommitted || in2Final.CommittedHead == nil || *in2Final.CommittedHead != heads[1] {
			t.Fatalf("commit proof damaged after retry: %+v", in2Final)
		}
		if _, _, _, err := store.reopen(t, clk, &pol).LoadHeadGeneration(ctx, inc.Subject, part); err == nil {
			t.Fatal("LoadHeadGeneration must fail closed after exact-parent regression")
		}

		// Variant: even if RetentionStore lost gen-2 (only IntentCommitted + CommittedHead + manifest remain),
		// exact-parent regression back to gen-1 MUST still preserve commit proof and refuse ReconcileAbsent!
		store2, clk2, inc2, heads2, gens2 := seedChain(t, 2)
		part2 := heads2[0].Partition
		_ = store2.DeleteGenerationRecord(ctx, inc2.Subject, part2, "gen-2")
		store2.setRawHead(heads2[0])
		res2, err := store2.reopen(t, clk2, &pol).ReconcileIntent(ctx, inc2.Subject, part2, "op-2")
		if err != nil || res2.Outcome != self.ReconcileUncertain {
			t.Fatalf("exact-parent regression with intent-only commit proof must yield ReconcileUncertain, got %+v err=%v", res2, err)
		}
		if got, _, _ := store2.GetIntent(ctx, inc2.Subject, part2, "op-2"); got.State != self.IntentCommitted || got.CommittedHead == nil {
			t.Fatalf("intent-only commit proof was not preserved: %+v", got)
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store2, clk2, inc2, part2, "", &heads2[0], gens2[1], self.QuarantineCorruptHead)
	})

	t.Run("exact_parent_regression_pending_intent_after_retention_write_before_intent_finalization", func(t *testing.T) {
		ctx := context.Background()
		store, clk, inc, heads, _ := seedChain(t, 1)
		part := heads[0].Partition
		pub := store.reopen(t, clk, &pol)

		// Publish gen-2 (op-2), injecting crash on the 2nd PutIntent (markIntentCommitted) AFTER
		// CompareAndSwapHead AND RetentionStore.RecordGeneration(gen-2) already succeeded!
		cand2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
			seq: 2, genID: "gen-2", parentID: heads[0].GenerationID, opID: "op-2", asOf: clk(),
		})
		store.failPutIntentAt = store.intentPutCalls.Load() + 2 // 1st PutIntent=Pending succeeds, 2nd=Committed crashes
		store.failPutIntent = errors.New("crash after retention write before intent commit finalization")
		if _, err := pub.Publish(ctx, inc, 1, &heads[0], cand2); err == nil {
			t.Fatal("expected Publish error on post-retention intent finalization crash")
		}
		store.failPutIntentAt = 0

		// Verify preconditions: op-2 is STILL IntentPending (CommittedHead==nil), RetentionStore HAS gen-2!
		in2, ok, _ := store.GetIntent(ctx, inc.Subject, part, "op-2")
		if !ok || in2.State != self.IntentPending || in2.CommittedHead != nil {
			t.Fatalf("expected pending unfinalized intent, got %+v", in2)
		}
		if _, hasRet, _ := store.GetGenerationRecord(ctx, inc.Subject, part, "gen-2"); !hasRet {
			t.Fatal("expected RetentionStore to contain gen-2 before head regression")
		}

		// Restore ONLY head pointer back to valid gen-1 (exact expected parent!).
		store.setRawHead(heads[0])

		// Cold reopen -> ReconcileIntent(op-2) MUST detect retained gen-2 evidence, quarantine, and return ReconcileUncertain!
		res, err := store.reopen(t, clk, &pol).ReconcileIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("exact-parent regression with retained gen-2 must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		if _, hasRet, _ := store.GetGenerationRecord(ctx, inc.Subject, part, "gen-2"); !hasRet {
			t.Fatal("retained gen-2 evidence must be preserved")
		}
		assertHoldIntactAndNoSecondCAS(t, ctx, store, clk, inc, part, "", &heads[0], cand2, self.QuarantineCorruptHead)
	})

	t.Run("fetched_intent_wrong_scope_or_opid_quarantines_requested_scope_only", func(t *testing.T) {
		ctx := context.Background()
		store, clk, inc, heads, gens := seedChain(t, 2)
		part := heads[0].Partition

		// Inject an intent stored under requested (inc.Subject, part, "op-2") whose embedded Partition is foreign!
		foreignPart := "foreign-partition-beta"
		badScopeIntent, _, _ := store.GetIntent(ctx, inc.Subject, part, "op-2")
		badScopeIntent.Partition = foreignPart
		badScopeIntent.State = self.IntentPending
		store.setRawIntent(inc.Subject, part, "op-2", badScopeIntent)

		res, err := store.reopen(t, clk, &pol).ReconcileIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("mismatched intent partition must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		// Quarantine MUST be recorded on requested (inc.Subject, part) and NEVER on foreignPart!
		if qsForeign, _ := store.ListQuarantines(ctx, inc.Subject, foreignPart); len(qsForeign) != 0 {
			t.Fatalf("reconciliation touched foreign embedded partition %q: %+v", foreignPart, qsForeign)
		}
		if qsReq, _ := store.ListQuarantines(ctx, inc.Subject, part); len(qsReq) == 0 || qsReq[0].Cleared {
			t.Fatalf("expected active quarantine on requested partition, got %+v", qsReq)
		}
		// Retry Publish on requested partition stays blocked with ZERO CAS calls!
		casBefore := store.casCalls.Load()
		_, err = store.reopen(t, clk, &pol).Publish(ctx, inc, 1, &heads[0], gens[1])
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if store.casCalls.Load() != casBefore {
			t.Fatalf("Publish after mismatched-intent quarantine executed CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}

		// Also verify wrong OperationID embedded in fetched intent fails closed on requested opID.
		store2, clk2, inc2, heads2, _ := seedChain(t, 2)
		part2 := heads2[0].Partition
		badOpIntent, _, _ := store2.GetIntent(ctx, inc2.Subject, part2, "op-2")
		badOpIntent.OperationID = "op-different"
		store2.setRawIntent(inc2.Subject, part2, "op-2", badOpIntent)

		res2, err := store2.reopen(t, clk2, &pol).ReconcileIntent(ctx, inc2.Subject, part2, "op-2")
		if err != nil || res2.Outcome != self.ReconcileUncertain || res2.OperationID != "op-2" {
			t.Fatalf("mismatched intent operationId must yield ReconcileUncertain for requested op-2, got %+v err=%v", res2, err)
		}
		if qs2, _ := store2.ListQuarantines(ctx, inc2.Subject, part2); len(qs2) == 0 || qs2[0].OperationID != "op-2" {
			t.Fatalf("expected quarantine bound to requested op-2, got %+v", qs2)
		}
	})
}

// -----------------------------------------------------------------------------
// Tests: C18 / C20 — Corrupt/truncated/non-canonical objects & unknown schema v2
// -----------------------------------------------------------------------------

func TestC18CorruptObjectsAndC20ForwardSchemaIncompatible(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	clk, _ := storeTestClock(now)
	pol := self.DefaultRetentionPolicy()

	t.Run("truncated_facet_object_quarantines_never_skips", func(t *testing.T) {
		store := newMemBackingStore()
		pub := store.reopen(t, clk, &pol)
		inc := storeTestPrimary(now, "cfg-a")
		gen1 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-1", opID: "op-1", asOf: now})
		if _, err := pub.Publish(ctx, inc, 1, nil, gen1); err != nil {
			t.Fatalf("publish: %v", err)
		}
		// Truncate one facet object in backing store.
		facetRef, _ := gen1.Facet(self.FacetCapabilities)
		store.tamperObject(facetRef.ObjectRef.Digest, []byte(`{"truncated`))

		_, _, _, err := pub.LoadHeadGeneration(ctx, inc.Subject, gen1.Partition)
		assertDiagCode(t, err, self.DiagCorrupt)

		qs, _ := store.ListQuarantines(ctx, inc.Subject, gen1.Partition)
		if len(qs) == 0 || qs[0].Kind != self.QuarantineCorruptObject || qs[0].ObjectDigest != facetRef.ObjectRef.Digest {
			t.Fatalf("expected QuarantineCorruptObject for facet digest, got %+v", qs)
		}
	})

	t.Run("non_canonical_json_rejected_even_with_matching_digest", func(t *testing.T) {
		store := newMemBackingStore()
		pub := store.reopen(t, clk, &pol)
		aud := testAudience()
		pretty := []byte(`{ "z": 1, "a": 2 }`)
		dig := self.DigestBytes(pretty)
		store.tamperObject(dig, pretty)

		_, err := pub.LoadObject(ctx, aud.SubjectID(), aud.PartitionKey(), dig)
		assertDiagCode(t, err, self.DiagCorrupt)
	})

	t.Run("missing_facet_object_quarantines", func(t *testing.T) {
		store := newMemBackingStore()
		pub := store.reopen(t, clk, &pol)
		inc := storeTestPrimary(now, "cfg-a")
		gen1 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-1", opID: "op-1", asOf: now})
		if _, err := pub.Publish(ctx, inc, 1, nil, gen1); err != nil {
			t.Fatalf("publish: %v", err)
		}
		facetRef, _ := gen1.Facet(self.FacetOperations)
		store.deleteRawObject(facetRef.ObjectRef.Digest)

		_, _, _, err := pub.LoadHeadGeneration(ctx, inc.Subject, gen1.Partition)
		assertDiagCode(t, err, self.DiagCorrupt)
	})

	t.Run("forward_schema_v2_manifest_fails_closed_incompatible", func(t *testing.T) {
		store := newMemBackingStore()
		pub := store.reopen(t, clk, &pol)
		inc := storeTestPrimary(now, "cfg-a")
		gen1 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-1", opID: "op-1", asOf: now})
		if _, err := pub.Publish(ctx, inc, 1, nil, gen1); err != nil {
			t.Fatalf("publish: %v", err)
		}
		// Replace stored manifest with a canonical v2 manifest containing an unknown future field.
		rec, _, _ := store.GetGenerationRecord(ctx, inc.Subject, gen1.Partition, "gen-1")
		rawV1, _ := store.Get(ctx, rec.ManifestDigest)
		v2Raw := []byte(strings.Replace(string(rawV1), `"schema":1`, `"schema":2,"v2Feature":true`, 1))
		// Re-canonicalize keys via StageObject so digest matches, then point RetentionStore to v2 manifest.
		v2Dig, err := pub.StageObject(ctx, v2Raw)
		if err != nil {
			t.Fatalf("StageObject v2: %v", err)
		}
		rec.ManifestDigest = v2Dig
		_ = store.RecordGeneration(ctx, rec)

		_, _, _, err = pub.LoadHeadGeneration(ctx, inc.Subject, gen1.Partition)
		assertDiagCode(t, err, self.DiagIncompatible)
		qs, _ := store.ListQuarantines(ctx, inc.Subject, gen1.Partition)
		if len(qs) == 0 || qs[0].Kind != self.QuarantineIncompatibleSchema {
			t.Fatalf("expected QuarantineIncompatibleSchema, got %+v", qs)
		}
	})
}

// -----------------------------------------------------------------------------
// Tests: C20 — RestoreAsSuccessor, revocation persistence across reopen
// -----------------------------------------------------------------------------

func TestC20RestoreAsSuccessorAndRevocationPersistence(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	clk, advance := storeTestClock(now)
	store := newMemBackingStore()
	pol := self.DefaultRetentionPolicy()
	pub := store.reopen(t, clk, &pol)

	inc := storeTestPrimary(now, "cfg-a")
	gen1 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
		seq: 1, genID: "gen-1", opID: "op-1", cfgID: "cfg-a", policyRev: "policy-1", disclosureRev: "disc-1",
		asOf: now, includeOptional: true,
	})
	h1, err := pub.Publish(ctx, inc, 1, nil, gen1)
	if err != nil {
		t.Fatalf("publish gen-1: %v", err)
	}
	advance(time.Hour)
	gen2 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
		seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", cfgID: "cfg-a", asOf: clk(), includeOptional: true,
	})
	h2, err := pub.Publish(ctx, inc, 1, &h1, gen2)
	if err != nil {
		t.Fatalf("publish gen-2: %v", err)
	}
	advance(time.Hour)
	gen3 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
		seq: 3, genID: "gen-3", parentID: h2.GenerationID, opID: "op-3", cfgID: "cfg-b", asOf: clk(), includeOptional: true,
	})
	h3, err := pub.Publish(ctx, inc, 1, &h2, gen3)
	if err != nil {
		t.Fatalf("publish gen-3: %v", err)
	}

	// Revoke optional source "statements" and simulate cold reopen!
	advance(time.Minute)
	revWM, err := pub.RecordRevocation(ctx, self.RevocationRecord{
		Schema:    self.SchemaVersion,
		ID:        "rev-stmt-1",
		Subject:   inc.Subject,
		Partition: h1.Partition,
		SourceID:  "statements",
		Revision:  1,
		RevokedAt: clk(),
		Reason:    "operator withdrew statements source",
	})
	if err != nil {
		t.Fatalf("RecordRevocation: %v", err)
	}

	// Cold reopen: brand-new LocalPublisher over same durable store.
	pubReopened := store.reopen(t, clk, &pol)
	wmAfterReopen, err := store.RevocationWatermark(ctx, inc.Subject, h1.Partition)
	if err != nil || wmAfterReopen != revWM {
		t.Fatalf("revocation watermark did not survive reopen: got %q want %q (err=%v)", wmAfterReopen, revWM, err)
	}
	// Pre-revocation gen-3 still depends on revoked optional "statements" -> LoadHeadGeneration fails closed!
	if _, _, _, err := pubReopened.LoadHeadGeneration(ctx, inc.Subject, h1.Partition); !errors.Is(err, self.ErrRevoked) {
		t.Fatalf("expected ErrRevoked loading pre-revocation head gen-3, got %v", err)
	}
	// Verify IsRevoked checks both source and non-revoked targets accurately.
	if rev, err := pubReopened.IsRevoked(ctx, inc.Subject, h1.Partition, "statements", "", nil); err != nil || !rev {
		t.Fatalf("expected statements to be revoked, got rev=%v err=%v", rev, err)
	}
	if rev, err := pubReopened.IsRevoked(ctx, inc.Subject, h1.Partition, "builds", "", nil); err != nil || rev {
		t.Fatalf("expected builds not revoked yet, got rev=%v err=%v", rev, err)
	}

	incAfterRestart, err := inc.Restart("i-42", clk())
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	incAfterRestart, err = incAfterRestart.WithConfig(self.ConfigRef{ID: "cfg-b"})
	if err != nil {
		t.Fatalf("WithConfig: %v", err)
	}

	// Attempt RestoreAsSuccessor with stale pre-revocation watermark -> REJECTED!
	_, err = pubReopened.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation:            incAfterRestart,
		OwnerEpoch:             1,
		ExpectedHead:           h3,
		TargetGenerationID:     "gen-1",
		NewGenerationID:        "gen-4-stale",
		OperationID:            "op-restore-stale",
		AsOf:                   clk(),
		ApprovedManifestDigest: testDigest("manifest-policy-2"),
		CurrentMemoryPin:       "pin-current",
		CurrentPolicyRevision:  "policy-2",
		CurrentDisclosureRev:   "disc-2",
		CurrentConfigRef:       self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM:    gen1.Cut.RevocationWatermark, // STALE!
		LiveLedgerCheckpoint:   "L10",
		LiveHostStateRevision:  "host-rev-10",
	})
	assertDiagCode(t, err, self.DiagPinChanged)

	// Attempt RestoreAsSuccessor WITHOUT rebuilding the knowledge facet (depends on revoked "statements") -> REJECTED!
	_, err = pubReopened.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation:            incAfterRestart,
		OwnerEpoch:             1,
		ExpectedHead:           h3,
		TargetGenerationID:     "gen-1",
		NewGenerationID:        "gen-4-norebuild",
		OperationID:            "op-restore-norebuild",
		AsOf:                   clk(),
		ApprovedManifestDigest: testDigest("manifest-policy-2"),
		CurrentMemoryPin:       "pin-current",
		CurrentPolicyRevision:  "policy-2",
		CurrentDisclosureRev:   "disc-2",
		CurrentConfigRef:       self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM:    revWM,
		LiveLedgerCheckpoint:   "L10",
		LiveHostStateRevision:  "host-rev-10",
	})
	assertDiagCode(t, err, self.DiagPinChanged)

	// Rebuild knowledge facet without revoked "statements" and restore gen-1 as NEW successor seq=4!
	cleanKnowBody := []byte(`{"facet":"knowledge","tag":"rebuilt-without-statements"}`)
	cleanKnowDig, err := pubReopened.StageFacetPayload(ctx, self.FacetPayload{
		Schema:            self.SchemaVersion,
		Kind:              self.FacetKnowledge,
		Subject:           inc.Subject,
		Partition:         h1.Partition,
		LogicalDigest:     self.DigestBytes(cleanKnowBody),
		CanonicalJSON:     cleanKnowBody,
		InputDependencies: []string{"builds"},
	})
	if err != nil {
		t.Fatalf("stage clean knowledge facet: %v", err)
	}
	rebuiltKnow := self.FacetRef{
		Kind:              self.FacetKnowledge,
		Schema:            self.SchemaVersion,
		LogicalDigest:     self.DigestBytes(cleanKnowBody),
		ObjectRef:         self.Ref{ID: "facet-knowledge-clean", Revision: "r2", Digest: cleanKnowDig},
		InputDependencies: []string{"builds"},
	}

	// Even a supplied RebuiltFacet that still references revoked "statements" MUST be rejected!
	badRebuiltKnow := rebuiltKnow.Clone()
	badRebuiltKnow.InputDependencies = []string{"builds", "statements"}
	_, err = pubReopened.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation: incAfterRestart, OwnerEpoch: 1, ExpectedHead: h3,
		TargetGenerationID: "gen-1", NewGenerationID: "gen-4-badrebuilt", OperationID: "op-restore-badrebuilt",
		AsOf: clk(), ApprovedManifestDigest: testDigest("manifest-policy-2"),
		CurrentMemoryPin: "pin-current", CurrentPolicyRevision: "policy-2",
		CurrentDisclosureRev: "disc-2", CurrentConfigRef: self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM: revWM, LiveLedgerCheckpoint: "L10", LiveHostStateRevision: "host-rev-10",
		RebuiltFacets: map[self.FacetKind]self.FacetRef{self.FacetKnowledge: badRebuiltKnow},
	})
	assertDiagCode(t, err, self.DiagPinChanged)

	res, err := pubReopened.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation:            incAfterRestart,
		OwnerEpoch:             1,
		ExpectedHead:           h3,
		TargetGenerationID:     "gen-1",
		NewGenerationID:        "gen-4",
		OperationID:            "op-restore-4",
		AsOf:                   clk(),
		ApprovedManifestDigest: testDigest("manifest-policy-2"),
		CurrentMemoryPin:       "pin-current",
		CurrentPolicyRevision:  "policy-2",
		CurrentDisclosureRev:   "disc-2",
		CurrentConfigRef:       self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM:    revWM,
		LiveLedgerCheckpoint:   "L10",
		LiveHostStateRevision:  "host-rev-10",
		RebuiltFacets:          map[self.FacetKind]self.FacetRef{self.FacetKnowledge: rebuiltKnow},
	})
	if err != nil {
		t.Fatalf("RestoreAsSuccessor: %v", err)
	}
	// Verify all C20 & protocol.md invariants!
	if res.Head.Sequence != 4 || res.Head.ParentID != "gen-3" || res.Generation.Sequence != 4 {
		t.Fatalf("RestoreAsSuccessor must increment sequence (got seq=%d parent=%q)", res.Head.Sequence, res.Head.ParentID)
	}
	if res.RestoredFromID != "gen-1" || res.RestoredFromSequence != 1 {
		t.Fatalf("unexpected RestoredFrom metadata: %+v", res)
	}
	if res.Generation.Cut.ConfigRef.ID != "cfg-b" || res.Generation.Cut.PolicyRevision != "policy-2" ||
		res.Generation.Cut.DisclosureRevision != "disc-2" || res.Generation.Cut.RevocationWatermark != revWM {
		t.Fatalf("restored cut did not bind current config/policy/disclosure/revocations: %+v", res.Generation.Cut)
	}
	if res.LiveLedgerCheckpoint != "L10" || res.HostStateRevision != "host-rev-10" {
		t.Fatalf("live ledger anchor not preserved: %+v", res)
	}
	if !slices.Equal(res.ExcludedRevoked, []string{"statements"}) {
		t.Fatalf("ExcludedRevoked = %v, want [statements]", res.ExcludedRevoked)
	}
	if res.Generation.PublicationDigest == gen1.PublicationDigest || res.Generation.PublicationDigest == gen3.PublicationDigest {
		t.Fatal("restored successor must have a distinct publicationDigest")
	}
	// Cleanly restored gen-4 (excluding revoked statements) is now eligible on LoadHeadGeneration!
	if lh, lg, ok, err := pubReopened.LoadHeadGeneration(ctx, inc.Subject, h1.Partition); err != nil || !ok || lh.GenerationID != "gen-4" || lg.Sequence != 4 {
		t.Fatalf("LoadHeadGeneration on restored gen-4 failed: ok=%v h=%+v err=%v", ok, lh, err)
	}

	// Tombstoned target generation cannot be restored (never reconstruct deleted generations).
	if err := pubReopened.RecordTombstone(ctx, self.TombstoneRecord{
		Schema: self.SchemaVersion, ID: "ts-gen2", Kind: self.TombstoneGeneration,
		Subject: inc.Subject, Partition: h1.Partition, GenerationID: "gen-2",
		CreatedAt: clk(), RetainUntil: clk().Add(time.Hour), Reason: "expired generation",
	}); err != nil {
		t.Fatalf("RecordTombstone gen-2: %v", err)
	}
	if _, err := pubReopened.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation: incAfterRestart, OwnerEpoch: 1, ExpectedHead: res.Head,
		TargetGenerationID: "gen-2", NewGenerationID: "gen-5-tomb", OperationID: "op-restore-tomb",
		AsOf: clk(), ApprovedManifestDigest: testDigest("manifest-policy-2"),
		CurrentMemoryPin: "pin-current", CurrentPolicyRevision: "policy-2",
		CurrentDisclosureRev: "disc-2", CurrentConfigRef: self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM: revWM, LiveLedgerCheckpoint: "L10", LiveHostStateRevision: "host-rev-10",
	}); !errors.Is(err, self.ErrTombstoned) {
		t.Fatalf("expected ErrTombstoned restoring tombstoned gen-2, got %v", err)
	}

	// Revoking a REQUIRED source immediately blocks LoadHeadGeneration!
	if _, err := pubReopened.RecordRevocation(ctx, self.RevocationRecord{
		Schema:    self.SchemaVersion,
		ID:        "rev-builds-2",
		Subject:   inc.Subject,
		Partition: h1.Partition,
		SourceID:  "builds",
		Revision:  2,
		RevokedAt: clk(),
		Reason:    "required source revoked",
	}); err != nil {
		t.Fatalf("RecordRevocation required: %v", err)
	}
	_, _, _, err = pubReopened.LoadHeadGeneration(ctx, inc.Subject, h1.Partition)
	assertDiagCode(t, err, self.DiagPinChanged)
}

// -----------------------------------------------------------------------------
// Tests: C20 — Tombstone persistence across reopen & Mark-and-Sweep GC/Retention
// -----------------------------------------------------------------------------

func TestC20TombstonesLeasesAndGCRetentionMarkAndSweep(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	clk, advance := storeTestClock(baseTime)
	store := newMemBackingStore()
	pol := self.RetentionPolicy{
		Schema:            self.SchemaVersion,
		RetentionPeriod:   3 * time.Hour,
		MaxVersions:       2,
		ScratchQuotaBytes: 64 << 20,
	}
	pub := store.reopen(t, clk, &pol)
	inc := storeTestPrimary(baseTime, "cfg-a")

	// Publish a sibling partition "beta" on the same shared ObjectStore so we prove GC never sweeps sibling live objects!
	betaAud := testAudience()
	betaAud.Conversation = "beta"
	betaGen := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
		aud: betaAud, seq: 1, genID: "beta-gen-1", opID: "op-beta-1", asOf: clk(), uniqueTag: "beta-only",
	})
	if _, err := pub.Publish(ctx, inc, 1, nil, betaGen); err != nil {
		t.Fatalf("publish sibling partition: %v", err)
	}
	betaFacet, _ := betaGen.Facet(self.FacetOperations)

	// Publish gen-1 .. gen-5 in "alpha" at 1-hour intervals, sharing FacetIdentity across all 5!
	var prevHead *self.HeadValue
	gens := make([]self.Generation, 5)
	for i := range 5 {
		seq := self.Uint64Str(i + 1)
		id := fmt.Sprintf("gen-%d", seq)
		parent := ""
		if prevHead != nil {
			parent = prevHead.GenerationID
		}
		g := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
			seq: seq, genID: id, parentID: parent, opID: fmt.Sprintf("op-%d", seq),
			asOf: clk(), sharedIdentity: true, uniqueTag: id,
		})
		h, err := pub.Publish(ctx, inc, 1, prevHead, g)
		if err != nil {
			t.Fatalf("publish %s: %v", id, err)
		}
		gens[i] = g
		cp := h
		prevHead = &cp
		advance(time.Hour)
	}
	alphaPart := gens[0].Partition
	sharedIdentityFacet, _ := gens[0].Facet(self.FacetIdentity)
	gen1UniqueFacet, _ := gens[0].Facet(self.FacetOperations)
	gen2UniqueFacet, _ := gens[1].Facet(self.FacetOperations)

	// Stage an orphan object (simulating crashed pre-CAS staging).
	orphanDig, err := pub.StageObject(ctx, []byte(`{"orphan":"staged-before-crash"}`))
	if err != nil {
		t.Fatalf("stage orphan: %v", err)
	}
	// Stage an object protected by a pending intent.
	pendingDig, err := pub.StageObject(ctx, []byte(`{"pending":"in-flight-intent"}`))
	if err != nil {
		t.Fatalf("stage pending: %v", err)
	}
	_ = store.PutIntent(ctx, self.PublicationIntent{
		Schema: self.SchemaVersion, OperationID: "op-inflight", Subject: inc.Subject, Partition: alphaPart,
		ExpectedParentID: "gen-5", ExpectedSequence: 5, GenerationID: "gen-6-pending", Sequence: 6,
		LogicalDigest: testDigest("p-log"), PublicationDigest: testDigest("p-pub"),
		CutDigest: testDigest("p-cut"), ManifestDigest: pendingDig, OwnerEpoch: 1, InstanceID: inc.InstanceID,
		State: self.IntentPending, ObjectDigests: []self.Digest{pendingDig}, CreatedAt: clk(), UpdatedAt: clk(),
	})

	// Record a durable revocation and a durable tombstone for deleted optional object!
	optDig, err := pub.StageObject(ctx, []byte(`{"optional":"deleted-data"}`))
	if err != nil {
		t.Fatalf("stage optional: %v", err)
	}
	if _, err := pub.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-opt-1", Subject: inc.Subject, Partition: alphaPart,
		SourceID: "optional-notes", Revision: 1, RevokedAt: clk(), Reason: "withdrawn",
	}); err != nil {
		t.Fatalf("RecordRevocation: %v", err)
	}
	if err := pub.RecordTombstone(ctx, self.TombstoneRecord{
		Schema: self.SchemaVersion, ID: "ts-opt-1", Kind: self.TombstoneOptionalData,
		Subject: inc.Subject, Partition: alphaPart, TargetDigest: optDig, MaxSequence: 4,
		CreatedAt: baseTime.Add(2 * time.Hour), RetainUntil: baseTime.Add(6 * time.Hour), Reason: "deleted optional data",
	}); err != nil {
		t.Fatalf("RecordTombstone: %v", err)
	}

	// Acquire an active ReaderLease on old gen-2 (outside MaxVersions=2 and older than RetentionPeriod=3h!).
	lease, err := pub.AcquireReaderLease(ctx, inc.Subject, alphaPart, "gen-2", "lease-reader-1", "reader-a", 4*time.Hour)
	if err != nil {
		t.Fatalf("AcquireReaderLease: %v", err)
	}

	// Simulate cold reopen before checking tombstone persistence and running GC!
	pubReopened := store.reopen(t, clk, &pol)

	// Tombstoned optional object MUST refuse to load after reopen (never reconstructed from caches!).
	if _, err := pubReopened.LoadObject(ctx, inc.Subject, alphaPart, optDig); !errors.Is(err, self.ErrTombstoned) {
		t.Fatalf("expected ErrTombstoned on tombstoned optional object after reopen, got %v", err)
	}

	// GC fails closed if LeaseTracker returns an error (zero deletions!).
	store.failListLeases = errors.New("lease store unavailable")
	if _, err := pubReopened.RunGC(ctx, inc.Subject, alphaPart, baseTime.Add(5*time.Hour)); err == nil {
		t.Fatal("GC must fail closed when LeaseTracker errors")
	}
	store.failListLeases = nil
	if has, _ := store.Has(ctx, orphanDig); !has {
		t.Fatal("failed GC must not delete any objects")
	}

	// DryRun reports reclaimable items without mutating anything.
	dryRep, err := pubReopened.RunGCWithOptions(ctx, inc.Subject, alphaPart, baseTime.Add(5*time.Hour), self.GCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("DryRun GC: %v", err)
	}
	if len(dryRep.GenerationsReclaimed) == 0 || len(dryRep.ObjectsReclaimed) == 0 {
		t.Fatalf("expected DryRun to identify reclaimable gens/objects: %+v", dryRep)
	}
	if has, _ := store.Has(ctx, orphanDig); !has {
		t.Fatal("DryRun mutated ObjectStore")
	}

	// Live GC at baseTime + 5h:
	// - gen-5 (active head) & gen-4 (within MaxVersions=2 & RetentionPeriod=3h) RETAINED
	// - gen-2 PROTECTED by active ReaderLease
	// - gen-1 and gen-3 RECLAIMED (+ generation tombstones created)
	// - orphanDig and gen-1 unique facet RECLAIMED
	// - sharedIdentityFacet, gen-2 unique facet, pendingDig, and sibling betaFacet RETAINED!
	// - rev-opt-1 PRESERVED, ts-opt-1 PRESERVED (RetainUntil = base+6h > base+5h AND gen-2 seq<=2 active)!
	rep1, err := pubReopened.RunGC(ctx, inc.Subject, alphaPart, baseTime.Add(5*time.Hour))
	if err != nil {
		t.Fatalf("RunGC pass 1: %v", err)
	}
	if rep1.ActiveHeadID != "gen-5" || rep1.GenerationsRetained != 3 || rep1.RevocationsPreserved != 1 {
		t.Fatalf("unexpected GC pass 1 summary: %+v", rep1)
	}
	if !slices.Equal(rep1.LeaseProtectedIDs, []string{"gen-2"}) {
		t.Fatalf("LeaseProtectedIDs = %v, want [gen-2]", rep1.LeaseProtectedIDs)
	}
	if !slices.Contains(rep1.GenerationsReclaimed, "gen-1") || !slices.Contains(rep1.GenerationsReclaimed, "gen-3") {
		t.Fatalf("expected gen-1 and gen-3 reclaimed, got %v", rep1.GenerationsReclaimed)
	}
	if has, _ := store.Has(ctx, orphanDig); has {
		t.Fatal("orphan staged object should have been reclaimed")
	}
	if has, _ := store.Has(ctx, gen1UniqueFacet.ObjectRef.Digest); has {
		t.Fatal("expired gen-1 unique object should have been reclaimed")
	}
	if has, _ := store.Has(ctx, sharedIdentityFacet.ObjectRef.Digest); !has {
		t.Fatal("shared identity facet object must be protected by active head")
	}
	if has, _ := store.Has(ctx, gen2UniqueFacet.ObjectRef.Digest); !has {
		t.Fatal("gen-2 unique object must be protected by active ReaderLease")
	}
	if has, _ := store.Has(ctx, pendingDig); !has {
		t.Fatal("pending intent staged object must be protected during GC")
	}
	if has, _ := store.Has(ctx, betaFacet.ObjectRef.Digest); !has {
		t.Fatal("sibling partition object must be protected during GC")
	}
	if len(rep1.TombstonesReclaimed) != 0 || rep1.TombstonesPreserved < 1 {
		t.Fatalf("expected tombstones preserved in pass 1, got %+v", rep1)
	}

	// Reclaimed gen-1 now fails LoadGeneration with ErrTombstoned (generation tombstone persists!).
	if _, err := pubReopened.LoadGeneration(ctx, inc.Subject, alphaPart, "gen-1"); !errors.Is(err, self.ErrTombstoned) {
		t.Fatalf("expected ErrTombstoned loading reclaimed gen-1, got %v", err)
	}

	// Release reader lease on gen-2, pass gen-3-like rollback anchor test (protect gen-4 explicitly once via GCOptions),
	// then run without rollback anchor so gen-2 and gen-4 age out leaving only active head gen-5.
	if err := pubReopened.ReleaseReaderLease(ctx, inc.Subject, alphaPart, lease.LeaseID); err != nil {
		t.Fatalf("ReleaseReaderLease: %v", err)
	}
	repAnchor, err := pubReopened.RunGCWithOptions(ctx, inc.Subject, alphaPart, baseTime.Add(10*time.Hour), self.GCOptions{
		ProtectedGenerationIDs: []string{"gen-4"},
	})
	if err != nil {
		t.Fatalf("RunGC with rollback anchor: %v", err)
	}
	if repAnchor.GenerationsRetained != 2 || !slices.Contains(repAnchor.GenerationsReclaimed, "gen-2") {
		t.Fatalf("expected gen-5 + rollback anchor gen-4 retained and gen-2 reclaimed: %+v", repAnchor)
	}
	rep2, err := pubReopened.RunGC(ctx, inc.Subject, alphaPart, baseTime.Add(10*time.Hour))
	if err != nil {
		t.Fatalf("RunGC pass 2: %v", err)
	}
	if !slices.Contains(rep2.GenerationsReclaimed, "gen-4") {
		t.Fatalf("expected gen-4 reclaimed once rollback anchor removed, got %v", rep2.GenerationsReclaimed)
	}
	if has, _ := store.Has(ctx, gen2UniqueFacet.ObjectRef.Digest); has {
		t.Fatal("gen-2 unique object should be reclaimed after lease release")
	}
	// Active head gen-5 is STILL protected even at baseTime + 10h (> RetentionPeriod=3h)!
	if rep2.GenerationsRetained != 1 || rep2.ActiveHeadID != "gen-5" {
		t.Fatalf("active head gen-5 must remain protected regardless of age: %+v", rep2)
	}
	if _, _, ok, err := pubReopened.LoadHeadGeneration(ctx, inc.Subject, alphaPart); err != nil || !ok {
		t.Fatalf("active head unreadable after GC: ok=%v err=%v", ok, err)
	}
	// ts-opt-1 can now expire because RetainUntil (base+6h) passed AND min retained sequence (5) > MaxSequence (2) AND oldest retained (base+4h) > CreatedAt (base+2h)!
	if !slices.Contains(rep2.TombstonesReclaimed, "ts-opt-1") {
		t.Fatalf("expected ts-opt-1 to expire once older snapshots cleared, got reclaimed=%v", rep2.TombstonesReclaimed)
	}
	// Revocations NEVER deleted by GC!
	if rep2.RevocationsPreserved != 1 {
		t.Fatalf("RevocationsPreserved = %d, want 1", rep2.RevocationsPreserved)
	}
}

// -----------------------------------------------------------------------------
// Tests: C18 — Missing-intent reconciliation & SameBinding protection (#222)
// -----------------------------------------------------------------------------

func TestC18MissingIntentReconciliationAndSameBindingProtection(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	pol := self.DefaultRetentionPolicy()

	seedChain := func(t *testing.T, n int) (*memBackingStore, func() time.Time, func(time.Duration), self.Incarnation, []self.HeadValue, []self.Generation) {
		t.Helper()
		ctx := context.Background()
		clk, advance := storeTestClock(now)
		store := newMemBackingStore()
		pub := store.reopen(t, clk, &pol)
		inc := storeTestPrimary(now, "cfg-a")
		heads := make([]self.HeadValue, 0, n)
		gens := make([]self.Generation, 0, n)
		var prev *self.HeadValue
		for i := 1; i <= n; i++ {
			parent := ""
			if prev != nil {
				parent = prev.GenerationID
			}
			g := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
				seq: self.Uint64Str(i), genID: fmt.Sprintf("gen-%d", i), parentID: parent,
				opID: fmt.Sprintf("op-%d", i), asOf: clk(),
			})
			h, err := pub.Publish(ctx, inc, 1, prev, g)
			if err != nil {
				t.Fatalf("seed gen-%d: %v", i, err)
			}
			heads = append(heads, h)
			gens = append(gens, g)
			cp := h
			prev = &cp
			advance(time.Minute)
		}
		return store, clk, advance, inc, heads, gens
	}

	t.Run("lost_intent_current_head_reconciles_committed_and_blocks_changed_binding_cas", func(t *testing.T) {
		ctx := context.Background()
		store, clk, _, inc, heads, gens := seedChain(t, 1)
		part := heads[0].Partition

		// Lose ONLY op-1's intent record, then cold-reopen.
		store.deleteIntent(inc.Subject, part, "op-1")
		pubReopened := store.reopen(t, clk, &pol)

		// ReconcileIntent(op-1) MUST prove durable commit on current head (NOT ReconcileAbsent!).
		res, err := pubReopened.ReconcileIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || res.Outcome != self.ReconcileCommitted || res.ProvenInAncestry || res.Head == nil || *res.Head != heads[0] {
			t.Fatalf("lost intent on current head: got res=%+v err=%v, want ReconcileCommitted head=%+v", res, err, heads[0])
		}

		// Idempotent retry with EXACT SAME binding returns committed head with ZERO extra CAS.
		casBefore := store.casCalls.Load()
		retryHead, err := pubReopened.Publish(ctx, inc, 1, nil, gens[0])
		if err != nil || retryHead != heads[0] {
			t.Fatalf("idempotent retry after lost intent failed: got head=%+v err=%v", retryHead, err)
		}
		if store.casCalls.Load() != casBefore {
			t.Fatalf("idempotent retry executed CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}

		// Attack #1 (#222): Successor with CHANGED payload reusing operationID = "op-1" on top of current head1!
		changedSucc := stageSyntheticCandidate(t, ctx, pubReopened, stagedCandidateOpts{
			seq: 2, genID: "gen-2-reused-op1", parentID: heads[0].GenerationID,
			opID: "op-1", asOf: clk(), uniqueTag: "changed-successor-payload",
		})
		_, err = pubReopened.Publish(ctx, inc, 1, &heads[0], changedSucc)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrOutcomeUncertain + ErrConflict on reused op-1 with changed binding, got %v", err)
		}
		if store.casCalls.Load() != casBefore {
			t.Fatalf("changed-binding reuse bypassed SameBinding and called CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}
		if qs, _ := store.ListQuarantines(ctx, inc.Subject, part); len(qs) == 0 || qs[0].Cleared {
			t.Fatalf("expected active quarantine after changed-binding missing-intent reuse, got %+v", qs)
		}
		// Subsequent blind publish stays blocked with ZERO CAS.
		blind := stageSyntheticCandidate(t, ctx, pubReopened, stagedCandidateOpts{
			seq: 2, genID: "gen-2-blind", parentID: heads[0].GenerationID, opID: "op-2-blind", asOf: clk(),
		})
		_, err = store.reopen(t, clk, &pol).Publish(ctx, inc, 1, &heads[0], blind)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if store.casCalls.Load() != casBefore {
			t.Fatalf("blind publish after quarantine called CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}

		// Attack #2: Same parent/sequence/genID with CHANGED disclosure/cut reusing "op-1" after lost intent.
		store2, clk2, _, inc2, heads2, gens2 := seedChain(t, 1)
		part2 := heads2[0].Partition
		store2.deleteIntent(inc2.Subject, part2, "op-1")
		pub2 := store2.reopen(t, clk2, &pol)
		cas2 := store2.casCalls.Load()
		alteredCut := gens2[0].Clone()
		alteredCut.Cut.DisclosureRevision = "disc-tampered"
		alteredCut.PublicationDigest = ""
		_, err = pub2.Publish(ctx, inc2, 1, nil, alteredCut)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrConflict on altered cut with lost intent, got %v", err)
		}
		if store2.casCalls.Load() != cas2 {
			t.Fatalf("altered cut with lost intent executed CAS (%d -> %d)", cas2, store2.casCalls.Load())
		}
	})

	t.Run("lost_intent_advanced_head_proves_ancestry_and_blocks_changed_binding_cas", func(t *testing.T) {
		ctx := context.Background()
		store, clk, _, inc, heads, gens := seedChain(t, 3)
		part := heads[0].Partition

		// Lose ONLY op-1's intent while head is already advanced to gen-3; cold reopen.
		store.deleteIntent(inc.Subject, part, "op-1")
		pubReopened := store.reopen(t, clk, &pol)

		// ReconcileIntent(op-1) MUST walk verified ancestry gen-3 -> gen-2 -> gen-1 and prove commit!
		res, err := pubReopened.ReconcileIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || res.Outcome != self.ReconcileCommitted || !res.ProvenInAncestry || res.Head == nil || *res.Head != heads[0] {
			t.Fatalf("lost intent with advanced head: got res=%+v err=%v, want ProvenInAncestry head=%+v", res, err, heads[0])
		}

		// Idempotent retry of op-1 with EXACT SAME binding succeeds with ZERO CAS!
		casBefore := store.casCalls.Load()
		h1Retry, err := pubReopened.Publish(ctx, inc, 1, nil, gens[0])
		if err != nil || h1Retry != heads[0] {
			t.Fatalf("idempotent ancestor retry after lost intent failed: got %+v err=%v", h1Retry, err)
		}
		if store.casCalls.Load() != casBefore {
			t.Fatalf("idempotent ancestor retry executed CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}

		// Genuinely new operation op-4 on top of gen-3 MUST STILL SUCCEED while lineage is intact!
		cand4 := stageSyntheticCandidate(t, ctx, pubReopened, stagedCandidateOpts{
			seq: 4, genID: "gen-4", parentID: heads[2].GenerationID, opID: "op-4", asOf: clk(),
		})
		head4, err := pubReopened.Publish(ctx, inc, 1, &heads[2], cand4)
		if err != nil || head4.GenerationID != "gen-4" || head4.Sequence != 4 {
			t.Fatalf("genuinely new op-4 after unrelated lost intent failed: head4=%+v err=%v", head4, err)
		}

		// Changed-binding successor gen-5 reusing committed ancestor "op-1" MUST fail closed with ZERO CAS!
		casBeforeReuse := store.casCalls.Load()
		reusedCand := stageSyntheticCandidate(t, ctx, pubReopened, stagedCandidateOpts{
			seq: 5, genID: "gen-5-reuse-op1", parentID: head4.GenerationID,
			opID: "op-1", asOf: clk(), uniqueTag: "reused-ancestor-op1",
		})
		_, err = pubReopened.Publish(ctx, inc, 1, &head4, reusedCand)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrOutcomeUncertain + ErrConflict reusing ancestor op-1, got %v", err)
		}
		if store.casCalls.Load() != casBeforeReuse {
			t.Fatalf("reusing ancestor op-1 executed CAS (%d -> %d)", casBeforeReuse, store.casCalls.Load())
		}
		if qs, _ := store.ListQuarantines(ctx, inc.Subject, part); len(qs) == 0 || qs[0].Cleared {
			t.Fatalf("expected active quarantine after ancestor op-1 reuse, got %+v", qs)
		}
	})

	t.Run("lost_intent_restore_as_successor_idempotent_retry_and_changed_binding_rejected", func(t *testing.T) {
		ctx := context.Background()
		store, clk, _, inc, heads, _ := seedChain(t, 3)
		part := heads[0].Partition
		pub := store.reopen(t, clk, &pol)
		wm, err := store.RevocationWatermark(ctx, inc.Subject, part)
		if err != nil {
			t.Fatalf("RevocationWatermark: %v", err)
		}

		restoreReq := self.RestoreAsSuccessorRequest{
			Incarnation:            inc,
			OwnerEpoch:             1,
			ExpectedHead:           heads[2],
			TargetGenerationID:     "gen-1",
			NewGenerationID:        "gen-4-restored",
			OperationID:            "op-restore-4",
			AsOf:                   clk(),
			ApprovedManifestDigest: testDigest("manifest-policy-1"),
			CurrentMemoryPin:       "pin-restore-4",
			CurrentPolicyRevision:  "policy-1",
			CurrentDisclosureRev:   "disc-1",
			CurrentConfigRef:       self.ConfigRef{ID: "cfg-a"},
			CurrentRevocationWM:    wm,
			LiveLedgerCheckpoint:   "L4",
			LiveHostStateRevision:  "host-rev-4",
		}
		res4, err := pub.RestoreAsSuccessor(ctx, restoreReq)
		if err != nil || res4.Head.Sequence != 4 {
			t.Fatalf("RestoreAsSuccessor: res=%+v err=%v", res4, err)
		}

		// Lose ONLY op-restore-4 intent and cold-reopen!
		store.deleteIntent(inc.Subject, part, "op-restore-4")
		pubReopened := store.reopen(t, clk, &pol)

		// ReconcileIntent proves op-restore-4 committed.
		recRes, err := pubReopened.ReconcileIntent(ctx, inc.Subject, part, "op-restore-4")
		if err != nil || recRes.Outcome != self.ReconcileCommitted || recRes.Head == nil || *recRes.Head != res4.Head {
			t.Fatalf("ReconcileIntent(op-restore-4) = %+v, err=%v", recRes, err)
		}

		// Exact retry of RestoreAsSuccessor succeeds idempotently with ZERO CAS!
		casBefore := store.casCalls.Load()
		retryRes, err := pubReopened.RestoreAsSuccessor(ctx, restoreReq)
		if err != nil || retryRes.Head != res4.Head {
			t.Fatalf("idempotent RestoreAsSuccessor retry failed: res=%+v err=%v", retryRes, err)
		}
		if store.casCalls.Load() != casBefore {
			t.Fatalf("idempotent RestoreAsSuccessor retry executed CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}

		// Reusing op-restore-4 with a CHANGED restore binding MUST fail closed with ZERO CAS!
		changedReq := restoreReq
		changedReq.ExpectedHead = res4.Head
		changedReq.NewGenerationID = "gen-5-changed-restore"
		changedReq.CurrentPolicyRevision = "policy-changed"
		_, err = pubReopened.RestoreAsSuccessor(ctx, changedReq)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrOutcomeUncertain + ErrConflict on changed RestoreAsSuccessor reuse, got %v", err)
		}
		if store.casCalls.Load() != casBefore {
			t.Fatalf("changed RestoreAsSuccessor reuse executed CAS (%d -> %d)", casBefore, store.casCalls.Load())
		}
	})

	t.Run("lost_intent_with_corrupt_truncated_regressed_or_unreadable_evidence_fails_closed", func(t *testing.T) {
		ctx := context.Background()

		// Case A: Dangling head (both intent AND retention lost for head op-1).
		storeA, clkA, _, incA, headsA, gensA := seedChain(t, 1)
		partA := headsA[0].Partition
		storeA.deleteIntent(incA.Subject, partA, "op-1")
		_ = storeA.DeleteGenerationRecord(ctx, incA.Subject, partA, "gen-1")
		pubA := storeA.reopen(t, clkA, &pol)
		resA, err := pubA.ReconcileIntent(ctx, incA.Subject, partA, "op-1")
		if err != nil || resA.Outcome != self.ReconcileUncertain {
			t.Fatalf("dangling head missing intent must be ReconcileUncertain, got %+v err=%v", resA, err)
		}
		casA := storeA.casCalls.Load()
		_, err = storeA.reopen(t, clkA, &pol).Publish(ctx, incA, 1, nil, gensA[0])
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if storeA.casCalls.Load() != casA {
			t.Fatal("dangling head allowed CAS")
		}

		// Case B: Truncated lineage (gen-2 retention deleted without tombstone) + lost op-1 intent.
		storeB, clkB, _, incB, headsB, _ := seedChain(t, 3)
		partB := headsB[0].Partition
		storeB.deleteIntent(incB.Subject, partB, "op-1")
		_ = storeB.DeleteGenerationRecord(ctx, incB.Subject, partB, "gen-2")
		pubB := storeB.reopen(t, clkB, &pol)
		resB1, err := pubB.ReconcileIntent(ctx, incB.Subject, partB, "op-1")
		if err != nil || resB1.Outcome != self.ReconcileUncertain {
			t.Fatalf("truncated lineage must yield ReconcileUncertain for op-1, got %+v err=%v", resB1, err)
		}
		resB2, err := storeB.reopen(t, clkB, &pol).ReconcileIntent(ctx, incB.Subject, partB, "op-never-existed")
		if err != nil || resB2.Outcome != self.ReconcileUncertain {
			t.Fatalf("truncated lineage must yield ReconcileUncertain for unknown op, got %+v err=%v", resB2, err)
		}
		casB := storeB.casCalls.Load()
		candB := stageSyntheticCandidate(t, ctx, pubB, stagedCandidateOpts{
			seq: 4, genID: "gen-4", parentID: headsB[2].GenerationID, opID: "op-4", asOf: clkB(),
		})
		_, err = storeB.reopen(t, clkB, &pol).Publish(ctx, incB, 1, &headsB[2], candB)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if storeB.casCalls.Load() != casB {
			t.Fatal("truncated lineage allowed CAS")
		}

		// Case C: Unreadable HeadStore during missing-intent reconciliation.
		storeC, clkC, _, incC, headsC, gensC := seedChain(t, 1)
		partC := headsC[0].Partition
		storeC.deleteIntent(incC.Subject, partC, "op-1")
		storeC.failGetHeadErr = errors.New("head store io failure")
		resC, err := storeC.reopen(t, clkC, &pol).ReconcileIntent(ctx, incC.Subject, partC, "op-1")
		if err != nil || resC.Outcome != self.ReconcileUncertain {
			t.Fatalf("unreadable head must yield ReconcileUncertain, got %+v err=%v", resC, err)
		}
		casC := storeC.casCalls.Load()
		_, err = storeC.reopen(t, clkC, &pol).Publish(ctx, incC, 1, nil, gensC[0])
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if storeC.casCalls.Load() != casC {
			t.Fatal("unreadable head allowed CAS")
		}

		// Case D: Head regressed from gen-2 back to gen-1 after op-2 intent was lost (gen-2 still in RetentionStore).
		storeD, clkD, _, incD, headsD, gensD := seedChain(t, 2)
		partD := headsD[0].Partition
		storeD.deleteIntent(incD.Subject, partD, "op-2")
		storeD.setRawHead(headsD[0])
		resD, err := storeD.reopen(t, clkD, &pol).ReconcileIntent(ctx, incD.Subject, partD, "op-2")
		if err != nil || resD.Outcome != self.ReconcileUncertain {
			t.Fatalf("regressed head with lost op-2 intent must yield ReconcileUncertain, got %+v err=%v", resD, err)
		}
		casD := storeD.casCalls.Load()
		_, err = storeD.reopen(t, clkD, &pol).Publish(ctx, incD, 1, &headsD[0], gensD[1])
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if storeD.casCalls.Load() != casD {
			t.Fatal("regressed head with lost intent allowed CAS")
		}

		// Case E: GetIntent returns !ok while ListIntents still includes op-1 (intent index inconsistency).
		storeE, clkE, _, incE, headsE, gensE := seedChain(t, 1)
		partE := headsE[0].Partition
		storeE.omitGetIntentOp = "op-1"
		resE, err := storeE.reopen(t, clkE, &pol).ReconcileIntent(ctx, incE.Subject, partE, "op-1")
		if err != nil || resE.Outcome != self.ReconcileUncertain {
			t.Fatalf("GetIntent/ListIntents inconsistency must yield ReconcileUncertain, got %+v err=%v", resE, err)
		}
		casE := storeE.casCalls.Load()
		_, err = storeE.reopen(t, clkE, &pol).Publish(ctx, incE, 1, nil, gensE[0])
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if storeE.casCalls.Load() != casE {
			t.Fatal("intent store inconsistency allowed CAS")
		}

		// Case F: Lost op-1 intent on current head whose facet object is truncated.
		storeF, clkF, _, incF, headsF, _ := seedChain(t, 1)
		partF := headsF[0].Partition
		storeF.deleteIntent(incF.Subject, partF, "op-1")
		recF, _, _ := storeF.GetGenerationRecord(ctx, incF.Subject, partF, "gen-1")
		facetDig := recF.ObjectDigests[0]
		if facetDig == recF.ManifestDigest {
			facetDig = recF.ObjectDigests[1]
		}
		storeF.tamperObject(facetDig, []byte(`{"truncated`))
		resF, err := storeF.reopen(t, clkF, &pol).ReconcileIntent(ctx, incF.Subject, partF, "op-1")
		if err != nil || resF.Outcome != self.ReconcileUncertain {
			t.Fatalf("corrupt facet on current head with lost intent must yield ReconcileUncertain, got %+v err=%v", resF, err)
		}
	})

	t.Run("genuinely_new_operation_and_absent_reconcile_preserved_including_after_gc", func(t *testing.T) {
		ctx := context.Background()
		clk, advance := storeTestClock(now)
		store := newMemBackingStore()
		gcPol := self.RetentionPolicy{Schema: self.SchemaVersion, RetentionPeriod: 2 * time.Hour, MaxVersions: 1, ScratchQuotaBytes: 64 << 20}
		pub := store.reopen(t, clk, &gcPol)
		inc := storeTestPrimary(now, "cfg-a")
		aud := testAudience()
		part := aud.PartitionKey()

		// Empty partition: ReconcileIntent("op-never") -> ReconcileAbsent with 0 quarantines.
		resEmpty, err := pub.ReconcileIntent(ctx, inc.Subject, part, "op-never")
		if err != nil || resEmpty.Outcome != self.ReconcileAbsent {
			t.Fatalf("empty partition ReconcileIntent = %+v, err=%v", resEmpty, err)
		}
		if qs, _ := store.ListQuarantines(ctx, inc.Subject, part); len(qs) != 0 {
			t.Fatalf("empty partition absence check created unexpected quarantine: %+v", qs)
		}

		// Publish gen-1, gen-2, gen-3 spaced by 1 hour.
		var prev *self.HeadValue
		for i := 1; i <= 3; i++ {
			parent := ""
			if prev != nil {
				parent = prev.GenerationID
			}
			g := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
				seq: self.Uint64Str(i), genID: fmt.Sprintf("gen-%d", i), parentID: parent,
				opID: fmt.Sprintf("op-%d", i), asOf: clk(),
			})
			h, err := pub.Publish(ctx, inc, 1, prev, g)
			if err != nil {
				t.Fatalf("publish gen-%d: %v", i, err)
			}
			cp := h
			prev = &cp
			advance(time.Hour)
		}

		// Intact populated partition: unknown op-never -> ReconcileAbsent, 0 quarantines.
		resIntact, err := store.reopen(t, clk, &gcPol).ReconcileIntent(ctx, inc.Subject, part, "op-never")
		if err != nil || resIntact.Outcome != self.ReconcileAbsent {
			t.Fatalf("intact partition ReconcileIntent(op-never) = %+v, err=%v", resIntact, err)
		}

		// Run GC to reclaim gen-1 and gen-2 (tombstones + committed intents remain).
		rep, err := store.reopen(t, clk, &gcPol).RunGC(ctx, inc.Subject, part, clk())
		if err != nil || len(rep.GenerationsReclaimed) != 2 {
			t.Fatalf("RunGC expected 2 reclaimed generations, got rep=%+v err=%v", rep, err)
		}

		// After GC (with committed intents intact), ReconcileIntent("op-never") is STILL ReconcileAbsent
		// and genuinely new Publish(gen-4, op-4) STILL SUCCEEDS!
		pubAfterGC := store.reopen(t, clk, &gcPol)
		resPostGC, err := pubAfterGC.ReconcileIntent(ctx, inc.Subject, part, "op-never")
		if err != nil || resPostGC.Outcome != self.ReconcileAbsent {
			t.Fatalf("post-GC ReconcileIntent(op-never) = %+v, err=%v", resPostGC, err)
		}
		cand4 := stageSyntheticCandidate(t, ctx, pubAfterGC, stagedCandidateOpts{
			seq: 4, genID: "gen-4", parentID: prev.GenerationID, opID: "op-4", asOf: clk(),
		})
		head4, err := pubAfterGC.Publish(ctx, inc, 1, prev, cand4)
		if err != nil || head4.Sequence != 4 {
			t.Fatalf("genuinely new Publish after GC failed: head4=%+v err=%v", head4, err)
		}

		// Now ALSO lose op-1's intent after gen-1 was GC-reclaimed: op-1 is now UNKNOWABLE -> MUST fail closed!
		store.deleteIntent(inc.Subject, part, "op-1")
		resLostGC, err := store.reopen(t, clk, &gcPol).ReconcileIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || resLostGC.Outcome != self.ReconcileUncertain {
			t.Fatalf("lost intent for GC-reclaimed gen-1 must yield ReconcileUncertain, got %+v err=%v", resLostGC, err)
		}
		casBefore := store.casCalls.Load()
		cand5 := stageSyntheticCandidate(t, ctx, pubAfterGC, stagedCandidateOpts{
			seq: 5, genID: "gen-5-reuse", parentID: head4.GenerationID, opID: "op-1", asOf: clk(),
		})
		_, err = store.reopen(t, clk, &gcPol).Publish(ctx, inc, 1, &head4, cand5)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if store.casCalls.Load() != casBefore {
			t.Fatal("lost intent for GC-reclaimed generation allowed CAS")
		}
	})

	t.Run("publish_without_intent_store_still_enforces_same_binding", func(t *testing.T) {
		ctx := context.Background()
		clk, _ := storeTestClock(now)
		store := newMemBackingStore()
		pub, err := self.NewLocalPublisher(self.LocalPublisherConfig{
			Objects:         store,
			Heads:           store,
			Retention:       store,
			Quarantine:      store,
			RetentionPolicy: &pol,
			Clock:           clk,
		})
		if err != nil {
			t.Fatalf("NewLocalPublisher: %v", err)
		}
		inc := storeTestPrimary(now, "cfg-a")
		gen1 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-1", opID: "op-1", asOf: now})
		head1, err := pub.Publish(ctx, inc, 1, nil, gen1)
		if err != nil {
			t.Fatalf("publish gen-1 without IntentStore: %v", err)
		}
		casAfter1 := store.casCalls.Load()

		// Exact retry succeeds idempotently with 0 extra CAS.
		h1Retry, err := pub.Publish(ctx, inc, 1, nil, gen1)
		if err != nil || h1Retry != head1 || store.casCalls.Load() != casAfter1 {
			t.Fatalf("idempotent retry without IntentStore failed: h=%+v err=%v cas=%d", h1Retry, err, store.casCalls.Load())
		}

		// Changed-binding successor reusing op-1 fails closed with 0 extra CAS.
		gen2Reuse := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
			seq: 2, genID: "gen-2", parentID: head1.GenerationID, opID: "op-1", asOf: now,
		})
		_, err = pub.Publish(ctx, inc, 1, &head1, gen2Reuse)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrConflict) || store.casCalls.Load() != casAfter1 {
			t.Fatalf("reused op-1 without IntentStore was not blocked cleanly: err=%v cas=%d", err, store.casCalls.Load())
		}
	})

	t.Run("same_sequence_fork_genesis_and_advanced_head_fail_closed", func(t *testing.T) {
		ctx := context.Background()

		// Subcase A (@v-5): Valid genesis head G1/op-1 plus a second structurally valid retained G1b/op-B at seq=1.
		storeA, clkA, _, incA, headsA, _ := seedChain(t, 1)
		pubA := storeA.reopen(t, clkA, &pol)
		partA := headsA[0].Partition
		g1b := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{
			seq: 1, genID: "gen-1b-fork", opID: "op-B-fork", asOf: clkA(), uniqueTag: "fork-seq1",
		})
		cutDig1b, pubDig1b, err := self.ComputeGenerationPublicationIdentity(g1b)
		if err != nil {
			t.Fatalf("ComputeGenerationPublicationIdentity(g1b): %v", err)
		}
		raw1b, err := self.CanonicalJSON(g1b)
		if err != nil {
			t.Fatalf("CanonicalJSON(g1b): %v", err)
		}
		manDig1b, err := pubA.StageObject(ctx, raw1b)
		if err != nil {
			t.Fatalf("StageObject(g1b): %v", err)
		}
		digs1b := []self.Digest{manDig1b, g1b.SourceIndexRef.Digest}
		for _, f := range g1b.Facets {
			digs1b = append(digs1b, f.ObjectRef.Digest)
		}
		if err := storeA.RecordGeneration(ctx, self.RetainedGeneration{
			Schema: self.SchemaVersion, Subject: incA.Subject, Partition: partA,
			GenerationID: g1b.GenerationID, Sequence: 1, LogicalDigest: g1b.LogicalDigest,
			PublicationDigest: pubDig1b, ManifestDigest: manDig1b, CutDigest: cutDig1b,
			PublicationOperation: g1b.PublicationOperation, OwnerEpoch: 1, PublishedAt: clkA(),
			ObjectDigests: digs1b,
		}); err != nil {
			t.Fatalf("RecordGeneration(g1b): %v", err)
		}

		// ReconcileIntent for fresh "op-C" BEFORE and AFTER cold reopen must return ReconcileUncertain (never ReconcileAbsent).
		resRec, err := storeA.reopen(t, clkA, &pol).ReconcileIntent(ctx, incA.Subject, partA, "op-C")
		if err != nil || resRec.Outcome != self.ReconcileUncertain {
			t.Fatalf("genesis same-sequence fork ReconcileIntent(op-C) = %+v, err=%v; want ReconcileUncertain", resRec, err)
		}
		if qs, _ := storeA.ListQuarantines(ctx, incA.Subject, partA); len(qs) == 0 || qs[0].Cleared {
			t.Fatalf("expected active quarantine on genesis fork, got %+v", qs)
		}
		casA := storeA.casCalls.Load()
		candC := stageSyntheticCandidate(t, ctx, pubA, stagedCandidateOpts{
			seq: 2, genID: "gen-2-c", parentID: headsA[0].GenerationID, opID: "op-C", asOf: clkA(),
		})
		_, err = storeA.reopen(t, clkA, &pol).Publish(ctx, incA, 1, &headsA[0], candC)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || storeA.casCalls.Load() != casA {
			t.Fatalf("post-quarantine fresh Publish(op-C) on genesis fork must fail OutcomeUncertain with 0 CAS: err=%v cas=%d->%d", err, casA, storeA.casCalls.Load())
		}

		// Fresh un-quarantined copy with same genesis fork: direct fresh Publish(op-C) must also fail OutcomeUncertain with 0 CAS!
		storeFresh, clkF, _, incF, headsF, _ := seedChain(t, 1)
		pubF := storeFresh.reopen(t, clkF, &pol)
		partF := headsF[0].Partition
		g1bF := stageSyntheticCandidate(t, ctx, pubF, stagedCandidateOpts{
			seq: 1, genID: "gen-1b-fork", opID: "op-B-fork", asOf: clkF(), uniqueTag: "fork-fresh-seq1",
		})
		cutF, pubDigF, _ := self.ComputeGenerationPublicationIdentity(g1bF)
		rawF, _ := self.CanonicalJSON(g1bF)
		manDigF, err := pubF.StageObject(ctx, rawF)
		if err != nil {
			t.Fatalf("StageObject(g1bF): %v", err)
		}
		if err := storeFresh.RecordGeneration(ctx, self.RetainedGeneration{
			Schema: self.SchemaVersion, Subject: incF.Subject, Partition: partF,
			GenerationID: g1bF.GenerationID, Sequence: 1, LogicalDigest: g1bF.LogicalDigest,
			PublicationDigest: pubDigF, ManifestDigest: manDigF, CutDigest: cutF,
			PublicationOperation: g1bF.PublicationOperation, OwnerEpoch: 1, PublishedAt: clkF(),
			ObjectDigests: []self.Digest{manDigF},
		}); err != nil {
			t.Fatalf("RecordGeneration(g1bF): %v", err)
		}
		casF := storeFresh.casCalls.Load()
		candCF := stageSyntheticCandidate(t, ctx, pubF, stagedCandidateOpts{
			seq: 2, genID: "gen-2-cf", parentID: headsF[0].GenerationID, opID: "op-C", asOf: clkF(),
		})
		_, err = storeFresh.reopen(t, clkF, &pol).Publish(ctx, incF, 1, &headsF[0], candCF)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || storeFresh.casCalls.Load() != casF {
			t.Fatalf("direct fresh Publish(op-C) on genesis fork must fail OutcomeUncertain with 0 CAS: err=%v cas=%d->%d", err, casF, storeFresh.casCalls.Load())
		}

		// Subcase B: Competing committed intent at seq=1 under advanced head gen-2 must fail ReconcileIntent(op-C) and Publish(op-3) with 0 CAS!
		storeAdv, clkAdv, _, incAdv, headsAdv, _ := seedChain(t, 2)
		pubAdv := storeAdv.reopen(t, clkAdv, &pol)
		partAdv := headsAdv[0].Partition
		forkHead := self.HeadValue{
			Schema: self.SchemaVersion, Subject: incAdv.Subject, Partition: partAdv,
			GenerationID: "gen-1b-committed", Sequence: 1, LogicalDigest: testDigest("fork-log-1b"),
			OwnerEpoch: 1, PublicationOperation: "op-B-committed",
		}
		if err := storeAdv.PutIntent(ctx, self.PublicationIntent{
			Schema: self.SchemaVersion, OperationID: "op-B-committed", Subject: incAdv.Subject, Partition: partAdv,
			GenerationID: "gen-1b-committed", Sequence: 1, LogicalDigest: forkHead.LogicalDigest,
			PublicationDigest: testDigest("fork-pub-1b"), CutDigest: testDigest("fork-cut-1b"),
			ManifestDigest: testDigest("fork-man-1b"), OwnerEpoch: 1, InstanceID: incAdv.InstanceID,
			State: self.IntentCommitted, CommittedHead: &forkHead, ObjectDigests: []self.Digest{},
			CreatedAt: clkAdv(), UpdatedAt: clkAdv(),
		}); err != nil {
			t.Fatalf("PutIntent(fork): %v", err)
		}
		resAdv, err := storeAdv.reopen(t, clkAdv, &pol).ReconcileIntent(ctx, incAdv.Subject, partAdv, "op-C")
		if err != nil || resAdv.Outcome != self.ReconcileUncertain {
			t.Fatalf("advanced head with seq-1 committed fork ReconcileIntent(op-C) = %+v, err=%v", resAdv, err)
		}
		casAdv := storeAdv.casCalls.Load()
		candAdv3 := stageSyntheticCandidate(t, ctx, pubAdv, stagedCandidateOpts{
			seq: 3, genID: "gen-3-c", parentID: headsAdv[1].GenerationID, opID: "op-C", asOf: clkAdv(),
		})
		_, err = storeAdv.reopen(t, clkAdv, &pol).Publish(ctx, incAdv, 1, &headsAdv[1], candAdv3)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || storeAdv.casCalls.Load() != casAdv {
			t.Fatalf("fresh Publish(op-C) with seq-1 committed fork allowed CAS or wrong err: err=%v cas=%d->%d", err, casAdv, storeAdv.casCalls.Load())
		}
	})

	t.Run("retention_and_intent_list_vs_point_mismatch_fails_closed", func(t *testing.T) {
		ctx := context.Background()

		// Subcase A: Ancestor gen-2 ListGenerations ManifestDigest disagrees with GetGenerationRecord.
		storeAnc, clkAnc, _, incAnc, headsAnc, _ := seedChain(t, 3)
		pubAnc := storeAnc.reopen(t, clkAnc, &pol)
		partAnc := headsAnc[0].Partition
		cleanG2, okG2, err := storeAnc.GetGenerationRecord(ctx, incAnc.Subject, partAnc, "gen-2")
		if err != nil || !okG2 {
			t.Fatalf("GetGenerationRecord(gen-2): ok=%v err=%v", okG2, err)
		}
		tamperedG2 := cleanG2.Clone()
		tamperedG2.ManifestDigest = testDigest("forged-list-manifest-gen2")
		storeAnc.deleteIntent(incAnc.Subject, partAnc, "op-1")
		storeAnc.overrideListGen = map[string]self.RetainedGeneration{"gen-2": tamperedG2}

		// Both ReconcileIntent(op-1 lost below mismatch) AND fresh ReconcileIntent(op-4) must quarantine and return ReconcileUncertain!
		resOp1, err := storeAnc.reopen(t, clkAnc, &pol).ReconcileIntent(ctx, incAnc.Subject, partAnc, "op-1")
		if err != nil || resOp1.Outcome != self.ReconcileUncertain {
			t.Fatalf("ReconcileIntent(op-1) with gen-2 list-vs-point mismatch = %+v, err=%v", resOp1, err)
		}
		resOp4, err := storeAnc.reopen(t, clkAnc, &pol).ReconcileIntent(ctx, incAnc.Subject, partAnc, "op-4")
		if err != nil || resOp4.Outcome != self.ReconcileUncertain {
			t.Fatalf("ReconcileIntent(op-4) with gen-2 list-vs-point mismatch = %+v, err=%v", resOp4, err)
		}
		casAnc := storeAnc.casCalls.Load()
		candAnc4 := stageSyntheticCandidate(t, ctx, pubAnc, stagedCandidateOpts{
			seq: 4, genID: "gen-4", parentID: headsAnc[2].GenerationID, opID: "op-4", asOf: clkAnc(),
		})
		_, err = storeAnc.reopen(t, clkAnc, &pol).Publish(ctx, incAnc, 1, &headsAnc[2], candAnc4)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || storeAnc.casCalls.Load() != casAnc {
			t.Fatalf("fresh Publish(op-4) with gen-2 list-vs-point mismatch: err=%v cas=%d->%d", err, casAnc, storeAnc.casCalls.Load())
		}

		// Subcase B: Direct fresh Publish(op-4) WITHOUT prior ReconcileIntent quarantine when gen-2 ListGenerations omits/disagrees with GetGenerationRecord.
		storeDir, clkDir, _, incDir, headsDir, _ := seedChain(t, 3)
		pubDir := storeDir.reopen(t, clkDir, &pol)
		partDir := headsDir[0].Partition
		cleanDirG2, _, _ := storeDir.GetGenerationRecord(ctx, incDir.Subject, partDir, "gen-2")
		tamperedDirG2 := cleanDirG2.Clone()
		tamperedDirG2.ManifestDigest = testDigest("forged-direct-manifest-gen2")
		storeDir.overrideListGen = map[string]self.RetainedGeneration{"gen-2": tamperedDirG2}
		casDir := storeDir.casCalls.Load()
		candDir4 := stageSyntheticCandidate(t, ctx, pubDir, stagedCandidateOpts{
			seq: 4, genID: "gen-4-dir", parentID: headsDir[2].GenerationID, opID: "op-4-dir", asOf: clkDir(),
		})
		_, err = storeDir.reopen(t, clkDir, &pol).Publish(ctx, incDir, 1, &headsDir[2], candDir4)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || storeDir.casCalls.Load() != casDir {
			t.Fatalf("direct Publish on gen-2 list-vs-point mismatch: err=%v cas=%d->%d", err, casDir, storeDir.casCalls.Load())
		}

		// Subcase C: Head (gen-1) omitted from ListGenerations while GetGenerationRecord still returns it.
		storeHead, clkH, _, incH, headsH, _ := seedChain(t, 1)
		pubH := storeHead.reopen(t, clkH, &pol)
		partH := headsH[0].Partition
		storeHead.omitListGenID = "gen-1"
		resHead, err := storeHead.reopen(t, clkH, &pol).ReconcileIntent(ctx, incH.Subject, partH, "op-fresh")
		if err != nil || resHead.Outcome != self.ReconcileUncertain {
			t.Fatalf("head omitted from ListGenerations ReconcileIntent = %+v, err=%v", resHead, err)
		}
		casH := storeHead.casCalls.Load()
		candH2 := stageSyntheticCandidate(t, ctx, pubH, stagedCandidateOpts{
			seq: 2, genID: "gen-2-h", parentID: headsH[0].GenerationID, opID: "op-fresh", asOf: clkH(),
		})
		_, err = storeHead.reopen(t, clkH, &pol).Publish(ctx, incH, 1, &headsH[0], candH2)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || storeHead.casCalls.Load() != casH {
			t.Fatalf("Publish with head omitted from ListGenerations: err=%v cas=%d->%d", err, casH, storeHead.casCalls.Load())
		}

		// Subcase D: GC-bridged ancestor ListIntents ManifestDigest disagrees with GetIntent.
		clkGC, advanceGC := storeTestClock(now)
		memGC := newMemBackingStore()
		gcPol := self.RetentionPolicy{Schema: self.SchemaVersion, RetentionPeriod: 2 * time.Hour, MaxVersions: 1, ScratchQuotaBytes: 64 << 20}
		pubGC := memGC.reopen(t, clkGC, &gcPol)
		incGC := storeTestPrimary(now, "cfg-a")
		var prevGC *self.HeadValue
		var headsGC []self.HeadValue
		for i := 1; i <= 3; i++ {
			parent := ""
			if prevGC != nil {
				parent = prevGC.GenerationID
			}
			g := stageSyntheticCandidate(t, ctx, pubGC, stagedCandidateOpts{
				seq: self.Uint64Str(i), genID: fmt.Sprintf("gen-%d", i), parentID: parent,
				opID: fmt.Sprintf("op-%d", i), asOf: clkGC(),
			})
			h, err := pubGC.Publish(ctx, incGC, 1, prevGC, g)
			if err != nil {
				t.Fatalf("seed GC gen-%d: %v", i, err)
			}
			headsGC = append(headsGC, h)
			cp := h
			prevGC = &cp
			advanceGC(time.Hour)
		}
		partGC := headsGC[0].Partition
		if _, err := memGC.reopen(t, clkGC, &gcPol).RunGC(ctx, incGC.Subject, partGC, clkGC()); err != nil {
			t.Fatalf("RunGC: %v", err)
		}
		cleanIn1, okIn1, err := memGC.GetIntent(ctx, incGC.Subject, partGC, "op-1")
		if err != nil || !okIn1 {
			t.Fatalf("GetIntent(op-1) after GC: ok=%v err=%v", okIn1, err)
		}
		tamperedIn1 := cleanIn1.Clone()
		tamperedIn1.ManifestDigest = testDigest("tampered-gc-bridge-list-intent")
		memGC.overrideListIntent = map[string]self.PublicationIntent{"op-1": tamperedIn1}

		resGC, err := memGC.reopen(t, clkGC, &gcPol).ReconcileIntent(ctx, incGC.Subject, partGC, "op-never")
		if err != nil || resGC.Outcome != self.ReconcileUncertain {
			t.Fatalf("GC bridge ListIntents vs GetIntent mismatch ReconcileIntent = %+v, err=%v", resGC, err)
		}
		casGC := memGC.casCalls.Load()
		candGC4 := stageSyntheticCandidate(t, ctx, pubGC, stagedCandidateOpts{
			seq: 4, genID: "gen-4-gc", parentID: headsGC[2].GenerationID, opID: "op-4-gc", asOf: clkGC(),
		})
		_, err = memGC.reopen(t, clkGC, &gcPol).Publish(ctx, incGC, 1, &headsGC[2], candGC4)
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if !errors.Is(err, self.ErrOutcomeUncertain) || memGC.casCalls.Load() != casGC {
			t.Fatalf("Publish with GC bridge ListIntents vs GetIntent mismatch: err=%v cas=%d->%d", err, casGC, memGC.casCalls.Load())
		}
	})

	t.Run("gc_bridge_duplicate_generation_tombstones_preserve_explicit_digest_both_orders", func(t *testing.T) {
		ctx := context.Background()
		seedGCBridge := func() (*memBackingStore, func() time.Time, func(time.Duration), *self.LocalPublisher, self.Incarnation, []self.HeadValue, self.RetentionPolicy) {
			clk, advance := storeTestClock(now)
			mem := newMemBackingStore()
			gcPol := self.RetentionPolicy{Schema: self.SchemaVersion, RetentionPeriod: 2 * time.Hour, MaxVersions: 1, ScratchQuotaBytes: 64 << 20}
			pub := mem.reopen(t, clk, &gcPol)
			inc := storeTestPrimary(now, "cfg-a")
			var prev *self.HeadValue
			var heads []self.HeadValue
			for i := 1; i <= 3; i++ {
				parent := ""
				if prev != nil {
					parent = prev.GenerationID
				}
				g := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
					seq: self.Uint64Str(i), genID: fmt.Sprintf("gen-%d", i), parentID: parent,
					opID: fmt.Sprintf("op-%d", i), asOf: clk(),
				})
				h, err := pub.Publish(ctx, inc, 1, prev, g)
				if err != nil {
					t.Fatalf("seed GC gen-%d: %v", i, err)
				}
				heads = append(heads, h)
				cp := h
				prev = &cp
				advance(time.Hour)
			}
			part := heads[0].Partition
			if _, err := mem.reopen(t, clk, &gcPol).RunGC(ctx, inc.Subject, part, clk()); err != nil {
				t.Fatalf("RunGC: %v", err)
			}
			return mem, clk, advance, pub, inc, heads, gcPol
		}

		for _, tc := range []struct {
			name       string
			wrongFirst bool
		}{
			{name: "wrong_digest_then_empty", wrongFirst: true},
			{name: "empty_digest_then_wrong", wrongFirst: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				makeDupPair := func(subj self.Subject, part string, at time.Time) []self.TombstoneRecord {
					wrongTS := self.TombstoneRecord{
						Schema: self.SchemaVersion, ID: "tmb-g1-wrong", Kind: self.TombstoneGeneration,
						Subject: subj, Partition: part, GenerationID: "gen-1",
						TargetDigest: testDigest("wrong-manifest-digest-E"), MaxSequence: 1,
						CreatedAt: at, RetainUntil: at.Add(4 * time.Hour), Reason: "wrong_digest_bridge",
					}
					emptyTS := self.TombstoneRecord{
						Schema: self.SchemaVersion, ID: "tmb-g1-empty", Kind: self.TombstoneGeneration,
						Subject: subj, Partition: part, GenerationID: "gen-1",
						TargetDigest: "", MaxSequence: 1,
						CreatedAt: at, RetainUntil: at.Add(4 * time.Hour), Reason: "empty_digest_bridge",
					}
					if tc.wrongFirst {
						return []self.TombstoneRecord{wrongTS, emptyTS}
					}
					return []self.TombstoneRecord{emptyTS, wrongTS}
				}

				// 1) ReconcileIntent(new op) + post-quarantine Publish must quarantine and fail OutcomeUncertain with 0 CAS.
				mem, clk, _, pub, inc, heads, gcPol := seedGCBridge()
				part := heads[0].Partition
				pair := makeDupPair(inc.Subject, part, clk())
				mem.overrideTombstoneOrder = pair

				res, err := mem.reopen(t, clk, &gcPol).ReconcileIntent(ctx, inc.Subject, part, "op-new-after-dup-ts")
				if err != nil || res.Outcome != self.ReconcileUncertain {
					t.Fatalf("%s ReconcileIntent = %+v, err=%v; want ReconcileUncertain", tc.name, res, err)
				}
				qs, err := mem.ListQuarantines(ctx, inc.Subject, part)
				if err != nil || len(qs) == 0 || qs[0].Cleared || qs[0].Kind != self.QuarantineCorruptManifest {
					t.Fatalf("%s expected active QuarantineCorruptManifest, got qs=%+v err=%v", tc.name, qs, err)
				}
				casBefore := mem.casCalls.Load()
				cand4 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{
					seq: 4, genID: "gen-4-post", parentID: heads[2].GenerationID, opID: "op-new-after-dup-ts", asOf: clk(),
				})
				_, err = mem.reopen(t, clk, &gcPol).Publish(ctx, inc, 1, &heads[2], cand4)
				assertDiagCode(t, err, self.DiagOutcomeUncertain)
				if !errors.Is(err, self.ErrOutcomeUncertain) || mem.casCalls.Load() != casBefore {
					t.Fatalf("%s post-quarantine Publish: err=%v cas=%d->%d", tc.name, err, casBefore, mem.casCalls.Load())
				}

				// 2) Fresh store without prior ReconcileIntent: direct fresh Publish must also quarantine and fail OutcomeUncertain with 0 CAS.
				memD, clkD, _, pubD, incD, headsD, gcPolD := seedGCBridge()
				partD := headsD[0].Partition
				memD.overrideTombstoneOrder = makeDupPair(incD.Subject, partD, clkD())
				casD := memD.casCalls.Load()
				cand4D := stageSyntheticCandidate(t, ctx, pubD, stagedCandidateOpts{
					seq: 4, genID: "gen-4-direct", parentID: headsD[2].GenerationID, opID: "op-direct-dup-ts", asOf: clkD(),
				})
				_, err = memD.reopen(t, clkD, &gcPolD).Publish(ctx, incD, 1, &headsD[2], cand4D)
				assertDiagCode(t, err, self.DiagOutcomeUncertain)
				if !errors.Is(err, self.ErrOutcomeUncertain) || memD.casCalls.Load() != casD {
					t.Fatalf("%s direct Publish: err=%v cas=%d->%d", tc.name, err, casD, memD.casCalls.Load())
				}
				qsD, err := memD.ListQuarantines(ctx, incD.Subject, partD)
				if err != nil || len(qsD) == 0 || qsD[0].Cleared || qsD[0].Kind != self.QuarantineCorruptManifest {
					t.Fatalf("%s direct Publish expected active QuarantineCorruptManifest, got qs=%+v err=%v", tc.name, qsD, err)
				}
			})
		}
	})
}

// -----------------------------------------------------------------------------
// Tests: Sibling negative-lookup audit (missing head/gen/retention/rev/tombstone)
// -----------------------------------------------------------------------------

func TestNegativeLookupAuditSiblingPaths(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	pol := self.DefaultRetentionPolicy()

	seedOne := func(t *testing.T) (*memBackingStore, func() time.Time, *self.LocalPublisher, self.Incarnation, self.HeadValue, self.Generation) {
		t.Helper()
		ctx := context.Background()
		clk, _ := storeTestClock(now)
		store := newMemBackingStore()
		pub := store.reopen(t, clk, &pol)
		inc := storeTestPrimary(now, "cfg-a")
		g1 := stageSyntheticCandidate(t, ctx, pub, stagedCandidateOpts{seq: 1, genID: "gen-1", opID: "op-1", asOf: now})
		h1, err := pub.Publish(ctx, inc, 1, nil, g1)
		if err != nil {
			t.Fatalf("seed gen-1: %v", err)
		}
		return store, clk, pub, inc, h1, g1
	}

	t.Run("load_head_missing_head_with_durable_history_fails_closed", func(t *testing.T) {
		ctx := context.Background()
		store, clk, _, inc, h1, _ := seedOne(t)
		part := h1.Partition

		// Delete ONLY the head pointer while gen-1 remains in RetentionStore.
		store.deleteHead(inc.Subject, part)
		_, _, ok, err := store.reopen(t, clk, &pol).LoadHeadGeneration(ctx, inc.Subject, part)
		if ok || err == nil {
			t.Fatalf("LoadHeadGeneration falsely returned absent head when durable history exists: ok=%v err=%v", ok, err)
		}
		assertDiagCode(t, err, self.DiagOutcomeUncertain)
		if qs, _ := store.ListQuarantines(ctx, inc.Subject, part); len(qs) == 0 || qs[0].Kind != self.QuarantineCorruptHead {
			t.Fatalf("expected QuarantineCorruptHead after disappeared head, got %+v", qs)
		}

		// Also verify missing head with ONLY a generation tombstone (retention + intents cleared) fails closed!
		store2, clk2, pub2, inc2, h2, _ := seedOne(t)
		part2 := h2.Partition
		if err := pub2.RecordTombstone(ctx, self.TombstoneRecord{
			Schema: self.SchemaVersion, ID: "ts-gen1-only", Kind: self.TombstoneGeneration,
			Subject: inc2.Subject, Partition: part2, GenerationID: "gen-1", MaxSequence: 1,
			CreatedAt: now, RetainUntil: now.Add(time.Hour), Reason: "expired",
		}); err != nil {
			t.Fatalf("RecordTombstone: %v", err)
		}
		store2.deleteHead(inc2.Subject, part2)
		_ = store2.DeleteGenerationRecord(ctx, inc2.Subject, part2, "gen-1")
		store2.deleteIntent(inc2.Subject, part2, "op-1")
		_, _, ok2, err2 := store2.reopen(t, clk2, &pol).LoadHeadGeneration(ctx, inc2.Subject, part2)
		if ok2 || err2 == nil {
			t.Fatalf("LoadHeadGeneration missed disappeared head backed by generation tombstone: ok=%v err=%v", ok2, err2)
		}
		assertDiagCode(t, err2, self.DiagOutcomeUncertain)
	})

	t.Run("load_head_dangling_manifest_quarantines", func(t *testing.T) {
		ctx := context.Background()
		store, clk, _, inc, h1, _ := seedOne(t)
		part := h1.Partition

		_ = store.DeleteGenerationRecord(ctx, inc.Subject, part, "gen-1")
		store.deleteIntent(inc.Subject, part, "op-1")
		_, _, _, err := store.reopen(t, clk, &pol).LoadHeadGeneration(ctx, inc.Subject, part)
		assertDiagCode(t, err, self.DiagCorrupt)
		if qs, _ := store.ListQuarantines(ctx, inc.Subject, part); len(qs) == 0 || qs[0].Kind != self.QuarantineMissingObject {
			t.Fatalf("expected QuarantineMissingObject for dangling head, got %+v", qs)
		}
	})

	t.Run("acquire_reader_lease_rejects_missing_and_tombstoned_and_pins_intent_fallback", func(t *testing.T) {
		ctx := context.Background()
		store, clk, pub, inc, h1, _ := seedOne(t)
		part := h1.Partition

		// Missing generation must NOT issue an empty-pinned lease.
		if _, err := pub.AcquireReaderLease(ctx, inc.Subject, part, "gen-does-not-exist", "lease-bad", "reader-a", time.Hour); !errors.Is(err, self.ErrNotFound) {
			t.Fatalf("expected ErrNotFound leasing nonexistent generation, got %v", err)
		}

		// Crash-after-CAS-before-retention fallback: gen-1 removed from RetentionStore, still in IntentStore -> lease succeeds and pins digests!
		_ = store.DeleteGenerationRecord(ctx, inc.Subject, part, "gen-1")
		lease, err := pub.AcquireReaderLease(ctx, inc.Subject, part, "gen-1", "lease-fallback", "reader-a", time.Hour)
		if err != nil || len(lease.PinnedDigests) == 0 {
			t.Fatalf("expected intent fallback lease with pinned digests, got lease=%+v err=%v", lease, err)
		}

		// Tombstoned generation must reject lease acquisition.
		if err := pub.RecordTombstone(ctx, self.TombstoneRecord{
			Schema: self.SchemaVersion, ID: "ts-gen1-lease", Kind: self.TombstoneGeneration,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-1", MaxSequence: 1,
			CreatedAt: now, RetainUntil: now.Add(time.Hour), Reason: "reclaimed",
		}); err != nil {
			t.Fatalf("RecordTombstone: %v", err)
		}
		if _, err := store.reopen(t, clk, &pol).AcquireReaderLease(ctx, inc.Subject, part, "gen-1", "lease-tomb", "reader-a", time.Hour); !errors.Is(err, self.ErrTombstoned) {
			t.Fatalf("expected ErrTombstoned leasing tombstoned generation, got %v", err)
		}
	})

	t.Run("corrupt_revocation_tombstone_quarantine_and_empty_watermark_fail_closed", func(t *testing.T) {
		ctx := context.Background()

		// Corrupt/foreign revocation must fail closed (never false-negative "not revoked").
		storeRev, clkRev, _, incRev, hRev, gRev := seedOne(t)
		partRev := hRev.Partition
		storeRev.injectRawRevocation(incRev.Subject, self.RevocationRecord{
			Schema: 99, ID: "rev-corrupt", Subject: incRev.Subject, Partition: partRev, SourceID: "builds", Revision: 1, RevokedAt: now,
		})
		pubRev := storeRev.reopen(t, clkRev, &pol)
		if _, err := pubRev.IsRevoked(ctx, incRev.Subject, partRev, "builds", "", nil); err == nil {
			t.Fatal("IsRevoked silently skipped corrupt revocation record")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}
		if _, _, err := pubRev.CheckGenerationRevocations(ctx, gRev); err == nil {
			t.Fatal("CheckGenerationRevocations silently skipped corrupt revocation record")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}
		if _, _, _, err := pubRev.LoadHeadGeneration(ctx, incRev.Subject, partRev); err == nil {
			t.Fatal("LoadHeadGeneration succeeded with corrupt revocation record")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}

		// Empty revocation watermark must fail closed on Publish and RestoreAsSuccessor.
		storeWM, clkWM, pubWM, incWM, hWM, _ := seedOne(t)
		storeWM.forceEmptyRevWM = true
		candWM := stageSyntheticCandidate(t, ctx, pubWM, stagedCandidateOpts{
			seq: 2, genID: "gen-2", parentID: hWM.GenerationID, opID: "op-2", asOf: clkWM(),
		})
		if _, err := pubWM.Publish(ctx, incWM, 1, &hWM, candWM); err == nil {
			t.Fatal("Publish bypassed empty revocation watermark")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}
		if _, err := pubWM.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
			Incarnation: incWM, OwnerEpoch: 1, ExpectedHead: hWM,
			TargetGenerationID: "gen-1", NewGenerationID: "gen-2-restore", OperationID: "op-restore-wm",
			AsOf: clkWM(), ApprovedManifestDigest: testDigest("manifest-policy-1"),
			CurrentMemoryPin: "pin-wm", CurrentPolicyRevision: "policy-1",
			CurrentDisclosureRev: "disc-1", CurrentConfigRef: self.ConfigRef{ID: "cfg-a"},
			CurrentRevocationWM: "rev:v1:0:stale", LiveLedgerCheckpoint: "L2", LiveHostStateRevision: "host-2",
		}); err == nil {
			t.Fatal("RestoreAsSuccessor bypassed empty revocation watermark")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}

		// Corrupt tombstone must fail closed on LoadObject, LoadGeneration, Publish, and RunGC.
		storeTS, clkTS, _, incTS, hTS, gTS := seedOne(t)
		partTS := hTS.Partition
		storeTS.injectRawTombstone(incTS.Subject, partTS, self.TombstoneRecord{
			Schema: 99, ID: "ts-corrupt", Kind: self.TombstoneObject, Subject: incTS.Subject, Partition: partTS,
		})
		pubTS := storeTS.reopen(t, clkTS, &pol)
		if _, err := pubTS.LoadObject(ctx, incTS.Subject, partTS, gTS.SourceIndexRef.Digest); err == nil {
			t.Fatal("LoadObject silently skipped corrupt tombstone")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}
		if _, err := pubTS.LoadGeneration(ctx, incTS.Subject, partTS, "gen-1"); err == nil {
			t.Fatal("LoadGeneration silently skipped corrupt tombstone")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}
		if _, err := pubTS.RunGC(ctx, incTS.Subject, partTS, now); err == nil {
			t.Fatal("RunGC silently skipped corrupt tombstone")
		} else {
			assertDiagCode(t, err, self.DiagOutcomeUncertain)
		}
		if qsTS, _ := storeTS.ListQuarantines(ctx, incTS.Subject, partTS); len(qsTS) == 0 || qsTS[0].Kind != self.QuarantineCorruptManifest {
			t.Fatalf("expected QuarantineCorruptManifest after corrupt tombstone in GC, got %+v", qsTS)
		}

		// Corrupt quarantine record must fail closed on LoadHeadGeneration and ReconcileIntent.
		storeQ, clkQ, _, incQ, hQ, _ := seedOne(t)
		partQ := hQ.Partition
		storeQ.injectRawQuarantine(incQ.Subject, partQ, self.QuarantineRecord{
			Schema: 99, ID: "q-corrupt", Kind: self.QuarantineCorruptHead, Subject: incQ.Subject, Partition: partQ,
		})
		pubQ := storeQ.reopen(t, clkQ, &pol)
		if _, _, _, err := pubQ.LoadHeadGeneration(ctx, incQ.Subject, partQ); err == nil {
			t.Fatal("LoadHeadGeneration silently skipped corrupt quarantine")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}
		if resQ, err := pubQ.ReconcileIntent(ctx, incQ.Subject, partQ, "op-missing"); err != nil || resQ.Outcome != self.ReconcileUncertain {
			t.Fatalf("ReconcileIntent must fail closed on corrupt quarantine, got %+v err=%v", resQ, err)
		}
	})

	t.Run("gc_refuses_sweep_when_head_disappeared_and_protects_unindexed_sibling_head", func(t *testing.T) {
		ctx := context.Background()
		store, clk, _, inc, h1, g1 := seedOne(t)
		part := h1.Partition

		// Disappeared head must block GC and delete ZERO objects.
		store.deleteHead(inc.Subject, part)
		if _, err := store.reopen(t, clk, &pol).RunGC(ctx, inc.Subject, part, now.Add(48*time.Hour)); err == nil {
			t.Fatal("RunGC must fail closed when established head disappeared")
		} else {
			assertDiagCode(t, err, self.DiagOutcomeUncertain)
		}
		if has, _ := store.Has(ctx, g1.SourceIndexRef.Digest); !has {
			t.Fatal("blocked GC deleted objects from disappeared head")
		}

		// Sibling partition head missing from RetentionStore (with committed intent, not pending) must STILL be protected during GC!
		store2, clk2, pub2, inc2, hAlpha, _ := seedOne(t)
		betaAud := testAudience()
		betaAud.Conversation = "beta"
		betaGen := stageSyntheticCandidate(t, ctx, pub2, stagedCandidateOpts{
			aud: betaAud, seq: 1, genID: "beta-gen-1", opID: "op-beta-1", asOf: now, uniqueTag: "beta-unindexed",
		})
		if _, err := pub2.Publish(ctx, inc2, 1, nil, betaGen); err != nil {
			t.Fatalf("publish beta-gen-1: %v", err)
		}
		// Remove beta-gen-1 from RetentionStore (leaving active head + committed intent in beta).
		_ = store2.DeleteGenerationRecord(ctx, inc2.Subject, betaGen.Partition, "beta-gen-1")
		if _, err := store2.reopen(t, clk2, &pol).RunGC(ctx, inc2.Subject, hAlpha.Partition, now); err != nil {
			t.Fatalf("RunGC on alpha failed: %v", err)
		}
		betaFacet, _ := betaGen.Facet(self.FacetOperations)
		if has, _ := store2.Has(ctx, betaFacet.ObjectRef.Digest); !has {
			t.Fatal("GC on alpha reclaimed sibling beta active head object missing from RetentionStore")
		}
	})

	t.Run("resolve_manifest_and_reconcile_do_not_swallow_intent_store_errors", func(t *testing.T) {
		ctx := context.Background()
		store, clk, _, inc, h1, _ := seedOne(t)
		part := h1.Partition

		// Remove retention record so manifest resolution must consult IntentStore, then inject ListIntents error.
		_ = store.DeleteGenerationRecord(ctx, inc.Subject, part, "gen-1")
		store.failGetIntentErr = errors.New("intent store io error")
		_, _, _, err := store.reopen(t, clk, &pol).LoadHeadGeneration(ctx, inc.Subject, part)
		assertDiagCode(t, err, self.DiagUnavailable)
		if errors.Is(err, self.ErrNotFound) {
			t.Fatalf("LoadHeadGeneration swallowed IntentStore error into ErrNotFound: %v", err)
		}

		// Corrupt GetIntent error in ReconcileIntent quarantines and returns ReconcileUncertain.
		store.failGetIntentErr = self.NewError(self.DiagCorrupt, "corrupt intent file on disk", self.ErrCorrupt)
		res, err := store.reopen(t, clk, &pol).ReconcileIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("corrupt GetIntent must yield ReconcileUncertain, got %+v err=%v", res, err)
		}
		if qs, _ := store.ListQuarantines(ctx, inc.Subject, part); len(qs) == 0 || qs[0].Kind != self.QuarantineCorruptManifest {
			t.Fatalf("expected QuarantineCorruptManifest on corrupt GetIntent, got %+v", qs)
		}

		// Aborted intent sharing GenerationID MUST NOT shadow a valid pending/committed intent during LoadGeneration,
		// and GetIntent missing an opHint present in ListIntents MUST fail closed as DiagCorrupt.
		storeAb, clkAb, pubAb, incAb, hAb, gAb := seedOne(t)
		partAb := hAb.Partition
		_ = storeAb.DeleteGenerationRecord(ctx, incAb.Subject, partAb, gAb.GenerationID)
		abortedRec := self.PublicationIntent{
			Schema:            self.SchemaVersion,
			OperationID:       "000-aborted-first",
			Subject:           incAb.Subject,
			Partition:         partAb,
			GenerationID:      gAb.GenerationID,
			Sequence:          gAb.Sequence,
			LogicalDigest:     gAb.LogicalDigest,
			PublicationDigest: testDigest("aborted-pub-digest"),
			CutDigest:         testDigest("aborted-cut-digest"),
			ManifestDigest:    testDigest("missing-aborted-manifest-digest"),
			OwnerEpoch:        1,
			InstanceID:        incAb.InstanceID,
			State:             self.IntentAborted,
			ObjectDigests:     []self.Digest{},
			CreatedAt:         now,
			UpdatedAt:         now,
		}
		if err := storeAb.PutIntent(ctx, abortedRec); err != nil {
			t.Fatalf("PutIntent(abortedRec): %v", err)
		}
		loaded, err := pubAb.LoadGeneration(ctx, incAb.Subject, partAb, gAb.GenerationID)
		if err != nil || loaded.GenerationID != gAb.GenerationID {
			t.Fatalf("aborted intent shadowed valid intent during LoadGeneration: loaded=%+v err=%v", loaded, err)
		}
		storeAb.omitGetIntentOp = hAb.PublicationOperation
		if _, _, _, err := storeAb.reopen(t, clkAb, &pol).LoadHeadGeneration(ctx, incAb.Subject, partAb); err == nil {
			t.Fatal("LoadHeadGeneration ignored GetIntent/ListIntents inconsistency")
		} else {
			assertDiagCode(t, err, self.DiagCorrupt)
		}
	})
}
