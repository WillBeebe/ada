package sharedstore

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/WillBeebe/ada/self"
)

// Store implements Ada Sui's distributed fenced ObjectStore, HeadStore,
// SubjectCoordinator, Publisher, IntentStore, QuarantineStore, and
// RevocationStore ports over a single-key CASStore.
//
// Each publisher host/instance should construct its own Store wrapping the
// shared CASStore so held fence tokens remain strictly isolated per instance.
// Keep Store private to the trusted host composition layer; hand only the
// narrow self.GenerationReader returned by Reader() to read-only consumers.
type Store struct {
	cas CASStore
	cfg Config

	mu             sync.Mutex
	closed         bool
	held           map[string]heldLease       // subject.Key() -> latest lease acquired by this Store
	localUncertain map[string][]uncertainHold // partitionKeyHex -> unresolved CAS holds bound to exact attempt
}

var (
	_ self.ObjectStore        = (*Store)(nil)
	_ self.HeadStore          = (*Store)(nil)
	_ self.SubjectCoordinator = (*Store)(nil)
	_ self.Publisher          = (*Store)(nil)
	_ self.IntentStore        = (*Store)(nil)
	_ self.QuarantineStore    = (*Store)(nil)
	_ self.RevocationStore    = (*Store)(nil)
)

// New constructs a Store backed by cas. Fails closed with ErrDisabled when
// cfg.Flags.SharedStore is false.
func New(cas CASStore, cfg Config) (*Store, error) {
	if cas == nil {
		return nil, invalidErr("cas store must not be nil")
	}
	norm, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Store{
		cas:            cas,
		cfg:            norm,
		held:           make(map[string]heldLease),
		localUncertain: make(map[string][]uncertainHold),
	}, nil
}

// Close marks this Store closed and clears cached in-memory fence tokens.
// It does not close the caller-owned CASStore because multiple Store instances
// may share one backend.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	s.closed = true
	clear(s.held)
	s.mu.Unlock()
	return nil
}

// Reader returns a strictly read-only self.GenerationReader handle that cannot
// be type-asserted back to *Store or used to publish or acquire fences.
func (s *Store) Reader() self.GenerationReader {
	return readOnlyReader{s: s}
}

func (s *Store) checkOpen() error {
	if s == nil {
		return unavailableErr("store closed", ErrClosed)
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return unavailableErr("store closed", ErrClosed)
	}
	return nil
}

func (s *Store) now() (time.Time, error) {
	t := s.cfg.Clock().UTC()
	if t.IsZero() {
		return time.Time{}, invalidErr("clock returned zero time")
	}
	return t, nil
}

func (s *Store) getHeldLease(subject self.Subject) (heldLease, bool) {
	s.mu.Lock()
	hl, ok := s.held[subject.Key()]
	s.mu.Unlock()
	return hl, ok
}

func (s *Store) setHeldLease(subject self.Subject, hl heldLease) {
	s.mu.Lock()
	if !s.closed {
		if cur, ok := s.held[subject.Key()]; !ok || hl.epoch > cur.epoch {
			s.held[subject.Key()] = hl
		}
	}
	s.mu.Unlock()
}

func (s *Store) dropHeldLeaseIfToken(subject self.Subject, token string) {
	s.mu.Lock()
	if cur, ok := s.held[subject.Key()]; ok && cur.token == token {
		delete(s.held, subject.Key())
	}
	s.mu.Unlock()
}

func (s *Store) hasUncertainHold(pk string) bool {
	s.mu.Lock()
	n := len(s.localUncertain[pk])
	s.mu.Unlock()
	return n > 0
}

func (s *Store) findUncertainHold(pk, opID string) (uncertainHold, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range s.localUncertain[pk] {
		if h.opID == opID {
			return h.clone(), true
		}
	}
	return uncertainHold{}, false
}

func (s *Store) addUncertainHold(pk string, h uncertainHold) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	for _, cur := range s.localUncertain[pk] {
		if cur.equal(h) {
			return
		}
	}
	s.localUncertain[pk] = append(s.localUncertain[pk], h.clone())
}

func (s *Store) clearUncertainHold(pk string, target uncertainHold) {
	s.mu.Lock()
	defer s.mu.Unlock()
	holds := s.localUncertain[pk]
	for i, cur := range holds {
		if cur.equal(target) {
			holds = append(holds[:i], holds[i+1:]...)
			if len(holds) == 0 {
				delete(s.localUncertain, pk)
			} else {
				s.localUncertain[pk] = holds
			}
			return
		}
	}
}

// --- self.ObjectStore (immutable, content-addressed, separate from subject CAS record) ---

// Put stores immutable bytes under their exact SHA-256 digest using
// insert-if-absent CAS. Never overwrites existing objects.
func (s *Store) Put(ctx context.Context, digest self.Digest, data []byte) error {
	if err := checkCtx(ctx); err != nil {
		return unavailableErr("object put cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := digest.Validate(); err != nil {
		return err
	}
	if len(data) == 0 {
		return corruptErr("object payload is empty or truncated", ErrDigestMismatch)
	}
	if len(data) > s.cfg.MaxObjectBytes {
		return wrapSuiErr(self.DiagBudgetExceeded, "object payload exceeds maxObjectBytes", self.ErrBudgetExceeded)
	}
	if self.DigestBytes(data) != digest {
		return corruptErr("object SHA-256 digest mismatch", ErrDigestMismatch)
	}
	key := s.ObjectKey(digest)
	if _, err := s.cas.CompareAndSwap(ctx, CASRequest{
		Key:             key,
		ExpectedVersion: 0,
		Value:           data,
	}); err != nil {
		if errors.Is(err, ErrCASMismatch) {
			existing, gerr := s.cas.Get(ctx, key)
			if gerr != nil {
				return mapReadErr("verify existing object failed", gerr)
			}
			if existing.Key != key || !bytes.Equal(existing.Value, data) || self.DigestBytes(existing.Value) != digest {
				return corruptErr("existing object bytes mismatch expected digest", ErrDigestMismatch)
			}
			return nil
		}
		if errors.Is(err, ErrClosed) {
			return unavailableErr("store closed", ErrClosed)
		}
		if errors.Is(err, ErrInvalidKey) {
			return invalidErr("invalid object key", err)
		}
		return unavailableErr("object put failed", err)
	}
	return nil
}

// Get retrieves and SHA-256-verifies the immutable object for digest.
func (s *Store) Get(ctx context.Context, digest self.Digest) ([]byte, error) {
	if err := checkCtx(ctx); err != nil {
		return nil, unavailableErr("object get cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	if err := digest.Validate(); err != nil {
		return nil, err
	}
	key := s.ObjectKey(digest)
	entry, err := s.cas.Get(ctx, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, wrapSuiErr(self.DiagUnknown, "object not found", self.ErrNotFound)
		}
		return nil, mapReadErr("object get failed", err)
	}
	if entry.Key != key || len(entry.Value) == 0 || len(entry.Value) > s.cfg.MaxObjectBytes || self.DigestBytes(entry.Value) != digest {
		return nil, corruptErr("object SHA-256 digest mismatch or truncated", ErrDigestMismatch)
	}
	return entry.Value, nil
}

// Has reports whether a valid, SHA-256-verified object exists for digest.
// Fails closed with DiagCorrupt if the stored object is corrupted.
func (s *Store) Has(ctx context.Context, digest self.Digest) (bool, error) {
	if _, err := s.Get(ctx, digest); err != nil {
		if errors.Is(err, self.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// --- self.SubjectCoordinator ---

// CurrentEpoch returns the current monotonic owner epoch for subject (0 if none).
func (s *Store) CurrentEpoch(ctx context.Context, subject self.Subject) (self.Uint64Str, error) {
	if err := checkCtx(ctx); err != nil {
		return 0, unavailableErr("current epoch cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return 0, err
	}
	if err := subject.Validate(); err != nil {
		return 0, err
	}
	key := s.SubjectKey(subject)
	entry, err := s.cas.Get(ctx, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return 0, nil
		}
		return 0, mapReadErr("current epoch read failed", err)
	}
	if _, err := s.decodeAndValidateRecord(key, subject, entry); err != nil {
		return 0, err
	}
	return self.Uint64Str(entry.Epoch), nil
}

// AcquirePublishFence advances the subject's monotonic owner epoch via
// CASStore.FenceLease and atomically updates the co-located subject coordinator
// record, immediately fencing all prior owners across all partitions.
func (s *Store) AcquirePublishFence(ctx context.Context, subject self.Subject, instanceID string, ttl time.Duration) (self.Uint64Str, string, error) {
	if err := checkCtx(ctx); err != nil {
		return 0, "", unavailableErr("acquire publish fence cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return 0, "", err
	}
	if err := subject.Validate(); err != nil {
		return 0, "", err
	}
	if err := validateID("instanceId", instanceID); err != nil {
		return 0, "", err
	}
	if ttl <= 0 || ttl > s.cfg.MaxLeaseTTL {
		return 0, "", invalidErr("publish fence ttl out of bounds")
	}
	now, err := s.now()
	if err != nil {
		return 0, "", err
	}

	key := s.SubjectKey(subject)
	lease, err := s.cas.FenceLease(ctx, FenceRequest{
		Key:   key,
		Owner: instanceID,
		TTL:   ttl,
	})
	if err != nil {
		switch {
		case errors.Is(err, ErrClosed):
			return 0, "", unavailableErr("store closed", ErrClosed)
		case errors.Is(err, ErrInvalidKey):
			return 0, "", invalidErr("invalid subject key", err)
		case errors.Is(err, ErrInvalidLease):
			return 0, "", invalidErr("invalid lease request", err)
		case errors.Is(err, ErrFenced):
			return 0, "", staleErr("fence epoch exhausted or fenced", err)
		default:
			return 0, "", uncertainErr("fence lease outcome uncertain", ErrPostCommitAckLoss, err)
		}
	}
	if lease.Key != key || lease.Owner != instanceID || lease.Epoch == 0 || lease.ExpiresAt.IsZero() {
		return 0, "", corruptErr("backend returned invalid lease")
	}
	if err := validateToken(lease.Token); err != nil {
		return 0, "", corruptErr("backend returned invalid lease token")
	}

	entry, gerr := s.cas.Get(ctx, key)
	var rec subjectRecord
	var expectedVer uint64
	switch {
	case errors.Is(gerr, ErrNotFound):
		rec = newSubjectRecord(subject, self.Uint64Str(lease.Epoch), instanceID, lease.ExpiresAt.UTC(), tokenDigest(lease.Token), now)
		expectedVer = 0
	case gerr != nil:
		return 0, "", mapReadErr("read subject record during fence acquire failed", gerr)
	default:
		if entry.Epoch > lease.Epoch {
			return 0, "", staleErr("fence superseded before coordinator update")
		}
		if entry.Epoch < lease.Epoch {
			return 0, "", corruptErr("backend epoch regressed below granted lease")
		}
		rec, err = s.decodeAndValidateRecord(key, subject, entry)
		if err != nil {
			return 0, "", err
		}
		if uint64(rec.SubjectOwnerEpoch) >= lease.Epoch {
			return 0, "", corruptErr("subject record owner epoch violated monotonicity")
		}
		rec.SubjectOwnerEpoch = self.Uint64Str(lease.Epoch)
		rec.OwnerID = instanceID
		rec.LeaseExpiry = lease.ExpiresAt.UTC()
		rec.LeaseTokenDigest = tokenDigest(lease.Token)
		rec.UpdatedAt = now
		expectedVer = entry.Version
	}

	raw, err := s.encodeRecord(rec)
	if err != nil {
		return 0, "", err
	}
	if err := checkCtx(ctx); err != nil {
		return 0, "", unavailableErr("acquire publish fence cancelled before commit", err)
	}
	updated, casErr := s.cas.CompareAndSwap(ctx, CASRequest{
		Key:             key,
		ExpectedVersion: expectedVer,
		Value:           raw,
		LeaseToken:      lease.Token,
		FenceEpoch:      lease.Epoch,
	})
	if casErr != nil {
		switch {
		case errors.Is(casErr, ErrFenced):
			return 0, "", staleErr("fence superseded during coordinator commit")
		case errors.Is(casErr, ErrInvalidLease):
			return 0, "", staleErr("fence lease expired or invalid during commit", ErrLeaseExpired)
		case errors.Is(casErr, ErrCASMismatch):
			return 0, "", staleErr("concurrent coordinator update during fence acquire")
		case errors.Is(casErr, ErrClosed):
			return 0, "", unavailableErr("store closed", ErrClosed)
		case errors.Is(casErr, ErrInvalidKey):
			return 0, "", invalidErr("invalid subject key", casErr)
		default:
			return 0, "", uncertainErr("fence coordinator update outcome uncertain", ErrPostCommitAckLoss, casErr)
		}
	}
	if updated.Version != expectedVer+1 || updated.Epoch != lease.Epoch {
		return 0, "", corruptErr("backend returned unexpected version or epoch on fence commit")
	}

	hl := heldLease{
		epoch:     self.Uint64Str(lease.Epoch),
		token:     lease.Token,
		owner:     instanceID,
		expiresAt: lease.ExpiresAt.UTC(),
	}
	s.setHeldLease(subject, hl)
	return hl.epoch, hl.token, nil
}

// ValidatePublishFence checks that (epoch, token) matches the active, unexpired
// fencing lease in the subject's coordinator record. Because CASStore itself
// re-checks epoch, token, and expiry atomically on every CompareAndSwap, this
// check is never solely relied upon for commit safety.
func (s *Store) ValidatePublishFence(ctx context.Context, subject self.Subject, epoch self.Uint64Str, token string) error {
	return s.validatePublishFenceForOwner(ctx, subject, epoch, token, "")
}

func (s *Store) validatePublishFenceForOwner(ctx context.Context, subject self.Subject, epoch self.Uint64Str, token, expectedOwner string) error {
	if err := checkCtx(ctx); err != nil {
		return unavailableErr("validate publish fence cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := subject.Validate(); err != nil {
		return err
	}
	if epoch == 0 {
		return staleErr("epoch must be >= 1")
	}
	if err := validateToken(token); err != nil {
		return err
	}
	now, err := s.now()
	if err != nil {
		return err
	}
	key := s.SubjectKey(subject)
	entry, err := s.cas.Get(ctx, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return staleErr("no publish fence held for subject")
		}
		return mapReadErr("validate publish fence read failed", err)
	}
	rec, err := s.decodeAndValidateRecord(key, subject, entry)
	if err != nil {
		return err
	}
	return verifyRecordFence(entry, rec, epoch, token, expectedOwner, now)
}

func verifyRecordFence(entry CASEntry, rec subjectRecord, epoch self.Uint64Str, token, expectedOwner string, now time.Time) error {
	if entry.Epoch != uint64(epoch) || rec.SubjectOwnerEpoch != epoch {
		return staleErr("publish fence epoch mismatch")
	}
	if !tokenDigestMatches(rec.LeaseTokenDigest, token) {
		return staleErr("publish fence token mismatch", ErrLeaseExpired)
	}
	if expectedOwner != "" && rec.OwnerID != expectedOwner {
		return staleErr("publish fence owner mismatch", self.ErrUnauthorized)
	}
	if !now.Before(rec.LeaseExpiry.UTC()) {
		return staleErr("publish fence expired", ErrLeaseExpired)
	}
	return nil
}

// --- self.HeadStore ---

// GetHead reads the committed HeadValue for (subject, partition), or returns
// (zero, false, nil) if absent. Fails closed on quarantine or corruption.
func (s *Store) GetHead(ctx context.Context, subject self.Subject, partition string) (self.HeadValue, bool, error) {
	if err := checkCtx(ctx); err != nil {
		return self.HeadValue{}, false, unavailableErr("get head cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return self.HeadValue{}, false, err
	}
	if err := subject.Validate(); err != nil {
		return self.HeadValue{}, false, err
	}
	if err := validateID("partition", partition); err != nil {
		return self.HeadValue{}, false, err
	}
	key := s.SubjectKey(subject)
	entry, err := s.cas.Get(ctx, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return self.HeadValue{}, false, nil
		}
		return self.HeadValue{}, false, mapReadErr("get head failed", err)
	}
	rec, err := s.decodeAndValidateRecord(key, subject, entry)
	if err != nil {
		return self.HeadValue{}, false, err
	}
	if q, ok := activePartitionQuarantine(rec, subject, partition); ok {
		return self.HeadValue{}, false, quarantineError(q)
	}
	h, ok := rec.Partitions[partitionKeyHex(subject, partition)]
	return h, ok, nil
}

// CompareAndSwapHead conditionally advances one partition head using the fence
// token acquired by this Store for next.Subject at next.OwnerEpoch.
func (s *Store) CompareAndSwapHead(ctx context.Context, expected *self.HeadValue, next self.HeadValue) (self.HeadValue, error) {
	if err := checkCtx(ctx); err != nil {
		return self.HeadValue{}, unavailableErr("cas head cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return self.HeadValue{}, err
	}
	if err := checkHeadScopeBeforeValidate(expected, next); err != nil {
		return self.HeadValue{}, err
	}
	hl, ok := s.getHeldLease(next.Subject)
	if !ok || hl.epoch != next.OwnerEpoch {
		return self.HeadValue{}, staleErr("no matching active publish fence held by store")
	}
	return s.casHead(ctx, expected, next, hl.token, "", nil)
}

// CompareAndSwapHeadWithFence conditionally advances one partition head using an
// explicit fence token (verifying epoch, token, lease expiry, and expected head
// atomically inside the subject's single CAS record).
func (s *Store) CompareAndSwapHeadWithFence(ctx context.Context, expected *self.HeadValue, next self.HeadValue, token string) (self.HeadValue, error) {
	if err := checkCtx(ctx); err != nil {
		return self.HeadValue{}, unavailableErr("cas head cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return self.HeadValue{}, err
	}
	if err := checkHeadScopeBeforeValidate(expected, next); err != nil {
		return self.HeadValue{}, err
	}
	if err := validateToken(token); err != nil {
		return self.HeadValue{}, err
	}
	return s.casHead(ctx, expected, next, token, "", nil)
}

func checkHeadScopeBeforeValidate(expected *self.HeadValue, next self.HeadValue) error {
	if expected != nil {
		if !expected.Subject.Equal(next.Subject) || expected.Partition != next.Partition {
			return self.NewNotVisibleError()
		}
	}
	if err := next.Subject.Validate(); err != nil {
		return err
	}
	return validateID("partition", next.Partition)
}

func (s *Store) casHead(ctx context.Context, expected *self.HeadValue, next self.HeadValue, token, expectedOwner string, prep *preparedCandidate) (self.HeadValue, error) {
	if err := next.Validate(); err != nil {
		return self.HeadValue{}, err
	}
	if expected == nil {
		if next.Sequence != 1 || next.ParentID != "" {
			return self.HeadValue{}, conflictErr("initial head must have sequence 1 and empty parentId")
		}
	} else {
		if err := expected.Validate(); err != nil {
			return self.HeadValue{}, err
		}
		if next.Sequence != expected.Sequence+1 {
			return self.HeadValue{}, conflictErr("head sequence must increment by 1")
		}
		if next.ParentID != expected.GenerationID {
			return self.HeadValue{}, conflictErr("head parentId mismatch")
		}
		if next.OwnerEpoch < expected.OwnerEpoch {
			return self.HeadValue{}, staleErr("owner epoch precedes expected head epoch")
		}
	}
	now, err := s.now()
	if err != nil {
		return self.HeadValue{}, err
	}
	pk := partitionKeyHex(next.Subject, next.Partition)
	if s.hasUncertainHold(pk) {
		return self.HeadValue{}, uncertainErr("partition held pending reconciliation of prior uncertain publish", ErrPostCommitAckLoss)
	}

	key := s.SubjectKey(next.Subject)
	entry, gerr := s.cas.Get(ctx, key)
	if gerr != nil {
		if errors.Is(gerr, ErrNotFound) {
			return self.HeadValue{}, staleErr("no publish fence held for subject")
		}
		return self.HeadValue{}, mapReadErr("read subject record failed", gerr)
	}
	rec, err := s.decodeAndValidateRecord(key, next.Subject, entry)
	if err != nil {
		return self.HeadValue{}, err
	}
	if err := verifyRecordFence(entry, rec, next.OwnerEpoch, token, expectedOwner, now); err != nil {
		if !errors.Is(err, self.ErrUnauthorized) {
			s.dropHeldLeaseIfToken(next.Subject, token)
		}
		return self.HeadValue{}, err
	}
	if q, ok := activePartitionQuarantine(rec, next.Subject, next.Partition); ok {
		return self.HeadValue{}, quarantineError(q)
	}

	if prep != nil {
		if err := checkCandidateRevocations(rec, prep.gen); err != nil {
			return self.HeadValue{}, err
		}
	}

	// Idempotency and operation binding conflict checks before expected-head check.
	ik := intentKeyHex(next.Subject, next.Partition, next.PublicationOperation)
	if it, hasIntent := rec.Intents[ik]; hasIntent {
		if !intentMatchesCandidate(it, next, prep) {
			return self.HeadValue{}, conflictErr("operationId already bound to different candidate", ErrIntentConflict)
		}
		if it.State == self.IntentCommitted && it.CommittedHead != nil {
			return *it.CommittedHead, nil
		}
		if it.State == self.IntentUncertain {
			return self.HeadValue{}, uncertainErr("operationId is in uncertain state pending reconciliation", ErrPostCommitAckLoss)
		}
	}
	if cur, hasCur := rec.Partitions[pk]; hasCur && cur.PublicationOperation == next.PublicationOperation {
		if !headMatchesCandidate(cur, rec.HeadManifests[pk], next, prep) {
			return self.HeadValue{}, conflictErr("operationId already committed with different candidate", ErrIntentConflict)
		}
		return cur, nil
	}
	for _, le := range rec.Lineage {
		if le.Head.Partition == next.Partition && le.Head.PublicationOperation == next.PublicationOperation {
			if !lineageMatchesCandidate(le, next, prep) {
				return self.HeadValue{}, conflictErr("operationId already in lineage with different candidate", ErrIntentConflict)
			}
			return le.Head, nil
		}
		if le.Head.Partition == next.Partition && le.Head.GenerationID == next.GenerationID {
			return self.HeadValue{}, conflictErr("generationId already exists in retained lineage")
		}
	}

	cur, hasCur := rec.Partitions[pk]
	if expected == nil {
		if hasCur {
			return cur, staleErr("head already exists when expected nil")
		}
	} else {
		if !hasCur {
			return self.HeadValue{}, staleErr("no current head for expected parent")
		}
		if cur != *expected {
			return cur, staleErr("expected head mismatch")
		}
	}

	rec.Partitions[pk] = next
	if len(rec.Partitions) > s.cfg.MaxPartitions {
		return self.HeadValue{}, wrapSuiErr(self.DiagBudgetExceeded, "partition count exceeds maxPartitions", self.ErrBudgetExceeded, ErrBoundExceeded)
	}
	le := lineageEntry{
		Head:        next,
		CommittedAt: now,
	}
	if prep != nil {
		le.ManifestDigest = prep.manifestDigest
		le.PublicationDigest = prep.pubDigest
		le.CutDigest = prep.cutDigest
		rec.HeadManifests[pk] = prep.manifestDigest
		headCopy := next
		createdAt := now
		if prev, ok := rec.Intents[ik]; ok && !prev.CreatedAt.IsZero() {
			createdAt = prev.CreatedAt.UTC()
		}
		rec.Intents[ik] = self.PublicationIntent{
			Schema:            self.SchemaVersion,
			OperationID:       next.PublicationOperation,
			Subject:           next.Subject,
			Partition:         next.Partition,
			ExpectedParentID:  next.ParentID,
			ExpectedSequence:  next.Sequence - 1,
			GenerationID:      next.GenerationID,
			Sequence:          next.Sequence,
			LogicalDigest:     next.LogicalDigest,
			PublicationDigest: prep.pubDigest,
			CutDigest:         prep.cutDigest,
			ManifestDigest:    prep.manifestDigest,
			OwnerEpoch:        next.OwnerEpoch,
			InstanceID:        rec.OwnerID,
			State:             self.IntentCommitted,
			CommittedHead:     &headCopy,
			ObjectDigests:     prep.objectDigests,
			CreatedAt:         createdAt,
			UpdatedAt:         now,
		}
		if err := pruneTerminalIntents(&rec, s.cfg.MaxIntents, ik); err != nil {
			return self.HeadValue{}, err
		}
	} else {
		delete(rec.HeadManifests, pk)
		if it, hasIntent := rec.Intents[ik]; hasIntent {
			headCopy := next
			it.State = self.IntentCommitted
			it.CommittedHead = &headCopy
			it.OwnerEpoch = next.OwnerEpoch
			it.InstanceID = rec.OwnerID
			it.UpdatedAt = now
			rec.Intents[ik] = it
		}
	}
	rec.Lineage = append(rec.Lineage, le)
	pruneLineage(&rec, s.cfg.MaxLineage)
	rec.UpdatedAt = now

	raw, err := s.encodeRecord(rec)
	if err != nil {
		return self.HeadValue{}, err
	}
	if err := checkCtx(ctx); err != nil {
		return self.HeadValue{}, unavailableErr("cas head cancelled before commit", err)
	}

	hold := newUncertainHold(expected, next, prep)
	updated, casErr := s.cas.CompareAndSwap(ctx, CASRequest{
		Key:             key,
		ExpectedVersion: entry.Version,
		Value:           raw,
		LeaseToken:      token,
		FenceEpoch:      uint64(next.OwnerEpoch),
	})
	if casErr != nil {
		return s.handleCASWriteErr(ctx, next.Subject, pk, token, &hold, casErr)
	}
	if updated.Version != entry.Version+1 || updated.Epoch != uint64(next.OwnerEpoch) {
		s.addUncertainHold(pk, hold)
		return self.HeadValue{}, corruptErr("backend returned unexpected version or epoch on head commit")
	}
	return next, nil
}

func (s *Store) handleCASWriteErr(ctx context.Context, subject self.Subject, pk, token string, hold *uncertainHold, casErr error) (self.HeadValue, error) {
	switch {
	case errors.Is(casErr, ErrFenced):
		s.dropHeldLeaseIfToken(subject, token)
		return self.HeadValue{}, staleErr("writer fenced by newer epoch")
	case errors.Is(casErr, ErrInvalidLease):
		s.dropHeldLeaseIfToken(subject, token)
		return self.HeadValue{}, staleErr("publish lease expired or invalid", ErrLeaseExpired)
	case errors.Is(casErr, ErrCASMismatch):
		var cur self.HeadValue
		if entry, gerr := s.cas.Get(ctx, s.SubjectKey(subject)); gerr == nil {
			if rec, derr := s.decodeAndValidateRecord(s.SubjectKey(subject), subject, entry); derr == nil {
				cur = rec.Partitions[pk]
			}
		}
		return cur, staleErr("concurrent coordinator update", self.ErrConflict)
	case errors.Is(casErr, ErrClosed):
		return self.HeadValue{}, unavailableErr("store closed", ErrClosed)
	case errors.Is(casErr, ErrInvalidKey):
		return self.HeadValue{}, invalidErr("invalid subject key", casErr)
	default:
		if pk != "" && hold != nil {
			s.addUncertainHold(pk, *hold)
		}
		return self.HeadValue{}, uncertainErr("coordinator write outcome uncertain; reconcile before retry", ErrPostCommitAckLoss, casErr)
	}
}
