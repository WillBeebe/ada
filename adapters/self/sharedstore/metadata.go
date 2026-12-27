package sharedstore

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/WillBeebe/ada/self"
)

// --- self.IntentStore, self.QuarantineStore, self.RevocationStore ---

func (s *Store) mutateSubject(ctx context.Context, subject self.Subject, expectedEpoch self.Uint64Str, expectedOwner string, mutate func(rec *subjectRecord, now time.Time) error) error {
	if err := checkCtx(ctx); err != nil {
		return unavailableErr("subject mutation cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := subject.Validate(); err != nil {
		return err
	}
	hl, ok := s.getHeldLease(subject)
	if !ok {
		return staleErr("no active publish fence held by store")
	}
	if expectedEpoch > 0 && hl.epoch != expectedEpoch {
		return staleErr("held publish fence epoch mismatch")
	}
	if expectedOwner != "" && hl.owner != expectedOwner {
		return staleErr("held publish fence owner mismatch", self.ErrUnauthorized)
	}
	now, err := s.now()
	if err != nil {
		return err
	}
	key := s.SubjectKey(subject)
	entry, gerr := s.cas.Get(ctx, key)
	if gerr != nil {
		if errors.Is(gerr, ErrNotFound) {
			return staleErr("no publish fence held for subject")
		}
		return mapReadErr("read subject record failed", gerr)
	}
	rec, err := s.decodeAndValidateRecord(key, subject, entry)
	if err != nil {
		return err
	}
	if err := verifyRecordFence(entry, rec, hl.epoch, hl.token, expectedOwner, now); err != nil {
		if !errors.Is(err, self.ErrUnauthorized) {
			s.dropHeldLeaseIfToken(subject, hl.token)
		}
		return err
	}
	if err := mutate(&rec, now); err != nil {
		return err
	}
	rec.UpdatedAt = now
	raw, err := s.encodeRecord(rec)
	if err != nil {
		return err
	}
	if err := checkCtx(ctx); err != nil {
		return unavailableErr("subject mutation cancelled before commit", err)
	}
	updated, casErr := s.cas.CompareAndSwap(ctx, CASRequest{
		Key:             key,
		ExpectedVersion: entry.Version,
		Value:           raw,
		LeaseToken:      hl.token,
		FenceEpoch:      uint64(hl.epoch),
	})
	if casErr != nil {
		_, herr := s.handleCASWriteErr(ctx, subject, "", hl.token, nil, casErr)
		return herr
	}
	if updated.Version != entry.Version+1 || updated.Epoch != uint64(hl.epoch) {
		return corruptErr("backend returned unexpected version or epoch")
	}
	return nil
}

// PutIntent durably records or transitions a PublicationIntent inside the
// subject coordinator record. Rejects binding conflicts, downgrades from
// committed, and fabricated IntentCommitted states not already in head/lineage.
func (s *Store) PutIntent(ctx context.Context, intent self.PublicationIntent) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	cp := intent.Clone()
	return s.mutateSubject(ctx, cp.Subject, cp.OwnerEpoch, cp.InstanceID, func(rec *subjectRecord, _ time.Time) error {
		ik := intentKeyHex(cp.Subject, cp.Partition, cp.OperationID)
		existing, hasExisting := rec.Intents[ik]
		if hasExisting {
			if !existing.SameBinding(cp) {
				return conflictErr("publication intent binding conflict", ErrIntentConflict)
			}
			if existing.State == self.IntentCommitted && cp.State != self.IntentCommitted {
				return conflictErr("cannot downgrade committed publication intent", ErrIntentConflict)
			}
			if existing.State == self.IntentCommitted && cp.State == self.IntentCommitted {
				if cp.CommittedHead == nil || existing.CommittedHead == nil || *cp.CommittedHead != *existing.CommittedHead {
					return conflictErr("committed intent head mismatch", ErrIntentConflict)
				}
				return nil
			}
		}
		if cp.State == self.IntentCommitted || cp.CommittedHead != nil {
			if cp.State != self.IntentCommitted || cp.CommittedHead == nil || !intentMatchesHead(cp, *cp.CommittedHead) {
				return conflictErr("committed intent requires matching committedHead")
			}
			if !headProvenInRecord(*rec, *cp.CommittedHead) {
				return conflictErr("cannot mark intent committed without matching committed head or lineage")
			}
		} else {
			if opProvenInRecord(*rec, cp.Subject, cp.Partition, cp.OperationID) {
				return conflictErr("cannot downgrade already-committed operation intent", ErrIntentConflict)
			}
			pk := partitionKeyHex(cp.Subject, cp.Partition)
			if !hasExisting {
				if cur, hasCur := rec.Partitions[pk]; hasCur && cp.Sequence <= cur.Sequence {
					return conflictErr("cannot record new non-committed intent at or below current head sequence", ErrIntentConflict)
				}
			}
		}
		rec.Intents[ik] = cp
		return pruneTerminalIntents(rec, s.cfg.MaxIntents, ik)
	})
}

func (s *Store) GetIntent(ctx context.Context, subject self.Subject, partition, operationID string) (self.PublicationIntent, bool, error) {
	if err := validateID("operationId", operationID); err != nil {
		return self.PublicationIntent{}, false, err
	}
	rec, ok, err := s.loadRecordReadOnly(ctx, subject, partition)
	if err != nil || !ok {
		return self.PublicationIntent{}, false, err
	}
	it, exists := rec.Intents[intentKeyHex(subject, partition, operationID)]
	if !exists {
		return self.PublicationIntent{}, false, nil
	}
	return it.Clone(), true, nil
}

func (s *Store) ListIntents(ctx context.Context, subject self.Subject, partition string) ([]self.PublicationIntent, error) {
	rec, ok, err := s.loadRecordReadOnly(ctx, subject, partition)
	if err != nil || !ok {
		return []self.PublicationIntent{}, err
	}
	out := make([]self.PublicationIntent, 0)
	for _, it := range rec.Intents {
		if it.Subject.Equal(subject) && it.Partition == partition {
			out = append(out, it.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Sequence != out[j].Sequence {
			return out[i].Sequence < out[j].Sequence
		}
		return out[i].OperationID < out[j].OperationID
	})
	return out, nil
}

// PutQuarantine durably records a quarantine hold inside the subject coordinator
// record. Rejects downgrading an uncleared corrupt hold to a durability-uncertain kind.
func (s *Store) PutQuarantine(ctx context.Context, q self.QuarantineRecord) error {
	if err := q.Validate(); err != nil {
		return err
	}
	if q.Cleared && (q.ClearedAt == nil || q.ClearedAt.IsZero()) {
		return invalidErr("cleared quarantine requires clearedAt")
	}
	if !q.Cleared && q.ClearedAt != nil {
		return invalidErr("uncleared quarantine must not set clearedAt")
	}
	cp := q.Clone()
	return s.mutateSubject(ctx, cp.Subject, 0, "", func(rec *subjectRecord, _ time.Time) error {
		qk := quarantineKeyHex(cp.Subject, cp.Partition, cp.ID)
		if existing, ok := rec.Quarantines[qk]; ok {
			if !existing.Cleared && !isDurabilityUncertainKind(existing.Kind) && (isDurabilityUncertainKind(cp.Kind) || cp.Cleared) {
				return conflictErr("cannot downgrade or silently clear corrupt quarantine via PutQuarantine")
			}
			if existing.Kind != cp.Kind || existing.OperationID != cp.OperationID || existing.GenerationID != cp.GenerationID || existing.ObjectDigest != cp.ObjectDigest {
				return conflictErr("quarantine record conflicts with existing hold")
			}
			return nil
		}
		rec.Quarantines[qk] = cp
		return pruneClearedQuarantines(rec, s.cfg.MaxQuarantines, qk)
	})
}

func (s *Store) ListQuarantines(ctx context.Context, subject self.Subject, partition string) ([]self.QuarantineRecord, error) {
	rec, ok, err := s.loadRecordReadOnly(ctx, subject, partition)
	if err != nil || !ok {
		return []self.QuarantineRecord{}, err
	}
	out := make([]self.QuarantineRecord, 0)
	for _, q := range rec.Quarantines {
		if q.Subject.Equal(subject) && q.Partition == partition {
			out = append(out, q.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// ClearQuarantine explicitly clears the named quarantine hold for (subject, partition, id).
func (s *Store) ClearQuarantine(ctx context.Context, subject self.Subject, partition, id string, clearedAt time.Time) error {
	if err := subject.Validate(); err != nil {
		return err
	}
	if err := validateID("partition", partition); err != nil {
		return err
	}
	if err := validateID("quarantineId", id); err != nil {
		return err
	}
	if clearedAt.IsZero() {
		return invalidErr("clearedAt is required")
	}
	ts := clearedAt.UTC()
	return s.mutateSubject(ctx, subject, 0, "", func(rec *subjectRecord, _ time.Time) error {
		qk := quarantineKeyHex(subject, partition, id)
		q, ok := rec.Quarantines[qk]
		if !ok {
			return wrapSuiErr(self.DiagUnknown, "quarantine record not found", self.ErrNotFound)
		}
		if q.Cleared {
			if q.ClearedAt != nil && q.ClearedAt.UTC().Equal(ts) {
				return nil
			}
			return conflictErr("quarantine already cleared at different timestamp")
		}
		q.Cleared = true
		q.ClearedAt = &ts
		rec.Quarantines[qk] = q
		return nil
	})
}

// PutRevocation durably persists a revocation record inside the subject
// coordinator record. Never silently drops existing revocations when full.
func (s *Store) PutRevocation(ctx context.Context, r self.RevocationRecord) error {
	if err := r.Validate(); err != nil {
		return err
	}
	cp := r.Clone()
	return s.mutateSubject(ctx, cp.Subject, 0, "", func(rec *subjectRecord, _ time.Time) error {
		if existing, ok := rec.Revocations[cp.ID]; ok {
			if revocationEqual(existing, cp) {
				return nil
			}
			return conflictErr("revocation id conflicts with existing record")
		}
		if len(rec.Revocations) >= s.cfg.MaxRevocations {
			return wrapSuiErr(self.DiagBudgetExceeded, "revocation map full", self.ErrBudgetExceeded, ErrBoundExceeded)
		}
		rec.Revocations[cp.ID] = cp
		return nil
	})
}

func (s *Store) ListRevocations(ctx context.Context, subject self.Subject, partition string) ([]self.RevocationRecord, error) {
	rec, ok, err := s.loadRecordReadOnly(ctx, subject, partition)
	if err != nil || !ok {
		return []self.RevocationRecord{}, err
	}
	return matchingRevocations(rec, subject, partition), nil
}

func (s *Store) RevocationWatermark(ctx context.Context, subject self.Subject, partition string) (string, error) {
	recs, err := s.ListRevocations(ctx, subject, partition)
	if err != nil {
		return "", err
	}
	return self.ComputeRevocationWatermark(recs)
}

func (s *Store) loadRecordReadOnly(ctx context.Context, subject self.Subject, partition string) (subjectRecord, bool, error) {
	if err := checkCtx(ctx); err != nil {
		return subjectRecord{}, false, unavailableErr("read cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return subjectRecord{}, false, err
	}
	if err := subject.Validate(); err != nil {
		return subjectRecord{}, false, err
	}
	if err := validateID("partition", partition); err != nil {
		return subjectRecord{}, false, err
	}
	key := s.SubjectKey(subject)
	entry, err := s.cas.Get(ctx, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return subjectRecord{}, false, nil
		}
		return subjectRecord{}, false, mapReadErr("read subject record failed", err)
	}
	rec, err := s.decodeAndValidateRecord(key, subject, entry)
	if err != nil {
		return subjectRecord{}, false, err
	}
	return rec, true, nil
}

// --- Strictly read-only self.GenerationReader ---

type readOnlyReader struct {
	s *Store
}

func (r readOnlyReader) LoadHeadGeneration(ctx context.Context, subject self.Subject, partition string) (self.HeadValue, self.Generation, bool, error) {
	rec, ok, err := r.s.loadRecordReadOnly(ctx, subject, partition)
	if err != nil || !ok {
		return self.HeadValue{}, self.Generation{}, false, err
	}
	if q, held := activePartitionQuarantine(rec, subject, partition); held {
		return self.HeadValue{}, self.Generation{}, false, quarantineError(q)
	}
	pk := partitionKeyHex(subject, partition)
	head, hasHead := rec.Partitions[pk]
	if !hasHead {
		return self.HeadValue{}, self.Generation{}, false, nil
	}
	md, hasMD := rec.HeadManifests[pk]
	if !hasMD {
		return self.HeadValue{}, self.Generation{}, false, corruptErr("active head has no recorded manifest digest")
	}
	wantPub, wantCut := lineageDigestsForHead(rec, partition, head.Sequence)
	gen, _, err := r.loadVerifiedGenerationRaw(ctx, head, md, wantPub, wantCut)
	if err != nil {
		return self.HeadValue{}, self.Generation{}, false, err
	}
	if err := checkGenerationRevocations(rec, gen); err != nil {
		return self.HeadValue{}, self.Generation{}, false, err
	}
	return head, gen, true, nil
}

func (r readOnlyReader) LoadGeneration(ctx context.Context, subject self.Subject, partition, generationID string) (self.Generation, error) {
	if err := validateID("generationId", generationID); err != nil {
		return self.Generation{}, err
	}
	rec, ok, err := r.s.loadRecordReadOnly(ctx, subject, partition)
	if err != nil {
		return self.Generation{}, err
	}
	if !ok {
		return self.Generation{}, self.NewNotVisibleError()
	}
	if q, held := activePartitionQuarantine(rec, subject, partition); held {
		return self.Generation{}, quarantineError(q)
	}
	pk := partitionKeyHex(subject, partition)
	if head, hasHead := rec.Partitions[pk]; hasHead && head.GenerationID == generationID {
		md, hasMD := rec.HeadManifests[pk]
		if !hasMD {
			return self.Generation{}, corruptErr("head generation has no recorded manifest digest")
		}
		wantPub, wantCut := lineageDigestsForHead(rec, partition, head.Sequence)
		gen, _, err := r.loadVerifiedGenerationRaw(ctx, head, md, wantPub, wantCut)
		return gen, err
	}
	for i := len(rec.Lineage) - 1; i >= 0; i-- {
		le := rec.Lineage[i]
		if le.Head.Partition == partition && le.Head.GenerationID == generationID {
			if le.ManifestDigest == "" {
				return self.Generation{}, corruptErr("retained generation has no recorded manifest digest")
			}
			gen, _, err := r.loadVerifiedGenerationRaw(ctx, le.Head, le.ManifestDigest, le.PublicationDigest, le.CutDigest)
			return gen, err
		}
	}
	return self.Generation{}, self.NewNotVisibleError()
}

type manifestRef struct {
	head      self.HeadValue
	digest    self.Digest
	pubDigest self.Digest
	cutDigest self.Digest
}

func (r readOnlyReader) LoadObject(ctx context.Context, subject self.Subject, partition string, digest self.Digest) ([]byte, error) {
	if err := digest.Validate(); err != nil {
		return nil, err
	}
	rec, ok, err := r.s.loadRecordReadOnly(ctx, subject, partition)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, self.NewNotVisibleError()
	}
	if q, held := activePartitionQuarantine(rec, subject, partition); held {
		return nil, quarantineError(q)
	}
	pk := partitionKeyHex(subject, partition)
	refs := make([]manifestRef, 0, 4)
	seenSeq := make(map[self.Uint64Str]struct{})
	if head, hasHead := rec.Partitions[pk]; hasHead {
		if md, hasMD := rec.HeadManifests[pk]; hasMD {
			pubD, cutD := lineageDigestsForHead(rec, partition, head.Sequence)
			refs = append(refs, manifestRef{head: head, digest: md, pubDigest: pubD, cutDigest: cutD})
			seenSeq[head.Sequence] = struct{}{}
		}
	}
	for i := len(rec.Lineage) - 1; i >= 0; i-- {
		le := rec.Lineage[i]
		if le.Head.Partition != partition || le.ManifestDigest == "" {
			continue
		}
		if _, dup := seenSeq[le.Head.Sequence]; dup {
			continue
		}
		seenSeq[le.Head.Sequence] = struct{}{}
		refs = append(refs, manifestRef{head: le.Head, digest: le.ManifestDigest, pubDigest: le.PublicationDigest, cutDigest: le.CutDigest})
	}

	var matchedManifest []byte
	referencedChild := false
	// Verify every manifest against its paired committed head before authorizing
	// either the manifest itself or any child digest, failing closed on any
	// swapped or wrong-generation pointer in the partition.
	for _, ref := range refs {
		gen, manRaw, verr := r.loadVerifiedGenerationRaw(ctx, ref.head, ref.digest, ref.pubDigest, ref.cutDigest)
		if verr != nil {
			return nil, verr
		}
		if ref.digest == digest {
			matchedManifest = cloneBytes(manRaw)
			continue
		}
		if gen.SourceIndexRef.Digest == digest {
			referencedChild = true
			continue
		}
		for _, f := range gen.Facets {
			if f.ObjectRef.Digest == digest {
				referencedChild = true
				break
			}
		}
	}
	if matchedManifest != nil {
		return matchedManifest, nil
	}
	if !referencedChild {
		return nil, self.NewNotVisibleError()
	}
	raw, err := r.s.Get(ctx, digest)
	if err != nil {
		if errors.Is(err, self.ErrNotFound) {
			return nil, corruptErr("referenced object missing", self.ErrNotFound)
		}
		return nil, err
	}
	if err := verifyCanonicalObject(digest, raw, r.s.cfg.MaxObjectBytes); err != nil {
		return nil, err
	}
	return raw, nil
}

func lineageDigestsForHead(rec subjectRecord, partition string, seq self.Uint64Str) (pubDigest, cutDigest self.Digest) {
	for i := len(rec.Lineage) - 1; i >= 0; i-- {
		le := rec.Lineage[i]
		if le.Head.Partition == partition && le.Head.Sequence == seq {
			return le.PublicationDigest, le.CutDigest
		}
	}
	return "", ""
}

func (r readOnlyReader) loadVerifiedGenerationRaw(ctx context.Context, head self.HeadValue, md, wantPub, wantCut self.Digest) (self.Generation, []byte, error) {
	raw, err := r.s.Get(ctx, md)
	if err != nil {
		if errors.Is(err, self.ErrNotFound) {
			return self.Generation{}, nil, corruptErr("generation manifest missing", self.ErrNotFound)
		}
		return self.Generation{}, nil, err
	}
	if err := verifyCanonicalObject(md, raw, r.s.cfg.MaxObjectBytes); err != nil {
		return self.Generation{}, nil, err
	}
	var gen self.Generation
	if err := self.DecodeStrictJSON(raw, &gen); err != nil {
		return self.Generation{}, nil, corruptErr("generation manifest failed strict decode", err)
	}
	if err := gen.Validate(); err != nil {
		return self.Generation{}, nil, corruptErr("generation manifest invalid", err)
	}
	if !gen.Subject.Equal(head.Subject) || gen.Partition != head.Partition ||
		gen.GenerationID != head.GenerationID || gen.Sequence != head.Sequence ||
		gen.ParentID != head.ParentID || gen.LogicalDigest != head.LogicalDigest ||
		gen.PublicationOperation != head.PublicationOperation {
		return self.Generation{}, nil, corruptErr("generation manifest mismatches committed head")
	}
	cutDigest, pubDigest, err := self.ComputeGenerationPublicationIdentity(gen)
	if err != nil || gen.PublicationDigest != pubDigest {
		return self.Generation{}, nil, corruptErr("generation manifest publicationDigest mismatch")
	}
	if (wantPub != "" && pubDigest != wantPub) || (wantCut != "" && cutDigest != wantCut) {
		return self.Generation{}, nil, corruptErr("generation manifest lineage digest mismatch")
	}
	if _, err := r.s.verifyReferencedObjects(ctx, gen, true); err != nil {
		return self.Generation{}, nil, err
	}
	return gen, raw, nil
}
