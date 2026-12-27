package sharedstore

import (
	"bytes"
	"context"
	"errors"

	"github.com/WillBeebe/ada/self"
)

// --- self.Publisher ---

// Publish stages the canonical generation manifest after verifying all staged
// facet/source-index objects, then atomically advances the partition head using
// the fence token held by this Store for incarnation.
func (s *Store) Publish(ctx context.Context, incarnation self.Incarnation, ownerEpoch self.Uint64Str, expected *self.HeadValue, candidate self.Generation) (self.HeadValue, error) {
	if err := checkCtx(ctx); err != nil {
		return self.HeadValue{}, unavailableErr("publish cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return self.HeadValue{}, err
	}
	if err := checkPublishScope(incarnation, expected, candidate); err != nil {
		return self.HeadValue{}, err
	}
	hl, ok := s.getHeldLease(incarnation.Subject)
	if !ok || hl.epoch != ownerEpoch || hl.owner != incarnation.InstanceID {
		return self.HeadValue{}, staleErr("no matching active publish fence held for incarnation")
	}
	return s.publishWithToken(ctx, incarnation, ownerEpoch, hl.token, expected, candidate)
}

// PublishWithFence performs the same fenced atomic publication using an explicit
// fence token obtained from AcquirePublishFence.
func (s *Store) PublishWithFence(ctx context.Context, incarnation self.Incarnation, ownerEpoch self.Uint64Str, token string, expected *self.HeadValue, candidate self.Generation) (self.HeadValue, error) {
	if err := checkCtx(ctx); err != nil {
		return self.HeadValue{}, unavailableErr("publish cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return self.HeadValue{}, err
	}
	if err := checkPublishScope(incarnation, expected, candidate); err != nil {
		return self.HeadValue{}, err
	}
	if err := validateToken(token); err != nil {
		return self.HeadValue{}, err
	}
	return s.publishWithToken(ctx, incarnation, ownerEpoch, token, expected, candidate)
}

func checkPublishScope(inc self.Incarnation, expected *self.HeadValue, cand self.Generation) error {
	if !inc.Subject.Equal(cand.Subject) {
		return self.NewNotVisibleError()
	}
	if expected != nil && (!expected.Subject.Equal(inc.Subject) || expected.Partition != cand.Partition) {
		return self.NewNotVisibleError()
	}
	if !cand.Cut.Subject.Equal(inc.Subject) || cand.Cut.Partition != cand.Partition {
		return self.NewNotVisibleError()
	}
	return nil
}

func (s *Store) publishWithToken(ctx context.Context, inc self.Incarnation, ownerEpoch self.Uint64Str, token string, expected *self.HeadValue, candidate self.Generation) (self.HeadValue, error) {
	if err := inc.Validate(); err != nil {
		return self.HeadValue{}, err
	}
	if !inc.Role.CanAttemptPublication() {
		return self.HeadValue{}, staleErr("only an authorized primary incarnation may attempt publication", self.ErrUnauthorized)
	}
	if ownerEpoch == 0 {
		return self.HeadValue{}, staleErr("ownerEpoch must be >= 1")
	}
	if err := candidate.Validate(); err != nil {
		return self.HeadValue{}, err
	}
	for _, c := range candidate.Conflicts {
		if c.Blocking {
			return self.HeadValue{}, conflictErr("candidate contains blocking conflict")
		}
	}
	for _, cov := range candidate.Coverage {
		if cov.Required && cov.Status != self.CoverageComplete {
			return self.HeadValue{}, wrapSuiErr(self.DiagIncompleteHistory, "required source coverage incomplete", self.ErrUnavailable)
		}
	}
	for _, pin := range candidate.Cut.SourcePins {
		if pin.Required && pin.Coverage != self.CoverageComplete {
			return self.HeadValue{}, wrapSuiErr(self.DiagIncompleteHistory, "required source pin coverage incomplete", self.ErrUnavailable)
		}
	}
	if s.hasUncertainHold(partitionKeyHex(inc.Subject, candidate.Partition)) {
		return self.HeadValue{}, uncertainErr("partition held pending reconciliation of prior uncertain publish", ErrPostCommitAckLoss)
	}
	if err := s.validatePublishFenceForOwner(ctx, inc.Subject, ownerEpoch, token, inc.InstanceID); err != nil {
		return self.HeadValue{}, err
	}
	prep, err := prepareCandidate(candidate, s.cfg.MaxObjectBytes)
	if err != nil {
		return self.HeadValue{}, err
	}
	stagedBytes, err := s.verifyReferencedObjects(ctx, prep.gen, false)
	if err != nil {
		return self.HeadValue{}, err
	}
	if s.cfg.RetentionPolicy != nil && s.cfg.RetentionPolicy.ScratchQuotaBytes > 0 && stagedBytes+int64(len(prep.manifestBytes)) > s.cfg.RetentionPolicy.ScratchQuotaBytes {
		return self.HeadValue{}, wrapSuiErr(self.DiagBudgetExceeded, "candidate staged bytes exceed scratchQuotaBytes", self.ErrBudgetExceeded)
	}
	if err := s.Put(ctx, prep.manifestDigest, prep.manifestBytes); err != nil {
		return self.HeadValue{}, err
	}
	rb, err := s.Get(ctx, prep.manifestDigest)
	if err != nil {
		return self.HeadValue{}, corruptErr("staged manifest read-back failed", err)
	}
	if !bytes.Equal(rb, prep.manifestBytes) {
		return self.HeadValue{}, corruptErr("staged manifest read-back bytes mismatch", ErrDigestMismatch)
	}
	next := self.HeadValue{
		Schema:               self.SchemaVersion,
		Subject:              prep.gen.Subject,
		Partition:            prep.gen.Partition,
		GenerationID:         prep.gen.GenerationID,
		Sequence:             prep.gen.Sequence,
		LogicalDigest:        prep.gen.LogicalDigest,
		OwnerEpoch:           ownerEpoch,
		PublicationOperation: prep.gen.PublicationOperation,
		ParentID:             prep.gen.ParentID,
	}
	return s.casHead(ctx, expected, next, token, inc.InstanceID, &prep)
}

func (s *Store) verifyReferencedObjects(ctx context.Context, gen self.Generation, committed bool) (int64, error) {
	var total int64
	seen := make(map[self.Digest]struct{}, self.FacetCount+1)
	check := func(d self.Digest) error {
		if _, ok := seen[d]; ok {
			return nil
		}
		seen[d] = struct{}{}
		raw, err := s.Get(ctx, d)
		if err != nil {
			if errors.Is(err, self.ErrNotFound) && !committed {
				return wrapSuiErr(self.DiagIncompleteHistory, "referenced object not staged", self.ErrNotFound)
			}
			if errors.Is(err, self.ErrNotFound) {
				return corruptErr("referenced committed object missing", self.ErrNotFound)
			}
			return err
		}
		if err := verifyCanonicalObject(d, raw, s.cfg.MaxObjectBytes); err != nil {
			return err
		}
		total += int64(len(raw))
		return nil
	}
	for _, f := range gen.Facets {
		if err := check(f.ObjectRef.Digest); err != nil {
			return 0, err
		}
	}
	if err := check(gen.SourceIndexRef.Digest); err != nil {
		return 0, err
	}
	return total, nil
}

func checkCandidateRevocations(rec subjectRecord, gen self.Generation) error {
	active := matchingRevocations(rec, gen.Subject, gen.Partition)
	wm, err := self.ComputeRevocationWatermark(active)
	if err != nil || wm == "" {
		return corruptErr("failed to compute revocation watermark", err)
	}
	if gen.Cut.RevocationWatermark != wm {
		return wrapSuiErr(self.DiagPinChanged, "candidate revocationWatermark is stale", self.ErrRevoked)
	}
	return checkGenerationEligible(active, gen)
}

func checkGenerationRevocations(rec subjectRecord, gen self.Generation) error {
	return checkGenerationEligible(matchingRevocations(rec, gen.Subject, gen.Partition), gen)
}

// checkGenerationEligible mirrors self.LocalPublisher.checkGenerationEligibleUnderRevocations:
// revoked required pins fail; revoked optional pins are allowed only with
// CoverageRevoked; revoked Coverage entries must have Status CoverageRevoked;
// and no facet may retain a revoked InputDependency.
func checkGenerationEligible(active []self.RevocationRecord, gen self.Generation) error {
	if len(active) == 0 {
		return nil
	}
	isSourceRevoked := func(sourceID string) bool {
		for _, r := range active {
			if r.AppliesTo(gen.Subject, gen.Partition, sourceID, "", nil) {
				return true
			}
		}
		return false
	}
	for _, pin := range gen.Cut.SourcePins {
		if !isSourceRevoked(pin.SourceID) {
			continue
		}
		if pin.Required {
			return wrapSuiErr(self.DiagPinChanged, "required source is revoked", self.ErrRevoked)
		}
		if pin.Coverage != self.CoverageRevoked {
			return wrapSuiErr(self.DiagPinChanged, "optional revoked source must have coverage revoked", self.ErrRevoked)
		}
	}
	for _, cov := range gen.Coverage {
		if isSourceRevoked(cov.SourceID) && cov.Status != self.CoverageRevoked {
			return wrapSuiErr(self.DiagPinChanged, "coverage for revoked source must have status revoked", self.ErrRevoked)
		}
	}
	for _, f := range gen.Facets {
		for _, dep := range f.InputDependencies {
			if isSourceRevoked(dep) {
				return wrapSuiErr(self.DiagPinChanged, "facet depends on revoked source", self.ErrRevoked)
			}
		}
	}
	return nil
}

// --- Read-only lost-ack reconciliation (callable even by a fenced writer) ---

// ReconcileOperation determines whether req.OperationID is proven committed,
// proven absent, or uncertain (fail-closed) by inspecting the single-key subject
// coordinator record. It never mutates the backend or performs a blind retry.
func (s *Store) ReconcileOperation(ctx context.Context, req ReconcileRequest) (self.ReconciliationResult, error) {
	if err := checkCtx(ctx); err != nil {
		return self.ReconciliationResult{}, unavailableErr("reconcile cancelled", err)
	}
	if err := s.checkOpen(); err != nil {
		return self.ReconciliationResult{}, err
	}
	if req.ExpectedHead != nil && (!req.ExpectedHead.Subject.Equal(req.Subject) || req.ExpectedHead.Partition != req.Partition) {
		return self.ReconciliationResult{}, self.NewNotVisibleError()
	}
	if req.Candidate != nil && (!req.Candidate.Subject.Equal(req.Subject) || req.Candidate.Partition != req.Partition) {
		return self.ReconciliationResult{}, self.NewNotVisibleError()
	}
	if err := req.Subject.Validate(); err != nil {
		return self.ReconciliationResult{}, err
	}
	if err := validateID("partition", req.Partition); err != nil {
		return self.ReconciliationResult{}, err
	}
	if err := validateID("operationId", req.OperationID); err != nil {
		return self.ReconciliationResult{}, err
	}
	if req.ExpectedHead != nil {
		if err := req.ExpectedHead.Validate(); err != nil {
			return self.ReconciliationResult{}, err
		}
	}
	var prep *preparedCandidate
	if req.Candidate != nil {
		if err := req.Candidate.Validate(); err != nil {
			return self.ReconciliationResult{}, err
		}
		if req.Candidate.PublicationOperation != req.OperationID {
			return self.ReconciliationResult{}, conflictErr("candidate operationId mismatch")
		}
		if req.ExpectedHead != nil && (req.Candidate.Sequence != req.ExpectedHead.Sequence+1 || req.Candidate.ParentID != req.ExpectedHead.GenerationID) {
			return self.ReconciliationResult{}, conflictErr("candidate does not follow expectedHead")
		}
		p, err := prepareCandidate(*req.Candidate, s.cfg.MaxObjectBytes)
		if err != nil {
			return self.ReconciliationResult{}, err
		}
		prep = &p
	}

	pk := partitionKeyHex(req.Subject, req.Partition)
	hold, hasHold := s.findUncertainHold(pk, req.OperationID)
	if hasHold {
		if !hold.subject.Equal(req.Subject) || hold.partition != req.Partition {
			return self.ReconciliationResult{}, self.NewNotVisibleError()
		}
		if req.ExpectedHead != nil {
			if hold.expectedHead == nil || *req.ExpectedHead != *hold.expectedHead {
				return self.ReconciliationResult{}, conflictErr("reconcile expectedHead contradicts uncertain hold", ErrIntentConflict)
			}
		}
		if prep != nil && !holdMatchesPrep(hold, *prep) {
			return self.ReconciliationResult{}, conflictErr("reconcile candidate contradicts uncertain hold", ErrIntentConflict)
		}
	}

	key := s.SubjectKey(req.Subject)
	entry, gerr := s.cas.Get(ctx, key)
	if gerr != nil {
		if errors.Is(gerr, ErrNotFound) {
			if hasHold {
				return self.ReconciliationResult{}, corruptErr("subject coordinator record vanished while uncertain hold active")
			}
			return self.ReconciliationResult{
				OperationID: req.OperationID,
				Outcome:     self.ReconcileAbsent,
				Reason:      "subject coordinator record absent",
			}, nil
		}
		return self.ReconciliationResult{}, mapReadErr("reconcile read failed", gerr)
	}
	rec, err := s.decodeAndValidateRecord(key, req.Subject, entry)
	if err != nil {
		return self.ReconciliationResult{}, err
	}

	clearHold := func() {
		if hasHold {
			s.clearUncertainHold(pk, hold)
		}
	}

	ik := intentKeyHex(req.Subject, req.Partition, req.OperationID)
	var intentPtr *self.PublicationIntent
	if it, ok := rec.Intents[ik]; ok {
		if hasHold && !holdMatchesIntent(hold, it) {
			return self.ReconciliationResult{}, conflictErr("recorded intent contradicts uncertain hold", ErrIntentConflict)
		}
		if req.ExpectedHead != nil && (req.ExpectedHead.Sequence != it.ExpectedSequence || req.ExpectedHead.GenerationID != it.ExpectedParentID) {
			return self.ReconciliationResult{}, conflictErr("operationId expectedHead mismatches recorded intent", ErrIntentConflict)
		}
		if prep != nil && !intentMatchesPrep(it, *prep) {
			return self.ReconciliationResult{}, conflictErr("operationId intent binding conflict", ErrIntentConflict)
		}
		cp := it.Clone()
		intentPtr = &cp
	}

	if cur, hasCur := rec.Partitions[pk]; hasCur && cur.PublicationOperation == req.OperationID {
		if hasHold && !holdMatchesHead(hold, cur, rec.HeadManifests[pk]) {
			return self.ReconciliationResult{}, conflictErr("committed head contradicts uncertain hold", ErrIntentConflict)
		}
		if req.ExpectedHead != nil && (cur.Sequence != req.ExpectedHead.Sequence+1 || cur.ParentID != req.ExpectedHead.GenerationID) {
			return self.ReconciliationResult{}, conflictErr("operationId expectedHead mismatches committed head", ErrIntentConflict)
		}
		if prep != nil && !headMatchesPrep(cur, rec.HeadManifests[pk], *prep) {
			return self.ReconciliationResult{}, conflictErr("operationId head binding conflict", ErrIntentConflict)
		}
		cp := cur
		clearHold()
		return self.ReconciliationResult{
			OperationID:      req.OperationID,
			Outcome:          self.ReconcileCommitted,
			Head:             &cp,
			Intent:           intentPtr,
			ProvenInAncestry: true,
			Reason:           "matched current partition head",
		}, nil
	}
	for _, le := range rec.Lineage {
		if le.Head.Partition == req.Partition && le.Head.PublicationOperation == req.OperationID {
			if hasHold && !holdMatchesLineage(hold, le) {
				return self.ReconciliationResult{}, conflictErr("lineage head contradicts uncertain hold", ErrIntentConflict)
			}
			if req.ExpectedHead != nil && (le.Head.Sequence != req.ExpectedHead.Sequence+1 || le.Head.ParentID != req.ExpectedHead.GenerationID) {
				return self.ReconciliationResult{}, conflictErr("operationId expectedHead mismatches lineage head", ErrIntentConflict)
			}
			if prep != nil && !lineageMatchesPrep(le, *prep) {
				return self.ReconciliationResult{}, conflictErr("operationId lineage binding conflict", ErrIntentConflict)
			}
			cp := le.Head
			clearHold()
			return self.ReconciliationResult{
				OperationID:      req.OperationID,
				Outcome:          self.ReconcileCommitted,
				Head:             &cp,
				Intent:           intentPtr,
				ProvenInAncestry: true,
				Reason:           "matched retained contiguous lineage",
			}, nil
		}
	}
	if intentPtr != nil && intentPtr.State == self.IntentCommitted && intentPtr.CommittedHead != nil {
		cp := *intentPtr.CommittedHead
		clearHold()
		return self.ReconciliationResult{
			OperationID:      req.OperationID,
			Outcome:          self.ReconcileCommitted,
			Head:             &cp,
			Intent:           intentPtr,
			ProvenInAncestry: true,
			Reason:           "matched atomically committed intent record",
		}, nil
	}

	// Not found as committed. Determine whether absence is provable.
	cur, hasCur := rec.Partitions[pk]
	floor := rec.LineageFloor[pk]
	var targetSeq self.Uint64Str
	switch {
	case hasHold:
		targetSeq = hold.sequence
	case req.ExpectedHead != nil:
		targetSeq = req.ExpectedHead.Sequence + 1
	case prep != nil:
		targetSeq = prep.gen.Sequence
	case intentPtr != nil:
		targetSeq = intentPtr.Sequence
	}

	if targetSeq > 0 {
		if !hasCur || cur.Sequence < targetSeq {
			clearHold()
			return self.ReconciliationResult{
				OperationID: req.OperationID,
				Outcome:     self.ReconcileAbsent,
				Intent:      intentPtr,
				Reason:      "partition head has not reached target sequence",
			}, nil
		}
		if cur.Sequence == targetSeq || floor < targetSeq {
			// Contiguous lineage (and current head) covers targetSeq without matching opID.
			clearHold()
			return self.ReconciliationResult{
				OperationID: req.OperationID,
				Outcome:     self.ReconcileAbsent,
				Intent:      intentPtr,
				Reason:      "distinct operation verified at target sequence",
			}, nil
		}
		return self.ReconciliationResult{
			OperationID: req.OperationID,
			Outcome:     self.ReconcileUncertain,
			Intent:      intentPtr,
			Reason:      "lineage evicted past target sequence; outcome unknowable",
		}, nil
	}

	if floor == 0 {
		clearHold()
		return self.ReconciliationResult{
			OperationID: req.OperationID,
			Outcome:     self.ReconcileAbsent,
			Intent:      intentPtr,
			Reason:      "complete un-evicted lineage contains no matching operation",
		}, nil
	}
	return self.ReconciliationResult{
		OperationID: req.OperationID,
		Outcome:     self.ReconcileUncertain,
		Intent:      intentPtr,
		Reason:      "lineage evicted and target sequence unknown; outcome unknowable",
	}, nil
}

// --- binding & error helpers ---

func headProvenInRecord(rec subjectRecord, h self.HeadValue) bool {
	pk := partitionKeyHex(h.Subject, h.Partition)
	if cur, ok := rec.Partitions[pk]; ok && cur == h {
		return true
	}
	for _, le := range rec.Lineage {
		if le.Head == h {
			return true
		}
	}
	return false
}

func opProvenInRecord(rec subjectRecord, subject self.Subject, partition, opID string) bool {
	pk := partitionKeyHex(subject, partition)
	if cur, ok := rec.Partitions[pk]; ok && cur.PublicationOperation == opID {
		return true
	}
	for _, le := range rec.Lineage {
		if le.Head.Partition == partition && le.Head.PublicationOperation == opID {
			return true
		}
	}
	return false
}

func revocationEqual(a, b self.RevocationRecord) bool {
	return a.Schema == b.Schema &&
		a.ID == b.ID &&
		a.Subject.Equal(b.Subject) &&
		a.Partition == b.Partition &&
		a.SourceID == b.SourceID &&
		a.RecordID == b.RecordID &&
		a.LabelRef == b.LabelRef &&
		a.Revision == b.Revision &&
		a.RevokedAt.Equal(b.RevokedAt) &&
		a.Reason == b.Reason
}

func intentMatchesCandidate(it self.PublicationIntent, next self.HeadValue, prep *preparedCandidate) bool {
	if !intentMatchesHead(it, next) {
		return false
	}
	if prep != nil {
		return intentMatchesPrep(it, *prep)
	}
	return true
}

func intentMatchesPrep(it self.PublicationIntent, prep preparedCandidate) bool {
	return it.Subject.Equal(prep.gen.Subject) &&
		it.Partition == prep.gen.Partition &&
		it.OperationID == prep.gen.PublicationOperation &&
		it.GenerationID == prep.gen.GenerationID &&
		it.Sequence == prep.gen.Sequence &&
		it.ExpectedParentID == prep.gen.ParentID &&
		it.LogicalDigest == prep.gen.LogicalDigest &&
		it.PublicationDigest == prep.pubDigest &&
		it.CutDigest == prep.cutDigest &&
		it.ManifestDigest == prep.manifestDigest
}

func headMatchesCandidate(cur self.HeadValue, curMD self.Digest, next self.HeadValue, prep *preparedCandidate) bool {
	if cur.GenerationID != next.GenerationID || cur.Sequence != next.Sequence ||
		cur.ParentID != next.ParentID || cur.LogicalDigest != next.LogicalDigest ||
		cur.PublicationOperation != next.PublicationOperation {
		return false
	}
	if prep != nil && curMD != "" && curMD != prep.manifestDigest {
		return false
	}
	return true
}

func headMatchesPrep(cur self.HeadValue, curMD self.Digest, prep preparedCandidate) bool {
	return cur.GenerationID == prep.gen.GenerationID &&
		cur.Sequence == prep.gen.Sequence &&
		cur.ParentID == prep.gen.ParentID &&
		cur.LogicalDigest == prep.gen.LogicalDigest &&
		cur.PublicationOperation == prep.gen.PublicationOperation &&
		(curMD == "" || curMD == prep.manifestDigest)
}

func lineageMatchesCandidate(le lineageEntry, next self.HeadValue, prep *preparedCandidate) bool {
	if !headMatchesCandidate(le.Head, le.ManifestDigest, next, prep) {
		return false
	}
	if prep != nil {
		return lineageMatchesPrep(le, *prep)
	}
	return true
}

func lineageMatchesPrep(le lineageEntry, prep preparedCandidate) bool {
	return headMatchesPrep(le.Head, le.ManifestDigest, prep) &&
		(le.PublicationDigest == "" || le.PublicationDigest == prep.pubDigest) &&
		(le.CutDigest == "" || le.CutDigest == prep.cutDigest)
}

func holdMatchesPrep(h uncertainHold, prep preparedCandidate) bool {
	return h.subject.Equal(prep.gen.Subject) &&
		h.partition == prep.gen.Partition &&
		h.opID == prep.gen.PublicationOperation &&
		h.generationID == prep.gen.GenerationID &&
		h.sequence == prep.gen.Sequence &&
		h.expectedParentID == prep.gen.ParentID &&
		h.logicalDigest == prep.gen.LogicalDigest &&
		(h.manifestDigest == "" || h.manifestDigest == prep.manifestDigest) &&
		(h.publicationDigest == "" || h.publicationDigest == prep.pubDigest) &&
		(h.cutDigest == "" || h.cutDigest == prep.cutDigest)
}

func holdMatchesIntent(h uncertainHold, it self.PublicationIntent) bool {
	return h.subject.Equal(it.Subject) &&
		h.partition == it.Partition &&
		h.opID == it.OperationID &&
		h.generationID == it.GenerationID &&
		h.sequence == it.Sequence &&
		h.expectedParentID == it.ExpectedParentID &&
		h.expectedSequence == it.ExpectedSequence &&
		h.logicalDigest == it.LogicalDigest &&
		(h.manifestDigest == "" || h.manifestDigest == it.ManifestDigest) &&
		(h.publicationDigest == "" || h.publicationDigest == it.PublicationDigest) &&
		(h.cutDigest == "" || h.cutDigest == it.CutDigest)
}

func holdMatchesHead(h uncertainHold, cur self.HeadValue, curMD self.Digest) bool {
	return h.subject.Equal(cur.Subject) &&
		h.partition == cur.Partition &&
		h.opID == cur.PublicationOperation &&
		h.generationID == cur.GenerationID &&
		h.sequence == cur.Sequence &&
		h.expectedParentID == cur.ParentID &&
		h.logicalDigest == cur.LogicalDigest &&
		(h.manifestDigest == "" || curMD == "" || h.manifestDigest == curMD)
}

func holdMatchesLineage(h uncertainHold, le lineageEntry) bool {
	return holdMatchesHead(h, le.Head, le.ManifestDigest) &&
		(h.publicationDigest == "" || le.PublicationDigest == "" || h.publicationDigest == le.PublicationDigest) &&
		(h.cutDigest == "" || le.CutDigest == "" || h.cutDigest == le.CutDigest)
}

func mapReadErr(msg string, err error) error {
	switch {
	case errors.Is(err, ErrClosed):
		return unavailableErr("store closed", ErrClosed)
	case errors.Is(err, ErrInvalidKey):
		return invalidErr("invalid key", err)
	default:
		return unavailableErr(msg, err)
	}
}
