package localstore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

func (s *Store) initAndRecoverDisk() error {
	for _, sub := range []string{dirObjects, dirHeads, dirManifests, dirIntents, dirPublications, dirStaging, dirFences} {
		if err := ensureSafeDir(s.root, filepath.Join(s.root, sub)); err != nil {
			return err
		}
	}
	if _, err := s.sweepOrphanedStagingLocked(); err != nil {
		return err
	}

	// 1. Load persisted quarantine state if present.
	var qs QuarantineState
	qFound, err := decodeStrictJSONFile(s.root, filepath.Join(s.root, fileQuarantine), &qs)
	if err != nil {
		return err
	}
	if qFound {
		if qs.Schema != self.SchemaVersion {
			return corruptErr(fmt.Sprintf("quarantine schema %d != %d", qs.Schema, self.SchemaVersion))
		}
		if qs.Entries == nil {
			qs.Entries = []QuarantineEntry{}
		}
		for i := range qs.Entries {
			if qs.Entries[i].Subject != nil {
				if verr := qs.Entries[i].Subject.Validate(); verr != nil {
					return corruptErr(fmt.Sprintf("quarantine[%d] invalid subject", i), verr)
				}
				if qs.Entries[i].Partition != "" {
					wantPK := partitionKeyHex(*qs.Entries[i].Subject, qs.Entries[i].Partition)
					if qs.Entries[i].PartitionKey == "" {
						qs.Entries[i].PartitionKey = wantPK
					} else if qs.Entries[i].PartitionKey != wantPK {
						return corruptErr(fmt.Sprintf("quarantine[%d] partitionKey mismatch", i))
					}
				}
			}
		}
		s.quarantine = qs
	}

	// 2. Load revocations + replay any pending revocation WAL before any reads.
	if err := s.loadAndReplayRevocationsLocked(); err != nil {
		return err
	}

	// 3. Load tombstones.
	var tombs []Tombstone
	tFound, err := decodeStrictJSONFile(s.root, filepath.Join(s.root, fileTombstones), &tombs)
	if err != nil {
		return err
	}
	if tFound {
		for i, tb := range tombs {
			if verr := tb.Validate(); verr != nil {
				return corruptErr(fmt.Sprintf("tombstones[%d] invalid", i), verr)
			}
		}
		s.tombstones = tombs
	}

	// 4. Load reader leases.
	var leases []ReaderLease
	lFound, err := decodeStrictJSONFile(s.root, filepath.Join(s.root, fileLeases), &leases)
	if err != nil {
		return err
	}
	if lFound {
		for i, l := range leases {
			if verr := l.Validate(); verr != nil {
				return corruptErr(fmt.Sprintf("leases[%d] invalid", i), verr)
			}
			pk := partitionKeyHex(l.Subject, l.Partition)
			if s.leases[pk] == nil {
				s.leases[pk] = make(map[string]ReaderLease)
			}
			s.leases[pk][l.LeaseID] = l.Clone()
		}
	}

	// 5. Load subject fences.
	if err := s.loadFencesFromDiskLocked(); err != nil {
		return err
	}

	// 6. Load intents and publication index.
	if err := s.loadIntentsFromDiskLocked(); err != nil {
		return err
	}
	if err := s.loadPublicationsFromDiskLocked(); err != nil {
		return err
	}

	// 7. Load generation manifests.
	if err := s.loadManifestsFromDiskLocked(); err != nil {
		return err
	}

	// 8. Scan object directory to detect any externally truncated/corrupt objects.
	if err := s.scanObjectsForCorruptionLocked(); err != nil {
		return err
	}

	// 9. Load heads and verify each active head's manifest and 7 facet objects.
	if err := s.loadAndVerifyHeadsFromDiskLocked(); err != nil {
		return err
	}

	if s.quarantine.Active {
		_ = s.persistQuarantineLocked()
	}
	return nil
}

func (s *Store) sweepOrphanedStagingLocked() (int, error) {
	if s.inMemory {
		return 0, nil
	}
	total := 0
	dirs := []string{
		s.root,
		filepath.Join(s.root, dirStaging),
		filepath.Join(s.root, dirObjects),
		filepath.Join(s.root, dirHeads),
		filepath.Join(s.root, dirManifests),
		filepath.Join(s.root, dirIntents),
		filepath.Join(s.root, dirPublications),
		filepath.Join(s.root, dirFences),
	}
	// Include shard subdirs under objects/ and partition subdirs under manifests/ and intents/.
	for _, parent := range []string{filepath.Join(s.root, dirObjects), filepath.Join(s.root, dirManifests), filepath.Join(s.root, dirIntents)} {
		if entries, err := os.ReadDir(parent); err == nil {
			for _, e := range entries {
				sub := filepath.Join(parent, e.Name())
				info, lerr := os.Lstat(sub)
				if lerr != nil {
					continue
				}
				if info.Mode()&os.ModeSymlink != 0 {
					return total, corruptErr("symlink rejected in "+parent, ErrSymlink)
				}
				if info.IsDir() && !strings.HasPrefix(e.Name(), ".tmp-") {
					dirs = append(dirs, sub)
				}
			}
		}
	}
	for _, d := range dirs {
		n, err := sweepTempEntriesInDir(s.root, d)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (s *Store) loadAndReplayRevocationsLocked() error {
	var revs []RevocationRecord
	rFound, err := decodeStrictJSONFile(s.root, filepath.Join(s.root, fileRevocations), &revs)
	if err != nil {
		return err
	}
	if rFound {
		for i, r := range revs {
			if verr := r.Validate(); verr != nil {
				return corruptErr(fmt.Sprintf("revocations[%d] invalid", i), verr)
			}
			if uint64(r.Watermark) > s.revWatermark {
				s.revWatermark = uint64(r.Watermark)
			}
		}
	}

	var pending []RevocationRecord
	pFound, err := decodeStrictJSONFile(s.root, filepath.Join(s.root, filePendingRevoke), &pending)
	if err != nil {
		return err
	}
	if pFound {
		if len(pending) == 0 {
			return corruptErr("empty pending revocation WAL")
		}
		for i, pr := range pending {
			if verr := pr.Validate(); verr != nil {
				return corruptErr(fmt.Sprintf("pendingRevocations[%d] invalid", i), verr)
			}
			exists := false
			for _, existing := range revs {
				if existing.ID == pr.ID && existing.Subject.Equal(pr.Subject) && existing.Partition == pr.Partition {
					exists = true
					break
				}
			}
			if !exists {
				if uint64(pr.Watermark) > s.revWatermark {
					s.revWatermark = uint64(pr.Watermark)
				} else {
					s.revWatermark++
					pr.Watermark = self.Uint64Str(s.revWatermark)
				}
				revs = append(revs, pr)
			}
		}
		raw, merr := marshalDeterministicJSON(revs)
		if merr != nil {
			return merr
		}
		if _, werr := atomicReplaceBytes(s.root, s.durableFS, filepath.Join(s.root, fileRevocations), raw, nil); werr != nil {
			return uncertainErr("replay pending revocations failed", durable.ErrDurabilityUnknown, werr)
		}
		if _, rerr := removeFileDurable(s.root, s.durableFS, filepath.Join(s.root, filePendingRevoke)); rerr != nil {
			return uncertainErr("clear pending revocations failed", durable.ErrDurabilityUnknown, rerr)
		}
	}
	if revs == nil {
		revs = []RevocationRecord{}
	}
	s.revocations = revs
	return nil
}

func (s *Store) loadFencesFromDiskLocked() error {
	fdir := filepath.Join(s.root, dirFences)
	entries, err := os.ReadDir(fdir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		var rec subjectFenceRecord
		found, err := decodeStrictJSONFile(s.root, filepath.Join(fdir, e.Name()), &rec)
		if err != nil {
			return err
		}
		if found {
			if verr := rec.Subject.Validate(); verr != nil {
				return corruptErr("invalid persisted fence "+e.Name(), verr)
			}
			if strings.TrimSuffix(e.Name(), ".json") != rec.Subject.Key() {
				return corruptErr("fence filename/subject mismatch in " + e.Name())
			}
			if verr := rec.Validate(); verr != nil {
				return corruptErr("invalid persisted fence "+e.Name(), verr)
			}
			s.fences[rec.Subject.Key()] = rec
		}
	}
	return nil
}

func (s *Store) loadIntentsFromDiskLocked() error {
	idir := filepath.Join(s.root, dirIntents)
	entries, err := os.ReadDir(idir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		subPath := filepath.Join(idir, e.Name())
		if !e.IsDir() {
			if !strings.HasSuffix(e.Name(), ".json") {
				continue
			}
			if err := checkPathChainSafe(s.root, subPath, false); err != nil {
				return err
			}
			// intentPath always persists under intents/<partKey>/<safeIDHash>.json;
			// never load unbound top-level intent files into any partition.
			s.addQuarantineLocked(QuarantineEntry{
				ID:         "q-int-" + safeIDHash("int", e.Name())[:16],
				Kind:       QuarantineCorruptIntent,
				Target:     subPath,
				Reason:     "unexpected top-level intent file outside partition directory",
				DetectedAt: s.clock().UTC(),
			})
			continue
		}
		if err := checkPathChainSafe(s.root, subPath, true); err != nil {
			return err
		}
		partKey := e.Name()
		files, err := os.ReadDir(subPath)
		if err != nil {
			return err
		}
		for _, f := range files {
			if !strings.HasSuffix(f.Name(), ".json") {
				continue
			}
			fpath := filepath.Join(subPath, f.Name())
			var intent PublicationIntent
			found, err := decodeStrictJSONFile(s.root, fpath, &intent)
			intentMismatch := found && (intent.Validate() != nil ||
				partitionKeyHex(intent.Subject, intent.Partition) != partKey ||
				strings.TrimSuffix(f.Name(), ".json") != safeIDHash("intent", intent.OperationID) ||
				(intent.CommittedHead != nil && (!intent.CommittedHead.Subject.Equal(intent.Subject) || intent.CommittedHead.Partition != intent.Partition)))
			if err != nil || intentMismatch {
				reason := fmt.Sprintf("corrupt intent %s", f.Name())
				if err != nil {
					reason = err.Error()
				}
				s.addQuarantineLocked(QuarantineEntry{
					ID:           "q-int-" + partKey[:min(12, len(partKey))] + "-" + f.Name(),
					Kind:         QuarantineCorruptIntent,
					PartitionKey: partKey,
					Target:       fpath,
					Reason:       reason,
					DetectedAt:   s.clock().UTC(),
				})
				continue
			}
			if found {
				if s.intents[partKey] == nil {
					s.intents[partKey] = make(map[string]PublicationIntent)
				}
				s.intents[partKey][intent.OperationID] = intent.Clone()
			}
		}
	}
	return nil
}

func (s *Store) loadPublicationsFromDiskLocked() error {
	pdir := filepath.Join(s.root, dirPublications)
	entries, err := os.ReadDir(pdir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		partKey := strings.TrimSuffix(e.Name(), ".json")
		fpath := filepath.Join(pdir, e.Name())
		var recs []PublicationRecord
		found, err := decodeStrictJSONFile(s.root, fpath, &recs)
		if err != nil {
			s.addQuarantineLocked(QuarantineEntry{
				ID:           "q-pub-" + partKey,
				Kind:         QuarantineCorruptManifest,
				PartitionKey: partKey,
				Target:       fpath,
				Reason:       err.Error(),
				DetectedAt:   s.clock().UTC(),
			})
			continue
		}
		if found {
			valid := true
			for _, r := range recs {
				if r.Validate() != nil || partitionKeyHex(r.Subject, r.Partition) != partKey {
					valid = false
					break
				}
			}
			if !valid {
				s.addQuarantineLocked(QuarantineEntry{
					ID:           "q-pub-" + partKey,
					Kind:         QuarantineCorruptManifest,
					PartitionKey: partKey,
					Target:       fpath,
					Reason:       "invalid publication record in " + e.Name(),
					DetectedAt:   s.clock().UTC(),
				})
				continue
			}
			s.publications[partKey] = recs
		}
	}
	return nil
}

func (s *Store) loadManifestsFromDiskLocked() error {
	mdir := filepath.Join(s.root, dirManifests)
	partDirs, err := os.ReadDir(mdir)
	if err != nil {
		return err
	}
	for _, pd := range partDirs {
		partKey := pd.Name()
		pPath := filepath.Join(mdir, partKey)
		if err := checkPathChainSafe(s.root, pPath, true); err != nil {
			return err
		}
		if !pd.IsDir() {
			continue
		}
		files, err := os.ReadDir(pPath)
		if err != nil {
			return err
		}
		for _, f := range files {
			if !strings.HasSuffix(f.Name(), ".json") {
				continue
			}
			mPath := filepath.Join(pPath, f.Name())
			sumPath := strings.TrimSuffix(mPath, ".json") + ".sha256"
			metaPath := strings.TrimSuffix(mPath, ".json") + ".meta"
			rawGen, err := readSafeFile(s.root, mPath)
			if err != nil {
				s.addQuarantineLocked(QuarantineEntry{
					ID:           "q-man-" + partKey[:min(12, len(partKey))] + "-" + f.Name(),
					Kind:         QuarantineCorruptManifest,
					PartitionKey: partKey,
					Target:       mPath,
					Reason:       err.Error(),
					DetectedAt:   s.clock().UTC(),
				})
				continue
			}
			rawSum, serr := readSafeFile(s.root, sumPath)
			if serr != nil {
				s.addQuarantineLocked(QuarantineEntry{
					ID:           "q-mansum-" + partKey[:min(12, len(partKey))] + "-" + f.Name(),
					Kind:         QuarantineCorruptManifest,
					PartitionKey: partKey,
					Target:       mPath,
					Reason:       fmt.Sprintf("missing or unreadable manifest checksum: %v", serr),
					DetectedAt:   s.clock().UTC(),
				})
				continue
			}
			rawMeta, merr := readSafeFile(s.root, metaPath)
			if merr != nil {
				s.addQuarantineLocked(QuarantineEntry{
					ID:           "q-manmeta-" + partKey[:min(12, len(partKey))] + "-" + f.Name(),
					Kind:         QuarantineCorruptManifest,
					PartitionKey: partKey,
					Target:       metaPath,
					Reason:       fmt.Sprintf("missing or unreadable manifest metadata: %v", merr),
					DetectedAt:   s.clock().UTC(),
				})
				continue
			}
			gen, meta, qPrefix, qReason, verr := verifyAndDecodeManifestTriple(rawGen, rawSum, rawMeta)
			if verr != nil {
				target := mPath
				if qPrefix == "q-manmeta" {
					target = metaPath
				}
				s.addQuarantineLocked(QuarantineEntry{
					ID:           qPrefix + "-" + partKey[:min(12, len(partKey))] + "-" + f.Name(),
					Kind:         QuarantineCorruptManifest,
					PartitionKey: partKey,
					Target:       target,
					Reason:       qReason,
					DetectedAt:   s.clock().UTC(),
				})
				continue
			}
			if partitionKeyHex(gen.Subject, gen.Partition) != partKey ||
				strings.TrimSuffix(f.Name(), ".json") != safeIDHash("gen", gen.GenerationID) {
				s.addQuarantineLocked(QuarantineEntry{
					ID:           "q-mankey-" + partKey[:min(12, len(partKey))] + "-" + f.Name(),
					Kind:         QuarantineCorruptManifest,
					PartitionKey: partKey,
					Target:       mPath,
					Reason:       "manifest partition key or filename mismatch",
					DetectedAt:   s.clock().UTC(),
				})
				continue
			}
			if s.generations[partKey] == nil {
				s.generations[partKey] = make(map[string]self.Generation)
			}
			if s.localSourceIndex[partKey] == nil {
				s.localSourceIndex[partKey] = make(map[string]bool)
			}
			s.generations[partKey][gen.GenerationID] = gen
			s.localSourceIndex[partKey][gen.GenerationID] = *meta.LocalSourceIndex
		}
	}
	return nil
}

func (s *Store) scanObjectsForCorruptionLocked() error {
	digests, err := s.listDiskObjectDigestsLocked()
	if err != nil {
		return err
	}
	for _, d := range digests {
		target := s.objectPath(d)
		raw, rerr := readSafeFile(s.root, target)
		if rerr != nil {
			return rerr
		}
		if got := self.DigestBytes(raw); got != d {
			s.addQuarantineLocked(QuarantineEntry{
				ID:         "q-obj-" + d.Hex()[:16],
				Kind:       QuarantineCorruptObject,
				Digest:     d,
				Target:     target,
				Reason:     fmt.Sprintf("object on disk corrupt or truncated (want %s got %s len=%d)", d, got, len(raw)),
				DetectedAt: s.clock().UTC(),
			})
		}
	}
	return nil
}

func (s *Store) loadAndVerifyHeadsFromDiskLocked() error {
	hdir := filepath.Join(s.root, dirHeads)
	entries, err := os.ReadDir(hdir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		partKey := strings.TrimSuffix(e.Name(), ".json")
		hPath := filepath.Join(hdir, e.Name())
		var h self.HeadValue
		found, err := decodeStrictJSONFile(s.root, hPath, &h)
		if err != nil || (found && h.Validate() != nil) {
			reason := "invalid head file " + e.Name()
			if err != nil {
				reason = err.Error()
			}
			s.addQuarantineLocked(QuarantineEntry{
				ID:           "q-head-" + partKey[:min(16, len(partKey))],
				Kind:         QuarantineCorruptHead,
				PartitionKey: partKey,
				Target:       hPath,
				Reason:       reason,
				DetectedAt:   s.clock().UTC(),
			})
			continue
		}
		if !found {
			continue
		}
		if partitionKeyHex(h.Subject, h.Partition) != partKey {
			s.addQuarantineLocked(QuarantineEntry{
				ID:           "q-headkey-" + partKey[:min(16, len(partKey))],
				Kind:         QuarantineCorruptHead,
				PartitionKey: partKey,
				Target:       hPath,
				Reason:       "head partition key mismatch",
				DetectedAt:   s.clock().UTC(),
			})
			continue
		}
		s.heads[partKey] = h
		if err := s.verifyHeadManifestLocked(partKey, h); err != nil {
			if _, q := s.partitionQuarantineLocked(h.Subject, h.Partition); !q {
				s.addQuarantineLocked(QuarantineEntry{
					ID:           "q-missingman-" + partKey[:min(12, len(partKey))] + "-" + h.GenerationID,
					Kind:         QuarantineCorruptManifest,
					Subject:      subjectPtr(h.Subject),
					Partition:    h.Partition,
					PartitionKey: partKey,
					GenerationID: h.GenerationID,
					Target:       hPath,
					Reason:       err.Error(),
					DetectedAt:   s.clock().UTC(),
				})
			}
		}
	}
	return nil
}

// QuarantineState returns a defensive copy of the persisted quarantine ledger.
func (s *Store) QuarantineState() QuarantineState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.quarantine.Clone()
}

// IsQuarantined reports whether any quarantine entry is currently active.
func (s *Store) IsQuarantined() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.quarantine.Active
}

// IsPartitionQuarantined reports whether partition has an active quarantine entry.
func (s *Store) IsPartitionQuarantined(subject self.Subject, partition string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.partitionQuarantineLocked(subject, partition)
	return ok
}

// IsDigestQuarantined reports whether digest has an active quarantine entry.
func (s *Store) IsDigestQuarantined(digest self.Digest) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isDigestQuarantinedLocked(digest)
}

// ReconcileDurability confirms directory durability across the store,
// reconciles any visible head against pending/uncertain intents, verifies active
// generations and objects, and clears uncertain_dir_sync / uncertain_intent
// quarantine entries once verified. Corrupt state remains quarantined and fails closed.
func (s *Store) ReconcileDurability(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("reconcile durability cancelled", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}

	if !s.inMemory {
		rep := &durable.Replacer{FS: s.durableFS}
		dirs := []string{
			s.root,
			filepath.Join(s.root, dirHeads),
			filepath.Join(s.root, dirObjects),
			filepath.Join(s.root, dirManifests),
			filepath.Join(s.root, dirIntents),
			filepath.Join(s.root, dirPublications),
			filepath.Join(s.root, dirFences),
		}
		for _, parent := range []string{filepath.Join(s.root, dirObjects), filepath.Join(s.root, dirManifests), filepath.Join(s.root, dirIntents)} {
			if entries, err := os.ReadDir(parent); err == nil {
				for _, e := range entries {
					if e.IsDir() && !strings.HasPrefix(e.Name(), ".tmp-") {
						dirs = append(dirs, filepath.Join(parent, e.Name()))
					}
				}
			}
		}
		for _, d := range dirs {
			if err := checkPathChainSafe(s.root, d, true); err != nil {
				return err
			}
			if err := rep.SyncDir(d); err != nil {
				return uncertainErr("reconcile dir sync failed", durable.ErrDurabilityUnknown, ErrQuarantined, err)
			}
		}
		if err := s.scanObjectsForCorruptionLocked(); err != nil {
			return err
		}
	}

	// Re-verify all active heads and reconcile matching pending/uncertain intents.
	for partKey, head := range s.heads {
		if err := s.verifyHeadManifestLocked(partKey, head); err != nil {
			if _, q := s.partitionQuarantineLocked(head.Subject, head.Partition); !q {
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:           "q-missingman-" + partKey[:min(12, len(partKey))] + "-" + head.GenerationID,
					Kind:         QuarantineCorruptManifest,
					Subject:      subjectPtr(head.Subject),
					Partition:    head.Partition,
					PartitionKey: partKey,
					GenerationID: head.GenerationID,
					Reason:       err.Error(),
					DetectedAt:   s.clock().UTC(),
				})
			}
			return err
		}
		if err := s.recordCommittedHeadLocked(partKey, head); err != nil {
			return err
		}
	}

	remaining := make([]QuarantineEntry, 0, len(s.quarantine.Entries))
	for _, e := range s.quarantine.Entries {
		if e.Kind.IsDurabilityUncertain() {
			continue
		}
		remaining = append(remaining, e)
	}
	s.quarantine.Entries = remaining
	s.quarantine.Active = len(remaining) > 0
	s.quarantine.UpdatedAt = s.clock().UTC()
	if err := s.persistQuarantineLocked(); err != nil {
		return err
	}
	if s.quarantine.Active {
		return corruptErr("store remains quarantined due to corrupt artifact(s)", ErrQuarantined)
	}
	return nil
}

// ClearQuarantineForRecovery removes quarantined entries (and optionally corrupt
// staged/object entries after the host recovers from verified source inputs).
func (s *Store) ClearQuarantineForRecovery(ctx context.Context, clearCorrupt bool) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("clear quarantine cancelled", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	if clearCorrupt {
		s.quarantine.Entries = []QuarantineEntry{}
		s.quarantine.Active = false
	} else {
		kept := make([]QuarantineEntry, 0, len(s.quarantine.Entries))
		for _, e := range s.quarantine.Entries {
			if !e.Kind.IsDurabilityUncertain() {
				kept = append(kept, e)
			}
		}
		s.quarantine.Entries = kept
		s.quarantine.Active = len(kept) > 0
	}
	s.quarantine.UpdatedAt = s.clock().UTC()
	return s.persistQuarantineLocked()
}

// VerifyPartition verifies the active head, its generation manifest (if stored),
// and all seven facet object SHA-256 checksums for (subject, partition).
func (s *Store) VerifyPartition(ctx context.Context, subject self.Subject, partition string) (VerificationReport, error) {
	if err := ctx.Err(); err != nil {
		return VerificationReport{}, unavailableErr("verify partition cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return VerificationReport{}, err
	}
	if err := validateBoundedID("partition", partition); err != nil {
		return VerificationReport{}, err
	}

	partKey := partitionKeyHex(subject, partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return VerificationReport{}, err
	}

	rep := VerificationReport{
		Subject:           subject,
		Partition:         partition,
		QuarantineReasons: []string{},
	}
	if !s.inMemory {
		if h, ok, err := s.readHeadFileLocked(subject, partition, partKey); err != nil {
			rep.Quarantined = true
			rep.QuarantineReasons = append(rep.QuarantineReasons, err.Error())
			return rep, err
		} else if ok {
			s.heads[partKey] = h
		}
	}
	head, hasHead := s.heads[partKey]
	if hasHead {
		rep.HasHead = true
		cp := head
		rep.Head = &cp
		if err := s.verifyHeadManifestLocked(partKey, head); err != nil {
			if _, q := s.partitionQuarantineLocked(subject, partition); !q {
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:           "q-missingman-" + partKey[:min(12, len(partKey))] + "-" + head.GenerationID,
					Kind:         QuarantineCorruptManifest,
					Subject:      subjectPtr(subject),
					Partition:    partition,
					PartitionKey: partKey,
					GenerationID: head.GenerationID,
					Target:       s.manifestPath(partKey, head.GenerationID),
					Reason:       err.Error(),
					DetectedAt:   s.clock().UTC(),
				})
			}
			rep.Quarantined = true
			rep.QuarantineReasons = append(rep.QuarantineReasons, err.Error())
			return rep, err
		}
		rep.VerifiedGeneration = true
		rep.VerifiedObjects = self.FacetCount
	}
	for _, e := range s.quarantine.Entries {
		if s.quarantineEntryAppliesToPartitionLocked(e, subject, partition, partKey) {
			rep.Quarantined = true
			rep.QuarantineReasons = append(rep.QuarantineReasons, safeQuarantineReason(e, subject))
		}
	}
	slices.Sort(rep.QuarantineReasons)
	if rep.Quarantined {
		return rep, corruptErr("partition quarantined", ErrQuarantined)
	}
	return rep, nil
}
