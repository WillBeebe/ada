package tatrix

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/mater/checkpoint"
	"github.com/WillBeebe/pgwire/cas/wal"
)

var ErrCASConflict = errors.New("tatrix: CAS version conflict on candidate index")

const (
	PinStaged     = "staged"
	PinActive     = "active"
	PinRolledBack = "rolled_back"
	PinSuperseded = "superseded"
)

// CandidatePin is an immutable CAS-addressed snapshot of an experimental or adopted candidate.
type CandidatePin struct {
	PinDigest        string   `json:"pin_digest"`
	Version          uint64   `json:"version"`
	ParentPinDigest  string   `json:"parent_pin_digest,omitempty"`
	RollbackPin      string   `json:"rollback_pin_digest,omitempty"`
	ControlDigest    string   `json:"control_digest"`
	NodeID           string   `json:"node_id"`
	Candidate        string   `json:"candidate,omitempty"`
	PatchDigest      string   `json:"patch_digest,omitempty"`
	Features         []string `json:"features,omitempty"`
	OverlapGroup     string   `json:"overlap_group,omitempty"`
	CombinedFromPins []string `json:"combined_from_pins,omitempty"`
	Status           string   `json:"status"`
	RollbackReason   string   `json:"rollback_reason,omitempty"`
}

// StagingIndex tracks CAS candidate pins, frozen control, active feature pins,
// and selective rollback invalidations on disk inside dir/cas/.
type StagingIndex struct {
	Version        uint64                  `json:"version"`
	ControlDigest  string                  `json:"control_digest"`
	ControlPin     string                  `json:"control_pin"`
	ActivePins     []string                `json:"active_pins"`
	Pins           map[string]CandidatePin `json:"pins"`
	StaleNodes     map[string]string       `json:"stale_nodes,omitempty"`      // nodeID -> reason
	RolledBackPins map[string]string       `json:"rolled_back_pins,omitempty"` // pinDigest -> reason
}

// CASStore manages persistent CAS candidate pinning under <dir>/cas.
//
// Immutable candidate pin objects stay content-addressed at <dir>/cas/<pinDigest>.json.
// The mutable StagingIndex is stored either in file mode (<dir>/cas/index.json,
// default) or via Mater's fenced checkpoint adapter over pgwire/cas.Store
// (local WAL backend or host-injected cas.Store). Campaign locking (lockDir)
// remains responsible for all other file state; fenced staging does NOT make
// the whole supervisor multi-writer safe.
type CASStore struct {
	dir string

	mu           sync.Mutex
	cfg          CASStoreConfig
	hasCfg       bool
	customWALDir bool
	closed       bool
	ownedWAL     *wal.CASStore
	ckpt         *checkpoint.Store
	lease        *checkpoint.Lease
}

func NewCASStore(baseDir string) *CASStore {
	return &CASStore{dir: filepath.Join(baseDir, "cas")}
}

func (c *CASStore) indexPath() string {
	return filepath.Join(c.dir, "index.json")
}

func (c *CASStore) objectPath(pinDigest string) string {
	return filepath.Join(c.dir, pinDigest+".json")
}

func normalizeStagingIndex(idx *StagingIndex) {
	if idx.Pins == nil {
		idx.Pins = map[string]CandidatePin{}
	}
	if idx.StaleNodes == nil {
		idx.StaleNodes = map[string]string{}
	}
	if idx.RolledBackPins == nil {
		idx.RolledBackPins = map[string]string{}
	}
}

func newControlBaseline(controlDigest string) (StagingIndex, CandidatePin) {
	ctrlPinDigest := computePinDigest("control", controlDigest, "", nil, nil)
	ctrlPin := CandidatePin{
		PinDigest:     ctrlPinDigest,
		Version:       1,
		ControlDigest: controlDigest,
		NodeID:        "control",
		Candidate:     "frozen-control",
		Status:        PinActive,
	}
	idx := StagingIndex{
		Version:        1,
		ControlDigest:  controlDigest,
		ControlPin:     ctrlPinDigest,
		ActivePins:     []string{ctrlPinDigest},
		Pins:           map[string]CandidatePin{ctrlPinDigest: ctrlPin},
		StaleNodes:     map[string]string{},
		RolledBackPins: map[string]string{},
	}
	return idx, ctrlPin
}

// LoadOrInit loads existing StagingIndex or initializes with frozen control baseline.
func (c *CASStore) LoadOrInit(controlDigest string) (StagingIndex, error) {
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		return StagingIndex{}, err
	}
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, err
	}
	backend, err := c.Backend()
	if err != nil {
		return StagingIndex{}, err
	}
	if backend != StagingBackendFile {
		idx, _, err := c.loadOrInitFenced(context.Background(), controlDigest)
		return idx, err
	}
	return c.loadOrInitFile(controlDigest)
}

func (c *CASStore) loadOrInitFile(controlDigest string) (StagingIndex, error) {
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		return StagingIndex{}, err
	}
	b, err := os.ReadFile(c.indexPath())
	if err == nil {
		var idx StagingIndex
		if err := json.Unmarshal(b, &idx); err != nil {
			return StagingIndex{}, fmt.Errorf("tatrix: corrupt cas index: %w", err)
		}
		if idx.ControlDigest != "" && controlDigest != "" && idx.ControlDigest != controlDigest {
			return StagingIndex{}, fmt.Errorf("tatrix: frozen control digest mutated: %s != %s", controlDigest, idx.ControlDigest)
		}
		normalizeStagingIndex(&idx)
		return idx, nil
	}
	if !os.IsNotExist(err) {
		return StagingIndex{}, err
	}
	idx, ctrlPin := newControlBaseline(controlDigest)
	if err := c.persistFile(idx, &ctrlPin); err != nil {
		return StagingIndex{}, err
	}
	return idx, nil
}

func (c *CASStore) persistFile(idx StagingIndex, obj *CandidatePin) error {
	if obj != nil {
		if _, err := writeAndVerifyPinObject(c.dir, *obj); err != nil {
			return err
		}
	}
	return save(c.indexPath(), idx)
}

func computePinDigest(nodeID, controlDigest, parentPin string, features, combinedPins []string) string {
	return computePinDigestWithPatch(nodeID, controlDigest, parentPin, "", features, combinedPins)
}

func computePinDigestWithPatch(nodeID, controlDigest, parentPin, patchDigest string, features, combinedPins []string) string {
	f := append([]string(nil), features...)
	slices.Sort(f)
	cp := append([]string(nil), combinedPins...)
	slices.Sort(cp)
	raw := fmt.Sprintf("pin/v1|%s|%s|%s|%s|%s", nodeID, controlDigest, parentPin, strings.Join(f, ","), strings.Join(cp, ","))
	if patchDigest != "" {
		raw += "|patch:" + patchDigest
	}
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:16])
}

// PinCandidateCAS stages an immutable versioned candidate pin via compare-and-swap on Version.
func (c *CASStore) PinCandidateCAS(
	expectedVersion uint64,
	n Node,
	parentPinDigest string,
	candidateName string,
	combinedFromPins []string,
) (StagingIndex, CandidatePin, error) {
	return c.PinCandidateWithPatchCAS(expectedVersion, n, parentPinDigest, candidateName, "", combinedFromPins)
}

// PinCandidateWithPatchCAS stages an immutable versioned candidate pin bound to an
// independently verified patch byte digest via compare-and-swap on Version.
func (c *CASStore) PinCandidateWithPatchCAS(
	expectedVersion uint64,
	n Node,
	parentPinDigest string,
	candidateName string,
	patchDigest string,
	combinedFromPins []string,
) (StagingIndex, CandidatePin, error) {
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, CandidatePin{}, err
	}
	backend, err := c.Backend()
	if err != nil {
		return StagingIndex{}, CandidatePin{}, err
	}
	if backend != StagingBackendFile {
		return c.pinCandidateWithPatchFenced(context.Background(), expectedVersion, n, parentPinDigest, candidateName, patchDigest, combinedFromPins)
	}
	idx, err := c.loadOrInitFile("")
	if err != nil {
		return idx, CandidatePin{}, err
	}
	nextIdx, pin, mutated, err := preparePinTransition(idx, expectedVersion, n, parentPinDigest, candidateName, patchDigest, combinedFromPins)
	if err != nil || !mutated {
		return nextIdx, pin, err
	}
	if err := c.persistFile(nextIdx, &pin); err != nil {
		return nextIdx, CandidatePin{}, err
	}
	return nextIdx, pin, nil
}

func preparePinTransition(
	idx StagingIndex,
	expectedVersion uint64,
	n Node,
	parentPinDigest string,
	candidateName string,
	patchDigest string,
	combinedFromPins []string,
) (StagingIndex, CandidatePin, bool, error) {
	if idx.Version != expectedVersion {
		return idx, CandidatePin{}, false, fmt.Errorf("%w: expected v%d got v%d", ErrCASConflict, expectedVersion, idx.Version)
	}
	if parentPinDigest == "" {
		parentPinDigest = idx.ControlPin
	}
	if reason, bad := idx.RolledBackPins[parentPinDigest]; bad {
		return idx, CandidatePin{}, false, fmt.Errorf("%w: parent pin %s was rolled back (%s)", ErrRollbackFailed, parentPinDigest, reason)
	}
	feats := append([]string(nil), n.Features...)
	if len(feats) == 0 && candidateName != "" {
		feats = []string{candidateName}
	}
	slices.Sort(feats)
	pinDigest := computePinDigestWithPatch(n.ID, idx.ControlDigest, parentPinDigest, patchDigest, feats, combinedFromPins)
	if existing, ok := idx.Pins[pinDigest]; ok && existing.Status != PinRolledBack {
		return idx, existing, false, nil
	}
	nextVer := idx.Version + 1
	pin := CandidatePin{
		PinDigest:        pinDigest,
		Version:          nextVer,
		ParentPinDigest:  parentPinDigest,
		RollbackPin:      parentPinDigest,
		ControlDigest:    idx.ControlDigest,
		NodeID:           n.ID,
		Candidate:        candidateName,
		PatchDigest:      patchDigest,
		Features:         feats,
		OverlapGroup:     n.OverlapGroup,
		CombinedFromPins: append([]string(nil), combinedFromPins...),
		Status:           PinStaged,
	}
	idx.Version = nextVer
	idx.Pins[pinDigest] = pin
	return idx, pin, true, nil
}

// AdoptCAS promotes a staged pin to active, enforcing the combined-feature check:
// divergent sibling wins or overlapping features require an explicit combined test
// citing both pins rather than last-writer-wins silent overwrites.
func (c *CASStore) AdoptCAS(expectedVersion uint64, pinDigest string) (StagingIndex, CandidatePin, error) {
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, CandidatePin{}, err
	}
	backend, err := c.Backend()
	if err != nil {
		return StagingIndex{}, CandidatePin{}, err
	}
	if backend != StagingBackendFile {
		return c.adoptFenced(context.Background(), expectedVersion, pinDigest)
	}
	idx, err := c.loadOrInitFile("")
	if err != nil {
		return idx, CandidatePin{}, err
	}
	nextIdx, pin, superseded, err := prepareAdoptTransition(idx, expectedVersion, pinDigest)
	if err != nil {
		return idx, CandidatePin{}, err
	}
	if _, err := verifyPinObjectOnDisk(c.dir, pin); err != nil {
		return idx, CandidatePin{}, err
	}
	for _, sp := range superseded {
		if _, err := verifyPinObjectOnDisk(c.dir, sp); err != nil {
			return idx, CandidatePin{}, err
		}
	}
	for _, sp := range superseded {
		if err := save(c.objectPath(sp.PinDigest), sp); err != nil {
			return nextIdx, CandidatePin{}, err
		}
	}
	if err := save(c.objectPath(pin.PinDigest), pin); err != nil {
		return nextIdx, CandidatePin{}, err
	}
	if err := save(c.indexPath(), nextIdx); err != nil {
		return nextIdx, CandidatePin{}, err
	}
	return nextIdx, pin, nil
}

func prepareAdoptTransition(idx StagingIndex, expectedVersion uint64, pinDigest string) (StagingIndex, CandidatePin, []CandidatePin, error) {
	if idx.Version != expectedVersion {
		return idx, CandidatePin{}, nil, fmt.Errorf("%w: expected v%d got v%d", ErrCASConflict, expectedVersion, idx.Version)
	}
	pin, ok := idx.Pins[pinDigest]
	if !ok {
		return idx, CandidatePin{}, nil, fmt.Errorf("tatrix: unknown candidate pin %q", pinDigest)
	}
	if pin.Status == PinRolledBack || idx.RolledBackPins[pinDigest] != "" {
		return idx, CandidatePin{}, nil, fmt.Errorf("%w: cannot adopt rolled-back pin %s", ErrRollbackFailed, pinDigest)
	}
	if reason, bad := idx.StaleNodes[pin.NodeID]; bad {
		return idx, CandidatePin{}, nil, fmt.Errorf("%w: node %s is stale (%s)", ErrRollbackFailed, pin.NodeID, reason)
	}

	// Detect conflicting/divergent sibling active feature pins that have not been jointly tested.
	var divergent []CandidatePin
	for _, ap := range idx.ActivePins {
		if ap == idx.ControlPin || ap == pinDigest {
			continue
		}
		cur, ok := idx.Pins[ap]
		if !ok || cur.Status != PinActive {
			continue
		}
		// Linear extension of currently active pin is compatible.
		if pin.ParentPinDigest == cur.PinDigest {
			continue
		}
		// Combined pin that tested both pins together is explicitly allowed.
		if slices.Contains(pin.CombinedFromPins, cur.PinDigest) {
			continue
		}
		// Check whether both pins belong to active non-control sibling branches.
		divergent = append(divergent, cur)
	}
	if len(divergent) > 0 {
		// Ensure combined test explicitly verified all active divergent sibling features together.
		return idx, CandidatePin{}, nil, fmt.Errorf(
			"%w: staged pin %s (%s) conflicts with active sibling %s (%s); run combined verification first",
			ErrCombinedTestRequired,
			pin.PinDigest,
			pin.NodeID,
			divergent[0].PinDigest,
			divergent[0].NodeID,
		)
	}

	nextVer := idx.Version + 1
	// Mark pins that this combined/linearized promotion supersedes.
	var superseded []CandidatePin
	newActive := make([]string, 0, len(idx.ActivePins)+1)
	for _, ap := range idx.ActivePins {
		if ap == idx.ControlPin {
			newActive = append(newActive, ap)
			continue
		}
		cur := idx.Pins[ap]
		if pin.ParentPinDigest == cur.PinDigest || slices.Contains(pin.CombinedFromPins, cur.PinDigest) {
			cur.Status = PinSuperseded
			idx.Pins[ap] = cur
			superseded = append(superseded, cur)
			continue
		}
		newActive = append(newActive, ap)
	}
	pin.Status = PinActive
	idx.Pins[pinDigest] = pin
	if !slices.Contains(newActive, pinDigest) {
		newActive = append(newActive, pinDigest)
	}
	idx.ActivePins = newActive
	idx.Version = nextVer
	return idx, pin, superseded, nil
}

// RollbackCAS evaluates selective rollback impact without deleting historical receipts.
// Restores the target pin's fallback/parent pin, marks only consumers that depended on the
// rolled-back pin stale, and rejects late results built on superseded/reverted pins.
func (c *CASStore) RollbackCAS(
	expectedVersion uint64,
	targetPinOrNode string,
	reason string,
	parentEdgesByNode map[string][]string,
) (StagingIndex, CandidatePin, []string, error) {
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, CandidatePin{}, nil, err
	}
	backend, err := c.Backend()
	if err != nil {
		return StagingIndex{}, CandidatePin{}, nil, err
	}
	if backend != StagingBackendFile {
		return c.rollbackFenced(context.Background(), expectedVersion, targetPinOrNode, reason, parentEdgesByNode)
	}
	idx, err := c.loadOrInitFile("")
	if err != nil {
		return idx, CandidatePin{}, nil, err
	}
	nextIdx, target, staleList, updatedPins, err := prepareRollbackTransition(idx, expectedVersion, targetPinOrNode, reason, parentEdgesByNode)
	if err != nil {
		return idx, CandidatePin{}, nil, err
	}
	if _, err := verifyPinObjectOnDisk(c.dir, target); err != nil {
		return idx, CandidatePin{}, nil, err
	}
	for _, ap := range nextIdx.ActivePins {
		if p, ok := nextIdx.Pins[ap]; ok {
			if _, err := verifyPinObjectOnDisk(c.dir, p); err != nil {
				return idx, CandidatePin{}, nil, err
			}
		}
	}
	for _, p := range updatedPins {
		if err := save(c.objectPath(p.PinDigest), p); err != nil {
			return nextIdx, CandidatePin{}, nil, err
		}
	}
	if err := save(c.indexPath(), nextIdx); err != nil {
		return nextIdx, CandidatePin{}, nil, err
	}
	return nextIdx, target, staleList, nil
}

func prepareRollbackTransition(
	idx StagingIndex,
	expectedVersion uint64,
	targetPinOrNode string,
	reason string,
	parentEdgesByNode map[string][]string,
) (StagingIndex, CandidatePin, []string, []CandidatePin, error) {
	if idx.Version != expectedVersion {
		return idx, CandidatePin{}, nil, nil, fmt.Errorf("%w: expected v%d got v%d", ErrCASConflict, expectedVersion, idx.Version)
	}
	if reason == "" {
		reason = "operator_rollback"
	}
	// Resolve target pin by PinDigest or NodeID (prefer latest non-control version for NodeID).
	var target *CandidatePin
	if p, ok := idx.Pins[targetPinOrNode]; ok {
		target = &p
	} else {
		var bestVer uint64
		for _, p := range idx.Pins {
			if p.NodeID == targetPinOrNode && p.PinDigest != idx.ControlPin && p.Version >= bestVer {
				cp := p
				target = &cp
				bestVer = p.Version
			}
		}
	}
	if target == nil || target.PinDigest == idx.ControlPin {
		return idx, CandidatePin{}, nil, nil, fmt.Errorf("%w: no rollbackable pin found for %q", ErrRollbackFailed, targetPinOrNode)
	}

	var updatedPins []CandidatePin
	nextVer := idx.Version + 1
	target.Status = PinRolledBack
	target.RollbackReason = reason
	idx.Pins[target.PinDigest] = *target
	idx.RolledBackPins[target.PinDigest] = reason
	updatedPins = append(updatedPins, *target)

	// Mark any descendant pins referencing target.PinDigest as rolled back/invalidated.
	invalidatedPins := map[string]bool{target.PinDigest: true}
	changed := true
	for changed {
		changed = false
		for digest, p := range idx.Pins {
			if invalidatedPins[digest] || digest == idx.ControlPin {
				continue
			}
			if invalidatedPins[p.ParentPinDigest] || containsAny(p.CombinedFromPins, invalidatedPins) {
				invalidatedPins[digest] = true
				p.Status = PinRolledBack
				p.RollbackReason = "ancestor_rolled_back:" + target.PinDigest
				idx.Pins[digest] = p
				idx.RolledBackPins[digest] = p.RollbackReason
				updatedPins = append(updatedPins, p)
				changed = true
			}
		}
	}

	// Restore fallback/parent pin into ActivePins (frozen control stays anchored).
	newActive := make([]string, 0, len(idx.ActivePins)+1)
	if !slices.Contains(idx.ActivePins, idx.ControlPin) {
		newActive = append(newActive, idx.ControlPin)
	}
	for _, ap := range idx.ActivePins {
		if invalidatedPins[ap] {
			continue
		}
		if !slices.Contains(newActive, ap) {
			newActive = append(newActive, ap)
		}
	}
	restoreDigest := target.RollbackPin
	if restoreDigest == "" || invalidatedPins[restoreDigest] {
		restoreDigest = idx.ControlPin
	}
	if rp, ok := idx.Pins[restoreDigest]; ok && rp.Status != PinRolledBack {
		rp.Status = PinActive
		idx.Pins[restoreDigest] = rp
		updatedPins = append(updatedPins, rp)
		if !slices.Contains(newActive, restoreDigest) {
			newActive = append(newActive, restoreDigest)
		}
	}
	idx.ActivePins = newActive

	// Selective stale invalidation: compute closure over ONLY nodes downstream of invalidated nodes/pins.
	staleReason := fmt.Sprintf("selective_rollback:%s:%s", target.NodeID, target.PinDigest)
	staleSources := map[string]bool{target.NodeID: true}
	staleAdded := map[string]bool{}
	for digest := range invalidatedPins {
		if p, ok := idx.Pins[digest]; ok && p.NodeID != "" && p.NodeID != target.NodeID {
			staleSources[p.NodeID] = true
			staleAdded[p.NodeID] = true
			idx.StaleNodes[p.NodeID] = staleReason
		}
	}
	for changedNode := true; changedNode; {
		changedNode = false
		for childID, parents := range parentEdgesByNode {
			if staleSources[childID] {
				continue
			}
			for _, pid := range parents {
				if staleSources[pid] {
					staleSources[childID] = true
					staleAdded[childID] = true
					idx.StaleNodes[childID] = staleReason
					changedNode = true
					break
				}
			}
		}
	}
	idx.Version = nextVer
	staleList := make([]string, 0, len(staleAdded))
	for id := range staleAdded {
		staleList = append(staleList, id)
	}
	slices.Sort(staleList)
	return idx, *target, staleList, updatedPins, nil
}

// ValidateLateInput checks whether a result generated for inputPins/candidatePin
// has been invalidated by rollback or superseding pins.
func (idx StagingIndex) ValidateLateInput(nodeID string, inputPins []string, candPin string) error {
	if reason, ok := idx.StaleNodes[nodeID]; ok {
		return fmt.Errorf("%w: late result rejected for stale node %s (%s)", ErrRollbackFailed, nodeID, reason)
	}
	for _, p := range inputPins {
		if p == "" {
			continue
		}
		if reason, bad := idx.RolledBackPins[p]; bad {
			return fmt.Errorf("%w: late result rejected for rolled-back input pin %s (%s)", ErrRollbackFailed, p, reason)
		}
		if pin, ok := idx.Pins[p]; ok && pin.Status == PinRolledBack {
			return fmt.Errorf("%w: late result rejected for rolled-back pin %s", ErrRollbackFailed, p)
		}
	}
	if candPin != "" {
		if reason, bad := idx.RolledBackPins[candPin]; bad {
			return fmt.Errorf("%w: late result rejected for rolled-back candidate pin %s (%s)", ErrRollbackFailed, candPin, reason)
		}
	}
	return nil
}

func containsAny(xs []string, m map[string]bool) bool {
	for _, x := range xs {
		if m[x] {
			return true
		}
	}
	return false
}
