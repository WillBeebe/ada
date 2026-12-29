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

	"github.com/WillBeebe/mater"
)

var ErrCASConflict = errors.New("tatrix: CAS version conflict on candidate index")

const (
	PinStaged     = "staged"
	PinActive     = "active"
	PinRolledBack = "rolled_back"
	PinSuperseded = "superseded"
)

// StagingBackend selects where the mutable Tatrix StagingIndex is persisted.
// Immutable candidate pin objects ALWAYS stay content-addressed under <dir>/cas/<pinDigest>.json.
type StagingBackend string

const (
	// StagingBackendAuto reads <dir>/cas/backend.json when present and defaults
	// to StagingBackendFile for full backward compatibility.
	StagingBackendAuto StagingBackend = ""

	// StagingBackendFile stores the mutable index in <dir>/cas/index.json.
	StagingBackendFile StagingBackend = "file"

	// StagingBackendWAL stores the mutable index in a local pgwire/cas/wal store
	// via Mater's fenced checkpoint adapter (<dir>/cas/wal), provided by
	// adapters/tatrix/fencedstaging.
	StagingBackendWAL StagingBackend = "wal"

	// StagingBackendInjected stores the mutable index in a host-supplied
	// cas.Store via adapters/tatrix/fencedstaging.
	StagingBackendInjected StagingBackend = "injected"

	StagingBackendMarkerFile  = "backend.json"
	StagingPendingWriteFile   = "pending_ambiguous.json"
	DefaultStagingWALSubdir   = "wal"
	StagingBackendSchemaVerV1 = 1
)

var (
	// ErrStagingFenced indicates a stale writer lease was superseded by a newer epoch.
	ErrStagingFenced = errors.New("tatrix: staging index writer fenced by newer epoch")

	// ErrStagingLeaseExpired indicates the writer's staging index lease expired.
	ErrStagingLeaseExpired = errors.New("tatrix: staging index lease expired")

	// ErrStagingInvalidLease indicates a missing or unrecognized staging lease.
	ErrStagingInvalidLease = errors.New("tatrix: invalid staging index lease")

	// ErrStagingUncertainCommit indicates an index CAS timed out or failed ambiguously
	// and read-back could not prove commit. Callers must hold and reconcile; never
	// fall back to a stale file.
	ErrStagingUncertainCommit = errors.New("tatrix: uncertain staging index commit; hold and reconcile")

	// ErrAmbiguousWritePending indicates an unresolved ambiguous index write is
	// held on disk; mutations, orphan sweeps, and file-mode export are refused
	// until ReconcilePendingWrite resolves it.
	ErrAmbiguousWritePending = errors.New("tatrix: pending ambiguous staging index write must be reconciled first")

	// ErrCorruptPinObject indicates a content-addressed <pinDigest>.json object
	// is missing, unreadable, corrupt, or disagrees with its immutable fields.
	ErrCorruptPinObject = errors.New("tatrix: corrupt or missing candidate pin object")

	// ErrUnsupportedBackend indicates an unrecognized or unconfigured staging backend.
	ErrUnsupportedBackend = errors.New("tatrix: unsupported staging backend configuration")
)

// StagingBackendMarker records the persistent staging backend mode in <dir>/cas/backend.json.
type StagingBackendMarker struct {
	SchemaVersion int            `json:"schema_version"`
	Backend       StagingBackend `json:"backend"`
	WALSubdir     string         `json:"wal_subdir,omitempty"`
}

// PinAuditReport captures verified object counts and SHA-256 digests for all
// candidate pin objects referenced by a StagingIndex.
type PinAuditReport struct {
	Version       uint64            `json:"version"`
	ControlDigest string            `json:"control_digest"`
	PinCount      int               `json:"pin_count"`
	ActiveCount   int               `json:"active_count"`
	IndexDigest   string            `json:"index_digest"`
	ObjectDigests map[string]string `json:"object_digests"`
}

// OrphanRecoveryReport summarizes an orphan pin object recovery pass after a
// crash between immutable object write and conditional index publication.
type OrphanRecoveryReport struct {
	Audit              PinAuditReport `json:"audit"`
	OrphanFilesRemoved []string       `json:"orphan_files_removed"`
}

// MigrationReport records a verified transition between file and WAL staging modes.
type MigrationReport struct {
	FromBackend StagingBackend `json:"from_backend"`
	ToBackend   StagingBackend `json:"to_backend"`
	Audit       PinAuditReport `json:"audit"`
}

// DefaultStagingIndexScope returns the canonical Mater scope used for a
// campaign directory's mutable StagingIndex checkpoint.
func DefaultStagingIndexScope() mater.Scope {
	return mater.Scope{
		Tenant:      "local",
		Application: "tatrix-staging",
		Subject:     "staging-index",
		Kind:        mater.Obligation,
	}
}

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

// StagingFencedDriver executes non-file StagingIndex operations (such as
// fenced WAL or injected cas.Store backends) without introducing checkpoint or
// pgwire dependencies into package tatrix.
type StagingFencedDriver interface {
	LoadOrInit(controlDigest string) (StagingIndex, error)
	PinCandidateWithPatchCAS(expectedVersion uint64, n Node, parentPinDigest, candidateName, patchDigest string, combinedFromPins []string) (StagingIndex, CandidatePin, error)
	AdoptCAS(expectedVersion uint64, pinDigest string) (StagingIndex, CandidatePin, error)
	RollbackCAS(expectedVersion uint64, targetPinOrNode, reason string, parentEdgesByNode map[string][]string) (StagingIndex, CandidatePin, []string, error)
	VerifyAllObjects(ctx context.Context) (PinAuditReport, error)
	Close() error
}

var (
	walDriverMu     sync.RWMutex
	walDriverOpener func(casDir string) (StagingFencedDriver, error)
)

// RegisterWALStagingDriver registers an opener for directories configured with
// StagingBackendWAL in <dir>/cas/backend.json. Passing nil clears the opener.
func RegisterWALStagingDriver(fn func(casDir string) (StagingFencedDriver, error)) {
	walDriverMu.Lock()
	walDriverOpener = fn
	walDriverMu.Unlock()
}

// CASStore manages persistent CAS candidate pinning under <dir>/cas.
//
// Immutable candidate pin objects stay content-addressed at <dir>/cas/<pinDigest>.json.
// The mutable StagingIndex is stored either in file mode (<dir>/cas/index.json,
// default) or via an attached/registered StagingFencedDriver (such as
// adapters/tatrix/fencedstaging). Campaign locking (lockDir) remains responsible
// for all other file state; fenced staging does NOT make the whole supervisor
// multi-writer safe.
type CASStore struct {
	dir     string
	backend StagingBackend
	driver  StagingFencedDriver
}

func NewCASStore(baseDir string) *CASStore {
	return &CASStore{dir: filepath.Join(baseDir, "cas")}
}

// NewCASStoreWithDriver constructs a CASStore bound to an explicit backend and
// optional fenced driver (used by adapters/tatrix/fencedstaging).
func NewCASStoreWithDriver(baseDir string, backend StagingBackend, driver StagingFencedDriver) *CASStore {
	return &CASStore{
		dir:     filepath.Join(baseDir, "cas"),
		backend: backend,
		driver:  driver,
	}
}

// Dir returns the <baseDir>/cas directory path.
func (c *CASStore) Dir() string {
	return c.dir
}

func (c *CASStore) indexPath() string {
	return filepath.Join(c.dir, "index.json")
}

// IndexPath returns <dir>/cas/index.json.
func (c *CASStore) IndexPath() string {
	return c.indexPath()
}

func (c *CASStore) objectPath(pinDigest string) string {
	return filepath.Join(c.dir, pinDigest+".json")
}

// BackendMarkerPath returns <dir>/cas/backend.json.
func (c *CASStore) BackendMarkerPath() string {
	return filepath.Join(c.dir, StagingBackendMarkerFile)
}

// PendingWritePath returns <dir>/cas/pending_ambiguous.json.
func (c *CASStore) PendingWritePath() string {
	return filepath.Join(c.dir, StagingPendingWriteFile)
}

// Close closes any attached StagingFencedDriver.
func (c *CASStore) Close() error {
	if c == nil || c.driver == nil {
		return nil
	}
	return c.driver.Close()
}

// HasPendingAmbiguousWrite reports whether an unresolved ambiguous index write
// hold marker exists on disk.
func (c *CASStore) HasPendingAmbiguousWrite() (bool, error) {
	_, err := os.Stat(c.PendingWritePath())
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

// RequireNoPendingAmbiguousWrite fails with ErrAmbiguousWritePending if a hold marker exists.
func (c *CASStore) RequireNoPendingAmbiguousWrite() error {
	pending, err := c.HasPendingAmbiguousWrite()
	if err != nil {
		return err
	}
	if pending {
		return ErrAmbiguousWritePending
	}
	return nil
}

// ReadStagingBackendMarker reads <casDir>/backend.json when present.
func ReadStagingBackendMarker(casDir string) (StagingBackendMarker, bool, error) {
	b, err := os.ReadFile(filepath.Join(casDir, StagingBackendMarkerFile))
	if err != nil {
		if os.IsNotExist(err) {
			return StagingBackendMarker{}, false, nil
		}
		return StagingBackendMarker{}, false, err
	}
	var m StagingBackendMarker
	if err := json.Unmarshal(b, &m); err != nil {
		return StagingBackendMarker{}, false, fmt.Errorf("%w: corrupt backend marker: %v", ErrUnsupportedBackend, err)
	}
	if m.SchemaVersion != StagingBackendSchemaVerV1 {
		return StagingBackendMarker{}, false, fmt.Errorf("%w: unsupported backend marker schema %d", ErrUnsupportedBackend, m.SchemaVersion)
	}
	if m.Backend != StagingBackendFile && m.Backend != StagingBackendWAL {
		return StagingBackendMarker{}, false, fmt.Errorf("%w: unknown backend %q in marker", ErrUnsupportedBackend, m.Backend)
	}
	return m, true, nil
}

// Backend returns the effective staging backend for c.
func (c *CASStore) Backend() (StagingBackend, error) {
	if c == nil {
		return "", fmt.Errorf("%w: nil CASStore", ErrUnsupportedBackend)
	}
	if c.backend != StagingBackendAuto {
		return c.backend, nil
	}
	m, ok, err := ReadStagingBackendMarker(c.dir)
	if err != nil {
		return "", err
	}
	if !ok {
		return StagingBackendFile, nil
	}
	return m.Backend, nil
}

func (c *CASStore) withBackend(fileFn func() error, driverFn func(drv StagingFencedDriver) error) error {
	if err := c.RequireNoPendingAmbiguousWrite(); err != nil {
		return err
	}
	backend, err := c.Backend()
	if err != nil {
		return err
	}
	if backend == StagingBackendFile {
		return fileFn()
	}
	if c.driver != nil {
		return driverFn(c.driver)
	}
	if backend == StagingBackendWAL {
		walDriverMu.RLock()
		opener := walDriverOpener
		walDriverMu.RUnlock()
		if opener == nil {
			return fmt.Errorf("%w: backend %q requires fencedstaging driver", ErrUnsupportedBackend, backend)
		}
		drv, err := opener(c.dir)
		if err != nil {
			return err
		}
		defer func() { _ = drv.Close() }()
		return driverFn(drv)
	}
	return fmt.Errorf("%w: backend %q requires fencedstaging driver", ErrUnsupportedBackend, backend)
}

// NormalizeStagingIndex initializes nil maps on idx.
func NormalizeStagingIndex(idx *StagingIndex) {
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

// NewControlBaseline constructs the initial v1 StagingIndex and frozen control pin.
func NewControlBaseline(controlDigest string) (StagingIndex, CandidatePin) {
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

// DigestStagingPayload returns the canonical lowercase hex SHA-256 digest of payload.
func DigestStagingPayload(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// EncodeStagingIndexPayload serializes idx deterministically and returns its JSON bytes and SHA-256 digest.
func EncodeStagingIndexPayload(idx StagingIndex) ([]byte, string, error) {
	NormalizeStagingIndex(&idx)
	raw, err := json.Marshal(idx)
	if err != nil {
		return nil, "", fmt.Errorf("tatrix: marshal staging index: %w", err)
	}
	return raw, DigestStagingPayload(raw), nil
}

// DecodeStagingIndexPayload parses and normalizes a serialized StagingIndex payload.
func DecodeStagingIndexPayload(raw []byte) (StagingIndex, error) {
	var idx StagingIndex
	if err := json.Unmarshal(raw, &idx); err != nil {
		return StagingIndex{}, fmt.Errorf("tatrix: corrupt fenced staging index payload: %w", err)
	}
	NormalizeStagingIndex(&idx)
	return idx, nil
}

// LoadOrInit loads existing StagingIndex or initializes with frozen control baseline.
func (c *CASStore) LoadOrInit(controlDigest string) (StagingIndex, error) {
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		return StagingIndex{}, err
	}
	var idx StagingIndex
	err := c.withBackend(
		func() error {
			var fErr error
			idx, fErr = c.loadOrInitFile(controlDigest)
			return fErr
		},
		func(drv StagingFencedDriver) error {
			var dErr error
			idx, dErr = drv.LoadOrInit(controlDigest)
			return dErr
		},
	)
	return idx, err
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
		NormalizeStagingIndex(&idx)
		return idx, nil
	}
	if !os.IsNotExist(err) {
		return StagingIndex{}, err
	}
	idx, ctrlPin := NewControlBaseline(controlDigest)
	if err := c.persistFile(idx, &ctrlPin); err != nil {
		return StagingIndex{}, err
	}
	return idx, nil
}

func (c *CASStore) persistFile(idx StagingIndex, obj *CandidatePin) error {
	if obj != nil {
		if _, err := WriteAndVerifyPinObject(c.dir, *obj); err != nil {
			return err
		}
	}
	return save(c.indexPath(), idx)
}

func computePinDigest(nodeID, controlDigest, parentPin string, features, combinedPins []string) string {
	return ComputePinDigestWithPatch(nodeID, controlDigest, parentPin, "", features, combinedPins)
}

// ComputePinDigestWithPatch computes the canonical immutable pin digest for a candidate.
func ComputePinDigestWithPatch(nodeID, controlDigest, parentPin, patchDigest string, features, combinedPins []string) string {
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
	var (
		nextIdx StagingIndex
		pin     CandidatePin
	)
	err := c.withBackend(
		func() error {
			idx, err := c.loadOrInitFile("")
			if err != nil {
				nextIdx = idx
				return err
			}
			var mutated bool
			nextIdx, pin, mutated, err = PreparePinTransition(idx, expectedVersion, n, parentPinDigest, candidateName, patchDigest, combinedFromPins)
			if err != nil || !mutated {
				return err
			}
			if err := c.persistFile(nextIdx, &pin); err != nil {
				pin = CandidatePin{}
				return err
			}
			return nil
		},
		func(drv StagingFencedDriver) error {
			var dErr error
			nextIdx, pin, dErr = drv.PinCandidateWithPatchCAS(expectedVersion, n, parentPinDigest, candidateName, patchDigest, combinedFromPins)
			return dErr
		},
	)
	return nextIdx, pin, err
}

// PreparePinTransition computes the next StagingIndex and CandidatePin for a pin transition.
func PreparePinTransition(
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
	pinDigest := ComputePinDigestWithPatch(n.ID, idx.ControlDigest, parentPinDigest, patchDigest, feats, combinedFromPins)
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
	var (
		nextIdx StagingIndex
		pin     CandidatePin
	)
	err := c.withBackend(
		func() error {
			idx, err := c.loadOrInitFile("")
			if err != nil {
				nextIdx = idx
				return err
			}
			var superseded []CandidatePin
			nextIdx, pin, superseded, err = PrepareAdoptTransition(idx, expectedVersion, pinDigest)
			if err != nil {
				nextIdx = idx
				pin = CandidatePin{}
				return err
			}
			if _, err := VerifyPinObjectOnDisk(c.dir, pin); err != nil {
				nextIdx = idx
				pin = CandidatePin{}
				return err
			}
			for _, sp := range superseded {
				if _, err := VerifyPinObjectOnDisk(c.dir, sp); err != nil {
					nextIdx = idx
					pin = CandidatePin{}
					return err
				}
			}
			for _, sp := range superseded {
				if err := save(c.objectPath(sp.PinDigest), sp); err != nil {
					pin = CandidatePin{}
					return err
				}
			}
			if err := save(c.objectPath(pin.PinDigest), pin); err != nil {
				pin = CandidatePin{}
				return err
			}
			if err := save(c.indexPath(), nextIdx); err != nil {
				pin = CandidatePin{}
				return err
			}
			return nil
		},
		func(drv StagingFencedDriver) error {
			var dErr error
			nextIdx, pin, dErr = drv.AdoptCAS(expectedVersion, pinDigest)
			return dErr
		},
	)
	return nextIdx, pin, err
}

// PrepareAdoptTransition computes the next StagingIndex, promoted pin, and superseded pins.
func PrepareAdoptTransition(idx StagingIndex, expectedVersion uint64, pinDigest string) (StagingIndex, CandidatePin, []CandidatePin, error) {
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
	var (
		nextIdx   StagingIndex
		target    CandidatePin
		staleList []string
	)
	err := c.withBackend(
		func() error {
			idx, err := c.loadOrInitFile("")
			if err != nil {
				nextIdx = idx
				return err
			}
			var updatedPins []CandidatePin
			nextIdx, target, staleList, updatedPins, err = PrepareRollbackTransition(idx, expectedVersion, targetPinOrNode, reason, parentEdgesByNode)
			if err != nil {
				nextIdx = idx
				target = CandidatePin{}
				staleList = nil
				return err
			}
			if _, err := VerifyPinObjectOnDisk(c.dir, target); err != nil {
				nextIdx = idx
				target = CandidatePin{}
				staleList = nil
				return err
			}
			for _, ap := range nextIdx.ActivePins {
				if p, ok := nextIdx.Pins[ap]; ok {
					if _, err := VerifyPinObjectOnDisk(c.dir, p); err != nil {
						nextIdx = idx
						target = CandidatePin{}
						staleList = nil
						return err
					}
				}
			}
			for _, p := range updatedPins {
				if err := save(c.objectPath(p.PinDigest), p); err != nil {
					target = CandidatePin{}
					staleList = nil
					return err
				}
			}
			if err := save(c.indexPath(), nextIdx); err != nil {
				target = CandidatePin{}
				staleList = nil
				return err
			}
			return nil
		},
		func(drv StagingFencedDriver) error {
			var dErr error
			nextIdx, target, staleList, dErr = drv.RollbackCAS(expectedVersion, targetPinOrNode, reason, parentEdgesByNode)
			return dErr
		},
	)
	return nextIdx, target, staleList, err
}

// PrepareRollbackTransition computes the next StagingIndex, rolled-back target pin,
// newly stale consumer nodes, and modified pins for selective rollback.
func PrepareRollbackTransition(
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

// VerifyAllObjects verifies the authoritative StagingIndex and every referenced
// immutable <pinDigest>.json object on disk.
func (c *CASStore) VerifyAllObjects(ctx context.Context) (PinAuditReport, error) {
	var audit PinAuditReport
	err := c.withBackend(
		func() error {
			b, err := os.ReadFile(c.indexPath())
			if err != nil {
				return err
			}
			var idx StagingIndex
			if err := json.Unmarshal(b, &idx); err != nil {
				return fmt.Errorf("tatrix: corrupt cas index: %w", err)
			}
			NormalizeStagingIndex(&idx)
			audit, err = VerifyReferencedPinObjects(c.dir, idx)
			return err
		},
		func(drv StagingFencedDriver) error {
			var dErr error
			audit, dErr = drv.VerifyAllObjects(ctx)
			return dErr
		},
	)
	return audit, err
}

// RecoverOrphanObjects safely verifies all pin objects referenced by the
// authoritative StagingIndex and removes unreferenced orphan <pinDigest>.json
// files left behind by a crash between object write and conditional index CAS.
// Refuses to sweep while an unresolved ambiguous write hold is active.
func (c *CASStore) RecoverOrphanObjects(ctx context.Context) (OrphanRecoveryReport, error) {
	if err := c.RequireNoPendingAmbiguousWrite(); err != nil {
		return OrphanRecoveryReport{}, err
	}
	audit, err := c.VerifyAllObjects(ctx)
	if err != nil {
		return OrphanRecoveryReport{}, err
	}
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return OrphanRecoveryReport{}, err
	}
	var removed []string
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		if name == "index.json" || name == StagingBackendMarkerFile || name == StagingPendingWriteFile {
			continue
		}
		stem := strings.TrimSuffix(name, ".json")
		if _, referenced := audit.ObjectDigests[stem]; referenced {
			continue
		}
		if err := os.Remove(filepath.Join(c.dir, name)); err != nil && !os.IsNotExist(err) {
			return OrphanRecoveryReport{}, fmt.Errorf("tatrix: remove orphan pin object %s: %w", name, err)
		}
		removed = append(removed, name)
	}
	slices.Sort(removed)
	return OrphanRecoveryReport{
		Audit:              audit,
		OrphanFilesRemoved: removed,
	}, nil
}

// WriteAndVerifyPinObject writes an immutable pin object if absent and verifies its digest on disk.
func WriteAndVerifyPinObject(casDir string, pin CandidatePin) (string, error) {
	if err := validatePinImmutableDigest(pin); err != nil {
		return "", err
	}
	path := filepath.Join(casDir, pin.PinDigest+".json")
	if _, err := os.Stat(path); err == nil {
		// Immutable object already exists on disk: verify it matches rather than rewriting.
		return VerifyPinObjectOnDisk(casDir, pin)
	} else if !os.IsNotExist(err) {
		return "", err
	}
	if err := save(path, pin); err != nil {
		return "", err
	}
	return VerifyPinObjectOnDisk(casDir, pin)
}

// VerifyPinObjectOnDisk reads and verifies the immutable <pinDigest>.json object against expected.
func VerifyPinObjectOnDisk(casDir string, expected CandidatePin) (string, error) {
	if err := validatePinImmutableDigest(expected); err != nil {
		return "", err
	}
	path := filepath.Join(casDir, expected.PinDigest+".json")
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("%w: read %s: %v", ErrCorruptPinObject, expected.PinDigest, err)
	}
	var got CandidatePin
	if err := json.Unmarshal(b, &got); err != nil {
		return "", fmt.Errorf("%w: decode %s: %v", ErrCorruptPinObject, expected.PinDigest, err)
	}
	if err := validatePinImmutableDigest(got); err != nil {
		return "", err
	}
	if !pinImmutableFieldsEqual(got, expected) {
		return "", fmt.Errorf("%w: immutable pin object %s disagrees with index record", ErrCorruptPinObject, expected.PinDigest)
	}
	return DigestStagingPayload(b), nil
}

func validatePinImmutableDigest(pin CandidatePin) error {
	if pin.PinDigest == "" {
		return fmt.Errorf("%w: empty pin_digest", ErrCorruptPinObject)
	}
	want := ComputePinDigestWithPatch(pin.NodeID, pin.ControlDigest, pin.ParentPinDigest, pin.PatchDigest, pin.Features, pin.CombinedFromPins)
	if pin.PinDigest != want {
		return fmt.Errorf("%w: pin_digest %s does not match content hash %s", ErrCorruptPinObject, pin.PinDigest, want)
	}
	return nil
}

func pinImmutableFieldsEqual(a, b CandidatePin) bool {
	af := append([]string(nil), a.Features...)
	bf := append([]string(nil), b.Features...)
	slices.Sort(af)
	slices.Sort(bf)
	ac := append([]string(nil), a.CombinedFromPins...)
	bc := append([]string(nil), b.CombinedFromPins...)
	slices.Sort(ac)
	slices.Sort(bc)
	return a.PinDigest == b.PinDigest &&
		a.ControlDigest == b.ControlDigest &&
		a.NodeID == b.NodeID &&
		a.Candidate == b.Candidate &&
		a.PatchDigest == b.PatchDigest &&
		a.ParentPinDigest == b.ParentPinDigest &&
		a.RollbackPin == b.RollbackPin &&
		a.OverlapGroup == b.OverlapGroup &&
		slices.Equal(af, bf) &&
		slices.Equal(ac, bc)
}

// VerifyReferencedPinObjects verifies all candidate pin objects referenced by idx on disk.
func VerifyReferencedPinObjects(casDir string, idx StagingIndex) (PinAuditReport, error) {
	NormalizeStagingIndex(&idx)
	if idx.ControlPin == "" {
		return PinAuditReport{}, fmt.Errorf("%w: empty control_pin in staging index", ErrCorruptPinObject)
	}
	if _, ok := idx.Pins[idx.ControlPin]; !ok {
		return PinAuditReport{}, fmt.Errorf("%w: control_pin %s missing from index pins", ErrCorruptPinObject, idx.ControlPin)
	}
	for _, ap := range idx.ActivePins {
		if _, ok := idx.Pins[ap]; !ok {
			return PinAuditReport{}, fmt.Errorf("%w: active pin %s missing from index pins", ErrCorruptPinObject, ap)
		}
	}
	_, idxDigest, err := EncodeStagingIndexPayload(idx)
	if err != nil {
		return PinAuditReport{}, err
	}
	digests := make(map[string]string, len(idx.Pins))
	for d, pin := range idx.Pins {
		if pin.PinDigest != d {
			return PinAuditReport{}, fmt.Errorf("%w: index pin key %s != pin_digest %s", ErrCorruptPinObject, d, pin.PinDigest)
		}
		fileDigest, err := VerifyPinObjectOnDisk(casDir, pin)
		if err != nil {
			return PinAuditReport{}, err
		}
		digests[d] = fileDigest
	}
	return PinAuditReport{
		Version:       idx.Version,
		ControlDigest: idx.ControlDigest,
		PinCount:      len(idx.Pins),
		ActiveCount:   len(idx.ActivePins),
		IndexDigest:   idxDigest,
		ObjectDigests: digests,
	}, nil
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
