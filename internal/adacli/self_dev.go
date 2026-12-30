package adacli

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	selftatrix "github.com/WillBeebe/ada/adapters/self/tatrix"
	"github.com/WillBeebe/ada/self"
)

const (
	selfDevSnapshotFile     = "self-development.json"
	selfJournalSnapshotFile = "self-questions.json"
)

type pinnedOptionalFile struct {
	path   string
	exists bool
	digest [sha256.Size]byte
}

// selfHostDevelopmentFile is the optional, strictly read-only host-prepared
// Tatrix bridge snapshot (stateDir/self-development.json) loaded only when
// both -enable-self and -enable-self-dev are true.
type selfHostDevelopmentFile struct {
	Schema         int                              `json:"schema"`
	SourceID       string                           `json:"sourceId,omitempty"`
	PolicyRevision string                           `json:"policyRevision"`
	ConfigRef      self.ConfigRef                   `json:"configRef"`
	AsOf           time.Time                        `json:"asOf"`
	Available      *bool                            `json:"sourceAvailable,omitempty"`
	Standalone     []selftatrix.StandaloneReceipt   `json:"standalone,omitempty"`
	Managed        []selftatrix.ManagedCohortRecord `json:"managed,omitempty"`
	Proposed       []self.ProposedStudySpec         `json:"proposedStudies,omitempty"`
	DeniedRefs     []string                         `json:"deniedRefs,omitempty"`
}

func readStrictOptionalFile(path string) ([]byte, bool, [sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	linfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, zero, nil
		}
		return nil, false, zero, self.NewError(self.DiagUnavailable, "stat host self optional file failed", self.ErrUnavailable)
	}
	if !linfo.Mode().IsRegular() {
		return nil, false, zero, self.NewError(self.DiagUnavailable, "invalid host self optional file path", self.ErrUnavailable)
	}
	if linfo.Size() > int64(self.MaxObjectBytes) {
		return nil, false, zero, self.NewError(self.DiagBudgetExceeded, "host self optional file exceeds MaxObjectBytes", self.ErrUnavailable)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false, zero, self.NewError(self.DiagUnavailable, "open host self optional file failed", self.ErrUnavailable)
	}
	defer func() { _ = f.Close() }()
	finfo, err := f.Stat()
	if err != nil || !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return nil, false, zero, self.NewError(self.DiagUnavailable, "host self optional file changed or symlinked", self.ErrUnavailable)
	}
	raw, err := io.ReadAll(io.LimitReader(f, int64(self.MaxObjectBytes)+1))
	if err != nil {
		return nil, false, zero, self.NewError(self.DiagUnavailable, "read host self optional file failed", self.ErrUnavailable)
	}
	if len(raw) > self.MaxObjectBytes {
		return nil, false, zero, self.NewError(self.DiagBudgetExceeded, "host self optional file exceeds MaxObjectBytes", self.ErrUnavailable)
	}
	return raw, true, sha256.Sum256(raw), nil
}

func (g *localSelfSessionGuard) verifyExtrasLocked() error {
	if len(g.extras) == 0 {
		return nil
	}
	keys := make([]string, 0, len(g.extras))
	for k := range g.extras {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		pin := g.extras[k]
		_, exists, dig, err := readStrictOptionalFile(pin.path)
		if err != nil {
			return err
		}
		if exists != pin.exists || (exists && dig != pin.digest) {
			return self.NewError(self.DiagPinChanged, "host self optional state changed during read", self.ErrConflict)
		}
	}
	return nil
}

func (g *localSelfSessionGuard) loadAndPinOptionalLocked(path string) ([]byte, bool, error) {
	raw, exists, dig, err := readStrictOptionalFile(path)
	if err != nil {
		return nil, false, err
	}
	if g.extras == nil {
		g.extras = make(map[string]pinnedOptionalFile)
	}
	g.extras[path] = pinnedOptionalFile{path: path, exists: exists, digest: dig}
	return raw, exists, nil
}

func openLocalSelfHostSession(
	ctx context.Context,
	stateDir string,
	opts selfCLIOptions,
	sf selfHostSessionFile,
	store *localstore.Store,
	pubCfg self.LocalPublisherConfig,
	pub *self.LocalPublisher,
	guard *localSelfSessionGuard,
	clock func() time.Time,
) (*selfCLISession, *localSelfSessionGuard, error) {
	if !opts.EnableSelf {
		_ = store.Close()
		return nil, nil, self.NewError(self.DiagUnavailable, "self inspection is disabled (pass -enable-self)", self.ErrUnavailable)
	}
	flags := self.FeatureFlags{
		Enabled:           true,
		DevelopmentReader: opts.EnableSelfDev,
		Reflection:        opts.EnableSelfReflection,
		SharedStore:       false,
	}

	var (
		devRaw, journalRaw         []byte
		hasDevFile, hasJournalFile bool
	)
	if err := guard.run(ctx, func(selfHostSessionFile) error {
		var rerr error
		if opts.EnableSelfDev {
			devRaw, hasDevFile, rerr = guard.loadAndPinOptionalLocked(filepath.Join(stateDir, selfDevSnapshotFile))
			if rerr != nil {
				return rerr
			}
		}
		if opts.EnableSelfReflection {
			journalRaw, hasJournalFile, rerr = guard.loadAndPinOptionalLocked(filepath.Join(stateDir, selfJournalSnapshotFile))
			if rerr != nil {
				return rerr
			}
		}
		return nil
	}); err != nil {
		_ = store.Close()
		return nil, nil, err
	}

	roRev := roRevocationStore{inner: pubCfg.Revocations}
	var devReader self.ExperimentReader
	if opts.EnableSelfDev && hasDevFile {
		var err error
		devReader, err = decodeLocalDevAdapter(devRaw, flags, sf, roRev)
		if err != nil {
			_ = store.Close()
			return nil, nil, err
		}
	}

	var journal *self.QuestionJournal
	if opts.EnableSelfReflection && hasJournalFile {
		snap, err := self.DecodeQuestionJournalSnapshot(journalRaw)
		if err != nil {
			_ = store.Close()
			return nil, nil, self.NewError(self.DiagUnavailable, "invalid host self question journal snapshot", errors.Join(self.ErrUnavailable, err))
		}
		journal, err = self.RestoreQuestionJournal(sf.Binding.Audience, self.ReflectionPolicy{}, snap)
		if err != nil {
			_ = store.Close()
			return nil, nil, err
		}
	}

	host, err := self.NewSelfHost(ctx, self.SelfHostConfig{
		Flags:    flags,
		Audience: sf.Binding.Audience,
		Reader: self.ReaderConfig{
			Flags:          flags,
			Generations:    pub.ReadOnly(),
			Revocations:    roRev,
			LedgerIsolated: sf.LedgerIsolated,
			Clock:          clock,
			AdmissionGuard: func(gctx context.Context, _ self.Audience, checkAndEmit func() error) error {
				return guard.run(gctx, func(selfHostSessionFile) error {
					return checkAndEmit()
				})
			},
			LiveHostState: func(context.Context, self.Audience) (self.HostState, error) {
				if guard.current == nil {
					return self.HostState{}, self.NewError(self.DiagOutcomeUncertain, "live host state requested outside admission guard", self.ErrOutcomeUncertain)
				}
				return guard.current.HostState.Clone(), nil
			},
			LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
				if guard.current == nil {
					return self.LiveLedgerSnapshot{}, false, self.NewError(self.DiagOutcomeUncertain, "live ledger requested outside admission guard", self.ErrOutcomeUncertain)
				}
				return guard.current.Ledger.Clone(), guard.current.Ledger.Checkpoint != "", nil
			},
		},
		Development: devReader,
		Journal:     journal,
	})
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	lim := sf.Limits
	if lim == (self.Limits{}) {
		lim = sf.Binding.Limits
	}
	if lim == (self.Limits{}) {
		lim = self.DefaultLimits()
	}
	return &selfCLISession{
		Host:           host,
		Reader:         host.Reader(),
		Explainer:      host.Explainer(),
		Binding:        sf.Binding,
		LedgerIsolated: sf.LedgerIsolated,
		Limits:         lim,
		Close:          func() error { return errors.Join(host.Close(), store.Close()) },
	}, guard, nil
}

func decodeLocalDevAdapter(raw []byte, flags self.FeatureFlags, sf selfHostSessionFile, rev selftatrix.RevocationReader) (self.ExperimentReader, error) {
	binding := sf.Binding
	var df selfHostDevelopmentFile
	if err := self.DecodeStrictJSON(raw, &df); err != nil {
		return nil, self.NewError(self.DiagUnavailable, "invalid host self development snapshot", errors.Join(self.ErrUnavailable, err))
	}
	if df.Schema != self.SchemaVersion {
		return nil, self.NewError(self.DiagUnavailable, "unsupported host self development schema", self.ErrUnavailable)
	}
	if df.PolicyRevision != "" && df.PolicyRevision != binding.PolicyRevision {
		return nil, self.NewError(self.DiagPinChanged, "host self development policy revision mismatch", self.ErrConflict)
	}
	if df.ConfigRef != (self.ConfigRef{}) && !df.ConfigRef.Equal(binding.CurrentConfigRef) {
		return nil, self.NewError(self.DiagPinChanged, "host self development config revision mismatch", self.ErrConflict)
	}
	polRev := df.PolicyRevision
	if polRev == "" {
		polRev = binding.PolicyRevision
	}
	denied := append([]string(nil), df.DeniedRefs...)
	dropAll := false
	if sf.HostState.HistoricDisclosure != nil {
		denied = append(denied, sf.HostState.HistoricDisclosure.DeniedRefs...)
		dropAll = sf.HostState.HistoricDisclosure.DropAllHistoricRefs
	}
	return selftatrix.NewAdapter(selftatrix.Config{
		Flags:               flags,
		Audience:            binding.Audience,
		SourceID:            df.SourceID,
		PolicyRevision:      polRev,
		ConfigRef:           binding.CurrentConfigRef,
		AsOf:                df.AsOf,
		SourceAvailable:     df.Available,
		RevocationReader:    rev,
		DeniedRefs:          denied,
		DropAllHistoricRefs: dropAll,
	}, df.Standalone, df.Managed, df.Proposed)
}
