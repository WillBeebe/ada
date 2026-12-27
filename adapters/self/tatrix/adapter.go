package tatrix

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	adptatrix "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/self"
	coretatrix "github.com/WillBeebe/ada/tatrix"
)

// RevocationReader is the strictly read-only subset of self.RevocationStore
// required to enforce live revocation checks without exposing PutRevocation.
type RevocationReader interface {
	ListRevocations(ctx context.Context, subject self.Subject, partition string) ([]self.RevocationRecord, error)
}

// Config configures a strictly read-only, single-audience Tatrix adapter.
// Flags defaults to all-false (dark by default).
type Config struct {
	Flags               self.FeatureFlags
	Audience            self.Audience
	SourceID            string
	PolicyRevision      string
	ConfigRef           self.ConfigRef
	AsOf                time.Time
	SourceAvailable     *bool
	Revocations         []self.RevocationRecord
	RevocationReader    RevocationReader
	RevocationUncertain func(ctx context.Context, audience self.Audience) (bool, error)
	DeniedRefs          []string
	DropAllHistoricRefs bool
}

// Validate checks cfg invariants without widening Audience or pinning optional fields.
func (c Config) Validate() error {
	if err := c.Audience.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.PolicyRevision) == "" {
		return self.NewError(self.DiagIncompleteHistory, "tatrix adapter config.policyRevision is required", self.ErrInvalid)
	}
	if err := c.ConfigRef.Validate(); err != nil {
		return err
	}
	if c.AsOf.IsZero() {
		return self.NewError(self.DiagUnknown, "tatrix adapter config.asOf is required", self.ErrInvalid)
	}
	for i, rv := range c.Revocations {
		if err := rv.Validate(); err != nil {
			return fmt.Errorf("config.revocations[%d]: %w", i, err)
		}
	}
	return nil
}

func (c Config) effectiveSourceID() string {
	if s := strings.TrimSpace(c.SourceID); s != "" {
		return s
	}
	return self.TatrixSourceKey
}

func (c Config) isSourceAvailable() bool {
	return c.SourceAvailable == nil || *c.SourceAvailable
}

// StandaloneReceipt binds an immutable standalone ada/tatrix Report (plus
// optional StagingIndex and PortfolioState) to exact Sui audience, config, and
// owner-decision metadata.
type StandaloneReceipt struct {
	Audience                self.Audience                    `json:"audience"`
	SourceID                string                           `json:"sourceId,omitempty"`
	Report                  coretatrix.Report                `json:"report"`
	Staging                 *coretatrix.StagingIndex         `json:"staging,omitempty"`
	Portfolio               *coretatrix.PortfolioState       `json:"portfolio,omitempty"`
	ConfigRef               self.ConfigRef                   `json:"configRef"`
	ObservedAt              time.Time                        `json:"observedAt"`
	EvaluatorPin            string                           `json:"evaluatorPin,omitempty"`
	HoldoutID               string                           `json:"holdoutId,omitempty"`
	ControlDigest           string                           `json:"controlDigest,omitempty"`
	PriorControlDigest      string                           `json:"priorControlDigest,omitempty"`
	Population              string                           `json:"population,omitempty"`
	NarrowedScope           string                           `json:"narrowedScope,omitempty"`
	PreviousClaimRef        *self.Ref                        `json:"previousClaimRef,omitempty"`
	NextClaimRef            *self.Ref                        `json:"nextClaimRef,omitempty"`
	OwnerAdoptionRef        *self.Ref                        `json:"ownerAdoptionRef,omitempty"`
	OwnerWithdrawalRef      *self.Ref                        `json:"ownerWithdrawalRef,omitempty"`
	SupersededByID          string                           `json:"supersededById,omitempty"`
	ExpiryReason            string                           `json:"expiryReason,omitempty"`
	Counts                  *self.CompetenceCounts           `json:"counts,omitempty"`
	LabelRefs               []string                         `json:"labelRefs,omitempty"`
	Revoked                 bool                             `json:"revoked,omitempty"`
	NodeOwnerAdoptionRefs   map[string]self.Ref              `json:"nodeOwnerAdoptionRefs,omitempty"`
	NodeOwnerWithdrawalRefs map[string]self.Ref              `json:"nodeOwnerWithdrawalRefs,omitempty"`
	NodePreviousClaimRefs   map[string]self.Ref              `json:"nodePreviousClaimRefs,omitempty"`
	NodeNextClaimRefs       map[string]self.Ref              `json:"nodeNextClaimRefs,omitempty"`
	NodeCounts              map[string]self.CompetenceCounts `json:"nodeCounts,omitempty"`
	NodeHoldoutIDs          map[string]string                `json:"nodeHoldoutIds,omitempty"`
	NodeNarrowedScopes      map[string]string                `json:"nodeNarrowedScopes,omitempty"`
}

// ManagedCohortRecord binds an immutable managed Nectere rollout record (plus
// optional read-only ExperimentStatusResponse) to exact Sui audience and config
// metadata.
type ManagedCohortRecord struct {
	Audience           self.Audience                       `json:"audience"`
	SourceID           string                              `json:"sourceId,omitempty"`
	Record             adptatrix.ManagedRolloutRecord      `json:"record"`
	Status             *adptatrix.ExperimentStatusResponse `json:"status,omitempty"`
	ConfigRef          self.ConfigRef                      `json:"configRef"`
	ObservedAt         time.Time                           `json:"observedAt"`
	HoldoutID          string                              `json:"holdoutId,omitempty"`
	EvaluatorPin       string                              `json:"evaluatorPin,omitempty"`
	PriorControlDigest string                              `json:"priorControlDigest,omitempty"`
	Population         string                              `json:"population,omitempty"`
	NarrowedScope      string                              `json:"narrowedScope,omitempty"`
	PreviousClaimRef   *self.Ref                           `json:"previousClaimRef,omitempty"`
	NextClaimRef       *self.Ref                           `json:"nextClaimRef,omitempty"`
	OwnerAdoptionRef   *self.Ref                           `json:"ownerAdoptionRef,omitempty"`
	OwnerWithdrawalRef *self.Ref                           `json:"ownerWithdrawalRef,omitempty"`
	Counts             *self.CompetenceCounts              `json:"counts,omitempty"`
	LabelRefs          []string                            `json:"labelRefs,omitempty"`
	Revoked            bool                                `json:"revoked,omitempty"`
}

// Adapter is a strictly read-only, immutable-input Sui adapter implementing
// self.ExperimentReader and self.SourceReader over standalone Tatrix receipts
// and managed Nectere cohorts.
type Adapter struct {
	cfg        Config
	standalone []StandaloneReceipt
	managed    []ManagedCohortRecord
	proposed   []self.ProposedStudySpec
}

var (
	_ self.ExperimentReader = (*Adapter)(nil)
	_ self.SourceReader     = (*Adapter)(nil)
)

// NewAdapter constructs a strictly read-only Tatrix adapter after validating
// cfg and defensively deep-cloning all caller-supplied fixtures.
func NewAdapter(
	cfg Config,
	standalone []StandaloneReceipt,
	managed []ManagedCohortRecord,
	proposedStudies []self.ProposedStudySpec,
) (*Adapter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfgCopy := cfg
	cfgCopy.AsOf = cfg.AsOf.UTC()
	cfgCopy.SourceAvailable = cloneBoolPtr(cfg.SourceAvailable)
	cfgCopy.Revocations = cloneRevocations(cfg.Revocations)
	cfgCopy.DeniedRefs = slices.Clone(cfg.DeniedRefs)

	return &Adapter{
		cfg:        cfgCopy,
		standalone: cloneStandaloneReceipts(standalone),
		managed:    cloneManagedCohorts(managed),
		proposed:   cloneProposedStudies(proposedStudies),
	}, nil
}

// ReadDevelopment implements self.ExperimentReader for one exact Audience and
// explicit Limits. Returns typed self.CoverageUnavailable when disabled or when
// the source is unavailable, never fabricating empty success.
func (a *Adapter) ReadDevelopment(ctx context.Context, audience self.Audience, limits self.Limits) ([]self.DevelopmentEntry, self.SourceCoverage, error) {
	if err := a.checkAccess(ctx, audience, limits); err != nil {
		return nil, self.SourceCoverage{}, err
	}
	if cov, unavailable := a.unavailableCoverage(a.cfg.effectiveSourceID()); unavailable {
		return nil, cov, nil
	}
	facet, cov, srcUnavailable, err := a.buildFacet(ctx, audience, a.cfg.effectiveSourceID(), limits)
	if err != nil {
		return nil, self.SourceCoverage{}, err
	}
	if srcUnavailable {
		return nil, cov, nil
	}
	entries := make([]self.DevelopmentEntry, len(facet.Entries))
	for i, e := range facet.Entries {
		entries[i] = e.Clone()
	}
	return entries, cov, nil
}

// ProposedStudies returns human-review-only proposed study specifications for
// audience (never launching, enrolling, or promoting proposals into evidence).
func (a *Adapter) ProposedStudies(ctx context.Context, audience self.Audience, limits self.Limits) ([]self.ProposedStudySpec, self.SourceCoverage, error) {
	if err := a.checkAccess(ctx, audience, limits); err != nil {
		return nil, self.SourceCoverage{}, err
	}
	if cov, unavailable := a.unavailableCoverage(a.cfg.effectiveSourceID()); unavailable {
		return nil, cov, nil
	}
	facet, cov, srcUnavailable, err := a.buildFacet(ctx, audience, a.cfg.effectiveSourceID(), limits)
	if err != nil {
		return nil, self.SourceCoverage{}, err
	}
	if srcUnavailable {
		return nil, cov, nil
	}
	out := make([]self.ProposedStudySpec, len(facet.ProposedStudies))
	for i, p := range facet.ProposedStudies {
		out[i] = p.Clone()
	}
	return out, cov, nil
}

// BuildInput projects visible, revocation-scrubbed standalone and managed
// development evidence into a canonical self.DevelopmentBuildInput for
// consumption by self.BuildDevelopmentFacet or self.DevelopmentReducer.
func (a *Adapter) BuildInput(ctx context.Context, audience self.Audience, limits self.Limits) (self.DevelopmentBuildInput, self.SourceCoverage, error) {
	return a.buildInputForSource(ctx, audience, a.cfg.effectiveSourceID(), limits)
}

func (a *Adapter) buildInputForSource(ctx context.Context, audience self.Audience, sid string, limits self.Limits) (self.DevelopmentBuildInput, self.SourceCoverage, error) {
	if err := a.checkAccess(ctx, audience, limits); err != nil {
		return self.DevelopmentBuildInput{}, self.SourceCoverage{}, err
	}
	if cov, unavailable := a.unavailableCoverage(sid); unavailable {
		return self.DevelopmentBuildInput{}, cov, self.NewError(self.DiagUnavailable, cov.Reason, self.ErrUnavailable)
	}
	facet, cov, srcUnavailable, err := a.buildFacet(ctx, audience, sid, limits)
	if err != nil {
		return self.DevelopmentBuildInput{}, self.SourceCoverage{}, err
	}
	if srcUnavailable {
		return self.DevelopmentBuildInput{}, cov, self.NewError(self.DiagUnavailable, cov.Reason, self.ErrUnavailable)
	}
	recs := make([]self.DevelopmentRecordInput, len(facet.Entries))
	for i := range facet.Entries {
		finCfg := a.cfg.ConfigRef
		recs[i] = self.DevelopmentRecordInput{
			Audience:               audience,
			Entry:                  facet.Entries[i].Clone(),
			Outcome:                facet.Outcomes[i].Clone(),
			FromProposalOrForecast: facet.Outcomes[i].ProvenanceMode == self.DevProvenanceProposalOnly,
			FinalizedForConfig:     &finCfg,
		}
	}
	bi := self.DevelopmentBuildInput{
		Audience:        audience,
		PolicyRevision:  a.cfg.PolicyRevision,
		ConfigRef:       a.cfg.ConfigRef,
		AsOf:            a.cfg.AsOf.UTC(),
		Records:         recs,
		ProposedStudies: cloneProposedStudies(facet.ProposedStudies),
		Coverage:        slices.Clone(facet.Coverage),
	}
	return bi, cov, nil
}

// OpenSnapshot implements self.SourceReader so ProjectionBuilder and
// DevelopmentReducer can ingest strictly read-only, audience-isolated,
// revocation-scrubbed Tatrix snapshots.
func (a *Adapter) OpenSnapshot(ctx context.Context, audience self.Audience, sourceID string, limits self.Limits) (self.SnapshotCut, error) {
	if err := a.checkAccess(ctx, audience, limits); err != nil {
		return nil, err
	}
	sid := strings.TrimSpace(sourceID)
	if sid == "" {
		sid = a.cfg.effectiveSourceID()
	}
	if cov, unavailable := a.unavailableCoverage(sid); unavailable {
		return &snapshotCut{pin: unavailablePin(sid, audience, cov), items: nil}, nil
	}
	bi, cov, err := a.buildInputForSource(ctx, audience, sid, limits)
	if err != nil {
		if cov.Status == self.CoverageUnavailable && cov.Diagnostic == self.DiagUnavailable {
			return &snapshotCut{pin: unavailablePin(sid, audience, cov), items: nil}, nil
		}
		return nil, err
	}
	audCopy := audience
	bodyJSON, err := self.CanonicalJSON(self.DevelopmentSnapshotRecord{
		Audience:   &audCopy,
		BuildInput: &bi,
	})
	if err != nil {
		return nil, err
	}
	lineage := "tatrix:v1:" + audience.PartitionKey()[:16]
	ingestedJSON, err := self.CanonicalJSON(self.IngestedRecord{
		SourceID:   sid,
		Placement:  "tatrix-readonly",
		Lineage:    lineage,
		Role:       self.RolePrimary,
		RecordKey:  "development-snapshot",
		Version:    1,
		Seq:        1,
		Status:     "closed",
		BodyDigest: self.DigestBytes(bodyJSON),
		Body:       json.RawMessage(bodyJSON),
		Facets:     []self.FacetKind{self.FacetDevelopment},
	})
	if err != nil {
		return nil, err
	}
	if limits.MaxSourceBytes > 0 && len(ingestedJSON) > limits.MaxSourceBytes {
		return nil, self.NewError(self.DiagBudgetExceeded, fmt.Sprintf("tatrix snapshot %d bytes exceeds limits.maxSourceBytes %d", len(ingestedJSON), limits.MaxSourceBytes), self.ErrBudgetExceeded)
	}
	pin := self.SourcePin{
		SourceID:  sid,
		Placement: "tatrix-readonly",
		Lineage:   lineage,
		Role:      self.RolePrimary,
		Schema:    self.DomainDevelopmentFacet,
		Boundary:  "epoch:1",
		Revision:  "rev:1",
		Digest:    self.DigestBytes(ingestedJSON),
		Required:  false,
		Coverage:  cov.Status,
	}
	return &snapshotCut{pin: pin, items: []json.RawMessage{json.RawMessage(ingestedJSON)}}, nil
}

func (a *Adapter) checkAccess(ctx context.Context, audience self.Audience, limits self.Limits) error {
	if a == nil {
		return self.NewError(self.DiagUnavailable, "nil tatrix adapter", self.ErrUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return self.NewError(self.DiagUnavailable, "tatrix read cancelled", err)
	}
	if err := audience.Validate(); err != nil {
		return err
	}
	if err := limits.Validate(); err != nil {
		return err
	}
	if !audience.Equal(a.cfg.Audience) {
		return self.NewNotVisibleError()
	}
	return nil
}

func unavailablePin(sid string, audience self.Audience, cov self.SourceCoverage) self.SourcePin {
	return self.SourcePin{
		SourceID:  sid,
		Placement: "tatrix-readonly",
		Lineage:   "tatrix:v1:" + audience.PartitionKey()[:16],
		Role:      self.RolePrimary,
		Schema:    self.DomainDevelopmentFacet,
		Boundary:  "epoch:1",
		Revision:  "rev:0",
		Digest:    self.DigestBytes([]byte("unavailable:" + cov.Reason)),
		Required:  false,
		Coverage:  self.CoverageUnavailable,
	}
}

func (a *Adapter) unavailableCoverage(srcID string) (self.SourceCoverage, bool) {
	if !a.cfg.Flags.DevelopmentReader {
		return self.SourceCoverage{
			SourceID:   srcID,
			Facet:      self.FacetDevelopment,
			Required:   false,
			Status:     self.CoverageUnavailable,
			Reason:     "development reader disabled",
			Diagnostic: self.DiagUnavailable,
		}, true
	}
	if !a.cfg.isSourceAvailable() {
		return self.SourceCoverage{
			SourceID:   srcID,
			Facet:      self.FacetDevelopment,
			Required:   false,
			Status:     self.CoverageUnavailable,
			Reason:     "development source unavailable",
			Diagnostic: self.DiagUnavailable,
		}, true
	}
	return self.SourceCoverage{}, false
}

func (a *Adapter) collectRevocations(ctx context.Context, audience self.Audience) ([]self.RevocationRecord, error) {
	if a.cfg.RevocationUncertain != nil {
		unc, err := a.cfg.RevocationUncertain(ctx, audience)
		if err != nil || unc {
			return nil, self.NewError(self.DiagOutcomeUncertain, "development revocation state uncertain", self.ErrUnavailable)
		}
	}
	revs := cloneRevocations(a.cfg.Revocations)
	if a.cfg.RevocationReader != nil {
		live, err := a.cfg.RevocationReader.ListRevocations(ctx, audience.SubjectID(), audience.PartitionKey())
		if err != nil {
			return nil, self.NewError(self.DiagOutcomeUncertain, "failed to load development revocations", err)
		}
		revs = append(revs, cloneRevocations(live)...)
	}
	for i, rv := range revs {
		if err := rv.Validate(); err != nil {
			return nil, fmt.Errorf("revocations[%d]: %w", i, err)
		}
	}
	return revs, nil
}

func (a *Adapter) sourceRevoked(subj self.Subject, pk, srcID string, revs []self.RevocationRecord) bool {
	check := func(id string) bool {
		if id == "" {
			return false
		}
		return slices.Contains(a.cfg.DeniedRefs, id) || slices.ContainsFunc(revs, func(rv self.RevocationRecord) bool {
			return rv.AppliesTo(subj, pk, id, "", nil)
		})
	}
	return check(a.cfg.effectiveSourceID()) || (srcID != a.cfg.effectiveSourceID() && check(srcID))
}

func (a *Adapter) buildFacet(ctx context.Context, audience self.Audience, srcID string, limits self.Limits) (self.DevelopmentFacet, self.SourceCoverage, bool, error) {
	revs, err := a.collectRevocations(ctx, audience)
	if err != nil {
		return self.DevelopmentFacet{}, self.SourceCoverage{}, false, err
	}
	subj, pk := audience.SubjectID(), audience.PartitionKey()

	// If the configured or requested adapter source itself is revoked, return the
	// exact same CoverageUnavailable state as SourceAvailable==false (C10).
	if a.sourceRevoked(subj, pk, srcID, revs) {
		cov := self.SourceCoverage{
			SourceID: srcID, Facet: self.FacetDevelopment, Required: false,
			Status: self.CoverageUnavailable, Reason: "development source unavailable", Diagnostic: self.DiagUnavailable,
		}
		return self.DevelopmentFacet{}, cov, true, nil
	}

	var records []self.DevelopmentRecordInput
	denied := slices.Clone(a.cfg.DeniedRefs)

	for _, sr := range a.standalone {
		if !sr.Audience.Equal(audience) {
			continue // C10: silently skip foreign audiences
		}
		mapped, revIDs, merr := mapStandaloneReceipt(sr, srcID, audience, revs, a.cfg.DeniedRefs)
		if merr != nil {
			return self.DevelopmentFacet{}, self.SourceCoverage{}, false, merr
		}
		denied = append(denied, revIDs...)
		records = append(records, mapped...)
	}
	for _, mc := range a.managed {
		if !mc.Audience.Equal(audience) {
			continue // C10: silently skip foreign audiences
		}
		mapped, revIDs, ok, merr := mapManagedCohortRecord(mc, srcID, audience, revs, a.cfg.DeniedRefs)
		if merr != nil {
			return self.DevelopmentFacet{}, self.SourceCoverage{}, false, merr
		}
		denied = append(denied, revIDs...)
		if ok {
			records = append(records, mapped)
		}
	}
	var studies []self.ProposedStudySpec
	for _, ps := range a.proposed {
		if !ps.Audience.Equal(audience) {
			continue // C10: silently skip foreign audiences
		}
		studies = append(studies, ps.Clone())
	}

	sort.Strings(denied)
	denied = slices.Compact(denied)

	rawBI := self.DevelopmentBuildInput{
		Audience:            audience,
		PolicyRevision:      a.cfg.PolicyRevision,
		ConfigRef:           a.cfg.ConfigRef,
		AsOf:                a.cfg.AsOf.UTC(),
		Records:             records,
		ProposedStudies:     studies,
		Revocations:         revs,
		DeniedRefs:          denied,
		DropAllHistoricRefs: a.cfg.DropAllHistoricRefs,
		Coverage: []self.SourceCoverage{{
			SourceID: srcID, Facet: self.FacetDevelopment, Required: false, Status: self.CoverageComplete,
		}},
	}
	facet, err := self.BuildDevelopmentFacet(ctx, rawBI, limits)
	if err != nil {
		return self.DevelopmentFacet{}, self.SourceCoverage{}, false, err
	}
	cov := self.SourceCoverage{
		SourceID: srcID,
		Facet:    self.FacetDevelopment,
		Required: false,
		Status:   self.CoverageComplete,
	}
	if facet.Truncated {
		cov.Status = self.CoveragePartial
		cov.Reason = "development entries truncated to limits"
		cov.Diagnostic = self.DiagBudgetExceeded
	}
	return facet, cov, false, nil
}

type snapshotCut struct {
	pin   self.SourcePin
	items []json.RawMessage
}

func (c *snapshotCut) Pin() self.SourcePin { return c.pin }

func (c *snapshotCut) NextPage(ctx context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", false, self.NewError(self.DiagUnavailable, "tatrix snapshot page cancelled", err)
	}
	offset := 0
	if cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil || n < 0 {
			return nil, "", false, self.NewError(self.DiagIncompatible, fmt.Sprintf("invalid tatrix snapshot cursor %q", cursor), self.ErrInvalid)
		}
		offset = n
	}
	if offset >= len(c.items) {
		return nil, "", true, nil
	}
	end := len(c.items)
	if pageSize > 0 && offset+pageSize < end {
		end = offset + pageSize
	}
	page := make([]json.RawMessage, end-offset)
	for i := offset; i < end; i++ {
		page[i-offset] = slices.Clone(c.items[i])
	}
	if end >= len(c.items) {
		return page, "", true, nil
	}
	return page, strconv.Itoa(end), false, nil
}

func (c *snapshotCut) Close() error { return nil }
