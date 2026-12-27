package capability

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/WillBeebe/ada/self"
)

// Config configures a strictly read-only capability adapter bound to one exact
// audience, policy revision, configuration pin, and evaluation timestamp.
type Config struct {
	SourceID       string                    `json:"sourceId"`
	Audience       self.Audience             `json:"audience"`
	PolicyRevision string                    `json:"policyRevision"`
	ConfigRef      self.ConfigRef            `json:"configRef"`
	Context        self.ApplicabilityContext `json:"context"`
	AsOf           time.Time                 `json:"asOf"`
}

func (c Config) Validate() error {
	src := c.SourceID
	if src == "" {
		src = self.CapabilitiesSourceKey
	}
	if len(src) == 0 || len(src) > self.MaxIDLen {
		return self.NewError(self.DiagIncompatible, "capability adapter sourceId invalid", self.ErrInvalid)
	}
	if c.PolicyRevision == "" {
		return self.NewError(self.DiagUnknown, "capability adapter policyRevision is required", self.ErrInvalid)
	}
	if c.AsOf.IsZero() {
		return self.NewError(self.DiagUnknown, "capability adapter asOf is required", self.ErrInvalid)
	}
	if err := c.Audience.Validate(); err != nil {
		return err
	}
	if err := c.ConfigRef.Validate(); err != nil {
		return err
	}
	return c.Context.Validate()
}

// HostToolEntry describes one host-inventoried capability or tool endpoint.
type HostToolEntry struct {
	Capability       string        `json:"capability"`
	ToolProfile      string        `json:"toolProfile,omitempty"`
	ModelProfile     string        `json:"modelProfile,omitempty"`
	Environment      string        `json:"environment,omitempty"`
	SourceAvailable  bool          `json:"sourceAvailable"`
	InventoryPresent bool          `json:"inventoryPresent"`
	Available        bool          `json:"available"`
	Degraded         bool          `json:"degraded,omitempty"`
	Cordoned         bool          `json:"cordoned,omitempty"`
	HasCapacityObs   bool          `json:"hasCapacityObs"`
	ZeroCapacity     bool          `json:"zeroCapacity,omitempty"`
	Appropriate      *bool         `json:"appropriate,omitempty"`
	WorkloadDef      string        `json:"workloadDefinition,omitempty"`
	FitReason        string        `json:"fitReason,omitempty"`
	ObservedAt       time.Time     `json:"observedAt"`
	ExpiresAt        *time.Time    `json:"expiresAt,omitempty"`
	Revoked          bool          `json:"revoked,omitempty"`
	Audience         self.Audience `json:"audience"`
	EvidenceRef      *self.Ref     `json:"evidenceRef,omitempty"`
}

// HostInventorySnapshot holds a read-only point-in-time host capability list.
type HostInventorySnapshot struct {
	SourceID         string                      `json:"sourceId"`
	Audience         self.Audience               `json:"audience"`
	ObservedAt       time.Time                   `json:"observedAt"`
	ExpiresAt        *time.Time                  `json:"expiresAt,omitempty"`
	SourceAvailable  bool                        `json:"sourceAvailable"`
	Revoked          bool                        `json:"revoked,omitempty"`
	Capabilities     []HostToolEntry             `json:"capabilities,omitempty"`
	Limitations      []self.LimitationEntry      `json:"limitations,omitempty"`
	Fallbacks        []self.FallbackOption       `json:"fallbacks,omitempty"`
	Dependencies     []self.CapabilityDependency `json:"dependencies,omitempty"`
	AuthoritySignals []self.AuthorityAssertion   `json:"authoritySignals,omitempty"`
}

// FabricaCostModel mirrors Fabrica's integer per-second credit pricing.
type FabricaCostModel struct {
	BasePerSec         int64            `json:"base_per_sec,omitempty"`
	CPUCorePerSec      int64            `json:"cpu_core_per_sec,omitempty"`
	MemoryGiBPerSec    int64            `json:"memory_gib_per_sec,omitempty"`
	AccelPerUnitPerSec map[string]int64 `json:"accel_per_unit_per_sec,omitempty"`
}

// FabricaMachineStatus mirrors Fabrica's per-machine live capacity view.
type FabricaMachineStatus struct {
	ID                 string            `json:"id"`
	Labels             map[string]string `json:"labels,omitempty"`
	Cordoned           bool              `json:"cordoned,omitempty"`
	CPUMilliTotal      int64             `json:"cpu_milli_total"`
	CPUMilliUsed       int64             `json:"cpu_milli_used"`
	CPUMilliFree       int64             `json:"cpu_milli_free"`
	MemoryMiBTotal     int64             `json:"memory_mib_total"`
	MemoryMiBUsed      int64             `json:"memory_mib_used"`
	MemoryMiBFree      int64             `json:"memory_mib_free"`
	ActiveReservations int               `json:"active_reservations"`
}

// FabricaOwnerBudgetStatus mirrors Fabrica's integer owner credit balances.
type FabricaOwnerBudgetStatus struct {
	Owner     string `json:"owner"`
	Limit     int64  `json:"limit,omitempty"`
	Spent     int64  `json:"spent"`
	Remaining int64  `json:"remaining,omitempty"`
	Unlimited bool   `json:"unlimited,omitempty"`
}

// FabricaCapacityObservation captures a dated Fabrica-style cluster/owner
// resource observation without adding any mutable reservation or lease handles.
type FabricaCapacityObservation struct {
	SourceID             string                     `json:"sourceId"`
	Capability           string                     `json:"capability"`
	Owner                string                     `json:"owner"`
	Audience             self.Audience              `json:"audience"`
	At                   time.Time                  `json:"at"`
	ExpiresAt            *time.Time                 `json:"expiresAt,omitempty"`
	SourceAvailable      bool                       `json:"sourceAvailable"`
	Revoked              bool                       `json:"revoked,omitempty"`
	TotalCPUMilli        int64                      `json:"total_cpu_milli"`
	UsedCPUMilli         int64                      `json:"used_cpu_milli"`
	FreeCPUMilli         int64                      `json:"free_cpu_milli"`
	TotalMemoryMiB       int64                      `json:"total_memory_mib"`
	FreeMemoryMiB        int64                      `json:"free_memory_mib"`
	TotalAccelerators    int64                      `json:"total_accelerators"`
	FreeAccelerators     int64                      `json:"free_accelerators"`
	TotalBudget          int64                      `json:"total_budget,omitempty"`
	TotalSpent           int64                      `json:"total_spent"`
	ActiveReservations   int                        `json:"active_reservations"`
	Machines             []FabricaMachineStatus     `json:"machines,omitempty"`
	Owners               []FabricaOwnerBudgetStatus `json:"owners,omitempty"`
	CostModel            *FabricaCostModel          `json:"costModel,omitempty"`
	EstimatedCPUCores    int64                      `json:"estimatedCpuCores,omitempty"`
	EstimatedMemoryGiB   int64                      `json:"estimatedMemoryGiB,omitempty"`
	EstimatedDurationSec int64                      `json:"estimatedDurationSec,omitempty"`
	DirectCostEstimate   *self.Decimal              `json:"directCostEstimate,omitempty"`
	LatencyEstimate      *self.Decimal              `json:"latencyEstimate,omitempty"`
	BudgetUnit           string                     `json:"budgetUnit,omitempty"`
	EvidenceRef          *self.Ref                  `json:"evidenceRef,omitempty"`
}

// EvalOutcomeRecord captures an external evaluation result destined for
// deduplicated 6-tuple/8-tuple conversion in self.OutcomeReceipt.
type EvalOutcomeRecord struct {
	Audience               self.Audience           `json:"audience"`
	DedupKey               self.OutcomeDedupKey    `json:"dedupKey"`
	CohortID               string                  `json:"cohortId"`
	Key                    self.CompetenceKey      `json:"key"`
	Disposition            self.OutcomeDisposition `json:"disposition"`
	TerminalAt             time.Time               `json:"terminalAt"`
	ExpiresAt              *time.Time              `json:"expiresAt,omitempty"`
	AssignmentContextMatch *bool                   `json:"assignmentContextMatch,omitempty"`
	SourceID               string                  `json:"sourceId"`
	SamplingWindow         string                  `json:"samplingWindow"`
	Provenance             string                  `json:"provenance"`
	Unit                   string                  `json:"unit"`
	CostEstimate           *self.Decimal           `json:"costEstimate,omitempty"`
	LatencyEstimate        *self.Decimal           `json:"latencyEstimate,omitempty"`
	EvidenceRef            self.Ref                `json:"evidenceRef"`
	Limitations            []string                `json:"limitations,omitempty"`
	Revoked                bool                    `json:"revoked,omitempty"`
	AuthoritySignalKind    string                  `json:"authoritySignalKind,omitempty"`
	ClaimedPermission      string                  `json:"claimedPermission,omitempty"`
}

// EvalCohortRecord pairs a pre-aggregated CohortAggregate with its exact
// Audience so cross-audience cohorts never leak into another partition.
type EvalCohortRecord struct {
	Audience  self.Audience        `json:"audience"`
	Aggregate self.CohortAggregate `json:"aggregate"`
}

// Adapter translates read-only host inventory, Fabrica-style capacity snapshots,
// and evaluation outcome records into validated self capability inputs.
type Adapter struct {
	cfg         Config
	inventories []HostInventorySnapshot
	capacities  []FabricaCapacityObservation
	outcomes    []EvalOutcomeRecord
	cohorts     []EvalCohortRecord
}

var _ self.SourceReader = (*Adapter)(nil)

// NewAdapter constructs a read-only capability SourceReader/translator. All
// input slices and nested fields are deep-cloned so subsequent caller mutations
// cannot affect the adapter.
func NewAdapter(
	cfg Config,
	inventories []HostInventorySnapshot,
	capacities []FabricaCapacityObservation,
	outcomes []EvalOutcomeRecord,
	cohorts []EvalCohortRecord,
) (*Adapter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.SourceID == "" {
		cfg.SourceID = self.CapabilitiesSourceKey
	}
	cfg.Context = cfg.Context.Clone()
	cfg.AsOf = cfg.AsOf.UTC()
	for i := range inventories {
		if err := inventories[i].Audience.Validate(); err != nil {
			return nil, fmt.Errorf("inventories[%d].audience: %w", i, err)
		}
		for j := range inventories[i].Capabilities {
			if err := inventories[i].Capabilities[j].Audience.Validate(); err != nil {
				return nil, fmt.Errorf("inventories[%d].capabilities[%d].audience: %w", i, j, err)
			}
		}
	}
	for i := range capacities {
		if err := capacities[i].Audience.Validate(); err != nil {
			return nil, fmt.Errorf("capacities[%d].audience: %w", i, err)
		}
	}
	for i := range outcomes {
		if err := outcomes[i].Audience.Validate(); err != nil {
			return nil, fmt.Errorf("outcomes[%d].audience: %w", i, err)
		}
	}
	for i := range cohorts {
		if err := cohorts[i].Audience.Validate(); err != nil {
			return nil, fmt.Errorf("cohorts[%d].audience: %w", i, err)
		}
		if err := cohorts[i].Aggregate.Validate(); err != nil {
			return nil, fmt.Errorf("cohorts[%d].aggregate: %w", i, err)
		}
	}
	return &Adapter{
		cfg:         cfg,
		inventories: cloneInventories(inventories),
		capacities:  cloneCapacities(capacities),
		outcomes:    cloneOutcomes(outcomes),
		cohorts:     cloneEvalCohorts(cohorts),
	}, nil
}

type adapterRevocationIndex struct {
	dedupKeys  map[string]struct{}
	cohortIDs  map[string]struct{}
	evRefs     map[self.Ref]struct{}
	suppressed map[string]struct{}
}

func newAdapterRevocationIndex() *adapterRevocationIndex {
	return &adapterRevocationIndex{
		dedupKeys:  make(map[string]struct{}),
		cohortIDs:  make(map[string]struct{}),
		evRefs:     make(map[self.Ref]struct{}),
		suppressed: make(map[string]struct{}),
	}
}

func (r *adapterRevocationIndex) hasDedup(dk self.OutcomeDedupKey) bool {
	_, ok := r.dedupKeys[dk.String()]
	return ok
}

func (r *adapterRevocationIndex) hasAnyDedup(dks []self.OutcomeDedupKey) bool {
	for _, dk := range dks {
		if _, ok := r.dedupKeys[dk.String()]; ok {
			return true
		}
	}
	return false
}

func (r *adapterRevocationIndex) hasCohort(id string) bool {
	_, ok := r.cohortIDs[id]
	return ok
}

func (r *adapterRevocationIndex) hasRef(ref self.Ref) bool {
	_, ok := r.evRefs[ref]
	return ok
}

func (r *adapterRevocationIndex) hasAnyRef(refs []self.Ref) bool {
	for _, ref := range refs {
		if _, ok := r.evRefs[ref]; ok {
			return true
		}
	}
	return false
}

// collectAudienceRevocations precollects all audience/scope-visible revoked
// identities (6-tuple dedup keys, cohort IDs, evidence refs) and suppressed
// (revoked or foreign-audience) capability/tool identifiers before mapping so
// stale non-revoked duplicates cannot slip past dropped revocation markers.
func (a *Adapter) collectAudienceRevocations(audience self.Audience) *adapterRevocationIndex {
	rev := newAdapterRevocationIndex()
	for _, inv := range a.inventories {
		if !inv.Audience.Equal(audience) {
			continue
		}
		if inv.Revoked {
			for _, ce := range inv.Capabilities {
				rev.suppressed[ce.Capability] = struct{}{}
				if ce.ToolProfile != "" {
					rev.suppressed[ce.ToolProfile] = struct{}{}
				}
				if ce.Audience.Equal(audience) && ce.EvidenceRef != nil && refVisibleToAudience(ce.EvidenceRef.ScopeRef, audience) {
					rev.evRefs[*ce.EvidenceRef] = struct{}{}
				}
			}
			for _, lim := range inv.Limitations {
				if refVisibleToAudience(lim.ScopeRef, audience) && allRefsVisibleToAudience(lim.EvidenceRefs, audience) {
					for _, ref := range lim.EvidenceRefs {
						rev.evRefs[ref] = struct{}{}
					}
				}
			}
			continue
		}
		for _, ce := range inv.Capabilities {
			if !ce.Audience.Equal(audience) {
				rev.suppressed[ce.Capability] = struct{}{}
				if ce.ToolProfile != "" {
					rev.suppressed[ce.ToolProfile] = struct{}{}
				}
				continue
			}
			if ce.Revoked {
				rev.suppressed[ce.Capability] = struct{}{}
				if ce.ToolProfile != "" {
					rev.suppressed[ce.ToolProfile] = struct{}{}
				}
				if ce.EvidenceRef != nil && refVisibleToAudience(ce.EvidenceRef.ScopeRef, audience) {
					rev.evRefs[*ce.EvidenceRef] = struct{}{}
				}
				continue
			}
			if ce.EvidenceRef != nil && !refVisibleToAudience(ce.EvidenceRef.ScopeRef, audience) {
				rev.suppressed[ce.Capability] = struct{}{}
				if ce.ToolProfile != "" {
					rev.suppressed[ce.ToolProfile] = struct{}{}
				}
			}
		}
		for _, lim := range inv.Limitations {
			if lim.Revoked && refVisibleToAudience(lim.ScopeRef, audience) && allRefsVisibleToAudience(lim.EvidenceRefs, audience) {
				rev.suppressed[lim.Capability] = struct{}{}
				for _, ref := range lim.EvidenceRefs {
					rev.evRefs[ref] = struct{}{}
				}
			}
		}
	}
	for _, capObs := range a.capacities {
		if !capObs.Audience.Equal(audience) {
			continue
		}
		if capObs.EvidenceRef != nil && !refVisibleToAudience(capObs.EvidenceRef.ScopeRef, audience) {
			continue
		}
		if capObs.Revoked {
			rev.suppressed[capObs.Capability] = struct{}{}
			if capObs.EvidenceRef != nil {
				rev.evRefs[*capObs.EvidenceRef] = struct{}{}
			}
		}
	}
	for _, rec := range a.outcomes {
		if !rec.Audience.Equal(audience) || !refVisibleToAudience(rec.EvidenceRef.ScopeRef, audience) {
			continue
		}
		if rec.Revoked {
			rev.suppressed[rec.Key.Capability] = struct{}{}
			rev.dedupKeys[rec.DedupKey.String()] = struct{}{}
			rev.evRefs[rec.EvidenceRef] = struct{}{}
		}
	}
	for _, coh := range a.cohorts {
		if !coh.Audience.Equal(audience) || !allRefsVisibleToAudience(coh.Aggregate.EvidenceRefs, audience) {
			continue
		}
		if coh.Aggregate.Revoked {
			rev.suppressed[coh.Aggregate.Key.Capability] = struct{}{}
			rev.cohortIDs[coh.Aggregate.CohortID] = struct{}{}
			for _, dk := range coh.Aggregate.MemberDedupKeys {
				rev.dedupKeys[dk.String()] = struct{}{}
			}
			for _, ref := range coh.Aggregate.EvidenceRefs {
				rev.evRefs[ref] = struct{}{}
			}
		}
	}
	return rev
}

// MapBuildInput validates audience parity against the bound adapter audience,
// filters out unrelated foreign-audience records before any counting/ranking
// (C10 hidden-record invariance), precollects audience/scope-visible revoked
// identities so stale duplicates are suppressed without serializing tombstones,
// maps Fabrica-style capacity observations into fixed-point Decimals, and
// guarantees Permission stays PermissionRecheckRequired.
func (a *Adapter) MapBuildInput(ctx context.Context, audience self.Audience) (self.CapabilityBuildInput, error) {
	if err := ctx.Err(); err != nil {
		return self.CapabilityBuildInput{}, self.NewError(self.DiagUnavailable, "capability adapter read cancelled", err)
	}
	if err := audience.Validate(); err != nil {
		return self.CapabilityBuildInput{}, err
	}
	if !audience.Equal(a.cfg.Audience) {
		return self.CapabilityBuildInput{}, self.NewNotVisibleError()
	}

	out := self.CapabilityBuildInput{
		Audience:       audience,
		PolicyRevision: a.cfg.PolicyRevision,
		ConfigRef:      a.cfg.ConfigRef,
		Context:        a.cfg.Context.Clone(),
		AsOf:           a.cfg.AsOf.UTC(),
	}

	revIdx := a.collectAudienceRevocations(audience)
	visibleCaps := make(map[string]struct{})

	if err := a.mapInventories(&out, audience, visibleCaps, revIdx); err != nil {
		return self.CapabilityBuildInput{}, err
	}
	if err := a.mapCapacities(&out, audience, visibleCaps, revIdx); err != nil {
		return self.CapabilityBuildInput{}, err
	}
	if err := a.mapOutcomes(&out, audience, visibleCaps, revIdx); err != nil {
		return self.CapabilityBuildInput{}, err
	}
	for _, coh := range a.cohorts {
		if !coh.Audience.Equal(audience) {
			continue
		}
		if coh.Aggregate.Revoked {
			continue
		}
		if !allRefsVisibleToAudience(coh.Aggregate.EvidenceRefs, audience) {
			continue
		}
		if revIdx.hasCohort(coh.Aggregate.CohortID) ||
			revIdx.hasAnyDedup(coh.Aggregate.MemberDedupKeys) ||
			revIdx.hasAnyRef(coh.Aggregate.EvidenceRefs) {
			continue
		}
		visibleCaps[coh.Aggregate.Key.Capability] = struct{}{}
		out.Cohorts = append(out.Cohorts, coh.Aggregate.Clone())
	}

	// Scrub any limitations, fallbacks (including RequiredComponents),
	// dependencies, or authority signals referencing revoked-only or
	// foreign-audience-only identifiers so nothing leaks existence.
	isSuppressedCap := func(name string) bool {
		if _, vis := visibleCaps[name]; vis {
			return false
		}
		_, hid := revIdx.suppressed[name]
		return hid
	}
	if len(revIdx.suppressed) > 0 || len(revIdx.cohortIDs) > 0 {
		out.Limitations = slices.DeleteFunc(out.Limitations, func(l self.LimitationEntry) bool {
			return isSuppressedCap(l.Capability)
		})
		out.Fallbacks = slices.DeleteFunc(out.Fallbacks, func(f self.FallbackOption) bool {
			if isSuppressedCap(f.ForCapability) || isSuppressedCap(f.FallbackCapability) {
				return true
			}
			for _, req := range f.RequiredComponents {
				if isSuppressedCap(req) || revIdx.hasCohort(req) {
					return true
				}
			}
			return false
		})
		out.Dependencies = slices.DeleteFunc(out.Dependencies, func(d self.CapabilityDependency) bool {
			if isSuppressedCap(d.DependentID) {
				return true
			}
			for _, req := range d.Requires {
				if isSuppressedCap(req) || revIdx.hasCohort(req) {
					return true
				}
			}
			return false
		})
		out.AuthoritySignals = slices.DeleteFunc(out.AuthoritySignals, func(sig self.AuthorityAssertion) bool {
			return isSuppressedCap(sig.Capability)
		})
	}

	if err := out.Validate(); err != nil {
		return self.CapabilityBuildInput{}, err
	}
	return out, nil
}

func (a *Adapter) mapInventories(
	out *self.CapabilityBuildInput,
	audience self.Audience,
	visibleCaps map[string]struct{},
	revIdx *adapterRevocationIndex,
) error {
	for _, inv := range a.inventories {
		if !inv.Audience.Equal(audience) || inv.Revoked {
			continue
		}
		srcID := inv.SourceID
		if srcID == "" {
			srcID = a.cfg.SourceID
		}
		if !inv.SourceAvailable {
			out.Coverage = append(out.Coverage, self.SourceCoverage{
				SourceID: srcID, Facet: self.FacetCapabilities, Required: false,
				Status: self.CoverageUnavailable, Reason: "host capability inventory source unavailable",
				Diagnostic: self.DiagUnavailable,
			})
		}
		for _, capEntry := range inv.Capabilities {
			if !capEntry.Audience.Equal(audience) || capEntry.Revoked {
				continue
			}
			if capEntry.EvidenceRef != nil && (!refVisibleToAudience(capEntry.EvidenceRef.ScopeRef, audience) || revIdx.hasRef(*capEntry.EvidenceRef)) {
				continue
			}
			visibleCaps[capEntry.Capability] = struct{}{}
			if capEntry.ToolProfile != "" {
				visibleCaps[capEntry.ToolProfile] = struct{}{}
			}
			obsAt := capEntry.ObservedAt
			if obsAt.IsZero() {
				obsAt = inv.ObservedAt
			}
			expAt := capEntry.ExpiresAt
			if expAt == nil {
				expAt = inv.ExpiresAt
			}
			out.Availability = append(out.Availability, self.CapabilityAvailabilityInput{
				Capability:       capEntry.Capability,
				SourceID:         srcID,
				ObservedAt:       obsAt.UTC(),
				ExpiresAt:        cloneTimePtr(expAt),
				SourceAvailable:  inv.SourceAvailable && capEntry.SourceAvailable,
				InventoryPresent: capEntry.InventoryPresent,
				Degraded:         capEntry.Degraded,
				Cordoned:         capEntry.Cordoned,
				HasCapacityObs:   capEntry.HasCapacityObs,
				ZeroCapacity:     capEntry.ZeroCapacity || (!capEntry.Available && !capEntry.Cordoned),
				Revoked:          false,
				EvidenceRef:      capEntry.EvidenceRef.Clone(),
			})
			if capEntry.Appropriate != nil {
				out.Fits = append(out.Fits, self.CapabilityFitInput{
					Capability:              capEntry.Capability,
					SourceID:                srcID,
					WorkloadDefinition:      capEntry.WorkloadDef,
					ModelProfile:            capEntry.ModelProfile,
					ObservedAt:              obsAt.UTC(),
					ExpiresAt:               cloneTimePtr(expAt),
					Appropriate:             *capEntry.Appropriate,
					ExplicitlyInappropriate: !*capEntry.Appropriate,
					Reason:                  capEntry.FitReason,
					EvidenceRef:             capEntry.EvidenceRef.Clone(),
				})
			}
		}
		for _, lim := range inv.Limitations {
			if lim.Revoked || !refVisibleToAudience(lim.ScopeRef, audience) || !allRefsVisibleToAudience(lim.EvidenceRefs, audience) || revIdx.hasAnyRef(lim.EvidenceRefs) {
				continue
			}
			out.Limitations = append(out.Limitations, lim.Clone())
		}
		for _, fb := range inv.Fallbacks {
			out.Fallbacks = append(out.Fallbacks, fb.Clone())
		}
		for _, dep := range inv.Dependencies {
			out.Dependencies = append(out.Dependencies, dep.Clone())
		}
		for _, sig := range inv.AuthoritySignals {
			// C09: Never escalate any host signal to a grant; forward verbatim so
			// BuildCapabilityFacet records explicit rejection if grant was claimed.
			out.AuthoritySignals = append(out.AuthoritySignals, sig)
		}
	}
	return nil
}

func (a *Adapter) mapCapacities(
	out *self.CapabilityBuildInput,
	audience self.Audience,
	visibleCaps map[string]struct{},
	revIdx *adapterRevocationIndex,
) error {
	for _, capObs := range a.capacities {
		if !capObs.Audience.Equal(audience) || capObs.Revoked {
			continue
		}
		if capObs.EvidenceRef != nil && (!refVisibleToAudience(capObs.EvidenceRef.ScopeRef, audience) || revIdx.hasRef(*capObs.EvidenceRef)) {
			continue
		}
		visibleCaps[capObs.Capability] = struct{}{}
		srcID := capObs.SourceID
		if srcID == "" {
			srcID = a.cfg.SourceID
		}
		unit := capObs.BudgetUnit
		if unit == "" {
			unit = "credits"
		}
		if !capObs.SourceAvailable {
			out.Coverage = append(out.Coverage, self.SourceCoverage{
				SourceID: srcID, Facet: self.FacetCapabilities, Required: false,
				Status: self.CoverageUnavailable, Reason: "capacity observation source unavailable",
				Diagnostic: self.DiagUnavailable,
			})
		}

		// Map cluster/machine free capacity into orthogonal Availability.
		cordonedAll := len(capObs.Machines) > 0
		for _, m := range capObs.Machines {
			if !m.Cordoned {
				cordonedAll = false
				break
			}
		}
		hasResourceTotals := capObs.TotalCPUMilli > 0 || capObs.TotalMemoryMiB > 0 || capObs.TotalAccelerators > 0
		hasCapacityFields := hasResourceTotals || capObs.FreeCPUMilli > 0 || capObs.FreeMemoryMiB > 0 || capObs.FreeAccelerators > 0 || len(capObs.Machines) > 0
		if !capObs.SourceAvailable || hasCapacityFields {
			hasCapObs := capObs.SourceAvailable && hasCapacityFields
			cpuExhausted := capObs.TotalCPUMilli > 0 && capObs.FreeCPUMilli <= 0
			memExhausted := capObs.TotalMemoryMiB > 0 && capObs.FreeMemoryMiB <= 0
			accExhausted := capObs.TotalAccelerators > 0 && capObs.FreeAccelerators <= 0
			allZero := capObs.FreeCPUMilli <= 0 && capObs.FreeMemoryMiB <= 0 && capObs.FreeAccelerators <= 0
			zeroCap := cpuExhausted || memExhausted || accExhausted || allZero
			if len(capObs.Machines) > 0 {
				anyFree := false
				for _, m := range capObs.Machines {
					mCPUOK := m.CPUMilliTotal == 0 || m.CPUMilliFree > 0
					mMemOK := m.MemoryMiBTotal == 0 || m.MemoryMiBFree > 0
					if !m.Cordoned && mCPUOK && mMemOK && (m.CPUMilliTotal > 0 || m.MemoryMiBTotal > 0) {
						anyFree = true
						break
					}
				}
				zeroCap = !anyFree || accExhausted
			}
			out.Availability = append(out.Availability, self.CapabilityAvailabilityInput{
				Capability:       capObs.Capability,
				SourceID:         srcID,
				ObservedAt:       capObs.At.UTC(),
				ExpiresAt:        cloneTimePtr(capObs.ExpiresAt),
				SourceAvailable:  capObs.SourceAvailable,
				InventoryPresent: len(capObs.Machines) > 0 || hasResourceTotals,
				Cordoned:         cordonedAll,
				HasCapacityObs:   hasCapObs,
				ZeroCapacity:     zeroCap,
				EvidenceRef:      capObs.EvidenceRef.Clone(),
			})
		}

		// Map dated Fabrica-style cost, latency, and owner budget into fixed-point Decimals.
		costEst, err := deriveCostDecimal(capObs, unit)
		if err != nil {
			return err
		}
		budgetRem, budgetLim, unlimited, zeroBudget := extractOwnerBudget(capObs, unit)
		out.Affordability = append(out.Affordability, self.CapabilityAffordabilityInput{
			Capability:         capObs.Capability,
			SourceID:           srcID,
			ObservedAt:         capObs.At.UTC(),
			ExpiresAt:          cloneTimePtr(capObs.ExpiresAt),
			SourceAvailable:    capObs.SourceAvailable,
			CostEstimate:       costEst,
			LatencyEstimate:    capObs.LatencyEstimate.Clone(),
			BudgetRemaining:    budgetRem,
			BudgetLimit:        budgetLim,
			UnlimitedBudget:    unlimited,
			MeasuredZeroBudget: zeroBudget,
			EvidenceRef:        capObs.EvidenceRef.Clone(),
		})
	}
	return nil
}

func (a *Adapter) mapOutcomes(
	out *self.CapabilityBuildInput,
	audience self.Audience,
	visibleCaps map[string]struct{},
	revIdx *adapterRevocationIndex,
) error {
	for _, rec := range a.outcomes {
		if !rec.Audience.Equal(audience) || rec.Revoked {
			continue
		}
		if !refVisibleToAudience(rec.EvidenceRef.ScopeRef, audience) {
			continue
		}
		if revIdx.hasDedup(rec.DedupKey) || revIdx.hasCohort(rec.CohortID) || revIdx.hasRef(rec.EvidenceRef) {
			continue
		}
		visibleCaps[rec.Key.Capability] = struct{}{}
		out.Receipts = append(out.Receipts, self.OutcomeReceipt{
			DedupKey:               rec.DedupKey,
			CohortID:               rec.CohortID,
			Key:                    rec.Key.Clone(),
			Disposition:            rec.Disposition,
			TerminalAt:             rec.TerminalAt.UTC(),
			ExpiresAt:              cloneTimePtr(rec.ExpiresAt),
			AssignmentContextMatch: cloneBoolPtr(rec.AssignmentContextMatch),
			SourceID:               rec.SourceID,
			SamplingWindow:         rec.SamplingWindow,
			Provenance:             rec.Provenance,
			Unit:                   rec.Unit,
			CostEstimate:           rec.CostEstimate.Clone(),
			LatencyEstimate:        rec.LatencyEstimate.Clone(),
			EvidenceRef:            rec.EvidenceRef,
			Limitations:            slices.Clone(rec.Limitations),
			Revoked:                false,
			AuthoritySignalKind:    rec.AuthoritySignalKind,
			ClaimedPermission:      rec.ClaimedPermission,
		})
	}
	return nil
}

func deriveCostDecimal(obs FabricaCapacityObservation, unit string) (*self.Decimal, error) {
	if obs.DirectCostEstimate != nil {
		return obs.DirectCostEstimate.Clone(), nil
	}
	if obs.CostModel == nil || obs.EstimatedDurationSec == 0 {
		return nil, nil
	}
	if obs.EstimatedDurationSec < 0 || obs.EstimatedCPUCores < 0 || obs.EstimatedMemoryGiB < 0 ||
		obs.CostModel.BasePerSec < 0 || obs.CostModel.CPUCorePerSec < 0 || obs.CostModel.MemoryGiBPerSec < 0 {
		return nil, self.NewError(self.DiagIncompatible, "negative Fabrica cost model input", self.ErrInvalid)
	}
	cpuCost, ok := safeMulInt64(obs.EstimatedCPUCores, obs.CostModel.CPUCorePerSec)
	if !ok {
		return nil, self.NewError(self.DiagIncompatible, "Fabrica CPU cost overflow", self.ErrInvalid)
	}
	memCost, ok := safeMulInt64(obs.EstimatedMemoryGiB, obs.CostModel.MemoryGiBPerSec)
	if !ok {
		return nil, self.NewError(self.DiagIncompatible, "Fabrica memory cost overflow", self.ErrInvalid)
	}
	perSec, ok := safeAddInt64(obs.CostModel.BasePerSec, cpuCost)
	if !ok {
		return nil, self.NewError(self.DiagIncompatible, "Fabrica per-sec cost overflow", self.ErrInvalid)
	}
	perSec, ok = safeAddInt64(perSec, memCost)
	if !ok {
		return nil, self.NewError(self.DiagIncompatible, "Fabrica per-sec cost overflow", self.ErrInvalid)
	}
	total, ok := safeMulInt64(perSec, obs.EstimatedDurationSec)
	if !ok {
		return nil, self.NewError(self.DiagIncompatible, "Fabrica total cost overflow", self.ErrInvalid)
	}
	return &self.Decimal{Value: total, Scale: 0, Unit: unit}, nil
}

func safeAddInt64(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, false
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}

func safeMulInt64(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	if a > 0 && b > 0 && a > math.MaxInt64/b {
		return 0, false
	}
	return a * b, true
}

func extractOwnerBudget(obs FabricaCapacityObservation, unit string) (rem *self.Decimal, lim *self.Decimal, unlimited bool, measuredZero bool) {
	if obs.Owner != "" {
		for _, ob := range obs.Owners {
			if ob.Owner == obs.Owner {
				if ob.Unlimited {
					return nil, nil, true, false
				}
				r := &self.Decimal{Value: ob.Remaining, Scale: 0, Unit: unit}
				l := &self.Decimal{Value: ob.Limit, Scale: 0, Unit: unit}
				return r, l, false, ob.Remaining <= 0
			}
		}
	}
	if obs.TotalBudget > 0 {
		remaining := obs.TotalBudget - obs.TotalSpent
		if remaining < 0 {
			remaining = 0
		}
		return &self.Decimal{Value: remaining, Scale: 0, Unit: unit},
			&self.Decimal{Value: obs.TotalBudget, Scale: 0, Unit: unit},
			false, remaining <= 0
	}
	return nil, nil, false, false
}

// OpenSnapshot implements self.SourceReader, returning one deterministic,
// audience-checked, immutable paged SnapshotCut over mapped capabilities.
func (a *Adapter) OpenSnapshot(ctx context.Context, audience self.Audience, sourceID string, limits self.Limits) (self.SnapshotCut, error) {
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	wantSrc := sourceID
	if wantSrc == "" {
		wantSrc = a.cfg.SourceID
	}
	if wantSrc != a.cfg.SourceID {
		return nil, self.NewError(self.DiagUnavailable, fmt.Sprintf("unknown capability source %q", sourceID), self.ErrNotFound)
	}
	buildIn, err := a.MapBuildInput(ctx, audience)
	if err != nil {
		return nil, err
	}
	canon, err := self.CanonicalJSON(self.CapabilitySnapshotRecord{Audience: &audience, BuildInput: &buildIn})
	if err != nil {
		return nil, err
	}
	ir := self.IngestedRecord{
		SourceID:   a.cfg.SourceID,
		Placement:  "local",
		Lineage:    "main",
		Role:       self.RolePrimary,
		RecordKey:  "cap-input-1",
		LogicalID:  "cap-input-1",
		Version:    1,
		Seq:        1,
		Status:     "open",
		BodyDigest: self.DigestBytes(canon),
		Body:       canon,
		Facets:     []self.FacetKind{self.FacetCapabilities},
	}
	recJSON, err := self.CanonicalJSON(ir)
	if err != nil {
		return nil, err
	}
	if limits.MaxSourceBytes > 0 && len(recJSON) > limits.MaxSourceBytes {
		return nil, self.NewError(self.DiagBudgetExceeded, fmt.Sprintf("capability snapshot %d bytes exceeds maxSourceBytes %d", len(recJSON), limits.MaxSourceBytes), self.ErrBudgetExceeded)
	}
	if limits.MaxBytes > 0 && len(recJSON) > limits.MaxBytes {
		return nil, self.NewError(self.DiagBudgetExceeded, fmt.Sprintf("capability snapshot %d bytes exceeds maxBytes %d", len(recJSON), limits.MaxBytes), self.ErrBudgetExceeded)
	}
	revIdx := a.collectAudienceRevocations(audience)
	cov := self.CoverageComplete
	hasAvailSource := false
	hasUnavailSource := false
	for _, inv := range a.inventories {
		if !inv.Audience.Equal(audience) || inv.Revoked {
			continue
		}
		if inv.SourceAvailable {
			hasAvailSource = true
		} else {
			hasUnavailSource = true
		}
	}
	for _, capObs := range a.capacities {
		if !capObs.Audience.Equal(audience) || capObs.Revoked {
			continue
		}
		if capObs.EvidenceRef != nil && (!refVisibleToAudience(capObs.EvidenceRef.ScopeRef, audience) || revIdx.hasRef(*capObs.EvidenceRef)) {
			continue
		}
		if capObs.SourceAvailable {
			hasAvailSource = true
		} else {
			hasUnavailSource = true
		}
	}
	if hasUnavailSource {
		if hasAvailSource {
			cov = self.CoveragePartial
		} else {
			cov = self.CoverageUnavailable
		}
	}
	pin := self.SourcePin{
		SourceID:  a.cfg.SourceID,
		Placement: "local",
		Lineage:   "main",
		Role:      self.RolePrimary,
		Schema:    "capability.snapshot/v1",
		Epoch:     "1",
		Boundary:  "epoch:1",
		Revision:  "rev:1",
		Digest:    self.DigestBytes(recJSON),
		Required:  false,
		Coverage:  cov,
	}
	return &snapshotCut{pin: pin, items: []json.RawMessage{recJSON}}, nil
}

func refVisibleToAudience(scopeRef string, aud self.Audience) bool {
	if scopeRef == "" {
		return true
	}
	return scopeRef == aud.PartitionKey() ||
		scopeRef == aud.SubjectID().Key() ||
		scopeRef == aud.SubjectID().String()
}

func allRefsVisibleToAudience(refs []self.Ref, aud self.Audience) bool {
	for _, r := range refs {
		if !refVisibleToAudience(r.ScopeRef, aud) {
			return false
		}
	}
	return true
}

type snapshotCut struct {
	pin   self.SourcePin
	items []json.RawMessage
}

func (c *snapshotCut) Pin() self.SourcePin { return c.pin }

func (c *snapshotCut) NextPage(ctx context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", false, self.NewError(self.DiagUnavailable, "capability snapshot page cancelled", err)
	}
	offset := 0
	if cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil || n < 0 {
			return nil, "", false, self.NewError(self.DiagIncompatible, fmt.Sprintf("invalid capability snapshot cursor %q", cursor), self.ErrInvalid)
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

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func cloneBoolPtr(b *bool) *bool {
	if b == nil {
		return nil
	}
	v := *b
	return &v
}

func cloneInventories(in []HostInventorySnapshot) []HostInventorySnapshot {
	if len(in) == 0 {
		return nil
	}
	out := make([]HostInventorySnapshot, len(in))
	for i, inv := range in {
		cp := inv
		cp.ObservedAt = inv.ObservedAt.UTC()
		cp.ExpiresAt = cloneTimePtr(inv.ExpiresAt)
		if len(inv.Capabilities) > 0 {
			cp.Capabilities = make([]HostToolEntry, len(inv.Capabilities))
			for j, ce := range inv.Capabilities {
				ce.ObservedAt = ce.ObservedAt.UTC()
				ce.ExpiresAt = cloneTimePtr(ce.ExpiresAt)
				ce.Appropriate = cloneBoolPtr(ce.Appropriate)
				ce.EvidenceRef = ce.EvidenceRef.Clone()
				cp.Capabilities[j] = ce
			}
		}
		if len(inv.Limitations) > 0 {
			cp.Limitations = make([]self.LimitationEntry, len(inv.Limitations))
			for j, l := range inv.Limitations {
				cp.Limitations[j] = l.Clone()
			}
		}
		if len(inv.Fallbacks) > 0 {
			cp.Fallbacks = make([]self.FallbackOption, len(inv.Fallbacks))
			for j, f := range inv.Fallbacks {
				cp.Fallbacks[j] = f.Clone()
			}
		}
		if len(inv.Dependencies) > 0 {
			cp.Dependencies = make([]self.CapabilityDependency, len(inv.Dependencies))
			for j, d := range inv.Dependencies {
				cp.Dependencies[j] = d.Clone()
			}
		}
		cp.AuthoritySignals = slices.Clone(inv.AuthoritySignals)
		out[i] = cp
	}
	return out
}

func cloneCapacities(in []FabricaCapacityObservation) []FabricaCapacityObservation {
	if len(in) == 0 {
		return nil
	}
	out := make([]FabricaCapacityObservation, len(in))
	for i, capObs := range in {
		cp := capObs
		cp.At = capObs.At.UTC()
		cp.ExpiresAt = cloneTimePtr(capObs.ExpiresAt)
		if len(capObs.Machines) > 0 {
			cp.Machines = make([]FabricaMachineStatus, len(capObs.Machines))
			for j, m := range capObs.Machines {
				if m.Labels != nil {
					lbl := make(map[string]string, len(m.Labels))
					for k, v := range m.Labels {
						lbl[k] = v
					}
					m.Labels = lbl
				}
				cp.Machines[j] = m
			}
		}
		cp.Owners = slices.Clone(capObs.Owners)
		if capObs.CostModel != nil {
			cm := *capObs.CostModel
			if capObs.CostModel.AccelPerUnitPerSec != nil {
				cm.AccelPerUnitPerSec = make(map[string]int64, len(capObs.CostModel.AccelPerUnitPerSec))
				for k, v := range capObs.CostModel.AccelPerUnitPerSec {
					cm.AccelPerUnitPerSec[k] = v
				}
			}
			cp.CostModel = &cm
		}
		cp.DirectCostEstimate = capObs.DirectCostEstimate.Clone()
		cp.LatencyEstimate = capObs.LatencyEstimate.Clone()
		cp.EvidenceRef = capObs.EvidenceRef.Clone()
		out[i] = cp
	}
	return out
}

func cloneOutcomes(in []EvalOutcomeRecord) []EvalOutcomeRecord {
	if len(in) == 0 {
		return nil
	}
	out := make([]EvalOutcomeRecord, len(in))
	for i, r := range in {
		cp := r
		cp.Key = r.Key.Clone()
		cp.TerminalAt = r.TerminalAt.UTC()
		cp.ExpiresAt = cloneTimePtr(r.ExpiresAt)
		cp.AssignmentContextMatch = cloneBoolPtr(r.AssignmentContextMatch)
		cp.CostEstimate = r.CostEstimate.Clone()
		cp.LatencyEstimate = r.LatencyEstimate.Clone()
		cp.Limitations = slices.Clone(r.Limitations)
		out[i] = cp
	}
	return out
}

func cloneEvalCohorts(in []EvalCohortRecord) []EvalCohortRecord {
	if len(in) == 0 {
		return nil
	}
	out := make([]EvalCohortRecord, len(in))
	for i, c := range in {
		out[i] = EvalCohortRecord{
			Audience:  c.Audience,
			Aggregate: c.Aggregate.Clone(),
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Aggregate.CohortID != out[j].Aggregate.CohortID {
			return out[i].Aggregate.CohortID < out[j].Aggregate.CohortID
		}
		return out[i].Audience.PartitionKey() < out[j].Audience.PartitionKey()
	})
	return out
}
