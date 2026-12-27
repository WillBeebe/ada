package tatrix

import (
	"maps"
	"slices"

	adptatrix "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/self"
	coretatrix "github.com/WillBeebe/ada/tatrix"
)

func cloneBoolPtr(b *bool) *bool {
	if b == nil {
		return nil
	}
	v := *b
	return &v
}

func cloneRevocations(in []self.RevocationRecord) []self.RevocationRecord {
	if len(in) == 0 {
		return nil
	}
	out := make([]self.RevocationRecord, len(in))
	for i, r := range in {
		out[i] = r.Clone()
	}
	return out
}

func cloneProposedStudies(in []self.ProposedStudySpec) []self.ProposedStudySpec {
	if len(in) == 0 {
		return nil
	}
	out := make([]self.ProposedStudySpec, len(in))
	for i, p := range in {
		out[i] = p.Clone()
	}
	return out
}

func cloneStandaloneReceipts(in []StandaloneReceipt) []StandaloneReceipt {
	if len(in) == 0 {
		return nil
	}
	out := make([]StandaloneReceipt, len(in))
	for i, sr := range in {
		cp := sr
		cp.ObservedAt = sr.ObservedAt.UTC()
		cp.Report = cloneReport(sr.Report)
		cp.Staging = cloneStaging(sr.Staging)
		cp.Portfolio = clonePortfolio(sr.Portfolio)
		cp.PreviousClaimRef = sr.PreviousClaimRef.Clone()
		cp.NextClaimRef = sr.NextClaimRef.Clone()
		cp.OwnerAdoptionRef = sr.OwnerAdoptionRef.Clone()
		cp.OwnerWithdrawalRef = sr.OwnerWithdrawalRef.Clone()
		if sr.Counts != nil {
			c := *sr.Counts
			cp.Counts = &c
		}
		cp.LabelRefs = slices.Clone(sr.LabelRefs)
		cp.NodeOwnerAdoptionRefs = maps.Clone(sr.NodeOwnerAdoptionRefs)
		cp.NodeOwnerWithdrawalRefs = maps.Clone(sr.NodeOwnerWithdrawalRefs)
		cp.NodePreviousClaimRefs = maps.Clone(sr.NodePreviousClaimRefs)
		cp.NodeNextClaimRefs = maps.Clone(sr.NodeNextClaimRefs)
		cp.NodeCounts = maps.Clone(sr.NodeCounts)
		cp.NodeHoldoutIDs = maps.Clone(sr.NodeHoldoutIDs)
		cp.NodeNarrowedScopes = maps.Clone(sr.NodeNarrowedScopes)
		out[i] = cp
	}
	return out
}

func cloneReport(in coretatrix.Report) coretatrix.Report {
	out := in
	if len(in.Entries) > 0 {
		out.Entries = make([]coretatrix.Entry, len(in.Entries))
		for i, e := range in.Entries {
			ec := e
			ec.Missing = slices.Clone(e.Missing)
			if e.Result != nil {
				rc := *e.Result
				if e.Result.ControlMetrics != nil {
					cm := *e.Result.ControlMetrics
					rc.ControlMetrics = &cm
				}
				if e.Result.TreatmentMetrics != nil {
					tm := *e.Result.TreatmentMetrics
					rc.TreatmentMetrics = &tm
				}
				if len(e.Result.Observations) > 0 {
					rc.Observations = make([]coretatrix.JobObservation, len(e.Result.Observations))
					for j, obs := range e.Result.Observations {
						obs.MissingTelemetry = slices.Clone(obs.MissingTelemetry)
						rc.Observations[j] = obs
					}
				}
				ec.Result = &rc
			}
			out.Entries[i] = ec
		}
	}
	if in.Ledger != nil {
		lc := *in.Ledger
		if len(in.Ledger.Rows) > 0 {
			lc.Rows = make([]coretatrix.LedgerRow, len(in.Ledger.Rows))
			for i, row := range in.Ledger.Rows {
				row.Parents = slices.Clone(row.Parents)
				lc.Rows[i] = row
			}
		}
		out.Ledger = &lc
	}
	if len(in.LiveTree) > 0 {
		out.LiveTree = make([]coretatrix.TreeNode, len(in.LiveTree))
		for i, tn := range in.LiveTree {
			tn.Parents = slices.Clone(tn.Parents)
			tn.Children = slices.Clone(tn.Children)
			out.LiveTree[i] = tn
		}
	}
	if in.Portfolio != nil {
		pc := *in.Portfolio
		out.Portfolio = &pc
	}
	return out
}

func cloneStaging(in *coretatrix.StagingIndex) *coretatrix.StagingIndex {
	if in == nil {
		return nil
	}
	cp := *in
	cp.ActivePins = slices.Clone(in.ActivePins)
	cp.StaleNodes = maps.Clone(in.StaleNodes)
	cp.RolledBackPins = maps.Clone(in.RolledBackPins)
	if in.Pins != nil {
		cp.Pins = make(map[string]coretatrix.CandidatePin, len(in.Pins))
		for k, p := range in.Pins {
			p.Features = slices.Clone(p.Features)
			p.CombinedFromPins = slices.Clone(p.CombinedFromPins)
			cp.Pins[k] = p
		}
	}
	return &cp
}

func clonePortfolio(in *coretatrix.PortfolioState) *coretatrix.PortfolioState {
	if in == nil {
		return nil
	}
	cp := *in
	cp.UpdatedAt = in.UpdatedAt.UTC()
	if len(in.Shards) > 0 {
		cp.Shards = make([]coretatrix.ShardEntry, len(in.Shards))
		for i, s := range in.Shards {
			s.ActiveNodeIDs = slices.Clone(s.ActiveNodeIDs)
			cp.Shards[i] = s
		}
	}
	cp.RecentLaunches = slices.Clone(in.RecentLaunches)
	cp.FlagBindings = maps.Clone(in.FlagBindings)
	return &cp
}

func cloneManagedCohorts(in []ManagedCohortRecord) []ManagedCohortRecord {
	if len(in) == 0 {
		return nil
	}
	out := make([]ManagedCohortRecord, len(in))
	for i, mc := range in {
		cp := mc
		cp.ObservedAt = mc.ObservedAt.UTC()
		cp.Record = cloneManagedRecord(mc.Record)
		cp.Status = cloneExperimentStatus(mc.Status)
		cp.PreviousClaimRef = mc.PreviousClaimRef.Clone()
		cp.NextClaimRef = mc.NextClaimRef.Clone()
		cp.OwnerAdoptionRef = mc.OwnerAdoptionRef.Clone()
		cp.OwnerWithdrawalRef = mc.OwnerWithdrawalRef.Clone()
		if mc.Counts != nil {
			c := *mc.Counts
			cp.Counts = &c
		}
		cp.LabelRefs = slices.Clone(mc.LabelRefs)
		out[i] = cp
	}
	return out
}

func cloneManagedRecord(in adptatrix.ManagedRolloutRecord) adptatrix.ManagedRolloutRecord {
	out := in
	out.UpdatedAt = in.UpdatedAt.UTC()
	out.RampSteps = slices.Clone(in.RampSteps)
	out.InvalidatedChildren = slices.Clone(in.InvalidatedChildren)
	if in.Receipts != nil {
		out.Receipts = make(map[string]adptatrix.StageConfirmation, len(in.Receipts))
		for k, v := range in.Receipts {
			v.ObservedPcts = slices.Clone(v.ObservedPcts)
			v.ConfirmedAt = v.ConfirmedAt.UTC()
			out.Receipts[k] = v
		}
	}
	return out
}

func cloneExperimentStatus(in *adptatrix.ExperimentStatusResponse) *adptatrix.ExperimentStatusResponse {
	if in == nil {
		return nil
	}
	cp := *in
	if in.Experiment != nil {
		ec := *in.Experiment
		ec.Config.RequireApprovalForGraduate = cloneBoolPtr(in.Experiment.Config.RequireApprovalForGraduate)
		ec.Config.RampSteps = slices.Clone(in.Experiment.Config.RampSteps)
		cp.Experiment = &ec
	}
	if in.Evaluation != nil {
		ev := *in.Evaluation
		ev.GuardrailBreaches = slices.Clone(in.Evaluation.GuardrailBreaches)
		cp.Evaluation = &ev
	}
	cp.Transitions = slices.Clone(in.Transitions)
	if in.Policy != nil {
		pol := *in.Policy
		pol.RolloutStages = maps.Clone(in.Policy.RolloutStages)
		cp.Policy = &pol
	}
	return &cp
}
