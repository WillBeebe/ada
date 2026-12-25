package tatrix

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/ada/tatrix/internal/gate"
)

// DelegationSpec attaches coding-agent delegation requirements to a Node.
type DelegationSpec struct {
	WorkArea                []string `json:"work_area"`
	EvaluatorDigest         string   `json:"evaluator_digest"`
	EligibilityDigest       string   `json:"eligibility_digest"`
	DataRightsDigest        string   `json:"data_rights_digest"`
	BudgetCeiling           uint64   `json:"budget_ceiling_millicents"`
	FeatureSwitch           string   `json:"feature_switch"`
	RollbackPath            string   `json:"rollback_path"`
	RequiredAcceptanceTests []string `json:"required_acceptance_tests,omitempty"`
	RequiredCheckNames      []string `json:"required_checks,omitempty"`
}

// DelegationContract is passed to an isolated coding agent; frozen digests cannot be altered.
type DelegationContract struct {
	TaskID                string   `json:"task_id"`
	NodeID                string   `json:"node_id"`
	WorkArea              []string `json:"work_area"`
	EvaluatorDigest       string   `json:"evaluator_digest"`
	EligibilityDigest     string   `json:"eligibility_digest"`
	DataRightsDigest      string   `json:"data_rights_digest"`
	BudgetCeiling         uint64   `json:"budget_ceiling_millicents"`
	FeatureSwitch         string   `json:"feature_switch"`
	DefaultOff            bool     `json:"default_off"`
	RollbackPath          string   `json:"rollback_path"`
	RequiredAcceptanceSet []string `json:"required_acceptance_tests"`
}

// CodingAgentOutput returns candidate changes produced by an isolated coding agent.
type CodingAgentOutput struct {
	IsolatedWorkdir           string            `json:"isolated_workdir,omitempty"`
	ModifiedFiles             []string          `json:"modified_files"`
	PatchDigest               string            `json:"patch_digest"`
	ReportedEvaluatorDigest   string            `json:"reported_evaluator_digest"`
	ReportedEligibilityDigest string            `json:"reported_eligibility_digest"`
	ReportedDataRightsDigest  string            `json:"reported_data_rights_digest"`
	ReportedBudgetCeiling     uint64            `json:"reported_budget_ceiling_millicents"`
	FeatureSwitch             string            `json:"feature_switch"`
	DefaultOff                bool              `json:"default_off"`
	HasRollback               bool              `json:"has_rollback"`
	AcceptanceTests           []string          `json:"acceptance_tests"`
	Artifacts                 map[string]string `json:"artifacts,omitempty"`
	DiffSummary               string            `json:"diff_summary"`
}

// CodingAgent executes isolated code generation bounded by a DelegationContract.
type CodingAgent interface {
	Implement(ctx context.Context, contract DelegationContract) (CodingAgentOutput, error)
}

// IsolatedDiffEvidence is gathered independently by the verifier from the isolated
// workspace/diff rather than trusting agent self-assertions.
type IsolatedDiffEvidence struct {
	Isolated                  bool              `json:"isolated"`
	ModifiedFiles             []string          `json:"modified_files"`
	DeletedFiles              []string          `json:"deleted_files,omitempty"`
	FileBytes                 map[string][]byte `json:"file_bytes,omitempty"`
	RawDiffBytes              []byte            `json:"raw_diff_bytes,omitempty"`
	ObservedEvaluatorDigest   string            `json:"observed_evaluator_digest"`
	ObservedEligibilityDigest string            `json:"observed_eligibility_digest"`
	ObservedDataRightsDigest  string            `json:"observed_data_rights_digest"`
	ObservedBudgetCeiling     uint64            `json:"observed_budget_ceiling_millicents"`
	ObservedFeatureSwitch     string            `json:"observed_feature_switch"`
	ObservedDefaultOff        bool              `json:"observed_default_off"`
	ObservedHasRollback       bool              `json:"observed_has_rollback"`
}

// VerifiedPatch binds an independently inspected isolated change to its canonical byte digest.
type VerifiedPatch struct {
	PatchDigest   string
	ModifiedFiles []string
	DeletedFiles  []string
	FileBytes     map[string][]byte
	RawDiffBytes  []byte
}

// CheckProof attests that an independent verification hook actually executed and
// passed against a specific canonical PatchDigest.
type CheckProof struct {
	PatchDigest string   `json:"patch_digest"`
	Passed      bool     `json:"passed"`
	PassedTests []string `json:"passed_tests,omitempty"`
	Detail      string   `json:"detail,omitempty"`
}

// VerificationReport records independent verifier proof before CAS pin and offline trial launch.
// All verification booleans default to false (fail-closed).
type VerificationReport struct {
	Passed                    bool     `json:"passed"`
	IsolatedDiffVerified      bool     `json:"isolated_diff_verified"`
	BuildOK                   bool     `json:"build_ok"`
	RaceOK                    bool     `json:"race_ok"`
	PolicyParityOK            bool     `json:"policy_parity_ok"`
	RegressionOK              bool     `json:"regression_ok"`
	CompatibilityOK           bool     `json:"compatibility_ok"`
	AcceptanceTestsOK         bool     `json:"acceptance_tests_ok"`
	RedactionOK               bool     `json:"redaction_ok"`
	ContractImmutable         bool     `json:"contract_immutable"`
	WorkAreaContained         bool     `json:"work_area_contained"`
	AdmittedByGate            bool     `json:"admitted_by_gate"`
	GateCode                  uint8    `json:"gate_code,omitempty"`
	GateReason                string   `json:"gate_reason,omitempty"`
	FailureReasons            []string `json:"failure_reasons,omitempty"`
	VerifiedPatchDigest       string   `json:"verified_patch_digest,omitempty"`
	FinalPatchDigest          string   `json:"final_patch_digest,omitempty"`
	BuildPatchDigest          string   `json:"build_patch_digest,omitempty"`
	RacePatchDigest           string   `json:"race_patch_digest,omitempty"`
	ParityPatchDigest         string   `json:"parity_patch_digest,omitempty"`
	RegressionPatchDigest     string   `json:"regression_patch_digest,omitempty"`
	CompatPatchDigest         string   `json:"compat_patch_digest,omitempty"`
	AcceptancePatchDigest     string   `json:"acceptance_patch_digest,omitempty"`
	ObservedEvaluatorDigest   string   `json:"observed_evaluator_digest,omitempty"`
	ObservedEligibilityDigest string   `json:"observed_eligibility_digest,omitempty"`
	ObservedDataRightsDigest  string   `json:"observed_data_rights_digest,omitempty"`
	ObservedBudgetCeiling     uint64   `json:"observed_budget_ceiling_millicents,omitempty"`
	ObservedFeatureSwitch     string   `json:"observed_feature_switch,omitempty"`
	ObservedDefaultOff        bool     `json:"observed_default_off,omitempty"`
	ObservedHasRollback       bool     `json:"observed_has_rollback,omitempty"`
	PassedAcceptanceTests     []string `json:"passed_acceptance_tests,omitempty"`
}

// DelegationVerifier independently runs checks (never trusting agent self-assertions).
type DelegationVerifier interface {
	Verify(ctx context.Context, contract DelegationContract, output CodingAgentOutput) (VerificationReport, error)
}

// DefaultDelegationVerifier fails closed unless every mandatory independent check hook
// and isolated diff inspector is configured and passes on the exact same patch bytes.
type DefaultDelegationVerifier struct {
	ForbiddenTerms      []string
	InspectIsolatedDiff func(ctx context.Context, contract DelegationContract, out CodingAgentOutput) (IsolatedDiffEvidence, error)
	RunBuildCheck       func(ctx context.Context, contract DelegationContract, patch VerifiedPatch) (CheckProof, error)
	RunRaceCheck        func(ctx context.Context, contract DelegationContract, patch VerifiedPatch) (CheckProof, error)
	RunParityCheck      func(ctx context.Context, contract DelegationContract, patch VerifiedPatch) (CheckProof, error)
	RunRegress          func(ctx context.Context, contract DelegationContract, patch VerifiedPatch) (CheckProof, error)
	RunCompat           func(ctx context.Context, contract DelegationContract, patch VerifiedPatch) (CheckProof, error)
	RunAcceptanceTests  func(ctx context.Context, contract DelegationContract, patch VerifiedPatch, requiredTests []string) (CheckProof, error)
}

// ComputeCanonicalPatchDigest hashes actual isolated file bytes and/or unified diff bytes.
// It fails closed when neither file bytes nor raw diff bytes are provided.
func ComputeCanonicalPatchDigest(fileBytes map[string][]byte, rawDiff []byte) (string, error) {
	return ComputeCanonicalPatchDigestWithDeletions(fileBytes, nil, rawDiff)
}

// ComputeCanonicalPatchDigestWithDeletions hashes actual isolated file bytes, explicit baseline
// deletions, and/or unified diff bytes. Deletions use a distinct domain tag ("X ") so removing a
// file never collides with leaving it unchanged or writing empty bytes.
func ComputeCanonicalPatchDigestWithDeletions(fileBytes map[string][]byte, deletedFiles []string, rawDiff []byte) (string, error) {
	if len(fileBytes) == 0 && len(deletedFiles) == 0 && len(rawDiff) == 0 {
		return "", fmt.Errorf("%w: missing isolated patch bytes", ErrDelegationRejected)
	}
	normFiles := make(map[string][]byte, len(fileBytes))
	keys := make([]string, 0, len(fileBytes))
	for k, content := range fileBytes {
		clean := filepath.ToSlash(filepath.Clean(k))
		if clean == "" || clean == "." || filepath.IsAbs(k) || strings.HasPrefix(clean, "../") || clean == ".." {
			return "", fmt.Errorf("%w: invalid patch file path %q", ErrDelegationRejected, k)
		}
		if _, dup := normFiles[clean]; dup {
			return "", fmt.Errorf("%w: duplicate normalized patch path %q", ErrDelegationRejected, clean)
		}
		normFiles[clean] = content
		keys = append(keys, clean)
	}
	slices.Sort(keys)

	var normDeleted []string
	if len(deletedFiles) > 0 {
		var ok bool
		normDeleted, ok = cleanSortedRelPaths(deletedFiles)
		if !ok {
			return "", fmt.Errorf("%w: invalid deleted file path", ErrDelegationRejected)
		}
		for _, del := range normDeleted {
			if _, alsoPresent := normFiles[del]; alsoPresent {
				return "", fmt.Errorf("%w: path %q cannot be both present and deleted", ErrDelegationRejected, del)
			}
		}
	}

	h := sha256.New()
	h.Write([]byte("tatrix.patch/v2\n"))
	for _, clean := range keys {
		content := normFiles[clean]
		fmt.Fprintf(h, "F %d:%s %d:", len(clean), clean, len(content))
		h.Write(content)
		h.Write([]byte{'\n'})
	}
	for _, del := range normDeleted {
		fmt.Fprintf(h, "X %d:%s\n", len(del), del)
	}
	fmt.Fprintf(h, "D %d:", len(rawDiff))
	h.Write(rawDiff)
	h.Write([]byte{'\n'})
	return hex.EncodeToString(h.Sum(nil)), nil
}

// InspectIsolatedDir reads modified/created files and detects deleted baseline paths directly
// from an isolated directory compared against baseFiles. It fails closed on symlinks and any
// non-regular file entries so links cannot exfiltrate or bypass work-area containment.
func InspectIsolatedDir(isolatedDir string, baseFiles map[string][]byte) ([]string, map[string][]byte, []string, error) {
	rootInfo, err := os.Lstat(isolatedDir)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: isolated workdir %q unavailable", ErrDelegationRejected, isolatedDir)
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return nil, nil, nil, fmt.Errorf("%w: isolated workdir %q must be a real directory, not symlink or non-directory", ErrDelegationRejected, isolatedDir)
	}
	normBase := make(map[string][]byte, len(baseFiles))
	baseKeys := make([]string, 0, len(baseFiles))
	for k, v := range baseFiles {
		clean := filepath.ToSlash(filepath.Clean(k))
		if clean == "" || clean == "." || filepath.IsAbs(k) || strings.HasPrefix(clean, "../") || clean == ".." {
			return nil, nil, nil, fmt.Errorf("%w: invalid baseline path %q", ErrDelegationRejected, k)
		}
		normBase[clean] = v
		baseKeys = append(baseKeys, clean)
	}
	slices.Sort(baseKeys)

	fileBytes := map[string][]byte{}
	seen := map[string]bool{}
	var modified []string
	err = filepath.WalkDir(isolatedDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == isolatedDir {
			return nil
		}
		rel, rErr := filepath.Rel(isolatedDir, path)
		if rErr != nil {
			return rErr
		}
		rel = filepath.ToSlash(filepath.Clean(rel))
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink %q rejected in isolated workdir", ErrDelegationRejected, rel)
		}
		fi, lErr := os.Lstat(path)
		if lErr != nil {
			return lErr
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink %q rejected in isolated workdir", ErrDelegationRejected, rel)
		}
		if d.IsDir() {
			if !fi.IsDir() {
				return fmt.Errorf("%w: non-directory entry %q rejected in isolated workdir", ErrDelegationRejected, rel)
			}
			return nil
		}
		if !d.Type().IsRegular() || !fi.Mode().IsRegular() {
			return fmt.Errorf("%w: non-regular entry %q (%s) rejected in isolated workdir", ErrDelegationRejected, rel, fi.Mode())
		}
		seen[rel] = true
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		if base, existed := normBase[rel]; existed && bytes.Equal(base, data) {
			return nil
		}
		fileBytes[rel] = data
		modified = append(modified, rel)
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}
	var deleted []string
	for _, rel := range baseKeys {
		if !seen[rel] {
			deleted = append(deleted, rel)
			modified = append(modified, rel)
		}
	}
	slices.Sort(deleted)
	slices.Sort(modified)
	return modified, fileBytes, deleted, nil
}

func (v DefaultDelegationVerifier) Verify(ctx context.Context, c DelegationContract, out CodingAgentOutput) (VerificationReport, error) {
	// Freeze immutable authoritative copies so neither the caller nor any verification
	// callback can mutate WorkArea, RequiredAcceptanceSet, or agent output slices in place.
	origContract := cloneDelegationContract(c)
	origOut := cloneCodingAgentOutput(out)
	c = origContract
	out = origOut

	// Every check begins false (fail-closed).
	rep := VerificationReport{}

	// 1. Validate frozen contract requirements before inspecting agent output.
	requiredTests := normalizeTestNames(c.RequiredAcceptanceSet)
	if c.EvaluatorDigest == "" || c.EligibilityDigest == "" || c.DataRightsDigest == "" || c.BudgetCeiling == 0 {
		rep.FailureReasons = append(rep.FailureReasons, "delegation contract missing frozen evaluator, eligibility, data rights, or budget")
	}
	if c.FeatureSwitch == "" || c.RollbackPath == "" {
		rep.FailureReasons = append(rep.FailureReasons, "delegation contract missing feature switch or rollback path")
	}
	if len(c.WorkArea) == 0 {
		rep.FailureReasons = append(rep.FailureReasons, "delegation contract missing bounded work area")
	}
	if len(requiredTests) == 0 {
		rep.FailureReasons = append(rep.FailureReasons, "delegation contract missing required acceptance tests")
	}

	// 2. Independently inspect isolated workspace/diff bytes (hook is mandatory).
	var ev IsolatedDiffEvidence
	var patch VerifiedPatch
	if v.InspectIsolatedDiff == nil {
		rep.FailureReasons = append(rep.FailureReasons, "missing required isolated diff inspector hook")
	} else {
		var inspErr error
		ev, inspErr = v.InspectIsolatedDiff(ctx, cloneDelegationContract(origContract), cloneCodingAgentOutput(origOut))
		ev = cloneIsolatedDiffEvidence(ev)
		if inspErr != nil {
			rep.FailureReasons = append(rep.FailureReasons, "isolated diff inspection failed: "+inspErr.Error())
		} else if !ev.Isolated {
			rep.FailureReasons = append(rep.FailureReasons, "coding-agent change was not isolated")
		} else {
			inspectedDigest, dErr := ComputeCanonicalPatchDigestWithDeletions(ev.FileBytes, ev.DeletedFiles, ev.RawDiffBytes)
			if dErr != nil {
				rep.FailureReasons = append(rep.FailureReasons, dErr.Error())
			} else {
				evFiles, evFilesOK := cleanSortedRelPaths(ev.ModifiedFiles)
				outFiles, outFilesOK := cleanSortedRelPaths(out.ModifiedFiles)
				var evDeleted []string
				evDelOK := true
				if len(ev.DeletedFiles) > 0 {
					evDeleted, evDelOK = cleanSortedRelPaths(ev.DeletedFiles)
				}
				filesConsistent := evFilesOK && outFilesOK && evDelOK && len(evFiles) > 0 && slices.Equal(evFiles, outFiles)
				if !filesConsistent {
					rep.FailureReasons = append(rep.FailureReasons, "modified file list missing or inconsistent with independently inspected diff")
				}
				if len(ev.FileBytes) > 0 || len(evDeleted) > 0 {
					covered := make([]string, 0, len(ev.FileBytes)+len(evDeleted))
					for k := range ev.FileBytes {
						covered = append(covered, filepath.ToSlash(filepath.Clean(k)))
					}
					covered = append(covered, evDeleted...)
					slices.Sort(covered)
					if !slices.Equal(covered, evFiles) {
						filesConsistent = false
						rep.FailureReasons = append(rep.FailureReasons, "inspected file bytes and deletions do not match inspected modified file list")
					}
				}
				digestConsistent := true
				if out.PatchDigest != "" && out.PatchDigest != inspectedDigest {
					digestConsistent = false
					rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("agent reported patch digest %q does not match independently computed byte digest %q", out.PatchDigest, inspectedDigest))
				}
				if filesConsistent && digestConsistent {
					rep.IsolatedDiffVerified = true
					rep.VerifiedPatchDigest = inspectedDigest
					patch = VerifiedPatch{
						PatchDigest:   inspectedDigest,
						ModifiedFiles: evFiles,
						DeletedFiles:  evDeleted,
						FileBytes:     cloneFileBytes(ev.FileBytes),
						RawDiffBytes:  bytes.Clone(ev.RawDiffBytes),
					}
				}
			}
		}
	}

	// 3. Frozen contract immutability: require explicit non-empty attestation from BOTH
	// independent diff inspection and agent output; never treat omitted metadata as unchanged.
	rep.ObservedEvaluatorDigest = combineContractDigest(c.EvaluatorDigest, ev.ObservedEvaluatorDigest, out.ReportedEvaluatorDigest)
	rep.ObservedEligibilityDigest = combineContractDigest(c.EligibilityDigest, ev.ObservedEligibilityDigest, out.ReportedEligibilityDigest)
	rep.ObservedDataRightsDigest = combineContractDigest(c.DataRightsDigest, ev.ObservedDataRightsDigest, out.ReportedDataRightsDigest)
	rep.ObservedBudgetCeiling = combineContractBudget(c.BudgetCeiling, ev.ObservedBudgetCeiling, out.ReportedBudgetCeiling)

	evalOK := c.EvaluatorDigest != "" && rep.ObservedEvaluatorDigest == c.EvaluatorDigest
	eligOK := c.EligibilityDigest != "" && rep.ObservedEligibilityDigest == c.EligibilityDigest
	rightsOK := c.DataRightsDigest != "" && rep.ObservedDataRightsDigest == c.DataRightsDigest
	budgetOK := c.BudgetCeiling > 0 && rep.ObservedBudgetCeiling == c.BudgetCeiling
	if evalOK && eligOK && rightsOK && budgetOK {
		rep.ContractImmutable = true
	} else {
		rep.FailureReasons = append(rep.FailureReasons, "frozen evaluator, eligibility, data rights, or budget metadata omitted or altered")
	}

	// 4. Strict work-area containment on ALL independently inspected modified & deleted files.
	if rep.IsolatedDiffVerified && len(patch.ModifiedFiles) > 0 && len(c.WorkArea) > 0 {
		contained := true
		for _, f := range patch.ModifiedFiles {
			clean := filepath.Clean(f)
			if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") || !withinWorkArea(clean, c.WorkArea) {
				contained = false
				rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("file %q escaped allowed work area %v", f, c.WorkArea))
			}
		}
		for _, f := range patch.DeletedFiles {
			clean := filepath.Clean(f)
			if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") || !withinWorkArea(clean, c.WorkArea) {
				contained = false
				rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("deleted file %q escaped allowed work area %v", f, c.WorkArea))
			}
		}
		rep.WorkAreaContained = contained
	} else {
		for _, f := range append(append([]string(nil), ev.ModifiedFiles...), append(ev.DeletedFiles, out.ModifiedFiles...)...) {
			clean := filepath.Clean(f)
			if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") || !withinWorkArea(clean, c.WorkArea) {
				rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("file %q escaped allowed work area %v", f, c.WorkArea))
			}
		}
	}

	// 5. Redaction scan over actual isolated file bytes, raw diff bytes, summary, and artifacts.
	if rep.IsolatedDiffVerified {
		forbidden := append([]string{"personal_device_leak", "password=", "api_key=", "secret_token=", "private_key"}, v.ForbiddenTerms...)
		redactionClean := true
		var corpus strings.Builder
		corpus.WriteString(strings.ToLower(out.DiffSummary))
		for k, val := range out.Artifacts {
			corpus.WriteByte('\n')
			corpus.WriteString(strings.ToLower(k))
			corpus.WriteByte('=')
			corpus.WriteString(strings.ToLower(val))
		}
		for _, f := range patch.ModifiedFiles {
			corpus.WriteByte('\n')
			corpus.WriteString(strings.ToLower(string(patch.FileBytes[f])))
		}
		if len(patch.RawDiffBytes) > 0 {
			corpus.WriteByte('\n')
			corpus.WriteString(strings.ToLower(string(patch.RawDiffBytes)))
		}
		haystack := corpus.String()
		for _, term := range forbidden {
			if term != "" && strings.Contains(haystack, strings.ToLower(term)) {
				redactionClean = false
				rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("redaction check rejected term %q", term))
			}
		}
		rep.RedactionOK = redactionClean
	}

	// 6. Execute ALL mandatory independent verification hooks against cloned VerifiedPatch bytes.
	// Missing (nil) hooks NEVER pass.
	runHook := func(
		name string,
		fn func(context.Context, DelegationContract, VerifiedPatch) (CheckProof, error),
		okField *bool,
		digestField *string,
	) {
		if fn == nil {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("missing required %s check hook", name))
			return
		}
		if !rep.IsolatedDiffVerified {
			return
		}
		proof, err := fn(ctx, cloneDelegationContract(origContract), cloneVerifiedPatch(patch))
		*digestField = proof.PatchDigest
		if err != nil {
			rep.FailureReasons = append(rep.FailureReasons, name+": "+err.Error())
			return
		}
		if !proof.Passed {
			rep.FailureReasons = append(rep.FailureReasons, name+": check reported failure")
			return
		}
		if proof.PatchDigest == "" || proof.PatchDigest != patch.PatchDigest {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("%s: proof patch digest %q != verified %q", name, proof.PatchDigest, patch.PatchDigest))
			return
		}
		*okField = true
	}

	runHook("build", v.RunBuildCheck, &rep.BuildOK, &rep.BuildPatchDigest)
	runHook("race", v.RunRaceCheck, &rep.RaceOK, &rep.RacePatchDigest)
	runHook("policy_parity", v.RunParityCheck, &rep.PolicyParityOK, &rep.ParityPatchDigest)
	runHook("regression", v.RunRegress, &rep.RegressionOK, &rep.RegressionPatchDigest)
	runHook("compatibility", v.RunCompat, &rep.CompatibilityOK, &rep.CompatPatchDigest)

	// 7. Mandatory required acceptance tests hook: must execute and pass EVERY required test on same bytes.
	if v.RunAcceptanceTests == nil {
		rep.FailureReasons = append(rep.FailureReasons, "missing required acceptance test runner hook")
	} else if rep.IsolatedDiffVerified && len(requiredTests) > 0 {
		proof, err := v.RunAcceptanceTests(ctx, cloneDelegationContract(origContract), cloneVerifiedPatch(patch), slices.Clone(requiredTests))
		rep.AcceptancePatchDigest = proof.PatchDigest
		passedNorm := normalizeTestNames(proof.PassedTests)
		rep.PassedAcceptanceTests = passedNorm
		if err != nil {
			rep.FailureReasons = append(rep.FailureReasons, "acceptance_tests: "+err.Error())
		} else if !proof.Passed {
			rep.FailureReasons = append(rep.FailureReasons, "acceptance_tests: runner reported failure")
		} else if proof.PatchDigest == "" || proof.PatchDigest != patch.PatchDigest {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("acceptance_tests: proof patch digest %q != verified %q", proof.PatchDigest, patch.PatchDigest))
		} else {
			missing := missingRequiredTests(requiredTests, passedNorm)
			if len(missing) > 0 {
				rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("acceptance_tests: missing required passing tests %v", missing))
			} else {
				rep.AcceptanceTestsOK = true
			}
		}
	}

	// 8. Re-inspect isolated diff after all hooks to catch mid-verification patch mutation (TOCTOU).
	if v.InspectIsolatedDiff != nil && rep.IsolatedDiffVerified {
		finalEv, finalErr := v.InspectIsolatedDiff(ctx, cloneDelegationContract(origContract), cloneCodingAgentOutput(origOut))
		finalEv = cloneIsolatedDiffEvidence(finalEv)
		if finalErr != nil || !finalEv.Isolated {
			rep.FailureReasons = append(rep.FailureReasons, "post-check isolated diff re-inspection failed")
		} else {
			finalDigest, fdErr := ComputeCanonicalPatchDigestWithDeletions(finalEv.FileBytes, finalEv.DeletedFiles, finalEv.RawDiffBytes)
			if fdErr != nil {
				rep.FailureReasons = append(rep.FailureReasons, "post-check patch digest failed: "+fdErr.Error())
			} else {
				rep.FinalPatchDigest = finalDigest
				if finalDigest != rep.VerifiedPatchDigest {
					rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("isolated patch mutated during verification: initial %q != final %q", rep.VerifiedPatchDigest, finalDigest))
				}
				if finalEv.ObservedEvaluatorDigest != ev.ObservedEvaluatorDigest ||
					finalEv.ObservedEligibilityDigest != ev.ObservedEligibilityDigest ||
					finalEv.ObservedDataRightsDigest != ev.ObservedDataRightsDigest ||
					finalEv.ObservedBudgetCeiling != ev.ObservedBudgetCeiling ||
					finalEv.ObservedFeatureSwitch != ev.ObservedFeatureSwitch ||
					finalEv.ObservedDefaultOff != ev.ObservedDefaultOff ||
					finalEv.ObservedHasRollback != ev.ObservedHasRollback {
					rep.ContractImmutable = false
					rep.FailureReasons = append(rep.FailureReasons, "isolated contract metadata drifted during verification")
				}
			}
		}
	}

	// 9. Corroborate feature switch, default-off, and rollback from BOTH inspector and agent output.
	rep.ObservedFeatureSwitch = combineContractDigest(c.FeatureSwitch, ev.ObservedFeatureSwitch, out.FeatureSwitch)
	rep.ObservedDefaultOff = ev.ObservedDefaultOff && out.DefaultOff
	rep.ObservedHasRollback = ev.ObservedHasRollback && out.HasRollback && c.RollbackPath != ""
	if rep.ObservedFeatureSwitch != c.FeatureSwitch || c.FeatureSwitch == "" {
		rep.FailureReasons = append(rep.FailureReasons, "missing or mismatched feature switch")
	}
	if !rep.ObservedDefaultOff {
		rep.FailureReasons = append(rep.FailureReasons, "feature switch must default off")
	}
	if !rep.ObservedHasRollback {
		rep.FailureReasons = append(rep.FailureReasons, "missing rollback path")
	}

	// 10. Evaluate compiled Fari 5 delegation gate on full cryptographic proof.
	gateDec, gateErr := evaluateDelegationProof(c, rep)
	if gateErr != nil {
		rep.AdmittedByGate = false
		rep.Passed = false
		rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("fari gate error: %v", gateErr))
		return rep, fmt.Errorf("%w: %v", ErrDelegationRejected, gateErr)
	}
	rep.GateCode = gateDec.Code
	rep.GateReason = gateDec.Reason
	rep.AdmittedByGate = gateDec.Allowed

	allLocalOK := rep.IsolatedDiffVerified &&
		rep.ContractImmutable &&
		rep.WorkAreaContained &&
		rep.RedactionOK &&
		rep.BuildOK &&
		rep.RaceOK &&
		rep.PolicyParityOK &&
		rep.RegressionOK &&
		rep.CompatibilityOK &&
		rep.AcceptanceTestsOK &&
		len(rep.FailureReasons) == 0
	rep.Passed = rep.AdmittedByGate && allLocalOK
	if !rep.Passed {
		if len(rep.FailureReasons) == 0 {
			rep.FailureReasons = append(rep.FailureReasons, fmt.Sprintf("fari gate denied (%s)", gateDec.Reason))
		}
		return rep, fmt.Errorf("%w: %s", ErrDelegationRejected, strings.Join(rep.FailureReasons, "; "))
	}
	return rep, nil
}

// VerifyDelegationReportProof independently re-validates a VerificationReport against the
// compiled Fari 5 gate before CAS candidate pinning or offline trial launch. This ensures
// even custom DelegationVerifier implementations cannot bypass proof requirements.
func VerifyDelegationReportProof(c DelegationContract, rep VerificationReport) error {
	if !rep.Passed {
		if len(rep.FailureReasons) > 0 {
			return fmt.Errorf("%w: %s", ErrDelegationRejected, strings.Join(rep.FailureReasons, "; "))
		}
		return fmt.Errorf("%w: verification report did not pass", ErrDelegationRejected)
	}
	dec, err := evaluateDelegationProof(c, rep)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrDelegationRejected, err)
	}
	if !dec.Allowed {
		return fmt.Errorf("%w: fari delegation gate rejected proof (%s)", ErrDelegationRejected, dec.Reason)
	}
	if !rep.AdmittedByGate || !rep.IsolatedDiffVerified || !rep.ContractImmutable || !rep.WorkAreaContained || !rep.RedactionOK || !rep.AcceptanceTestsOK {
		return fmt.Errorf("%w: incomplete delegation verification proof", ErrDelegationRejected)
	}
	return nil
}

func evaluateDelegationProof(c DelegationContract, rep VerificationReport) (gate.AuthDecision, error) {
	requiredTests := normalizeTestNames(c.RequiredAcceptanceSet)
	passedTests := normalizeTestNames(rep.PassedAcceptanceTests)
	missing := missingRequiredTests(requiredTests, passedTests)
	matchedCount := uint32(len(requiredTests) - len(missing))
	allReqPassed := len(requiredTests) > 0 && len(missing) == 0 && rep.AcceptanceTestsOK

	inp := gate.DelegationGuardInput{
		ExpectedEvaluatorDigest:   c.EvaluatorDigest,
		ObservedEvaluatorDigest:   rep.ObservedEvaluatorDigest,
		ExpectedEligibilityDigest: c.EligibilityDigest,
		ObservedEligibilityDigest: rep.ObservedEligibilityDigest,
		ExpectedDataRightsDigest:  c.DataRightsDigest,
		ObservedDataRightsDigest:  rep.ObservedDataRightsDigest,
		ExpectedBudgetCeiling:     c.BudgetCeiling,
		ObservedBudgetCeiling:     rep.ObservedBudgetCeiling,
		IsolatedDiffVerified:      rep.IsolatedDiffVerified,
		WorkAreaContained:         rep.WorkAreaContained,
		RedactionOk:               rep.RedactionOK,
		InspectedPatchDigest:      rep.VerifiedPatchDigest,
		FinalPatchDigest:          rep.FinalPatchDigest,
		BuildPatchDigest:          rep.BuildPatchDigest,
		RacePatchDigest:           rep.RacePatchDigest,
		ParityPatchDigest:         rep.ParityPatchDigest,
		RegressionPatchDigest:     rep.RegressionPatchDigest,
		CompatPatchDigest:         rep.CompatPatchDigest,
		AcceptancePatchDigest:     rep.AcceptancePatchDigest,
		BuildOk:                   rep.BuildOK,
		RaceOk:                    rep.RaceOK,
		PolicyParityOk:            rep.PolicyParityOK,
		RegressionOk:              rep.RegressionOK,
		CompatibilityOk:           rep.CompatibilityOK,
		ExpectedFeatureSwitch:     c.FeatureSwitch,
		ObservedFeatureSwitch:     rep.ObservedFeatureSwitch,
		DefaultOff:                rep.ObservedDefaultOff,
		HasRollback:               rep.ObservedHasRollback,
		RequiredAcceptanceCount:   uint32(len(requiredTests)),
		PassedAcceptanceCount:     matchedCount,
		AllRequiredTestsPassed:    allReqPassed,
	}
	return gate.TryEvaluateDelegation(inp)
}

func combineContractDigest(expected, observed, reported string) string {
	if observed == "" || reported == "" {
		return ""
	}
	if observed != expected {
		return observed
	}
	if reported != expected {
		return reported
	}
	return observed
}

func combineContractBudget(expected, observed, reported uint64) uint64 {
	if observed == 0 || reported == 0 {
		return 0
	}
	if observed != expected {
		return observed
	}
	if reported != expected {
		return reported
	}
	return observed
}

func normalizeTestNames(tests []string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, t := range tests {
		s := strings.TrimSpace(t)
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

func missingRequiredTests(required, passed []string) []string {
	passSet := make(map[string]struct{}, len(passed))
	for _, t := range passed {
		passSet[t] = struct{}{}
	}
	var missing []string
	for _, req := range required {
		if _, ok := passSet[req]; !ok {
			missing = append(missing, req)
		}
	}
	return missing
}

func cleanSortedRelPaths(paths []string) ([]string, bool) {
	if len(paths) == 0 {
		return nil, false
	}
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		clean := filepath.ToSlash(filepath.Clean(p))
		if clean == "" || clean == "." || filepath.IsAbs(p) || clean == ".." || strings.HasPrefix(clean, "../") {
			return nil, false
		}
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		out = append(out, clean)
	}
	slices.Sort(out)
	return out, true
}

func cloneFileBytes(in map[string][]byte) map[string][]byte {
	if in == nil {
		return nil
	}
	out := make(map[string][]byte, len(in))
	for k, v := range in {
		out[filepath.ToSlash(filepath.Clean(k))] = bytes.Clone(v)
	}
	return out
}

func cloneDelegationContract(c DelegationContract) DelegationContract {
	c.WorkArea = slices.Clone(c.WorkArea)
	c.RequiredAcceptanceSet = slices.Clone(c.RequiredAcceptanceSet)
	return c
}

func cloneCodingAgentOutput(o CodingAgentOutput) CodingAgentOutput {
	o.ModifiedFiles = slices.Clone(o.ModifiedFiles)
	o.AcceptanceTests = slices.Clone(o.AcceptanceTests)
	o.Artifacts = maps.Clone(o.Artifacts)
	return o
}

func cloneIsolatedDiffEvidence(ev IsolatedDiffEvidence) IsolatedDiffEvidence {
	ev.ModifiedFiles = slices.Clone(ev.ModifiedFiles)
	ev.DeletedFiles = slices.Clone(ev.DeletedFiles)
	ev.FileBytes = cloneFileBytes(ev.FileBytes)
	ev.RawDiffBytes = bytes.Clone(ev.RawDiffBytes)
	return ev
}

func cloneVerifiedPatch(p VerifiedPatch) VerifiedPatch {
	return VerifiedPatch{
		PatchDigest:   p.PatchDigest,
		ModifiedFiles: slices.Clone(p.ModifiedFiles),
		DeletedFiles:  slices.Clone(p.DeletedFiles),
		FileBytes:     cloneFileBytes(p.FileBytes),
		RawDiffBytes:  bytes.Clone(p.RawDiffBytes),
	}
}

func withinWorkArea(path string, workArea []string) bool {
	if len(workArea) == 0 {
		return false
	}
	normPath := filepath.ToSlash(filepath.Clean(path))
	for _, prefix := range workArea {
		p := filepath.ToSlash(filepath.Clean(prefix))
		if p == "." || p == "" {
			continue
		}
		if normPath == p || strings.HasPrefix(normPath, p+"/") {
			return true
		}
	}
	return false
}

func ensureDelegationVerified(
	ctx context.Context,
	dir string,
	meta *persistentMeta,
	n Node,
	inputPins []string,
	cas *CASStore,
	staging *StagingIndex,
	journal *[]JournalEvent,
	opt *RunOptions,
	verifier DelegationVerifier,
	evaluatorPin string,
) (string, error) {
	if n.Delegation == nil {
		if len(inputPins) > 0 {
			return inputPins[len(inputPins)-1], nil
		}
		return "", nil
	}
	if meta.DelegationStates[n.ID] == "verified" {
		pinDigest := meta.EntryCandidatePins[n.ID]
		pin, exists := staging.Pins[pinDigest]
		if pinDigest == "" || !exists || pin.PatchDigest == "" || pin.Status == PinRolledBack {
			return "", fmt.Errorf("%w: verified delegation pin missing or invalidated for node %q", ErrDelegationRejected, n.ID)
		}
		return pinDigest, nil
	}
	if opt.CodingAgent == nil {
		return "", fmt.Errorf("%w: coding agent required for delegation node %q", ErrDelegationRejected, n.ID)
	}
	if verifier == nil {
		return "", fmt.Errorf("%w: independent verifier required for delegation node %q", ErrDelegationRejected, n.ID)
	}
	authContract := DelegationContract{
		TaskID:                n.ID,
		NodeID:                n.ID,
		WorkArea:              slices.Clone(n.Delegation.WorkArea),
		EvaluatorDigest:       firstNonEmpty(n.Delegation.EvaluatorDigest, evaluatorPin),
		EligibilityDigest:     firstNonEmpty(n.Delegation.EligibilityDigest, meta.ScopeSubject),
		DataRightsDigest:      firstNonEmpty(n.Delegation.DataRightsDigest, "data-rights-v1"),
		BudgetCeiling:         n.Delegation.BudgetCeiling,
		FeatureSwitch:         n.Delegation.FeatureSwitch,
		DefaultOff:            true,
		RollbackPath:          firstNonEmpty(n.Delegation.RollbackPath, n.RollbackPath, n.Fallback),
		RequiredAcceptanceSet: slices.Clone(n.Delegation.RequiredAcceptanceTests),
	}
	if authContract.BudgetCeiling == 0 {
		authContract.BudgetCeiling = meta.Policy.SharedSpendCeilingMillicents
	}
	agentOut, implErr := opt.CodingAgent.Implement(ctx, cloneDelegationContract(authContract))
	if implErr != nil {
		meta.DelegationStates[n.ID] = "agent_failed:" + implErr.Error()
		_ = saveMeta(dir, *meta)
		_ = appendJournal(dir, journal, JournalEvent{Kind: "delegation", NodeID: n.ID, Detail: meta.DelegationStates[n.ID]})
		return "", fmt.Errorf("%w: %v", ErrDelegationRejected, implErr)
	}
	agentOut = cloneCodingAgentOutput(agentOut)
	verRep, verErr := verifier.Verify(ctx, cloneDelegationContract(authContract), cloneCodingAgentOutput(agentOut))
	proofErr := VerifyDelegationReportProof(cloneDelegationContract(authContract), verRep)
	if verErr != nil || proofErr != nil {
		rejectErr := verErr
		if rejectErr == nil {
			rejectErr = proofErr
		}
		reason := strings.Join(verRep.FailureReasons, "; ")
		if reason == "" {
			reason = rejectErr.Error()
		}
		meta.DelegationStates[n.ID] = "rejected:" + reason
		_ = saveMeta(dir, *meta)
		_ = appendJournal(dir, journal, JournalEvent{Kind: "delegation", NodeID: n.ID, Detail: meta.DelegationStates[n.ID]})
		return "", fmt.Errorf("%w: %v", ErrDelegationRejected, rejectErr)
	}
	parentPin := staging.ControlPin
	if len(inputPins) > 0 {
		parentPin = inputPins[len(inputPins)-1]
	}
	nextIdx, pinned, pErr := cas.PinCandidateWithPatchCAS(
		staging.Version,
		n,
		parentPin,
		verRep.ObservedFeatureSwitch,
		verRep.VerifiedPatchDigest,
		inputPins,
	)
	if pErr != nil {
		return "", pErr
	}
	*staging = nextIdx
	meta.DelegationStates[n.ID] = "verified"
	meta.EntryCandidatePins[n.ID] = pinned.PinDigest
	_ = saveMeta(dir, *meta)
	_ = appendJournal(dir, journal, JournalEvent{
		Kind:   "delegation",
		NodeID: n.ID,
		Detail: fmt.Sprintf("verified patch %s pinned at %s", verRep.VerifiedPatchDigest, pinned.PinDigest),
	})
	return pinned.PinDigest, nil
}
