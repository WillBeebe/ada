// Package reflectionpolicy contains the compiled Fari 5 closed decision tables
// governing Sui S6 bounded reflection and the question frontier: policy bounds
// (missing/zero disables auto reflection), two-window disjoint discrepancy
// evaluation (Experiment D), outcome eligibility, trigger/scope/relevance/
// cooldown/dedup/recursion/anti-self-trigger/budget gates, untrusted proposal
// admissibility (C09/C15), and deduplicated wake gating.
//
//go:generate sh -c "faric app -experimental-app -profile go -target go_lib -package reflectionpolicy -o - reflection.fari > reflection_gen.go"
package reflectionpolicy
