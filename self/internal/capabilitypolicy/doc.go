// Package capabilitypolicy contains the compiled Fari 5 closed decision tables
// governing Sui S3 capability evaluation across the five independent
// dimensions (availability, permission, competence, affordability, fit),
// explicit 8-tuple compatibility masks (unspecified != transfer), evidence
// expiry, zero-denominator handling, and authority non-promotion from
// protocol.md §Competence and applicability.
//
//go:generate sh -c "faric app -experimental-app -profile go -target go_lib -package capabilitypolicy -o - capability.fari > capability_gen.go"
package capabilitypolicy
