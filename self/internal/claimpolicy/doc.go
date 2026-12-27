// Package claimpolicy contains the compiled Fari 5 closed decision tables
// governing Sui S2 claim provenance, three orthogonal status axes (origin,
// finding, currency), claim edge separation, evidence admissibility,
// correction-chain integrity, and fail-closed transition rules from
// protocol.md §Claims and revision.
//
//go:generate sh -c "faric app -experimental-app -profile go -target go_lib -package claimpolicy -o - claim.fari > claim_gen.go"
package claimpolicy
