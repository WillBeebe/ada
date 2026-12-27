// Package intentionpolicy contains the compiled Fari 5 closed decision tables
// governing Sui S4 intentions, source-native joins, four-state operational
// observations, live ledger overlays, rollback preservation, and receipt
// separation.
//
//go:generate sh -c "faric app -experimental-app -profile go -target go_lib -package intentionpolicy -o - intention.fari > intention_gen.go"
package intentionpolicy
