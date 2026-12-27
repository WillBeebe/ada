// Package readingpolicy contains the compiled Fari 5 closed decision tables
// governing Sui S5a reading profiles, mandatory-vs-optional ordering, exact
// budget admission, caching eligibility, synchronized output/chunk admission,
// and distinct delivery-vs-review receipt checks.
//
//go:generate sh -c "faric app -experimental-app -profile go -target go_lib -package readingpolicy -o - reading.fari > reading_gen.go"
package readingpolicy
