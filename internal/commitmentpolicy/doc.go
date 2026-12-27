// Package commitmentpolicy contains the compiled Fari 5 pure policy reducers
// and dispatch gate checks for Ada's commitment host (due-view evaluation,
// projection derivation, follow-up/defer/refuse disposition, and live dispatch
// gating). Generated code imports only the Go standard library.
//
//go:generate faric app -experimental-app -force -profile go -target go_lib -package commitmentpolicy -o policy_gen.go policy.fari
package commitmentpolicy
