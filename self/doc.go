// Package self defines the v1 schema, identity, scope, value types, and narrow
// ports for Ada Sui — Ada's persistent, model-independent, evidence-backed
// self-model.
//
// # Descriptive, Never Authoritative
//
// Sui is strictly descriptive. No value in this package (Generation, Reading,
// Claim, CapabilityReading, RelationshipEntry, Objective, or Proposal) is a
// bearer credential, execution permit, or authorization proof. In particular,
// CapabilityReading.Permission is always "recheck_required",
// RelationshipEntry.GrantsAuthority always returns false, and
// Proposal.Untrusted always returns true.
//
// # Dependency Boundary
//
// Package self and its internal subpackages may import only the Go standard
// library (excluding os/exec, os/signal, net, database/sql, plugin, syscall,
// unsafe, runtime/cgo, and C) and github.com/WillBeebe/ada/self/internal/...
// subpackages. Non-test files must never import test-only internal helpers such
// as self/internal/testscenario or self/internal/testproviders, nor any
// external module, storage driver, model SDK, or root github.com/WillBeebe/ada.
//
// # Canonical v1 Encoding & Extension Policy
//
// Version 1 (SchemaVersion == 1) freezes struct field names and JSON tags in
// camelCase matching catena-docs/ada/sui/protocol.md. Canonical wire bytes use
// UTF-8 RFC 8785 JCS JSON (distinct empty arrays vs. omitted optional fields,
// decimal strings for 64-bit counters via Uint64Str, fixed-point signed int64 +
// scale + unit via Decimal, normalized UTC timestamps, and domain-separated
// SHA-256 over canonical JSON arrays [domain, version, value]).
//
// Extension policy (strict_v1_reject_unknown): decoders reject unknown fields,
// duplicate keys, invalid UTF-8, trailing data, unknown enum values, and
// unknown schema versions fail-closed. Unknown bytes are never reinterpreted.
// Backwards-incompatible or additive schema changes require a new schema
// version.
package self
