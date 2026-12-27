// Package tatrix implements Catena Ada's strictly READ-ONLY Sui development
// evidence adapter over standalone Tatrix evaluator receipts
// (github.com/WillBeebe/ada/tatrix) and managed Nectere experiment cohorts
// (github.com/WillBeebe/ada/adapters/tatrix).
//
// # Zero-Mutation & Read-Only Invariants (C16, C21)
//
// This package is purely observational and descriptive:
//   - Implements self.ExperimentReader (ReadDevelopment) and self.SourceReader
//     (OpenSnapshot), plus read-only BuildInput and ProposedStudies projection
//     helpers.
//   - Dark by default: Config.Flags.DevelopmentReader defaults to false and
//     returns typed self.CoverageUnavailable ("development reader disabled")
//     rather than an empty success or fabricated history.
//   - Zero execution, launch, takeover, evaluation-with-apply, promotion,
//     rollback, supersession, CAS write, ledger write, filesystem write,
//     subprocess execution, or network calls. Production files do not import
//     os, os/exec, net, net/http, database/sql, syscall, or unsafe; read-only
//     fixture JSON loading uses io/fs.FS or raw []byte slices with strict size
//     caps. Enforced statically by a go/ast guard in adapter_test.go.
//   - Preserves all eight distinct self.DevelopmentStage values (proposed,
//     tested, replicated, adopted, withdrawn, inconclusive, superseded,
//     requires_revalidation), failures, abstentions, control changes, holdout
//     identity, no-win expiry, withdrawal, supersession, and model/config
//     replacement revalidation.
//   - ProposedStudySpec values are surfaced strictly for human review
//     (HumanReviewOnly == true, AuthorizesLaunch() == false) and are never
//     promoted into verified evidence or adopted rollouts.
//
// # Upstream Contract Gaps (Published per Sui Handoff S7)
//
// Rather than writing a second experiment controller or inferring missing
// authority/scope fields by name or timing, this adapter explicitly records
// four upstream interface gaps between ada/tatrix + ada/adapters/tatrix and
// frozen Sui S0 contracts:
//
//  1. Missing Audience & ConfigRef Binding: Neither ada/tatrix.Report nor
//     ada/adapters/tatrix.ManagedRolloutRecord natively carries a Sui 6-tuple
//     self.Audience (tenant, subject, principal, conversation, purpose, task)
//     or self.ConfigRef. The trusted host binds exact Audience and ConfigRef
//     metadata via StandaloneReceipt and ManagedCohortRecord before projection.
//  2. Locking / Initializing File Operations in ada/tatrix: ada/tatrix.Status,
//     ada/tatrix.Why, and CASStore.LoadOrInit acquire directory locks, open
//     durable obligation stores, or initialize missing CAS files. This adapter
//     never calls them; it reads immutable value snapshots or pure read-only
//     JSON via io/fs.FS / []byte.
//  3. Floating-Point Metrics & Missing Standalone Owner Receipts / Abstentions:
//     ada/tatrix.Result encodes MetricSummary.Mean as float64 and lacks a
//     dedicated abstention count, holdout artifact digest, or Sui owner
//     adoption/withdrawal self.Ref. This adapter rejects NaN/Inf fail-closed,
//     converts finite means to fixed-point self.Decimal, derives deterministic
//     SHA-256 self.Ref pins, and never classifies a standalone evaluator
//     recommendation ("adopt") as self.DevAdopted without an explicit
//     owner-reported OwnerAdoptionRef.
//  4. Composition-Root Wiring Deferred to I1: Wiring DevelopmentReducer and
//     this adapter into self/reading.go, self/explain.go, and cmd/ada/main.go
//     remains strictly owned by integration packet I1.
package tatrix
