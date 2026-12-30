// Optional Ada Sui read-only Nectere observer module (AO). Staging runs
// resolve the unpublished parent module github.com/WillBeebe/ada and clean
// github.com/WillBeebe/nectere/v2 via a disposable external go.work; final
// require pinning and standalone go.sum verification run in P01/P02.
module github.com/WillBeebe/ada/adapters/self/operational/nectere

go 1.27.0

require (
	github.com/WillBeebe/mater v1.0.2
	modernc.org/sqlite v1.64.0
)
