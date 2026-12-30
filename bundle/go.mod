// Optional compatibility distribution module (AF) statically composing the
// core Ada CLI (A) with the conversation (AV) and live adapter drill (AN)
// capability hooks. AO (ada/adapters/self/operational/nectere) is not required.
// Staging runs resolve unpublished parent and sibling nested modules via a
// disposable external go.work; final require pinning and standalone go.sum
// verification run in P02 after clean tags are published.
module github.com/WillBeebe/ada/bundle

go 1.27.0
