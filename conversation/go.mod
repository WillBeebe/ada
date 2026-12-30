// Optional Ada conversation host and voice-only CLI module (AV). Staging runs
// resolve the unpublished parent module github.com/WillBeebe/ada via a
// disposable external go.work; final parent require pinning and standalone
// go.sum verification run in P02 after a clean root ada tag is published.
module github.com/WillBeebe/ada/conversation

go 1.27.0

require github.com/WillBeebe/ada-conversation v0.2.1
