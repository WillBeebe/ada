// Optional compatibility distribution module (AF) statically composing the
// core Ada CLI (A) with the conversation (AV) and live adapter drill (AN)
// capability hooks. AO (ada/adapters/self/operational/nectere) is not required.
module github.com/WillBeebe/ada/bundle

go 1.27.0

require (
	github.com/WillBeebe/ada v0.5.0
	github.com/WillBeebe/ada/adapters/nectere v0.1.0
	github.com/WillBeebe/ada/conversation v0.1.0
)

require (
	github.com/WillBeebe/ada-conversation v0.2.1 // indirect
	github.com/WillBeebe/comlink v1.9.0 // indirect
	github.com/WillBeebe/eventum v0.6.3 // indirect
	github.com/WillBeebe/fari/file v0.2.2 // indirect
	github.com/WillBeebe/fari/wire v0.5.0 // indirect
	github.com/WillBeebe/mater v1.0.2 // indirect
	github.com/WillBeebe/memoria v0.3.1 // indirect
	github.com/WillBeebe/memoria/mater v0.4.2 // indirect
	github.com/WillBeebe/nectere/sdk v0.1.0 // indirect
	github.com/WillBeebe/nectere/v2 v2.10.0 // indirect
	github.com/WillBeebe/nexum/v3 v3.13.0 // indirect
	github.com/WillBeebe/speculum v0.4.0 // indirect
	github.com/WillBeebe/vestigium v0.2.2 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/sys v0.49.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
	modernc.org/sqlite v1.64.0 // indirect
)
