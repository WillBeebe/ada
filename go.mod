module github.com/WillBeebe/ada

go 1.26.0

require (
	github.com/WillBeebe/eventum v0.1.1
	github.com/WillBeebe/mater v0.1.0
	github.com/WillBeebe/memoria v0.1.0
	github.com/WillBeebe/memoria/mater v0.0.0
	github.com/WillBeebe/nectere/v2 v2.0.0
	modernc.org/sqlite v1.64.0
)

require (
	github.com/WillBeebe/comlink v1.6.0 // indirect
	github.com/WillBeebe/concordia v0.0.0-20261213220600-37f632836c2d // indirect
	github.com/WillBeebe/fabrica v0.1.1-0.20261218054245-8ce383d3c4ea // indirect
	github.com/WillBeebe/fari/wire v0.0.0-20261223010157-3c7ceace12a8 // indirect
	github.com/WillBeebe/forum v0.0.0-20261213220523-8840e4b6371b // indirect
	github.com/WillBeebe/instantia v0.1.0 // indirect
	github.com/WillBeebe/nexum/v3 v3.8.0 // indirect
	github.com/WillBeebe/pactum v0.0.0-20261213220523-05fb0e462670 // indirect
	github.com/WillBeebe/speculum v0.0.0-20261220232531-2d3527fc122b // indirect
	github.com/WillBeebe/vestigium v0.0.0-20261221015258-db1cba164a6c // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/jsonschema-go v0.4.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/modelcontextprotocol/go-sdk v1.4.1 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/rivo/uniseg v0.4.7 // indirect
	github.com/segmentio/asm v1.1.3 // indirect
	github.com/segmentio/encoding v0.5.4 // indirect
	github.com/yosida95/uritemplate/v3 v3.0.2 // indirect
	golang.org/x/oauth2 v0.34.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)

// Local checkouts for unpublished sibling Catena modules. None of these sibling libraries import Ada.
replace github.com/WillBeebe/eventum => ../eventum

replace github.com/WillBeebe/mater => ../mater

replace github.com/WillBeebe/memoria => ../memoria

replace github.com/WillBeebe/memoria/mater => ../memoria/mater

replace github.com/WillBeebe/nectere/v2 => ../nectere
