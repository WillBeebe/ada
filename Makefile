GO ?= go
GOENV := GOWORK=off GOPROXY=off

.PHONY: test test-race vet conformance adapters demo wake watch verify verify-pgwirecas

test:
	$(GOENV) $(GO) test -count=1 ./...

test-race:
	$(GOENV) $(GO) test -race -shuffle=on -count=1 ./...

vet:
	$(GOENV) $(GO) vet ./...

conformance:
	$(GOENV) $(GO) test -race -shuffle=on -v -count=1 -run TestAdaMaterConformance53Checks ./...

adapters:
	$(GOENV) $(GO) run ./cmd/ada -mode=adapters

demo:
	$(GOENV) $(GO) run ./cmd/ada -mode=demo

wake:
	$(GOENV) $(GO) run ./cmd/ada -mode=wake

watch:
	$(GOENV) $(GO) run ./cmd/ada -mode=watch

verify-pgwirecas:
	@set -eu; \
	w="$$(mktemp -d)"; \
	trap 'rm -rf "$$w"' EXIT; \
	printf 'go 1.26.0\n\nuse (\n\t%s\n\t%s\n)\n' "$$(pwd)" "$$(pwd)/adapters/self/sharedstore/pgwirecas" > "$$w/go.work"; \
	GOWORK="$$w/go.work" GOPROXY=off $(GO) -C adapters/self/sharedstore/pgwirecas vet ./...; \
	GOWORK="$$w/go.work" GOPROXY=off $(GO) -C adapters/self/sharedstore/pgwirecas test -race -shuffle=on -count=1 ./...

verify: vet test-race verify-pgwirecas
