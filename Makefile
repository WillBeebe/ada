GO ?= go
GOENV := GOWORK=off GOPROXY=off

.PHONY: test test-race vet conformance adapters demo wake watch verify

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

verify: vet test-race
