GO ?= go
GOENV := GOWORK=off GOPROXY=off
DIST_DIR ?= dist

# Optional staging paths to untagged sibling checkouts for disposable external
# go.work runs before P01/P02 publish clean pins. Leave unset to resolve
# published module pins only (or pass NECTERE_DIR=../nectere during staging).
NECTERE_DIR ?=
ADA_CONVERSATION_DIR ?=

.PHONY: test test-race vet conformance adapters demo wake watch \
	build-core build-voice build-bridge build-full build-profiles \
	verify verify-core verify-integrations verify-pgwirecas

test:
	$(GOENV) $(GO) test -count=1 ./...

test-race:
	$(GOENV) $(GO) test -race -shuffle=on -count=1 ./...

vet:
	$(GOENV) $(GO) vet ./...

conformance:
	$(GOENV) $(GO) test -race -shuffle=on -v -count=1 -run TestAdaMaterConformance53Checks ./...

# Build each CLI profile into a separate staging directory so profiles never
# overwrite each other or a running binary.
build-core:
	@set -eu; \
	mkdir -p "$(DIST_DIR)/core"; \
	$(GOENV) $(GO) build -mod=readonly -o "$(DIST_DIR)/core/ada" ./cmd/ada

build-voice:
	@set -eu; \
	root="$$(pwd)"; \
	test -f "$$root/conversation/go.mod" || { echo "build-voice: missing conversation/go.mod" >&2; exit 1; }; \
	mkdir -p "$(DIST_DIR)/voice"; \
	out="$$(cd "$(DIST_DIR)/voice" && pwd)/ada"; \
	w="$$(mktemp -d)"; \
	trap 'rm -rf "$$w"' EXIT; \
	set -- "$$root" "$$root/conversation"; \
	if [ -n "$(ADA_CONVERSATION_DIR)" ]; then \
		acd="$$(cd "$(ADA_CONVERSATION_DIR)" && pwd)"; \
		test -f "$$acd/go.mod" || { echo "build-voice: missing go.mod in ADA_CONVERSATION_DIR" >&2; exit 1; }; \
		set -- "$$@" "$$acd"; \
	fi; \
	gov="$$(for d in "$$@"; do awk '/^go[[:space:]]+[0-9]+/{print $$2}' "$$d/go.mod"; done | sort -t. -k1,1n -k2,2n -k3,3n | tail -n1)"; \
	[ -n "$$gov" ] || gov="$$($(GO) env GOVERSION | sed 's/^go//; s/ .*//')"; \
	{ printf 'go %s\n\nuse (\n' "$$gov"; for d in "$$@"; do printf '\t%s\n' "$$d"; done; printf ')\n'; } > "$$w/go.work"; \
	GOWORK="$$w/go.work" GOPROXY=off $(GO) -C conversation build -mod=readonly -o "$$out" ./cmd/ada

build-bridge:
	@set -eu; \
	root="$$(pwd)"; \
	test -f "$$root/adapters/nectere/go.mod" || { echo "build-bridge: missing adapters/nectere/go.mod" >&2; exit 1; }; \
	mkdir -p "$(DIST_DIR)/bridge"; \
	out="$$(cd "$(DIST_DIR)/bridge" && pwd)/ada"; \
	w="$$(mktemp -d)"; \
	trap 'rm -rf "$$w"' EXIT; \
	set -- "$$root" "$$root/adapters/nectere"; \
	if [ -n "$(NECTERE_DIR)" ]; then \
		nd="$$(cd "$(NECTERE_DIR)" && pwd)"; \
		test -f "$$nd/go.mod" || { echo "build-bridge: missing go.mod in NECTERE_DIR" >&2; exit 1; }; \
		set -- "$$@" "$$nd"; \
	fi; \
	gov="$$(for d in "$$@"; do awk '/^go[[:space:]]+[0-9]+/{print $$2}' "$$d/go.mod"; done | sort -t. -k1,1n -k2,2n -k3,3n | tail -n1)"; \
	[ -n "$$gov" ] || gov="$$($(GO) env GOVERSION | sed 's/^go//; s/ .*//')"; \
	{ printf 'go %s\n\nuse (\n' "$$gov"; for d in "$$@"; do printf '\t%s\n' "$$d"; done; printf ')\n'; } > "$$w/go.work"; \
	GOWORK="$$w/go.work" GOPROXY=off $(GO) -C adapters/nectere build -mod=readonly -o "$$out" ./cmd/ada

build-full:
	@set -eu; \
	root="$$(pwd)"; \
	for m in conversation adapters/nectere bundle; do \
		test -f "$$root/$$m/go.mod" || { echo "build-full: missing $$m/go.mod" >&2; exit 1; }; \
	done; \
	mkdir -p "$(DIST_DIR)/full"; \
	out="$$(cd "$(DIST_DIR)/full" && pwd)/ada"; \
	w="$$(mktemp -d)"; \
	trap 'rm -rf "$$w"' EXIT; \
	set -- "$$root" "$$root/conversation" "$$root/adapters/nectere" "$$root/bundle"; \
	if [ -n "$(NECTERE_DIR)" ]; then \
		nd="$$(cd "$(NECTERE_DIR)" && pwd)"; \
		test -f "$$nd/go.mod" || { echo "build-full: missing go.mod in NECTERE_DIR" >&2; exit 1; }; \
		set -- "$$@" "$$nd"; \
	fi; \
	if [ -n "$(ADA_CONVERSATION_DIR)" ]; then \
		acd="$$(cd "$(ADA_CONVERSATION_DIR)" && pwd)"; \
		test -f "$$acd/go.mod" || { echo "build-full: missing go.mod in ADA_CONVERSATION_DIR" >&2; exit 1; }; \
		set -- "$$@" "$$acd"; \
	fi; \
	gov="$$(for d in "$$@"; do awk '/^go[[:space:]]+[0-9]+/{print $$2}' "$$d/go.mod"; done | sort -t. -k1,1n -k2,2n -k3,3n | tail -n1)"; \
	[ -n "$$gov" ] || gov="$$($(GO) env GOVERSION | sed 's/^go//; s/ .*//')"; \
	{ printf 'go %s\n\nuse (\n' "$$gov"; for d in "$$@"; do printf '\t%s\n' "$$d"; done; printf ')\n'; } > "$$w/go.work"; \
	GOWORK="$$w/go.work" GOPROXY=off $(GO) -C bundle build -mod=readonly -o "$$out" ./cmd/ada

build-profiles: build-core build-voice build-bridge build-full

# Staging/workspace invocation of AN's real paired A02 adapter drill.
# Stock root cmd/ada is headless and refuses -mode=adapters without AN.
adapters:
	@set -eu; \
	root="$$(pwd)"; \
	test -f "$$root/adapters/nectere/go.mod" || { echo "adapters: missing adapters/nectere/go.mod" >&2; exit 1; }; \
	w="$$(mktemp -d)"; \
	trap 'rm -rf "$$w"' EXIT; \
	set -- "$$root" "$$root/adapters/nectere"; \
	if [ -n "$(NECTERE_DIR)" ]; then \
		nd="$$(cd "$(NECTERE_DIR)" && pwd)"; \
		test -f "$$nd/go.mod" || { echo "adapters: missing go.mod in NECTERE_DIR" >&2; exit 1; }; \
		set -- "$$@" "$$nd"; \
	fi; \
	gov="$$(for d in "$$@"; do awk '/^go[[:space:]]+[0-9]+/{print $$2}' "$$d/go.mod"; done | sort -t. -k1,1n -k2,2n -k3,3n | tail -n1)"; \
	[ -n "$$gov" ] || gov="$$($(GO) env GOVERSION | sed 's/^go//; s/ .*//')"; \
	{ printf 'go %s\n\nuse (\n' "$$gov"; for d in "$$@"; do printf '\t%s\n' "$$d"; done; printf ')\n'; } > "$$w/go.work"; \
	GOWORK="$$w/go.work" GOPROXY=off $(GO) -C adapters/nectere run ./cmd/ada -mode=adapters

demo:
	$(GOENV) $(GO) run ./cmd/ada -mode=demo

wake:
	$(GOENV) $(GO) run ./cmd/ada -mode=wake

watch:
	$(GOENV) $(GO) run ./cmd/ada -mode=watch

verify-pgwirecas:
	@set -eu; \
	root="$$(pwd)"; \
	w="$$(mktemp -d)"; \
	trap 'rm -rf "$$w"' EXIT; \
	set -- "$$root" "$$root/adapters/self/sharedstore/pgwirecas"; \
	gov="$$(for d in "$$@"; do awk '/^go[[:space:]]+[0-9]+/{print $$2}' "$$d/go.mod"; done | sort -t. -k1,1n -k2,2n -k3,3n | tail -n1)"; \
	[ -n "$$gov" ] || gov="$$($(GO) env GOVERSION | sed 's/^go//; s/ .*//')"; \
	{ printf 'go %s\n\nuse (\n' "$$gov"; for d in "$$@"; do printf '\t%s\n' "$$d"; done; printf ')\n'; } > "$$w/go.work"; \
	GOWORK="$$w/go.work" GOPROXY=off $(GO) -C adapters/self/sharedstore/pgwirecas vet -mod=readonly ./...; \
	GOWORK="$$w/go.work" GOPROXY=off $(GO) -C adapters/self/sharedstore/pgwirecas test -mod=readonly -race -shuffle=on -count=1 ./...

verify-core: vet test-race verify-pgwirecas

# Staging/workspace verification of optional nested modules (AV, AN, AO, AF)
# plus the mandatory split cross-repo Tatrix drill (requires sibling checkouts
# ../ada-conversation, ../catena-labs, ../nectere). This does not replace
# standalone GOWORK=off published-pin verification once P01/P02 tags exist.
verify-integrations:
	@set -eu; \
	root="$$(pwd)"; \
	for m in conversation adapters/nectere adapters/self/operational/nectere bundle; do \
		test -f "$$root/$$m/go.mod" || { echo "verify-integrations: missing $$m/go.mod" >&2; exit 1; }; \
	done; \
	w="$$(mktemp -d)"; \
	trap 'rm -rf "$$w"' EXIT; \
	set -- "$$root" "$$root/conversation" "$$root/adapters/nectere" "$$root/adapters/self/operational/nectere" "$$root/bundle"; \
	if [ -n "$(NECTERE_DIR)" ]; then \
		nd="$$(cd "$(NECTERE_DIR)" && pwd)"; \
		test -f "$$nd/go.mod" || { echo "verify-integrations: missing go.mod in NECTERE_DIR" >&2; exit 1; }; \
		set -- "$$@" "$$nd"; \
	fi; \
	if [ -n "$(ADA_CONVERSATION_DIR)" ]; then \
		acd="$$(cd "$(ADA_CONVERSATION_DIR)" && pwd)"; \
		test -f "$$acd/go.mod" || { echo "verify-integrations: missing go.mod in ADA_CONVERSATION_DIR" >&2; exit 1; }; \
		set -- "$$@" "$$acd"; \
	fi; \
	gov="$$(for d in "$$@"; do awk '/^go[[:space:]]+[0-9]+/{print $$2}' "$$d/go.mod"; done | sort -t. -k1,1n -k2,2n -k3,3n | tail -n1)"; \
	[ -n "$$gov" ] || gov="$$($(GO) env GOVERSION | sed 's/^go//; s/ .*//')"; \
	{ printf 'go %s\n\nuse (\n' "$$gov"; for d in "$$@"; do printf '\t%s\n' "$$d"; done; printf ')\n'; } > "$$w/go.work"; \
	for m in conversation adapters/nectere adapters/self/operational/nectere bundle; do \
		GOWORK="$$w/go.work" GOPROXY=off $(GO) -C "$$m" vet -mod=readonly ./...; \
		GOWORK="$$w/go.work" GOPROXY=off $(GO) -C "$$m" test -mod=readonly -race -shuffle=on -count=1 ./...; \
	done; \
	rc=0; \
	$(GOENV) $(GO) test -mod=readonly -race -count=1 -v -tags=integration -run '^TestE2EDrill_CrossRepoContracts$$' ./tatrix > "$$w/crossrepo.out" 2>&1 || rc=$$?; \
	cat "$$w/crossrepo.out"; \
	test "$$rc" -eq 0; \
	if grep -q 'no tests to run' "$$w/crossrepo.out"; then \
		echo "verify-integrations: cross-repo drill matched zero tests" >&2; exit 1; \
	fi; \
	grep -q -- '--- PASS: TestE2EDrill_CrossRepoContracts' "$$w/crossrepo.out"

# verify retains the existing standalone root + pgwirecas obligations.
# Full repository qualification must run both verify-core and verify-integrations.
verify: verify-core
