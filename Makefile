SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
export CGO_ENABLED := 1
export GOFLAGS := $(GOFLAGS) -buildvcs=false
export PYTHONOPTIMIZE :=
PYTHON ?= python3
TLC_JAR ?= $(CURDIR)/.tools/tla2tools.jar
export TLC_JAR
check = gzip -cd results/$(1).jsonl.gz | LQ_KEY=leasequeue-experiment-only bin/check | tee results/porcupine-$(1).txt
.PHONY: build demo test quick evidence verify model tools race
build:
	mkdir -p bin results
	go build -o bin/leasequeue ./cmd/leasequeue
	go build -o bin/check ./cmd/check
	$(CC) -shared -fPIC -Wall -Werror tests/cut.c -o bin/cut.so

demo: build
	$(PYTHON) tests/demo.py

test: build
	go vet ./...
	go test -count=1 ./...
	$(PYTHON) tests/demo.py

race:
	go test -race -count=1 ./...

quick: test
	$(PYTHON) tests/pause.py -n 40
	$(PYTHON) tests/crashes.py -n 24
	dir=$$(mktemp -d); trap 'rm -rf "$$dir"' EXIT; \
	$(PYTHON) tests/histories.py -n 4 --out "$$dir/local.gz"; \
	$(PYTHON) tests/cluster.py -n 3 --out "$$dir/raft.gz"; \
	for h in local raft; do gzip -cd "$$dir/$$h.gz" | LQ_KEY=leasequeue-experiment-only bin/check; done

evidence: test
	$(PYTHON) tests/demo.py >results/demo.txt
	$(PYTHON) tests/pause.py | tee results/pauses.json
	$(PYTHON) tests/crashes.py | tee results/crashes.json
	$(PYTHON) tests/histories.py
	$(PYTHON) tests/cluster.py | tee results/cluster.json
	$(MAKE) verify

verify: build
	$(call check,local)
	$(call check,raft)

tools:
	mkdir -p .tools
	curl -fsSL --retry 3 https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar -o .tools/tla2tools.jar
	echo '936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88  .tools/tla2tools.jar' | sha256sum --check

model:
	sh scripts/model.sh

.PHONY: race-integration
race-integration: build
	go build -race -o bin/leasequeue-race ./cmd/leasequeue
	dir=$$(mktemp -d); trap 'rm -rf "$$dir"' EXIT; \
	export LQ_BINARY="$(CURDIR)/bin/leasequeue-race" GORACE="halt_on_error=1"; \
	$(PYTHON) tests/cluster.py -n 5 --out "$$dir/raft.gz"; \
	gzip -cd "$$dir/raft.gz" | LQ_KEY=leasequeue-experiment-only bin/check
