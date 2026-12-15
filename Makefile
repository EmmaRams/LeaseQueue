SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
export CGO_ENABLED := 1
export PYTHONOPTIMIZE :=
PYTHON ?= python3

.PHONY: build demo test quick race evidence
build:
	mkdir -p bin results
	go build -o bin/leasequeue ./cmd/leasequeue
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

evidence: test
	$(PYTHON) tests/demo.py >results/demo.txt
	$(PYTHON) tests/pause.py | tee results/pauses.json
	$(PYTHON) tests/crashes.py | tee results/crashes.json
