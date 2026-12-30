.PHONY: build test test-short race e2e lint vet fmt fmt-check vuln check bench loadgen docker site clean clean-data

BIN := bin/ingestor

# Release identity stamped into the binary (see internal/buildinfo). A plain
# `go build` inside a checkout already records the VCS tag or commit; these
# make it explicit and also work where .git is absent (the Docker context).
VERSION   ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo devel)
REVISION  ?= $(shell git rev-parse HEAD 2>/dev/null)
BUILDINFO := github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo
LDFLAGS   := -s -w -X $(BUILDINFO).version=$(VERSION) -X $(BUILDINFO).revision=$(REVISION)

build:
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/ingestor

test:
	go test -count=1 ./...

# Skips the end-to-end tests that build and crash the real binary.
test-short:
	go test -short -count=1 ./...

race:
	go test -race -count=1 ./...

e2e:
	go test -count=1 -v ./internal/e2e/

fmt:
	gofmt -w .

fmt-check:
	@test -z "$$(gofmt -l .)" || { echo "files need gofmt:"; gofmt -l .; exit 1; }

# Once more as a 32-bit system, where an int holds less.
vet:
	go vet ./...
	GOARCH=386 go vet ./...

# Each system compiles files that the other never sees.
lint:
	GOOS=linux golangci-lint run
	GOOS=windows golangci-lint run

# Known vulnerabilities in the toolchain and the dependencies actually called.
# The version is pinned (keep it in sync with .github/workflows/ci.yml) so the
# same commit gives the same answer locally and in CI.
GOVULNCHECK_VERSION := v1.10.0

vuln:
	GOBIN="$(CURDIR)/bin" go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	GOOS=linux bin/govulncheck ./...
	GOOS=windows bin/govulncheck ./...

# What CI runs, except the race detector and the platform, systemd and Docker jobs.
check: fmt-check vet lint vuln test

bench:
	go test -run XXX -bench . -benchmem ./internal/wal/

loadgen:
	go build -o bin/loadgen ./tools/loadgen

docker:
	docker build --build-arg VERSION=$(VERSION) --build-arg REVISION=$(REVISION) -t wal-ingestion-engine .

# The website: the same that GitHub publishes, in dist/site.
site:
	go run ./tools/site -serve localhost:8000

clean:
	rm -rf bin

# Deletes the default local spool, including messages that were acknowledged and
# not delivered yet. Kept apart from clean so that it is never a side effect.
clean-data:
	rm -rf data ingestions processing failed spool.lock
