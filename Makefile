# Run `make` or `make help` to list targets.

.DEFAULT_GOAL := help

VIDEOS_DIR      := videos
MEDIAMTX_CONFIG := infrastructure/mediamtx/mediamtx.yml
RTSP_BASE       := rtsp://localhost:8554

.PHONY: help check-tools

help: ## List available targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*## "}; {printf "  %-15s %s\n", $$1, $$2}'

check-tools: ## Check required tools are installed and print versions
	@scripts/check-tools.sh

.PHONY: sample-videos
sample-videos: ## Generate small H.264 test clips into videos/
	@scripts/make-sample-videos.sh $(VIDEOS_DIR)

.PHONY: mediamtx
mediamtx: ## Run MediaMTX in the foreground with the repo config
	mediamtx $(MEDIAMTX_CONFIG)

.PHONY: smoke
smoke: ## Publish two clips to MediaMTX, verify both, clean up
	@scripts/smoke-publish.sh $(VIDEOS_DIR) $(RTSP_BASE)

.PHONY: reels-plan reels-test
reels-plan: ## Show which clips go into each camera reel (no encoding)
	@scripts/make-reels.sh --plan
reels-test: ## Check make-reels.sh on a tiny generated fixture
	@scripts/test-make-reels.sh

.PHONY: reels
reels: ## Build camera reels + label timelines into videos/reels/
	@scripts/make-reels.sh

.PHONY: simulator
simulator: ## Run the camera simulator (foreground; needs make mediamtx and make reels)
	cd simulator && go build -o ../bin/simulator ./cmd/simulator
	./bin/simulator -config simulator/configs/cameras.yaml

.PHONY: monitor
monitor: ## Run the stream monitor (foreground; needs make mediamtx and the simulator)
	cd stream-monitor && go build -o ../bin/stream-monitor ./cmd/stream-monitor
	./bin/stream-monitor -config stream-monitor/configs/monitor.yaml

N ?= 5

.PHONY: bench-simulator
bench-simulator: ## Benchmark the simulator: make bench-simulator N=1|5|10 (needs make mediamtx)
	@scripts/bench-simulator.sh simulator/configs/bench-10.yaml $(N)

GO_MODULES := simulator stream-monitor

.PHONY: test lint
test: ## Run Go tests (with -race) in every Go module
	@for m in $(GO_MODULES); do (cd $$m && go test -race ./...) || exit 1; done
lint: ## gofmt check and go vet in every Go module
	@out="$$(gofmt -l $(GO_MODULES))"; [ -z "$$out" ] || { echo "gofmt needed:"; echo "$$out"; exit 1; }
	@for m in $(GO_MODULES); do (cd $$m && go vet ./...) || exit 1; done
