#!/usr/bin/env bash
# Compile the release binary. The Dockerfile and CI (compile:delphi) both call this, so the flags
# have one home.
#   build-release.sh <amd64|arm64> <output file>
set -euo pipefail
CGO_ENABLED=0 GOOS=linux GOARCH="$1" go build -trimpath -ldflags="-s -w" -o "$2" ./cmd/delphi
