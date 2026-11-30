#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
go test ./...
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
go run ./examples/generate.go "$tmp/fixtures"
go run ./examples/demo.go >"$tmp/demo.json"
test -s "$tmp/demo.json"
grep -q '"status":"complete"' "$tmp/demo.json"
echo "metricferry baseline passed"

