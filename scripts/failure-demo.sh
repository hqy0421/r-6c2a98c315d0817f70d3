#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
go test ./service -run TestInjectedCrashLeavesReplayableLog -count=1 -v
go test ./sampler -run 'TestFrameLogDetectsAndRepairsTruncatedTail|TestFrameLogRejectsChecksumMutation' -count=1 -v

