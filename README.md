# MetricFerry

MetricFerry turns cumulative cgroup CPU counters and memory snapshots into workload metrics whose container generation, clock uncertainty, interval coverage, and recovery position are visible to callers. The authoritative identity is `(node, cgroup id, generation)`; container and workload names are descriptive only.

## What runs

- `identity` registers concrete cgroup lifetimes and stable Pod/controller UIDs.
- `sampler` calibrates node clocks, accepts idempotent batches, reads cgroup v2 fixtures, and writes checksum-protected binary frames.
- `delta` refuses cross-generation, reset, uncertain, gapped, or impossible intervals before computing CPU rates.
- `aggregate` clips intervals to a query window and returns per-member coverage evidence.
- `history` combines atomic JSON checkpoints, a SQLite interval catalog, v1 migration, retention plans, and corrupt-tail quarantine.
- `api` exposes registration, ingest, metrics, checkpoints, log inspection, and diagnostics.

## Quick start

```bash
go test ./...
go run ./examples/generate.go ./examples/fixtures
go run ./examples/demo.go
go run ./cmd/metricferry serve --data-dir ./var/metricferry --listen 127.0.0.1:9187
```

The validation-only fault endpoint is absent unless the process starts with `--enable-faults`. Its points are `after_log_append`, `before_delta_apply`, `after_aggregate_apply`, and `before_checkpoint_save`.

## HTTP contract

Register a clock anchor and concrete instance before sending samples. Every batch carries a node, batch ID, declared sequence range, and samples with cumulative counters. Query by stable UID:

```text
GET /v1/metrics/controller/{controller-uid}?start=...&end=...&min_coverage=0.8
GET /v1/metrics/pod/{pod-uid}?start=...&end=...&min_coverage=1
```

`complete` means every expected member lifetime in the window has reliable interval coverage. `partial` meets the requested threshold but contains a gap. `insufficient_coverage` is returned with HTTP 422 and reasons; a number is not silently promoted to a reliable metric.

## Persistence and recovery

`samples.mfr` is an append-only v2 frame log with sequence and CRC32C. `state/CURRENT.json` atomically points at a hashed checkpoint. `state/catalog.sqlite` indexes identities and intervals for bounded queries and retention. Startup rejects a truncated log tail; `repair-log --confirm` truncates only to the last verified frame after an operator has recorded the diagnostic. A checkpoint restores identity before delta and aggregate state, then replays frames after its committed offset.

`examples/fixtures/v1-samples.jsonl` represents the prior name-based millisecond format. Migration resolves a record only when exactly one registered lifetime contains its observed time; ambiguous rows go to the quarantine report instead of being assigned by name.

## Real cgroup reading

`sampler.CgroupReader` defaults to `/sys/fs/cgroup` and reads `cpu.stat`, `memory.current`, `memory.stat`, and `memory.events`. Its root can point at `examples/fixtures/cgroup` in tests or demos. The reader does not require a Docker socket or privileged mount.

## Failure validation

On Linux run `scripts/baseline.sh` for the native suite and end-to-end demo, or `scripts/failure-demo.sh` for injected crash and corrupt-tail cases. The author-side task material and hidden scenarios are deliberately outside this production repository.

