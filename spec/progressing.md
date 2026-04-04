# Summary

## In progress
- [] `/Create` endpoint performance improvement, see `spec/feature_perf_improve.md` for details.
- [x] Added a buffered Kafka count producer that flushes every `500` events or `1s` to reduce `kafka producer queue full` during stress load.
- [x] Added `scripts/run_stress_with_profile.sh` to wrap a stress command with `/pprof/start` and `/pprof/stop`, then copy dumped profile artifacts from the `surl` pod into `./tmp`.

## TODO
- [] No negative caching leads to Redis error (in trace). We need to add `{"dummy_flag": true}` with 5mintue TTL to prevent this.
- [] Request deduplication with too long TTL. 
- [] New test scenario: restart consumer during in-flight load and verify no double count after recovery.
Add deterministic fuzzing case from spec.
- [] The deterministic fuzzing section is still marked todo in the spec and not implemented yet.

## Done

- [x] Fixed deterministic short-code generation to always emit 16-character uppercase hex so `/create` output is accepted by `/map` validation.

- [x] Switched `/map` click-event handoff to the batch-oriented publisher interface and create a fresh async trace/span per flushed Kafka batch so request traces are not reused across mixed batches.

- [x] Tightened HTTP redirect routing so invalid probe-like paths such as `/service` no longer fall through to internal `/Map` and produce `invalid short code`.
- [x] Run full live integration verification in your environment. Start stack and run integration tests to confirm real data path through Kafka, MySQL, Redis.
- [x] Restored `tools/modelgen` as an isolated Go module so generator-only GORM dependencies do not conflict with runtime GORM upgrades in the root module.
- [x] Added `tmp/cache_update_k3s_test.go` for live k3s verification of bulk mapping creation and random redirect `Location` header checks.
- [x] Split live tmp coverage into a dedicated bulk-create test and `TestConcurrentMap`, which loads 100k deterministic mappings into memory and validates concurrent `/map` redirect throughput against expected `Location` headers.

# Change logs
PRD: `spec/feature_cache_update.md`.

We completed the first end-to-end implementation slice for async click counting integration tests, including runtime wiring, consumer cleanup, and executable verification tests.

1. Updated `docker-compose.yml` to include kafka service. 
2. Consumer refactor done (clearer flow, same behavior).
3. Integration test suite implemented.

Refactored short-code generation to deterministic hash-based output from `long_url`.

1. Replaced time/sequence-based short code generation with `xxhash(long_url)` encoded as base62.
2. Changed create semantics so duplicate `long_url` now deterministically hits the same `short_code` and is rejected as conflict.
3. Added service tests for deterministic short-code generation and duplicate create rejection.
