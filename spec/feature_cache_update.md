# Background

Currently, `/map` updates MySQL click count and then writes the full mapping back to Redis. This is simple but has disadvantages:
1. Performance: `/map` becomes a write-heavy path.
2. Concurrency: concurrent `/map` calls can race on Redis writes and cause lost-update behavior for fields like `click_count` / `updated_at`.

# Goal

- Feature: async click count update (decouple click counting from mapping reads).
- Tool: add a `preheat` script to rebuild Redis from MySQL.

# Non-goals

- Perfect durability on producer crash. Bounded loss is acceptable.
- Updating `spec/design.md` now. That doc is stale for caching/counting; we will attach changelogs after this feature is finished.

# Correctness Semantics

We explicitly target these semantics:
- Click count is **eventually consistent**.
- Duplicate `/map` requests (retry with the same `req_id`) should **not** double count.
- Producer crash can cause bounded loss (at-most-once per `req_id` is acceptable).
- Consumer crash/restart must **not** double count due to Kafka replay.

# Endpoint / API Changes

## `/map` (public read path)

We simplify `/map` response and keep admin fields separate.
- Request: must carry `req_id` to dedupe duplicates.
- Response: return only fields needed for redirect and minimal observability.

Recommended API change (proto-level idea):
- `MapReq`: add `req_id`.
- `MapRsp`: return `long_url` and `updated_at` (instead of the full `UrlMapping`).

## Admin endpoints

Admin endpoints keep returning the full `UrlMapping` (existing proto object), but `click_count` is sourced from `surl_count` instead of being incremented inline by `/map`.

Endpoint behavior changes:
- `/create`: keep the same flow, but write-through `surl:map:{short_code}` in Redis after DB update.
- `/enable`, `/disable`: update DB then write-through `surl:map:{short_code}` in Redis.
- `/delete`:
  - move old mapping into `mapping_history`.
  - delete runtime data: `mapping` row, `surl_count` row, Redis `surl:map:{short_code}` and `surl:count:{short_code}`.
  - set a Redis tombstone to prevent late events from resurrecting count.

# Redis Key Design

Mapping metadata cache (write-through by admin endpoints, read by `/map`):
- `surl:map:{short_code} -> json`
  - recommended fields: `long_url`, `status`, `expire_at`, `updated_at`

Click count cache (derived from `surl_count`, can be rebuilt by `preheat`):
- `surl:count:{short_code} -> {"count":123, "ts_ms":1700000000000}`
  - `ts_ms` is the timestamp of the last applied click event (best-effort).

Request dedupe (cross-pod):
- `surl:req_dedup:{req_id} -> 1` (SET NX with TTL, e.g. 24h)

Delete tombstone:
- `surl:tombstone:{short_code} -> deleted_at_ms` (TTL >= max Kafka/event delay, e.g. 7d)

# Note on delete consistency
Redis tombstone is a best-effort optimization. Correctness must be enforced by MySQL `mapping_history` (see "Delete Semantics") so that deletion is respected even if Redis is lost/rebuilt.

# Kafka Topic

Topic: `surl-count-event`
- 1 partition (for simplicity)
- Key: use `short_code` as Kafka message key (future-proof if partitions increase)

Message schema (batch for throughput, still simple):
```json
{
  "events": [
    {
      "req_id": "req123456",
      "short_code": "123456abcdef",
      "ts_ms": 1700000000000
    },
    {
      "req_id": "req123457",
      "short_code": "123456abcdeg",
      "ts_ms": 1700000001000
    }
  ]
}
```

# Producer (inside `/map`)

## Resolve mapping (read-only)

`/map` should read `surl:map:{short_code}` to get `long_url` and metadata.
If cache-miss, fallback to MySQL and then populate Redis `surl:map:{short_code}` (read-through).

Concurrency note:
- Use `SingleFlight` (per `short_code`) for read-through to avoid cache stampede.

## Dedupe duplicate requests

We use `req_id` to distinguish duplicate `/map` requests (usually client retry).
- Before producing a click event, do `SET surl:req_dedup:{req_id} 1 NX EX <ttl>`.
- If the SET fails (already exists), treat as duplicate and do not produce click event.

Ordering choice (trade-off):
- Prefer `SET NX` first, then produce event. If Kafka produce fails, we do not retry (at-most-once per `req_id`).
  - Rationale: for counting, occasional loss is acceptable; double-count is worse.

Requirement:
- `req_id` must be globally unique for at least the dedupe TTL window (e.g. use gateway request id, or generate a UUID in the edge).

Failure policy (keep `/map` reliable):
- If Redis dedupe is unavailable, skip producing the click event (lossy, but prevents double-count).
- If Kafka produce fails, `/map` should still succeed; record the failure via logs/metrics.

# Consumer

Consumer subscribes to `surl-count-event` and updates MySQL (`surl_count`) and Redis (`surl:count:*`).

## Idempotency + Crash Recovery

Kafka may deliver messages again after a consumer crash/rebalance. To avoid double counting, we persist progress in MySQL and apply `(counts + progress)` atomically in a single transaction.

High-level algorithm for each Kafka message `(topic, partition, offset, payload)`:
1. Aggregate `payload.events` to `(short_code -> inc_count, max_ts_ms)`.
2. Filter deleted short codes (authoritative):
   - Query `mapping_history` by `short_code IN (...)` and drop those short codes from this message.
   - Optionally also check Redis `surl:tombstone:{short_code}` to avoid DB work for obvious deletions.
3. Begin MySQL transaction.
4. `SELECT last_applied_offset FROM surl_consumer_progress WHERE (...) FOR UPDATE`.
5. If `offset <= last_applied_offset`: replay, commit transaction and do nothing.
6. Else:
   - Upsert `surl_count` for each short_code:
     - `click_count += inc_count`
     - `updated_at = max(updated_at, max_ts_ms)` (or set to `now_ms`, choose one convention)
     - `version = version + 1`
   - Update `surl_consumer_progress.last_applied_offset = offset`.
   - Commit transaction.
7. Best-effort update Redis:
   - For each short_code, update `surl:count:{short_code}` (write count and ts_ms).
   - Redis errors are tolerated; `preheat` repairs Redis from MySQL.

Kafka offset commit rule:
- Commit Kafka offsets only after the MySQL transaction has committed successfully.

## "Single consumer" guard (optional)

Kafka consumer group already ensures one owner per partition. To prevent accidental double-running with a different consumer-group, we can add an additional guard:
- Acquire a MySQL advisory lock (e.g. `GET_LOCK`) with key `surl:count_consumer`.
- Only proceed if lock is acquired; otherwise exit.

This guard is optional; correctness still relies on progress-based idempotency.

# MySQL Tables / DDL

Follow `spec/sql_standard.md`.

```sql
SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS `surl_count` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
  `short_code` varchar(12) NOT NULL DEFAULT '' COMMENT 'base62 short code',
  `click_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'total click count',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'version for optimistic concurrency',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  `updated_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last update time in ms',
  PRIMARY KEY (`id`),
  UNIQUE KEY `udx_short_code` (`short_code`),
  KEY `idx_updated_at` (`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='click count per short code';

CREATE TABLE IF NOT EXISTS `surl_consumer_progress` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
  `consumer_group` varchar(128) NOT NULL DEFAULT '' COMMENT 'kafka consumer group',
  `topic` varchar(128) NOT NULL DEFAULT '' COMMENT 'kafka topic',
  `partition_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'kafka partition id',
  `last_applied_offset` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last applied kafka offset (inclusive)',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'version for optimistic concurrency',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  `updated_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last update time in ms',
  PRIMARY KEY (`id`),
  UNIQUE KEY `udx_group_topic_partition` (`consumer_group`, `topic`, `partition_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='consumer progress for idempotent apply';
```

# Delete Semantics (mapping_history)

`/delete` must be atomic at DB level:
- transactionally move the mapping row into `mapping_history`.
- delete mapping from active table.
- delete `surl_count` row for this short_code (clear all data).

Then best-effort Redis cleanup:
- delete `surl:map:{short_code}` and `surl:count:{short_code}`.
- set `surl:tombstone:{short_code}` so late Kafka events can be ignored quickly (optional; correctness is still enforced by `mapping_history`).

Schema note:
- `mapping_history` must be queryable by `short_code` efficiently (consumer filter), so it needs an index on `short_code` (and optionally `deleted_at`).

Redis atomicity note:
- Prefer using a small Lua script in `/delete` to delete multiple keys and set tombstone atomically (single round trip).
- If Redis Cluster is used, all keys in the Lua script must be in the same hash slot. Use a hash tag like `surl:{short_code}:map`, `surl:{short_code}:count`, `surl:{short_code}:tombstone`.

Example Lua script:
```lua
-- KEYS[1] = mapping key
-- KEYS[2] = count key
-- KEYS[3] = tombstone key
-- ARGV[1] = deleted_at_ms
-- ARGV[2] = tombstone_ttl_seconds
redis.call("DEL", KEYS[1], KEYS[2])
redis.call("SET", KEYS[3], ARGV[1], "EX", ARGV[2])
return 1
```

# Preheat Script

Purpose: rebuild Redis from MySQL after Redis loss, cache purge, or to fix drift.
- Load mappings into `surl:map:{short_code}`.
- Load `surl_count` into `surl:count:{short_code}`.
- Do not change Kafka offsets.

# Release Strategy

- Stop old consumer first.
- Launch new consumer with the same consumer group, so it continues from Kafka committed offsets.

# Metrics (minimum)

- `map_req_dedup_hit_total`: number of duplicate `/map` requests skipped by `req_id`.
- `consumer_apply_latency_ms`, `consumer_db_tx_errors_total`.
- `consumer_replay_skipped_total`: replay detected by `offset <= last_applied_offset`.
- `consumer_redis_apply_errors_total`.
- Kafka lag for `surl-count-event`.

# Verification 

## Integration test

We can use `tmp/create.sh` to create a new mapping, and `curl -vvv -sS http://127.0.0.1:8080/{short_code}` to get the actual URL. 

We then check both MySQL and Redis to verify the click count is updated correctly, and that duplicate requests with the same `req_id` do not increase the count.