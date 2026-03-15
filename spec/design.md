# Goal

This project is going to build a simple short URL service, named Surl. 

This document specifies the overall architecture and data model for Surl.

# Requirements

This is the code style and requirements for Surl:
- We use `github.com/tsumida/lunaship` as golang framework (Logging, tracing & metric). See scaffol under `main.go` and lunaship for details. 
- We use MySQL 8.0 for date persistence.
- We use redis for caching. 
- We use `protobuf` to define API, request, response and data models. See `api.proto` for details.
- We use `grpc` for Backend-frontend communication. And we use `buf` to generate stub codes (see `makefile`). 
- Each endpoint has their own XXXReq\XXXRsp struct for independent evolution. 
- Data model should be independent of API model since fields of Req\Rsp maybe invalid. For example, we have `CreateReq` and `URLMapping` Object. CreateReq is working at API layer and `URLMapping` in domain layer.
- Since it's a soft-state service, we need a explict `ready` state to indicate the service is ready to serve traffic.

# Design

## Endpoints
- [ ] Add basic management endpoints:
  - [ ] `/create`, create a URL mapping
  - [ ] `/delete`, delete a URL mapping
  - [ ] `/disable`, disable a URL mapping but not delete it.
  - [ ] `/enable`, enable a URL mapping.
  - [ ] `/get`, get URL mapping details. 
- [ ] Add URL mapping endpoint: `/map`, redirect to the original URL.
- [ ] Endpoint for pod health check: `/health`

Endpoint surface:
- Public redirect HTTP path: `GET /{short_code}`.
- Public health HTTP path: `GET /health`.
- Internal/admin RPCs: `/create`, `/delete`, `/disable`, `/enable`, `/get`, `/map`.
- HTTP `GET /{short_code}` must call internal `/map`, then translate RPC result to HTTP response based on `HTTP Contract`.

## Data model
| Field | Description |
| ----------- | ----------------------------- - |
| id | Primary key (auto incremen) |
| short_code | Short link ID in base62, unique key, with at most 12 characters. Unique key |
| status | "Draft", "Working", "Disabled", "Deleted" |
| long_url | Original URL, with up-to 1024 characters |
| expire_at | Expiration time, ms, UTC timestamp. 0 means No expiration |
| created_at | Creation time, ms, UTC timestamp |
| updated_at | Last updated, ms, UTC timestamp |
| deleted_at | Deletion time, ms, UTC timestamp, 0 if not deleted |
| click_count | Click count, incremented on each `/map` |
| version | Fencing token for concurrency controlling. |

State machine:
- * -> `Draft`: Creation. 
- `Draft` -> `Working`: when the URL mapping is actually working. 
- `Working` -> `Working`: for duplicated creation. 
- `Working` \ `Disabled` -> `Disabled`: when user disable a URL mapping.
- `Disabled` -> `Working`: when user enable a URL mapping.
- `Working` \ `Disabled` -> `Deleted`: when user delete a URL mapping. (Physically deleted from DB).


## User story
### Creation
User creates a URL mapping with `CreateReq` and the initial status is `Draft`, with click_count=0, created_at=updated_at=now: 
Req: 
```json
{
  "long_url": "www.baidu.com?k1=v1&k2=v2",
  "expire_at": 1700000000000
}
```
And we got Rsp showing the mapping isn't working: 
```json
{
  "id": 10000001,
  "short_code": "ahdsad12asdu",
  "status": "Draft",
  "click_count": 0,
  "created_at": 1690000000000,
  "updated_at": 1690000000000
}
```
User waits seconds and call `/get` and finally got:
```json
{
  "id": 10000001,
  "short_code": "ahdsad12asdu",
  "status": "Working",
  "click_count": 0,
  "created_at": 1690000000000,
  "updated_at": 1695000000000
}
```
Now the mapping is working, call `/map` and we got: 
```json
{
  "id": 10000001,
  "short_code": "ahdsad12asdu",
  "long_url": "www.baidu.com?k1=v1&k2=v2",
  "status": "Working",
  "click_count": 1,
  "created_at": 1690000000000,
  "updated_at": 1700000000000
}
```

### Disable
User than call `/disable` for temporarily disable the URL mapping. The status becomes `Disabled`.
Req:
```json
{
  "id": 10000001
}
```
Rsp:
```json
{
  "id": 10000001,
  "short_code": "ahdsad12asdu",
  "status": "Disabled",
  "click_count": 0,
  "created_at": 1690000000000,
  "updated_at": 1695000000000
}
```
In this moment, `/map` returns non-exist: 
```json
{
  "code": 1000404,
  "msg": "not-found"
}
```
### Enable
User then call `/enable` to enable the URL mapping. The status becomes `Working`.
Req:
```json
{
  "id": 10000001
}
```
Rsp:
```json
{
  "id": 10000001,
  "short_code": "ahdsad12asdu",
  "status": "Working",
  "click_count": 0,
  "created_at": 1690000000000,
  "updated_at": 1700000000000
}
```

User then call `/map` to get the original URL and click_count becomes 1.
Req:
```json
{
  "short_code": "ahdsad12asdu"
}
```
Rsp:
```json
{
  "long_url": "www.baidu.com?k1=v1&k2=v2"
}
```

### Get mapping details
We can check the URL mapping details with `/get` endpoint.
Req:
```json
{
  "id": 10000001
}
```
Rsp:
```json
{
  "id": 10000001,
  "short_code": "ahdsad12asdu",
  "long_url": "www.baidu.com?k1=v1&k2=v2",
  "status": "Working",
  "click_count": 1,
  "created_at": 1690000000000,
  "updated_at": 1700000000000
}
```

### Deletion
User wants to delete the URL mapping, then call `/delete` endpoint. The URL mapping is physically deleted from DB.
Req:
```json
{
  "id": 10000001
}
```
Rsp: (Empty)
```json
{}
```
We can then check the history by `/get`:
Req:
```json
{
  "id": 10000001
}
```
Rsp:
```json
{
  "id": 10000001,
  "short_code": "ahdsad12asdu",
  "long_url": "www.baidu.com?k1=v1&k2=v2",
  "status": "Deleted",
  "click_count": 1,
  "created_at": 1690000000000,
  "updated_at": 1700000000000
}
```

# Detailed Design

## HTTP Contract

Surl exposes both HTTP paths and gRPC endpoints.

The public traffic flow should be:
- Client sends `GET http://surl.dev/{short_code}`
- HTTP handler calls internal gRPC `/map` (for unified observability in lunaship)
- gRPC result is translated back to HTTP response

External client-visible behavior:
- `302 Found` + `Location: {long_url}` when mapping is `Working` and not expired.
- `404 Not Found` when mapping is not working (`Draft` / `Disabled` / `Deleted`) or does not exist.
- `503 Service Unavailable` when service readiness is false.

Internal gRPC behavior:
- `/map` returns mapping/domain information (`long_url`, `status`, etc.) for service-side logic and metrics.
- HTTP layer is responsible for converting gRPC `/map` success into redirect status + `Location` header.

Client examples:
```bash
# inspect redirect response from surl
curl -i http://surl.dev/abcdef123456

# follow redirect and get downstream page
curl -L http://surl.dev/abcdef123456
```

## SQL
Tables:
- mapping, for data model.
- mapping_deleted, for deleted URL mapping. We use a separate table for better performance since deleted URL mapping will not be queried in `/map` endpoint.
  
SQL Standard, See `spec/sql_standard.md` for details.

Status encoding:
- `0`: Draft
- `1`: Working
- `2`: Disabled
- `3`: Deleted (only used in `mapping_deleted`)

### DDL
```sql
SET NAMES utf8mb4;
CREATE DATABASE IF NOT EXISTS surl DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
USE surl;

CREATE TABLE IF NOT EXISTS `mapping` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
  `short_code` varchar(12) NOT NULL DEFAULT '' COMMENT 'base62 short code',
  `status` tinyint unsigned NOT NULL DEFAULT 0 COMMENT '0:Draft 1:Working 2:Disabled',
  `long_url` varchar(1024) NOT NULL DEFAULT '' COMMENT 'origin url without scheme normalization',
  `expire_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'expire time in ms, 0 means never expire',
  `click_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'redirect count',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'fencing token for optimistic concurrency control',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  `updated_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last update time in ms',
  PRIMARY KEY (`id`),
  UNIQUE KEY `udx_short_code` (`short_code`),
  KEY `idx_status_expire` (`status`, `expire_at`),
  KEY `idx_updated_at` (`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='active url mapping';

CREATE TABLE IF NOT EXISTS `mapping_deleted` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT COMMENT 'archive record id',
  `origin_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'origin row id in mapping table',
  `short_code` varchar(12) NOT NULL DEFAULT '' COMMENT 'base62 short code',
  `status` tinyint unsigned NOT NULL DEFAULT 0 COMMENT '0:Draft 1:Working 2:Disabled 3:Deleted',
  `long_url` varchar(1024) NOT NULL DEFAULT '' COMMENT 'origin url',
  `expire_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'expire time in ms',
  `click_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'redirect count before deletion',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last version in active table',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  `updated_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last update time in ms',
  `deleted_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'deletion time in ms',
  PRIMARY KEY (`id`),
  UNIQUE KEY `udx_origin_id` (`origin_id`),
  KEY `idx_short_code_deleted_at` (`short_code`, `deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='deleted url mapping archive';

```

### Write path rules
- `/create`: insert into `mapping` with `status=0`, then async/sync move to `status=1`.
- `/disable`: `UPDATE mapping SET status=2, version=version+1, updated_at=? WHERE id=? AND version=?`.
- `/enable`: `UPDATE mapping SET status=1, version=version+1, updated_at=? WHERE id=? AND version=?`.
- `/delete`: transactionally insert into `mapping_deleted` with `status=3` then delete from `mapping`.
- `/map`: increment click count only for `status=1` and non-expired rows:
  `UPDATE mapping SET click_count=click_count+1, updated_at=? WHERE id=? AND status=1 AND (expire_at=0 OR expire_at>?)`.

## Error code
- 1000404: not found.
- 1000400: bad request (invalid args, malformed short_code)
- 1000403: forbidden (operation is not allowed for current state)
- 1000409: conflict (version conflict for optimistic concurrency control)
- 1000503: service not ready

Mapping guideline:
- gRPC and internal errors should use above business codes.
- External redirect endpoint should return HTTP status first (`302`, `404`, `503`), and may include business code in logs/metrics instead of response body.

## Caching

Redis key design:
- key=`surl:url:{short_code}`, value=`{"dummy_flag":true}` | `json(mapping)`.

We use cache aside strategy: `/map` checks Redis first and then MySQL.

When `/create`, `/enable`, `/disable`, `/delete` are invocated, first update MySQL and then delete keys in Redis. In the next `/map` invocation, the latest will be loaded into Redis.

Use `SingleFlight` to reduce MySQL and Redis traffic.

Negative caching for non-exist short_code: We use a dummy json `{"dummy_flag":true}` to indicate the short_code does not exist, with a short TTL (e.g. like 30s + rand(0, 5s)).

## Capacity estimation
- At most 62^12 mapping.

# Verification

## Acceptance test
- We create a mapping of `www.baidu.com`, suppose we got `surl.dev/abcdef123456`
- `curl -i http://surl.dev/abcdef123456` should show `HTTP/1.1 302 Found` and `Location: www.baidu.com?...`
- `curl -L http://surl.dev/abcdef123456` should fetch content from baidu.

# Change logs
