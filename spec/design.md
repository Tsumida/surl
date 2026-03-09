# Goal

This project is going to build a simple short URL service, named Surl. 

This document specifies the overall architecture and data model for Surl.

# Requirements

- We use `github.com/tsumida/lunaship` as golang framework (Logging, tracing & metric). See `main.go` and lunaship for details. 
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
  "status": "Working",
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

## SQL
Tables:
- mapping, for data model.
- mapping_deleted, for deleted URL mapping. We use a separate table for better performance since deleted URL mapping will not be queried in `/map` endpoint.
  
SQL Standard, See `spec/sql_standard.md` for details.
### DDL
```sql
-- todo

```

## Error code
- 1000404: not found.

## Caching

Redis key design:
- key=`surl:url:{short_url}`, value=`{"dummy_flag":true}` | `json(mapping)`.

We use cache aside strategy: `/map` checks Redis first and then MySQL.

When `/create`, `/enable`, `/disable`, `/delete` are invocated, first update MySQL and then delete keys in Redis. In the next `/map` invocation, the latest will be loaded into Redis.

Use `SingleFlight` to reduce MySQL and Redis traffic.

Negative caching for non-exist short_code: We use a dummy json `{"dummy_flag":true}` to indicate the short_code does not exist, with a short TTL (e.g. like 30s + rand(0, 5s)).

## Capacity estimation
- At most 62^12 mapping.

# Verification

## Acceptance test
- We create a mapping of `www.baidu.com`, suppose we got `surl.dev/abcdef123456`
- Use `curl -vvv http://surl.dev/abcdef123456` and we expect resposne from baidu.