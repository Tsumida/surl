# Background

The QPS of the `/Create` is lower than expected (<140 QPS， latency p99=0.997s), so we expect to first analyze its performance bottleneck and attempt to improve the performance.


# Goal

# Facts
- Integration test: `tmp/cache_update_k3s_test.go`
- Endpoint entry point: `internal/surl/app/service.go`, line 124. 

## Suspect 
- Insufficient CPU and memory resources.
- Grpc with one channel. 
- Mysql connection pool.
- Too click event leads to producer failure. 

## CPU & Mem

We see that the root span take a lot of time, while IO takes only small part ot it. 
So there may be a CPU bottleneck. We then incr the CPU from 100m to 1000m. 

We see that the latency is down (p99 from 977ms to 400ms)

Performance report:
- `/Create`: 350 QPS for bulk creation. With lantency p99 up to 400ms, since it's deployed with the MySQL and Redis. 
- `/map`: 


## Jaeger trace
Problem trace

```json
{"data":[{"traceID":"b87043d82717bad680936ceb9d3e1882","spans":[{"traceID":"b87043d82717bad680936ceb9d3e1882","spanID":"9ab1aa33cdeb2ab4","operationName":"mysql.query","references":[{"refType":"CHILD_OF","traceID":"b87043d82717bad680936ceb9d3e1882","spanID":"43f99519cab1275d"}],"startTime":1773817977380233,"duration":95919,"tags":[{"key":"duration.ms","type":"int64","value":95},{"key":"error.flag","type":"bool","value":false},{"key":"otel.scope.name","type":"string","value":"lunaship/mysql"},{"key":"remote.ip","type":"string","value":"mysql.tinyinfra.dev"},{"key":"remote.port","type":"int64","value":3306},{"key":"span.kind","type":"string","value":"client"},{"key":"target_type","type":"string","value":"mysql"}],"logs":[],"processID":"p1","warnings":null},{"traceID":"b87043d82717bad680936ceb9d3e1882","spanID":"72bd434312d410a0","operationName":"mysql.query","references":[{"refType":"CHILD_OF","traceID":"b87043d82717bad680936ceb9d3e1882","spanID":"43f99519cab1275d"}],"startTime":1773817977476344,"duration":101412,"tags":[{"key":"duration.ms","type":"int64","value":101},{"key":"error.flag","type":"bool","value":false},{"key":"otel.scope.name","type":"string","value":"lunaship/mysql"},{"key":"remote.ip","type":"string","value":"mysql.tinyinfra.dev"},{"key":"remote.port","type":"int64","value":3306},{"key":"span.kind","type":"string","value":"client"},{"key":"target_type","type":"string","value":"mysql"}],"logs":[],"processID":"p1","warnings":null},{"traceID":"b87043d82717bad680936ceb9d3e1882","spanID":"abe14c8e3a7fb957","operationName":"redis.set","references":[{"refType":"CHILD_OF","traceID":"b87043d82717bad680936ceb9d3e1882","spanID":"43f99519cab1275d"}],"startTime":1773817977973947,"duration":70066,"tags":[{"key":"duration.ms","type":"int64","value":70},{"key":"error.flag","type":"bool","value":false},{"key":"otel.scope.name","type":"string","value":"lunaship/redis"},{"key":"redis.command","type":"string","value":"set"},{"key":"remote.ip","type":"string","value":"redis.tinyinfra.dev"},{"key":"remote.port","type":"int64","value":6379},{"key":"span.kind","type":"string","value":"client"},{"key":"target_type","type":"string","value":"redis"}],"logs":[],"processID":"p1","warnings":null},{"traceID":"b87043d82717bad680936ceb9d3e1882","spanID":"43f99519cab1275d","operationName":"/surl.v1.SurlService/Create","references":[],"startTime":1773817977343895,"duration":836847,"tags":[{"key":"http.method","type":"string","value":"POST"},{"key":"otel.scope.name","type":"string","value":"lunaship/trace"},{"key":"rpc.system","type":"string","value":"connect"},{"key":"span.kind","type":"string","value":"server"}],"logs":[],"processID":"p1","warnings":null}],"processes":{"p1":{"serviceName":"lunaship","tags":[{"key":"telemetry.sdk.language","type":"string","value":"go"},{"key":"telemetry.sdk.name","type":"string","value":"opentelemetry"},{"key":"telemetry.sdk.version","type":"string","value":"1.24.0"}]}},"warnings":null}],"total":0,"limit":0,"offset":0,"errors":null}
```

# Plan

# Verification 

