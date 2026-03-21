# Background

The QPS of the `/Create` is lower than expected (<140 QPS， latency p99=0.997s), so we expect to first analyze its performance bottleneck and attempt to improve the performance.


# Goal

# Facts
- Integration test: `tmp/cache_update_k3s_test.go`
- Endpoint entry point: `internal/surl/app/service.go`, line 124. 
- Environment for stress test: 
  - CPU: Intel Core i7-6700HQ, 2.60 GHz, 4 cores, L3 cache 6MB.
  - DRAM: 12GB DDR4.
  - Disk: 960GB Sata SSD, with up to 500MB/s write bandwidth.
  - MySQL, Redis and Kafka are deployed in the same cluster, without CPU limit. 

# Plan 
## Suspected bottlenecks
- Insufficient CPU and memory resources.
- Grpc with one channel. 
- Mysql connection pool.
- Too click event leads to producer failure. 
- Other things we don't know yet. We need profile for further analysis.

## CPU & Mem

We see that the root span take a lot of time, while IO takes only small part ot it. 
So there may be a CPU bottleneck. We then incr the CPU from 100m to 2000m. 

```sh
➜  surl git:(feature/async-counting-fix) go test -v -count=1 ./tmp -run TestBulkCreateMappings
=== RUN   TestBulkCreateMappings
    cache_update_k3s_test.go:89: bulk create finished: total=100000 created=100000 reused=0 concurrency=64 duration=1m28.145668833s throughput=1134.49 req/s
--- PASS: TestBulkCreateMappings (88.16s)
PASS
ok      github.com/tsumida/surl/tmp     88.170s

➜  surl git:(feature/async-counting-fix) go test -v -count=1 ./tmp -run TestBulkCreateMappings
=== RUN   TestBulkCreateMappings
    cache_update_k3s_test.go:89: bulk create finished: total=100000 created=100000 reused=0 concurrency=64 duration=1m26.640910112s throughput=1154.19 req/s
--- PASS: TestBulkCreateMappings (86.66s)
PASS
ok      github.com/tsumida/surl/tmp     86.661s
```
Improvement:
- P99 from 997ms to 105ms
- QPS from 140 to 1154

## Batching produce

QPS of `/Map` is about 1k, since it produce one message per request. 
If the input channel is full, the message will be dropped. So we need a background loop to batch produce messages.

## Profile analysis

# Verification 

