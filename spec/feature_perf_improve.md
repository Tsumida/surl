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

## Profile analysis
### Creation 
- Insufficient CPU resource limits the tps. We got only 140 TPS for bulk creation.
- A lot of info logs. 
- `/Create` commit once per request, leads to MySQL 1040 error (too many connections) while up to 512 concurrent client. A background batcher will imrpove this.  
- We got 2.5k TPS with 256 clients, and 3.0k TPS with 512 clients.
- TPS drops from 2.5k to 2.1k when we add an extra span for `enqueue()`. 
- We gain 3.0k TPS (256 client) with trace sampling rate 0.001.

### Map
- One kafka message per request at `/Map`
