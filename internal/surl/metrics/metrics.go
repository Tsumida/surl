package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	MapReqDedupHitTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "map_req_dedup_hit_total",
		Help: "Number of duplicate /map requests skipped by req_id.",
	})

	ConsumerReplaySkippedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "consumer_replay_skipped_total",
		Help: "Number of Kafka replay messages skipped by progress check.",
	})

	ConsumerDBTxErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "consumer_db_tx_errors_total",
		Help: "Number of MySQL transaction errors in consumer apply path.",
	})

	ConsumerRedisApplyErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "consumer_redis_apply_errors_total",
		Help: "Number of Redis apply errors in consumer.",
	})

	ConsumerApplyLatencyMS = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "consumer_apply_latency_ms",
		Help:    "Latency of applying a Kafka message to MySQL (ms).",
		Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000},
	})
)

func init() {
	// DefaultRegisterer is safe here because this package is only initialized once per process.
	prometheus.MustRegister(
		MapReqDedupHitTotal,
		ConsumerReplaySkippedTotal,
		ConsumerDBTxErrorsTotal,
		ConsumerRedisApplyErrorsTotal,
		ConsumerApplyLatencyMS,
	)
}
