package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// HTTP metrics
var (
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "analytic",
		Subsystem: "http",
		Name:      "requests_total",
		Help:      "Total number of HTTP requests by method, path and status code.",
	}, []string{"method", "path", "status"})

	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "analytic",
		Subsystem: "http",
		Name:      "request_duration_seconds",
		Help:      "HTTP request latency in seconds.",
		Buckets:   prometheus.DefBuckets,
	}, []string{"method", "path"})
)

// Kafka consumer metrics
var (
	KafkaMessagesConsumed = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "analytic",
		Subsystem: "kafka",
		Name:      "messages_consumed_total",
		Help:      "Total Kafka messages consumed.",
	}, []string{"topic", "result"}) // result: success | error

	KafkaConsumeErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "analytic",
		Subsystem: "kafka",
		Name:      "consume_errors_total",
		Help:      "Total errors during Kafka consume by stage.",
	}, []string{"topic", "stage"}) // stage: read | unmarshal | insert
)

// ClickHouse / repository metrics
var (
	CHInsertBatchTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "analytic",
		Subsystem: "clickhouse",
		Name:      "insert_batch_total",
		Help:      "Total ClickHouse batch inserts.",
	}, []string{"result"}) // result: success | error

	CHInsertBatchRows = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: "analytic",
		Subsystem: "clickhouse",
		Name:      "insert_batch_rows",
		Help:      "Number of rows per ClickHouse batch insert.",
		Buckets:   []float64{1, 5, 10, 50, 100, 500, 1000},
	})

	CHInsertDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "analytic",
		Subsystem: "clickhouse",
		Name:      "insert_duration_seconds",
		Help:      "ClickHouse batch insert latency in seconds.",
		Buckets:   prometheus.DefBuckets,
	}, []string{"result"})

	CHQueryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "analytic",
		Subsystem: "clickhouse",
		Name:      "query_total",
		Help:      "Total ClickHouse SELECT queries.",
	}, []string{"result"})

	CHQueryDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "analytic",
		Subsystem: "clickhouse",
		Name:      "query_duration_seconds",
		Help:      "ClickHouse query latency in seconds.",
		Buckets:   prometheus.DefBuckets,
	}, []string{"result"})
)
