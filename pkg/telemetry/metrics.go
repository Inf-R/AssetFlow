package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	HTTPRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "assetflow_http_requests_total",
			Help: "Total number of HTTP requests handled by api-gateway.",
		},
		[]string{"method", "path", "status"},
	)

	HTTPRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "assetflow_http_request_duration_seconds",
			Help:    "HTTP request latency distribution in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "path"},
	)

	UploadsPresignedTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "assetflow_uploads_presigned_total",
			Help: "Total number of direct-to-S3 presigned upload URLs issued.",
		},
	)

	UploadsCompletedTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "assetflow_uploads_completed_total",
			Help: "Total number of uploads verified via HeadObject and published to Redpanda.",
		},
	)
)
