package middleware

import (
	"strconv"
	"time"

	"github.com/Inf-R/assetflow/pkg/telemetry"
	"github.com/gin-gonic/gin"
)

// PrometheusMetrics records HTTP request counts and latency histograms using route patterns
// (c.FullPath) to avoid high-cardinality label explosion from dynamic UUID path parameters.
func PrometheusMetrics() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		path := c.FullPath()
		if path == "" {
			path = "unmatched"
		}
		if path == "/metrics" {
			return
		}

		status := strconv.Itoa(c.Writer.Status())
		telemetry.HTTPRequestsTotal.WithLabelValues(c.Request.Method, path, status).Inc()
		telemetry.HTTPRequestDuration.WithLabelValues(c.Request.Method, path).Observe(time.Since(start).Seconds())
	}
}
