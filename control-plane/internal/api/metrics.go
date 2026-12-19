package api

import (
	"log/slog"
	"net/http"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/gin-gonic/gin"
)

func (a API) logger() *slog.Logger {
	if a.Logger != nil {
		return a.Logger
	}
	return slog.Default()
}

func (a API) metrics() *metrics.Metrics {
	if a.Metrics != nil {
		return a.Metrics
	}
	return metrics.Default()
}

func (a API) serveMetrics(c *gin.Context) {
	if a.MetricsDisabled {
		c.JSON(http.StatusNotFound, gin.H{"error": "metrics are disabled"})
		return
	}
	a.metrics().Handler().ServeHTTP(c.Writer, c.Request)
}

// auditDenied records an authorization rejection without any credential or
// header material. The route uses the matched template so identifiers never
// become audit field values.
func (a API) auditDenied(c *gin.Context, status int) {
	route := c.FullPath()
	if route == "" {
		route = "unmatched"
	}
	audit.Log(a.logger(), "auth.denied", audit.ResultDenied,
		"method", c.Request.Method, "route", route, "status", status)
}
