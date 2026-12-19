package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const ctxRequestID = "vela.requestId"

// hardening sets conservative security headers and a request correlation ID on
// every response, including 404/405 and unauthenticated endpoints.
func (a API) hardening() gin.HandlerFunc {
	return func(c *gin.Context) {
		header := c.Writer.Header()
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("X-Frame-Options", "DENY")
		header.Set("Referrer-Policy", "no-referrer")
		header.Set("Content-Security-Policy", "frame-ancestors 'none'")
		id := requestID(c.GetHeader("X-Request-Id"))
		c.Set(ctxRequestID, id)
		header.Set("X-Request-Id", id)
		c.Next()
	}
}

func requestID(provided string) string {
	if validRequestID(provided) {
		return provided
	}
	return uuid.NewString()
}

// validRequestID accepts 1..128 visible ASCII characters with no spaces or
// control characters.
func validRequestID(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 0x21 || value[i] > 0x7e {
			return false
		}
	}
	return true
}

func notFound(c *gin.Context) {
	c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
}

func methodNotAllowed(c *gin.Context) {
	c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method not allowed"})
}
