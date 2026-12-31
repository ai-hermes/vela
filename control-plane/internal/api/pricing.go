package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/gin-gonic/gin"
)

var pricingETag = regexp.MustCompile(`^"([a-z0-9][a-z0-9-]{0,63})"$`)

type runBudgetPricingStore interface {
	CurrentPricing(context.Context) (store.PricingVersion, error)
	PublishPricing(ctx context.Context, table []byte, expectedCurrent, actor string) (store.PricingVersion, error)
}

func (a API) getRunBudgetPricing(c *gin.Context) {
	pricing, ok := a.Store.(runBudgetPricingStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "run budget pricing is unavailable"})
		return
	}
	current, err := pricing.CurrentPricing(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "run budget pricing is unavailable"})
		return
	}
	writeRunBudgetPricing(c, http.StatusOK, current)
}

func (a API) publishRunBudgetPricing(c *gin.Context) {
	actor := adminPrincipal(c)
	if actor == "" {
		c.JSON(http.StatusForbidden, gin.H{"error": "admin principal is unavailable"})
		return
	}
	fail := func(status int, message string) {
		audit.Log(a.logger(), "pricing.publish", audit.ResultFailure, "actor", actor, "status", status)
		c.JSON(status, gin.H{"error": message})
	}
	tags := c.Request.Header.Values("If-Match")
	var match []string
	if len(tags) == 1 {
		match = pricingETag.FindStringSubmatch(strings.Trim(tags[0], " \t"))
	}
	if match == nil {
		fail(http.StatusBadRequest, "If-Match must contain one strong pricing version ETag")
		return
	}

	// The router has already wrapped this body with the 70 KiB MaxBytesReader.
	table, err := io.ReadAll(c.Request.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			fail(http.StatusRequestEntityTooLarge, "pricing request body exceeds 70 KiB")
		} else {
			fail(http.StatusBadRequest, "could not read pricing request body")
		}
		return
	}
	pricing, ok := a.Store.(runBudgetPricingStore)
	if !ok {
		fail(http.StatusServiceUnavailable, "run budget pricing is unavailable")
		return
	}
	published, err := pricing.PublishPricing(c.Request.Context(), table, match[1], actor)
	switch {
	case err == nil:
		writeRunBudgetPricing(c, http.StatusCreated, published)
	case errors.Is(err, domain.ErrPricingTableTooLarge):
		fail(http.StatusRequestEntityTooLarge, "canonical pricing table exceeds 64 KiB")
	case errors.Is(err, store.ErrInvalidPricingTable):
		fail(http.StatusBadRequest, "invalid pricing table")
	case errors.Is(err, store.ErrPricingConflict):
		fail(http.StatusPreconditionFailed, "current pricing version changed")
	default:
		fail(http.StatusServiceUnavailable, "run budget pricing is unavailable")
	}
}

func writeRunBudgetPricing(c *gin.Context, status int, version store.PricingVersion) {
	c.Header("ETag", `"`+version.Version+`"`)
	c.PureJSON(status, gin.H{
		"version": version.Version,
		"digest":  version.Digest,
		"table":   json.RawMessage(version.Canonical),
	})
}
