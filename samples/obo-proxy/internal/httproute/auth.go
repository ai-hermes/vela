// Package httproute verifies the gateway's Actor identity projection and
// prepares requests for registered HTTPS routes.
package httproute

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	// ActorJWTHeader is the header reserved for the authenticated gateway.
	ActorJWTHeader = "X-Vela-Actor-JWT"
	actorAudience  = "vela-obo"
	actorLifetime  = 5 * time.Minute
	actorLeeway    = 15 * time.Second
)

var ErrIdentity = errors.New("invalid gateway or actor identity")

// Identity carries signed claims. Authorization must still confirm them
// against the current binding identified by the Actor coordinates.
type Identity struct {
	TenantID, AgentID, ActorID, RequestID string
	Atespace, ActorName, ActorUID         string
}

type Verifier struct {
	gatewayURI string
	keys       func(context.Context) (map[string]any, error)
	parser     *jwt.Parser
}

// NewVerifier expects a gateway URI SAN for the trusted cluster and a key
// source scoped to issuer, such as the sample JWKSFetcher's Keys method.
// The HTTP server must require and verify client certificates against the
// trusted cluster CA. The gateway must replace any caller-supplied JWT header.
func NewVerifier(gatewayURI, issuer string, keys func(context.Context) (map[string]any, error)) (*Verifier, error) {
	uri, err := url.Parse(gatewayURI)
	if err != nil || uri.Scheme == "" || uri.Host == "" || !nonblank(issuer) || keys == nil {
		return nil, ErrIdentity
	}
	return &Verifier{gatewayURI: gatewayURI, keys: keys, parser: jwt.NewParser(
		jwt.WithValidMethods([]string{"ES256"}),
		jwt.WithIssuer(issuer),
		jwt.WithAudience(actorAudience),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(actorLeeway),
	)}, nil
}

func (v *Verifier) Verify(r *http.Request) (Identity, error) {
	if v == nil || v.parser == nil || r == nil || !v.trustedGateway(r) {
		return Identity{}, ErrIdentity
	}
	header := r.Header.Values(ActorJWTHeader)
	if len(header) != 1 || header[0] == "" {
		return Identity{}, ErrIdentity
	}
	claims := jwt.MapClaims{}
	_, err := v.parser.ParseWithClaims(header[0], claims, func(token *jwt.Token) (any, error) {
		kid, _ := token.Header["kid"].(string)
		if !nonblank(kid) {
			return nil, ErrIdentity
		}
		keys, err := v.keys(r.Context())
		if err != nil {
			return nil, ErrIdentity
		}
		key, _ := keys[kid].(*ecdsa.PublicKey)
		if key == nil || key.Curve != elliptic.P256() || key.X == nil || key.Y == nil || !key.Curve.IsOnCurve(key.X, key.Y) {
			return nil, ErrIdentity
		}
		return key, nil
	})
	if err != nil {
		return Identity{}, ErrIdentity
	}

	exp, _ := claims.GetExpirationTime()
	iat, _ := claims.GetIssuedAt()
	nbf, _ := claims.GetNotBefore()
	if iat == nil || !iat.Before(exp.Time) || exp.Sub(iat.Time) > actorLifetime || (nbf != nil && !nbf.Before(exp.Time)) {
		return Identity{}, ErrIdentity
	}
	actor, _ := claims["actor.ate.dev"].(map[string]any)
	id := Identity{
		TenantID: claimString(claims, "tenantId"), AgentID: claimString(claims, "agentId"),
		ActorID: claimString(claims, "actorId"), RequestID: claimString(claims, "requestId"),
		Atespace: claimString(actor, "atespace"), ActorName: claimString(actor, "actorName"),
		ActorUID: claimString(actor, "actorUID"),
	}
	sub := claimString(claims, "sub")
	if !nonblank(id.TenantID) || !nonblank(id.AgentID) || !nonblank(id.ActorID) || !nonblank(id.RequestID) ||
		!nonblank(id.Atespace) || !nonblank(id.ActorName) || !nonblank(id.ActorUID) ||
		strings.Contains(id.Atespace+id.ActorName, "/") || sub != "actor/"+id.Atespace+"/"+id.ActorName {
		return Identity{}, ErrIdentity
	}
	return id, nil
}

func (v *Verifier) trustedGateway(r *http.Request) bool {
	if r.TLS != nil {
		for _, chain := range r.TLS.VerifiedChains {
			if len(chain) == 0 {
				continue
			}
			for _, uri := range chain[0].URIs {
				if uri.String() == v.gatewayURI {
					return true
				}
			}
		}
	}
	return false
}

func claimString(claims map[string]any, name string) string {
	value, _ := claims[name].(string)
	return value
}

func nonblank(value string) bool {
	return value != "" && strings.TrimSpace(value) == value
}
