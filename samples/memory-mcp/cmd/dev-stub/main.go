// Command dev-stub is a local-only fake OIDC issuer + actor-binding lookup
// stub for manually running the memory-mcp sample without a cluster.
// It is not a production component; never deploy it.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"
)

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func main() {
	listen := flag.String("listen", "127.0.0.1:18081", "listen address")
	issuer := flag.String("issuer", "", "issuer URL (default derived from listen)")
	atespace := flag.String("atespace", "vela-runtime", "allowed atespace")
	actor := flag.String("actor", "actor-local", "actor name")
	uid := flag.String("uid", "uid-local", "actor uid")
	tenant := flag.String("tenant", "tenant-local", "binding tenantId")
	agent := flag.String("agent", "agent-local", "binding agentId")
	isolation := flag.String("isolation", "shared", "shared or dedicated")
	aggregate := flag.String("aggregate", "agg-local", "dedicated aggregateId (ignored for shared)")
	aud := flag.String("aud", "vela-memory", "audience for minted tokens")
	ttl := flag.Duration("ttl", 10*time.Minute, "minted token lifetime")
	cpToken := flag.String("cp-token", "dev-control-plane-admin-token-0123456789", "expected lookup bearer token")
	flag.Parse()

	iss := *issuer
	if iss == "" {
		host := *listen
		if strings.HasPrefix(host, ":") {
			host = "127.0.0.1" + host
		}
		iss = "http://" + host
	}
	if *isolation != "shared" && *isolation != "dedicated" {
		log.Fatal("-isolation must be shared or dedicated")
	}
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		log.Fatal(err)
	}
	const kid = "dev-key-1"

	mint := func() string {
		now := time.Now()
		header := map[string]any{"alg": "ES256", "kid": kid, "typ": "JWT"}
		claims := map[string]any{
			"iss": iss,
			"sub": "actor/" + *atespace + "/" + *actor,
			"aud": *aud,
			"exp": now.Add(*ttl).Unix(),
			"nbf": now.Add(-time.Minute).Unix(),
			"actor.ate.dev": map[string]any{
				"atespace":  *atespace,
				"actorName": *actor,
				"actorUID":  *uid,
			},
		}
		hb, _ := json.Marshal(header)
		cb, _ := json.Marshal(claims)
		input := b64(hb) + "." + b64(cb)
		digest := sha256.Sum256([]byte(input))
		r, s, err := ecdsa.Sign(rand.Reader, priv, digest[:])
		if err != nil {
			log.Fatal(err)
		}
		sig := append(r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32))...)
		return input + "." + b64(sig)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": iss, "jwks_uri": iss + "/jwks"})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		x := priv.X.FillBytes(make([]byte, 32))
		y := priv.Y.FillBytes(make([]byte, 32))
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{{
			"kty": "EC", "crv": "P-256", "kid": kid, "use": "sig", "alg": "ES256",
			"x": b64(x), "y": b64(y),
		}}})
	})
	mux.HandleFunc("/admin/v1/actor-bindings/lookup", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+*cpToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		q := r.URL.Query()
		if q.Get("atespace") != *atespace || q.Get("name") != *actor || q.Get("uid") != *uid {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		resp := map[string]any{
			"tenantId": *tenant, "agentId": *agent, "isolation": *isolation, "generation": 1,
		}
		if *isolation == "dedicated" {
			resp["aggregateId"] = *aggregate
		}
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("/mint", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, mint())
	})

	log.Printf("dev-stub listening on %s (issuer=%s); this is a local-only stub", *listen, iss)
	log.Printf("export MEMORY_OIDC_ISSUER=%s", iss)
	log.Printf("export MEMORY_CONTROL_PLANE_URL=%s", iss)
	log.Printf("export MEMORY_CONTROL_PLANE_ADMIN_TOKEN=%s", *cpToken)
	log.Printf("token: curl -s %s/mint", iss)
	log.Fatal(http.ListenAndServe(*listen, mux))
}
