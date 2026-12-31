//go:build integration

package integration

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"golang.org/x/sync/errgroup"
)

func TestAdminPricingAPI(t *testing.T) {
	env := newAuthEnv(t, nil)
	url := env.server.URL + "/admin/v1/run-budget/pricing"
	const empty = `{"providers":{},"schemaVersion":1}`
	const price = `{"inputNanoUsdPerMillion":0,"outputNanoUsdPerMillion":1}`
	const raw = `{"schemaVersion":1, "providers":{"p":{"<m>":` + price + `}}}`
	const canonical = `{"providers":{"p":{"<m>":` + price + `}},"schemaVersion":1}`
	request := func(method, body, token string, matches ...string) *http.Request {
		t.Helper()
		req, err := http.NewRequestWithContext(env.ctx, method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for _, match := range matches {
			req.Header.Add("If-Match", match)
		}
		return req
	}
	do := func(req *http.Request) *http.Response {
		t.Helper()
		res, err := env.server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	assertError := func(res *http.Response, status int) {
		t.Helper()
		defer res.Body.Close()
		var body struct{ Error string }
		if err := json.NewDecoder(res.Body).Decode(&body); err != nil || res.StatusCode != status || body.Error == "" {
			t.Fatalf("status=%d want=%d body=%+v err=%v", res.StatusCode, status, body, err)
		}
	}
	assertVersion := func(res *http.Response, status int, version, table string) {
		t.Helper()
		defer res.Body.Close()
		var body struct {
			Version, Digest string
			Table           json.RawMessage
		}
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(table)))
		if err := json.NewDecoder(res.Body).Decode(&body); err != nil || res.StatusCode != status ||
			res.Header.Get("ETag") != `"`+version+`"` || body.Version != version ||
			body.Digest != digest || string(body.Table) != table {
			t.Fatalf("status=%d want=%d ETag=%q version=%q digest=%q table=%s err=%v",
				res.StatusCode, status, res.Header.Get("ETag"), body.Version, body.Digest, body.Table, err)
		}
	}
	assertCounts := func(versions, outbox int) {
		t.Helper()
		var v, p, a int
		err := env.conn.QueryRow(env.ctx, `SELECT (SELECT count(*) FROM vela.pricing_versions),
			(SELECT count(*) FROM vela.pricing_publications), (SELECT count(*) FROM vela.audit_outbox)`).Scan(&v, &p, &a)
		if err != nil || v != versions || p != versions || a != outbox {
			t.Fatalf("versions=%d publications=%d outbox=%d, want %d/%d/%d, err=%v", v, p, a, versions, versions, outbox, err)
		}
	}

	get := func() *http.Response { return do(request("GET", "", adminToken)) }
	assertVersion(get(), 200, "p-1", empty)
	for _, token := range []string{"", testAPIToken} {
		assertError(do(request("GET", "", token)), 401)
		assertError(do(request("POST", raw, token, `"p-1"`)), 401)
	}
	cookie, login := loginAdmin(t, env.server.URL, adminToken)
	cookiePost := request("POST", empty, "", `"p-1"`)
	cookiePost.AddCookie(cookie)
	assertError(do(cookiePost), 403)

	for _, match := range [][]string{nil, {`W/"p-1"`}, {"*"}, {`"p-1", "p-2"`}, {`"p-1"`, `"p-2"`}, {`"p-1`}} {
		assertError(do(request("POST", raw, adminToken, match...)), 400)
	}
	for _, body := range []string{`{`, `{"schemaVersion":2,"providers":{}}`, strings.Replace(raw, ":0", ":0.5", 1)} {
		assertError(do(request("POST", body, adminToken, `"p-1"`)), 400)
	}
	assertError(do(request("POST", empty+strings.Repeat(" ", 70<<10), adminToken, `"p-1"`)), 413)
	models := make([]string, 210)
	for i := range models {
		models[i] = fmt.Sprintf(`"%0256d":%s`, i, price)
	}
	oversized := `{"providers":{"p":{` + strings.Join(models, ",") + `}},"schemaVersion":1}`
	assertError(do(request("POST", oversized, adminToken, `"p-1"`)), 413)
	assertCounts(1, 0)

	var publications errgroup.Group
	var responses [2]*http.Response
	start := make(chan struct{})
	for i := range responses {
		req := request("POST", raw, adminToken, `"p-1"`)
		publications.Go(func() error {
			<-start
			res, err := new(http.Client).Do(req)
			responses[i] = res
			return err
		})
	}
	close(start)
	if err := publications.Wait(); err != nil {
		t.Fatal(err)
	}
	if responses[1].StatusCode == 201 {
		responses[0], responses[1] = responses[1], responses[0]
	}
	assertVersion(responses[0], 201, "p-2", canonical)
	assertError(responses[1], 412)
	assertVersion(get(), 200, "p-2", canonical)
	assertCounts(2, 1)
	var audited bool
	actor := sha256.Sum256([]byte(adminToken))
	err := env.conn.QueryRow(env.ctx, `SELECT a.tenant_id IS NULL AND a.event = 'pricing.publish'
		AND a.result = 'success' AND a.actor = p.published_by AND a.actor = $1
		AND a.attrs = jsonb_build_object('previous_version', 'p-1', 'version', 'p-2', 'digest', p.digest)
		FROM vela.pricing_publications p JOIN vela.audit_outbox a ON a.source_id = 'pricing:' || p.version
		WHERE p.version = 'p-2' AND p.previous_version = 'p-1'`, fmt.Sprintf("admin-token:%x", actor[:8])).Scan(&audited)
	if err != nil || !audited {
		t.Fatalf("missing or invalid platform publication audit event, err=%v", err)
	}

	rollback := request("POST", empty, "", `"p-2"`)
	rollback.AddCookie(cookie)
	rollback.Header.Set("X-CSRF-Token", login.CSRFToken)
	assertVersion(do(rollback), 201, "p-3", empty)
	assertCounts(3, 2)

	if _, err := env.conn.Exec(env.ctx, `ALTER TABLE vela.audit_outbox
		ADD CHECK (source_id <> 'pricing:p-4')`); err != nil {
		t.Fatal(err)
	}
	assertError(do(request("POST", raw, adminToken, `"p-3"`)), 503)
	assertCounts(3, 2)
	assertVersion(get(), 200, "p-3", empty)
}
