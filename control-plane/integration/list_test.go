//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func rawGet(t *testing.T, baseURL, path, token string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, baseURL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, body
}

func decodeBody(t *testing.T, body []byte, output any) {
	t.Helper()
	if err := json.Unmarshal(body, output); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
}

func assertInvalidQuery(t *testing.T, baseURL, path, token string) {
	t.Helper()
	status, body := rawGet(t, baseURL, path, token)
	var payload struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(body, &payload)
	if status != http.StatusBadRequest || payload.Error != "invalid query" {
		t.Fatalf("%s status=%d body=%s; want 400 invalid query", path, status, body)
	}
}

func seedRequest(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn, tenantID string, agentID uuid.UUID, requestID, aggregateID, prompt, status, result string, createdAt time.Time) uuid.UUID {
	t.Helper()
	request, created, err := db.CreateRequest(ctx, tenantID, agentID, requestID, aggregateID, prompt)
	if err != nil || !created {
		t.Fatalf("create request %s: created=%v err=%v", requestID, created, err)
	}
	var resultValue any
	if result != "" {
		resultValue = result
	}
	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET created_at=$2, updated_at=$2, status=$3, result=$4 WHERE id=$1`,
		request.ID, createdAt, status, resultValue); err != nil {
		t.Fatal(err)
	}
	return request.ID
}

func TestRequestListPaginationFiltersAndValidation(t *testing.T) {
	ctx, db, server := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	call(t, server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)
	otherAgent := register(t, server.URL, "other", "other-agent")
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	longPrompt := strings.Repeat("中", 205)
	id1 := seedRequest(t, ctx, db, conn, "integration", agentID, "list-1", "default", "one", "queued", "", base.Add(1*time.Second))
	id2 := seedRequest(t, ctx, db, conn, "integration", agentID, "list-2", "group-a", "two", "completed", `{"status":"done"}`, base.Add(2*time.Second))
	id3 := seedRequest(t, ctx, db, conn, "integration", agentID, "list-3", "group-a", "three", "failed", `{"status":"unanswered"}`, base.Add(3*time.Second))
	id4 := seedRequest(t, ctx, db, conn, "integration", agentID, "list-4", "group-b", "four", "admitted", "", base.Add(4*time.Second))
	id5 := seedRequest(t, ctx, db, conn, "integration", agentID, "list-5", "group-a", longPrompt, "queued", "", base.Add(5*time.Second))
	ordered := []uuid.UUID{id5, id4, id3, id2, id1}

	type listEnvelope struct {
		Items      []map[string]any `json:"items"`
		NextCursor *string          `json:"nextCursor"`
	}
	fetch := func(path string) listEnvelope {
		t.Helper()
		status, body := rawGet(t, server.URL, path, testAPIToken)
		if status != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", path, status, body)
		}
		var envelope listEnvelope
		decodeBody(t, body, &envelope)
		return envelope
	}
	idsOf := func(envelope listEnvelope) []uuid.UUID {
		t.Helper()
		result := make([]uuid.UUID, 0, len(envelope.Items))
		for _, item := range envelope.Items {
			if _, ok := item["prompt"]; ok {
				t.Fatalf("list item exposed full prompt: %#v", item)
			}
			if _, ok := item["promptPreview"]; !ok {
				t.Fatalf("list item missing promptPreview: %#v", item)
			}
			if _, ok := item["promptTruncated"]; !ok {
				t.Fatalf("list item missing promptTruncated: %#v", item)
			}
			rawID, _ := item["id"].(string)
			id, err := uuid.Parse(rawID)
			if err != nil {
				t.Fatal(err)
			}
			result = append(result, id)
		}
		return result
	}
	assertIDs := func(got, want []uuid.UUID) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("ids = %v; want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("ids = %v; want %v", got, want)
			}
		}
	}

	page1 := fetch("/v1/requests?limit=2")
	assertIDs(idsOf(page1), ordered[:2])
	if page1.NextCursor == nil || *page1.NextCursor == "" {
		t.Fatal("first page missing nextCursor")
	}
	if long, truncated, _ := page1.Items[0]["promptPreview"].(string), page1.Items[0]["promptTruncated"].(bool), 0; len([]rune(long)) != 200 || !truncated {
		t.Fatalf("long prompt preview runes=%d truncated=%v", len([]rune(long)), truncated)
	}
	page2 := fetch("/v1/requests?limit=2&cursor=" + url.QueryEscape(*page1.NextCursor))
	assertIDs(idsOf(page2), ordered[2:4])
	if page2.NextCursor == nil {
		t.Fatal("second page missing nextCursor")
	}
	page3 := fetch("/v1/requests?limit=2&cursor=" + url.QueryEscape(*page2.NextCursor))
	assertIDs(idsOf(page3), ordered[4:])
	if page3.NextCursor != nil {
		t.Fatalf("last page nextCursor = %q; want null", *page3.NextCursor)
	}

	agentFiltered := fetch("/v1/requests?agentId=" + agentID.String() + "&limit=10")
	assertIDs(idsOf(agentFiltered), ordered)
	agentPath := "/v1/agents/" + agentID.String() + "/requests"
	assertIDs(idsOf(fetch(agentPath+"?limit=10")), ordered)
	agentPage := fetch(agentPath + "?limit=2")
	assertIDs(idsOf(agentPage), ordered[:2])
	if agentPage.NextCursor == nil {
		t.Fatal("agent list missing nextCursor")
	}
	assertIDs(idsOf(fetch(agentPath+"?limit=2&cursor="+url.QueryEscape(*agentPage.NextCursor))), ordered[2:4])

	assertIDs(idsOf(fetch("/v1/requests?status=failed")), []uuid.UUID{id3})
	assertIDs(idsOf(fetch("/v1/requests?aggregateId=group-a")), []uuid.UUID{id5, id3, id2})
	assertIDs(idsOf(fetch("/v1/requests?aggregateId=group-a&status=queued")), []uuid.UUID{id5})
	assertIDs(idsOf(fetch(agentPath+"?aggregateId=group-b")), []uuid.UUID{id4})

	unknown := uuid.NewString()
	for _, path := range []string{
		"/v1/requests?agentId=" + unknown,
		"/v1/requests?agentId=" + otherAgent.Agent.ID.String(),
		"/v1/agents/" + unknown + "/requests",
	} {
		if status, body := rawGet(t, server.URL, path, testAPIToken); status != http.StatusNotFound {
			t.Fatalf("%s status=%d body=%s; want 404", path, status, body)
		}
	}

	for _, path := range []string{
		"/v1/requests?limit=0",
		"/v1/requests?limit=101",
		"/v1/requests?limit=abc",
		"/v1/requests?limit=",
		"/v1/requests?status=bogus",
		"/v1/requests?status=",
		"/v1/requests?aggregateId=Upper",
		"/v1/requests?aggregateId=",
		"/v1/requests?cursor=not-base64!",
		"/v1/requests?cursor=e30",
		"/v1/requests?agentId=not-a-uuid",
		"/v1/requests?parentRequestId=not-a-uuid",
		"/v1/requests?parentRequestId=",
		"/v1/agents/not-a-uuid/requests",
		agentPath + "?agentId=" + agentID.String(),
	} {
		assertInvalidQuery(t, server.URL, path, testAPIToken)
	}
}

func TestDerivedFieldsAndSSEOverHTTP(t *testing.T) {
	ctx, db, server := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)

	longPrompt := strings.Repeat("你", 205)
	createdAnswer := seedRequest(t, ctx, db, conn, "integration", agentID, "derived-answer", "default", longPrompt, "completed",
		`{"status":"done","answerEntry":{"model":[{"provider":"agentgateway","model":"gpt-6-astra","content":[{"type":"thinking","text":"hidden"},{"type":"text","text":"length="},{"type":"text","text":"5"}]}]}}`,
		time.Now())
	createdNoAnswer := seedRequest(t, ctx, db, conn, "integration", agentID, "derived-no-answer", "default", "plain", "completed",
		`{"status":"done"}`, time.Now().Add(time.Second))
	failedUnanswered := seedRequest(t, ctx, db, conn, "integration", agentID, "derived-unanswered", "default", "fail-one", "failed",
		`{"status":"unanswered","reason":"nothing_to_answer","detail":{"secret":"leak"}}`, time.Now().Add(2*time.Second))
	failedDefault := seedRequest(t, ctx, db, conn, "integration", agentID, "derived-default", "default", "fail-two", "failed",
		`{"status":"unanswered"}`, time.Now().Add(3*time.Second))
	failedUnknown := seedRequest(t, ctx, db, conn, "integration", agentID, "derived-unknown", "default", "fail-three", "failed",
		`{"status":"unknown_submission"}`, time.Now().Add(4*time.Second))
	failedActor := seedRequest(t, ctx, db, conn, "integration", agentID, "derived-actor", "default", "fail-four", "failed",
		`{"status":"failed","detail":{"secret":"actor-secret"}}`, time.Now().Add(5*time.Second))

	getDetail := func(id uuid.UUID) (map[string]any, []byte) {
		t.Helper()
		status, body := rawGet(t, server.URL, "/v1/requests/"+id.String(), testAPIToken)
		if status != http.StatusOK {
			t.Fatalf("detail status=%d body=%s", status, body)
		}
		var payload struct {
			Request map[string]any `json:"request"`
		}
		decodeBody(t, body, &payload)
		return payload.Request, body
	}

	answerDetail, answerBody := getDetail(createdAnswer)
	if answerDetail["prompt"] != longPrompt || answerDetail["promptPreview"] != strings.Repeat("你", 200) || answerDetail["promptTruncated"] != true {
		t.Fatalf("unexpected prompt fields: preview runes=%d truncated=%v", len([]rune(answerDetail["promptPreview"].(string))), answerDetail["promptTruncated"])
	}
	answer, _ := answerDetail["answer"].(map[string]any)
	if answer == nil || answer["text"] != "length=5" || answer["provider"] != "agentgateway" || answer["model"] != "gpt-6-astra" {
		t.Fatalf("unexpected answer: %#v", answerDetail["answer"])
	}
	if _, ok := answerDetail["result"]; !ok {
		t.Fatal("detail response missing result field")
	}
	if strings.Contains(string(answerBody), `"detail"`) {
		t.Fatal("detail response exposed actor detail")
	}

	noAnswer, _ := getDetail(createdNoAnswer)
	if _, ok := noAnswer["answer"]; ok {
		t.Fatalf("completed request without answerEntry exposed answer: %#v", noAnswer["answer"])
	}
	if _, ok := noAnswer["failure"]; ok {
		t.Fatal("completed request exposed failure")
	}

	for _, test := range []struct {
		id     uuid.UUID
		kind   string
		reason any
	}{
		{failedUnanswered, "unanswered", "nothing_to_answer"},
		{failedDefault, "unanswered", "unspecified"},
		{failedUnknown, "unknown_submission", nil},
		{failedActor, "actor_failed", nil},
	} {
		detail, body := getDetail(test.id)
		failure, _ := detail["failure"].(map[string]any)
		if failure == nil || failure["kind"] != test.kind {
			t.Fatalf("failure = %#v; want kind %q", detail["failure"], test.kind)
		}
		reason, hasReason := failure["reason"]
		if test.reason == nil {
			if hasReason {
				t.Fatalf("failure %q exposed reason %v", test.kind, reason)
			}
		} else if reason != test.reason {
			t.Fatalf("failure reason = %v; want %v", reason, test.reason)
		}
		if bytes.Contains(body, []byte(`"detail"`)) || bytes.Contains(body, []byte("secret")) {
			t.Fatalf("detail response leaked actor detail: %s", body)
		}
		if _, ok := detail["answer"]; ok {
			t.Fatal("failed request exposed answer")
		}
	}

	status, listBody := rawGet(t, server.URL, "/v1/requests?limit=10", testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("list status=%d body=%s", status, listBody)
	}
	var list struct {
		Items []map[string]any `json:"items"`
	}
	decodeBody(t, listBody, &list)
	if len(list.Items) != 6 {
		t.Fatalf("list items=%d", len(list.Items))
	}
	if bytes.Contains(listBody, []byte(longPrompt)) || bytes.Contains(listBody, []byte(`"detail"`)) || bytes.Contains(listBody, []byte("secret")) {
		t.Fatalf("list leaked prompt or detail: %s", listBody)
	}
	for _, item := range list.Items {
		if _, ok := item["prompt"]; ok {
			t.Fatal("list item exposed full prompt")
		}
		if _, ok := item["promptPreview"]; !ok {
			t.Fatal("list item missing promptPreview")
		}
	}

	// SSE terminal frames carry the derived fields and never the full prompt.
	status, sseBody := rawGet(t, server.URL, "/v1/requests/"+createdAnswer.String()+"/events", testAPIToken)
	if status != http.StatusOK || !bytes.Contains(sseBody, []byte("event: request")) {
		t.Fatalf("SSE status=%d body=%s", status, sseBody)
	}
	if bytes.Contains(sseBody, []byte(longPrompt)) || bytes.Contains(sseBody, []byte(`"prompt"`)) {
		t.Fatalf("SSE leaked full prompt: %s", sseBody)
	}
	var frame map[string]any
	for _, line := range strings.Split(string(sseBody), "\n") {
		if strings.HasPrefix(line, "data: ") {
			decodeBody(t, []byte(strings.TrimPrefix(line, "data: ")), &frame)
		}
	}
	if frame == nil {
		t.Fatalf("SSE missing data frame: %s", sseBody)
	}
	if frame["promptPreview"] != strings.Repeat("你", 200) || frame["promptTruncated"] != true {
		t.Fatalf("SSE prompt fields: %#v", frame)
	}
	answer, _ = frame["answer"].(map[string]any)
	if answer == nil || answer["text"] != "length=5" {
		t.Fatalf("SSE answer: %#v", frame["answer"])
	}

	status, failedSSE := rawGet(t, server.URL, "/v1/requests/"+failedActor.String()+"/events", testAPIToken)
	if status != http.StatusOK || !bytes.Contains(failedSSE, []byte(`"kind":"actor_failed"`)) ||
		bytes.Contains(failedSSE, []byte(`"detail"`)) || bytes.Contains(failedSSE, []byte("secret")) {
		t.Fatalf("failed SSE status=%d body=%s", status, failedSSE)
	}
}

func TestAdminTenantAndAPIKeyLists(t *testing.T) {
	_, _, server := newRegistry(t)
	call(t, server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)

	var tenantList struct {
		Tenants []struct {
			ID        string    `json:"id"`
			CreatedAt time.Time `json:"createdAt"`
		} `json:"tenants"`
	}
	call(t, server.URL, "GET", "/admin/v1/tenants", adminToken, nil, 200, &tenantList)
	seen := map[string]bool{}
	for _, tenant := range tenantList.Tenants {
		if tenant.ID == "" || tenant.CreatedAt.IsZero() {
			t.Fatalf("invalid tenant entry: %#v", tenant)
		}
		seen[tenant.ID] = true
	}
	if !seen["integration"] || !seen["other"] {
		t.Fatalf("tenant list missing seeded tenants: %#v", tenantList.Tenants)
	}

	var key1, key2 domain.APIKey
	call(t, server.URL, "POST", "/admin/v1/tenants/integration/api-keys", adminToken, nil, 201, &key1)
	call(t, server.URL, "POST", "/admin/v1/tenants/integration/api-keys", adminToken, nil, 201, &key2)

	type keyEnvelope struct {
		Keys []struct {
			ID        uuid.UUID  `json:"id"`
			TenantID  string     `json:"tenantId"`
			CreatedAt time.Time  `json:"createdAt"`
			RevokedAt *time.Time `json:"revokedAt"`
		} `json:"keys"`
	}
	getKeys := func(path string) (keyEnvelope, []byte) {
		t.Helper()
		status, body := rawGet(t, server.URL, path, adminToken)
		if status != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", path, status, body)
		}
		var envelope keyEnvelope
		decodeBody(t, body, &envelope)
		return envelope, body
	}

	keys, raw := getKeys("/admin/v1/tenants/integration/api-keys")
	if bytes.Contains(raw, []byte(key1.Key)) || bytes.Contains(raw, []byte(key2.Key)) ||
		bytes.Contains(raw, []byte("keyHash")) || bytes.Contains(raw, []byte("key_hash")) {
		t.Fatalf("api key list leaked key material: %s", raw)
	}
	byID := map[uuid.UUID]int{}
	for i, key := range keys.Keys {
		if key.TenantID != "integration" || key.CreatedAt.IsZero() {
			t.Fatalf("invalid key entry: %#v", key)
		}
		byID[key.ID] = i
	}
	i1, ok1 := byID[key1.ID]
	i2, ok2 := byID[key2.ID]
	if !ok1 || !ok2 {
		t.Fatalf("issued keys missing from list: %#v", keys.Keys)
	}
	if keys.Keys[i1].RevokedAt != nil || keys.Keys[i2].RevokedAt != nil {
		t.Fatal("fresh keys should have revokedAt null")
	}

	call(t, server.URL, "DELETE", "/admin/v1/tenants/integration/api-keys/"+key2.ID.String(), adminToken, nil, 204, nil)
	keys, raw = getKeys("/admin/v1/tenants/integration/api-keys")
	if !bytes.Contains(raw, []byte(`"revokedAt":null`)) {
		t.Fatalf("unrevoked key should serialize revokedAt as null: %s", raw)
	}
	byID = map[uuid.UUID]int{}
	for i, key := range keys.Keys {
		byID[key.ID] = i
	}
	if keys.Keys[byID[key1.ID]].RevokedAt != nil {
		t.Fatal("unrevoked key has revokedAt")
	}
	if keys.Keys[byID[key2.ID]].RevokedAt == nil {
		t.Fatal("revoked key missing revokedAt")
	}

	if status, body := rawGet(t, server.URL, "/admin/v1/tenants/missing/api-keys", adminToken); status != http.StatusNotFound {
		t.Fatalf("unknown tenant keys status=%d body=%s", status, body)
	}
	if status, body := rawGet(t, server.URL, "/admin/v1/tenants", testAPIToken); status != http.StatusUnauthorized {
		t.Fatalf("tenant key on admin list status=%d body=%s", status, body)
	}
}
