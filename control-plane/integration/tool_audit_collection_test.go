//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
)

func startToolAuditRuntime(t *testing.T, ctx context.Context, root string) (string, string) {
	t.Helper()
	const fixture = `
		import { once } from "node:events";
		import { pathToFileURL } from "node:url";
		import { join } from "node:path";
		const { startRuntime } = await import(pathToFileURL(join(process.argv[1], "tck/lib/runtime-process.mjs")));
		const runtime = await startRuntime("openai-agents", { env: { VELA_TOOL_AUDIT_ENABLED: "1" } });
		try {
			runtime.mock.setScript([
				{ toolCalls: [{ id: "call_audit_collection", name: "bash", arguments: { command: "printf vela-audit-fixture" } }] },
				{ text: "Audit fixture completed." },
			]);
			console.log(JSON.stringify({ url: runtime.baseUrl, token: runtime.token }));
			process.stdin.resume();
			await once(process.stdin, "end");
		} finally {
			await runtime.stop();
		}
	`
	cmd := exec.CommandContext(ctx, "node", "--input-type=module", "-e", fixture, root)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("runtime fixture shutdown: %v", err)
		}
	})
	var endpoint struct{ URL, Token string }
	if err := json.NewDecoder(stdout).Decode(&endpoint); err != nil {
		t.Fatal(err)
	}
	return endpoint.URL, endpoint.Token
}

func TestToolAuditCollectorPublishesRealBashSettlement(t *testing.T) {
	root := os.Getenv("VELA_TEST_TOOL_AUDIT_RUNTIME_ROOT")
	if root == "" {
		root = "../.."
		if _, err := os.Stat(filepath.Join(root, "runtime", "dist", "server.js")); os.IsNotExist(err) {
			t.Skip("build the tool-audit runtime or set VELA_TEST_TOOL_AUDIT_RUNTIME_ROOT")
		}
	}
	ctx, db, conn := setupNotifyTest(t, store.WithToolAuditCollection(true))
	runtimeURL, token := startToolAuditRuntime(t, ctx, root)
	routerPKI := newPhase2PKI(t)
	router := startPhase2Router(t, routerPKI, strings.TrimPrefix(runtimeURL, "http://"))
	client, err := actor.NewClient(router, "vela-runtime/runtime-1", runtimeURL, token, time.Second, routerPKI.routerTLS)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(err)
	t.Cleanup(client.Close)
	requestID := createNotifyRequest(t, ctx, db, "tool-audit-integration")
	request, err := db.GetRequestByID(ctx, requestID)
	check(err)
	submission, err := client.Submit(ctx, actor.SubmitRequest{
		RequestID: "tool-audit-integration", AggregateID: "default", Prompt: "Run the bash fixture.",
		TenantID: request.TenantID, AgentID: request.AgentID,
	})
	check(err)
	check(db.MarkAdmitted(ctx, requestID, submission.SubmissionID))
	collector := &worker.ToolAuditCollector{Store: db, Resolver: fixedResolver{client}, Timeout: time.Second, Interval: 10 * time.Millisecond}
	collectCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- collector.Run(collectCtx) }()
	t.Cleanup(func() { stop(); check(<-done) })
	eventually(t, 5*time.Second, func() bool {
		var closed bool
		check(conn.QueryRow(ctx, "SELECT closed FROM vela.tool_audit_collection WHERE request_id = $1", requestID).Scan(&closed))
		return closed
	})
	appended, err := db.AppendPendingAuditEvents(ctx, 10)
	check(err)
	if appended != 1 {
		t.Fatalf("appended %d audit events, want 1", appended)
	}
	server := httptest.NewServer(api.API{Store: db, AuditEventsEnabled: true}.Router())
	defer server.Close()
	var page struct {
		Items []struct {
			Event, Result, Actor string
			Attrs                map[string]any
		}
	}
	call(t, server.URL, http.MethodGet, "/v1/audit-events", testAPIToken, nil, 200, &page)
	if len(page.Items) != 1 {
		t.Fatalf("audit page = %+v", page)
	}
	item := page.Items[0]
	callID, _ := item.Attrs["callId"].(string)
	if item.Event != "tool.settled" || item.Actor != "runtime" || item.Result != "success" ||
		item.Attrs["name"] != "bash" || item.Attrs["status"] != "done" || item.Attrs["requestId"] != requestID.String() ||
		item.Attrs["endedAt"] == nil || !strings.HasPrefix(callID, "call_") || len(item.Attrs) != 5 {
		t.Fatalf("audit event = %+v", item)
	}
	t.Logf("GET /v1/audit-events returned tool.settled result=%s name=%v status=%v requestId=%s",
		item.Result, item.Attrs["name"], item.Attrs["status"], requestID)
}
