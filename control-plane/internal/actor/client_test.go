package actor

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestClientCONNECTAndAdmission(t *testing.T) {
	agentID := uuid.MustParse("ABCDEFAB-CDEF-4ABC-8DEF-ABCDEFABCDEF")
	pki := newTestPKI(t)
	listener := pki.listen(t)
	defer listener.Close()
	errors := make(chan error, 1)
	go func() {
		for index := 0; index < 2; index++ {
			conn, err := listener.Accept()
			if err != nil {
				errors <- err
				return
			}
			secureConn, ok := conn.(*tls.Conn)
			if !ok {
				_ = conn.Close()
				errors <- fmt.Errorf("router connection is not TLS")
				return
			}
			reader := bufio.NewReader(conn)
			connectRequest, err := http.ReadRequest(reader)
			if err != nil {
				_ = conn.Close()
				errors <- err
				return
			}
			if connectRequest.Method != http.MethodConnect ||
				connectRequest.Host != "runtime-1:8787" ||
				connectRequest.Header.Get("ate-target-actor") != "vela-runtime/runtime-1" {
				_ = conn.Close()
				errors <- fmt.Errorf("unexpected CONNECT request: %#v", connectRequest)
				return
			}
			// The router authorizes this connection by the Pod identity in the
			// client certificate, so the tunnel must not open without it.
			peers := secureConn.ConnectionState().PeerCertificates
			if len(peers) == 0 || len(peers[0].URIs) != 1 || peers[0].URIs[0].String() != testSPIFFEID {
				_ = conn.Close()
				errors <- fmt.Errorf("router did not receive the Pod identity certificate")
				return
			}
			if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
				_ = conn.Close()
				errors <- err
				return
			}
			request, err := http.ReadRequest(reader)
			if err != nil {
				_ = conn.Close()
				errors <- err
				return
			}
			switch request.URL.Path {
			case "/readyz":
				writeResponse(conn, http.StatusOK, `{"state":"ready"}`)
			case "/submissions":
				if request.Header.Get("Authorization") != "Bearer actor-secret-token" {
					errors <- fmt.Errorf("missing actor authorization")
					return
				}
				var input map[string]string
				if err := json.NewDecoder(request.Body).Decode(&input); err != nil {
					errors <- err
					return
				}
				if len(input) != 5 || input["requestId"] != "request-1" || input["prompt"] != "hello" ||
					input["aggregateId"] != "conversation-1" || input["tenantId"] != "test-tenant" ||
					input["agentId"] != "abcdefab-cdef-4abc-8def-abcdefabcdef" {
					errors <- fmt.Errorf("unexpected admission payload: %#v", input)
					return
				}
				writeResponse(conn, http.StatusAccepted, `{"submissionId":41,"requestId":"request-1"}`)
			default:
				_ = conn.Close()
				errors <- fmt.Errorf("unexpected path %s", request.URL.Path)
				return
			}
			request.Body.Close()
			_ = conn.Close()
		}
		errors <- nil
	}()

	client, err := NewClient(listener.Addr().String(), "vela-runtime/runtime-1",
		"http://runtime-1:8787", "actor-secret-token", 5*time.Second, pki.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := client.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	submission, err := client.Submit(ctx, SubmitRequest{
		RequestID: "request-1", Prompt: "hello", AggregateID: "conversation-1",
		TenantID: "test-tenant", AgentID: agentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if submission.SubmissionID != 41 {
		t.Fatalf("submission ID = %d", submission.SubmissionID)
	}
	if err := <-errors; err != nil {
		t.Fatal(err)
	}
}

func TestRouterTLSRejectsUnusableMaterial(t *testing.T) {
	if _, err := LoadRouterTLS("", ""); err == nil {
		t.Fatal("empty material paths accepted")
	}
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.pem")
	if _, err := LoadRouterTLS(missing, missing); err == nil {
		t.Fatal("missing material accepted")
	}
	garbage := filepath.Join(dir, "garbage.pem")
	if err := os.WriteFile(garbage, []byte("not a PEM file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadRouterTLS(garbage, garbage); err == nil {
		t.Fatal("malformed material accepted")
	}
}

func TestClientRejectsUntrustedRouter(t *testing.T) {
	router := newTestPKI(t)
	client := newTestPKI(t) // a different CA, so the serving certificate does not chain
	listener := router.listen(t)
	defer listener.Close()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				// Completing the handshake is what lets the client verify us.
				if _, err := http.ReadRequest(reader); err != nil {
					return
				}
				_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
			}()
		}
	}()

	c, err := NewClient(listener.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", time.Second, client.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Ready(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "router TLS handshake") {
		t.Fatalf("untrusted router accepted: %v", err)
	}
}

func TestClientPresentsRotatedPodIdentity(t *testing.T) {
	pki := newTestPKI(t)
	listener := pki.listen(t)
	defer listener.Close()
	presented := make(chan string, 2)
	go func() {
		for index := 0; index < 2; index++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			reader := bufio.NewReader(conn)
			if _, err := http.ReadRequest(reader); err != nil {
				_ = conn.Close()
				return
			}
			peers := conn.(*tls.Conn).ConnectionState().PeerCertificates
			if len(peers) > 0 && len(peers[0].URIs) == 1 {
				presented <- peers[0].URIs[0].String()
			} else {
				presented <- ""
			}
			_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
			_, _ = http.ReadRequest(reader)
			writeResponse(conn, http.StatusOK, `{"state":"ready"}`)
			_ = conn.Close()
		}
	}()

	client, err := NewClient(listener.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", 2*time.Second, pki.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}
	if first := <-presented; first != testSPIFFEID {
		t.Fatalf("first connection presented %q", first)
	}

	// The kubelet rotates the projected bundle; the next handshake must use it
	// without a restart.
	const rotated = "spiffe://cluster.local/ns/vela-control-plane/sa/rotated"
	pki.rotateIdentity(t, rotated)
	client.Close()
	if err := client.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}
	if second := <-presented; second != rotated {
		t.Fatalf("rotated identity not presented: %q", second)
	}
}

func writeResponse(writer io.Writer, status int, body string) {
	_, _ = fmt.Fprintf(writer,
		"HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		status, http.StatusText(status), len(body), body)
}

func TestSubmitPreservesTypedConfigMismatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"config mismatch"}`))
	}))
	defer server.Close()
	client := &Client{baseURL: server.URL, http: server.Client()}
	if _, err := client.Submit(context.Background(), SubmitRequest{RequestID: "r"}); !errors.Is(err, ErrConfigMismatch) {
		t.Fatalf("Submit 409 config mismatch = %v, want ErrConfigMismatch", err)
	}
}

func TestSubmissionRejectsMismatchedRequestID(t *testing.T) {
	body := `{"submissionId":2,"requestId":"other"}`
	server := newTunnelServer(t, body)
	defer server.Close()
	client, err := NewClient(server.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", time.Second, server.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Submit(context.Background(), SubmitRequest{
		RequestID: "expected", Prompt: "prompt", AggregateID: "default",
	}); err == nil ||
		!strings.Contains(err.Error(), "inconsistent identity") {
		t.Fatalf("expected identity error, got %v", err)
	}
}

func TestSilentCONNECTIsBoundedAndClosesSocket(t *testing.T) {
	pki := newTestPKI(t)
	listener := pki.listen(t)
	defer listener.Close()
	closed := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			closed <- err
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, err = io.Copy(io.Discard, conn) // never respond to CONNECT
		closed <- err
	}()
	client, err := NewClient(listener.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", 50*time.Millisecond, pki.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Ready(context.Background()); err == nil {
		t.Fatal("silent CONNECT unexpectedly succeeded")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("CONNECT socket did not close on client timeout: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out request leaked CONNECT socket")
	}
}

type tunnelServer struct {
	net.Listener
	routerTLS *RouterTLS
}

func newTunnelServer(t *testing.T, responseBody string) *tunnelServer {
	t.Helper()
	pki := newTestPKI(t)
	listener := pki.listen(t)
	server := &tunnelServer{Listener: listener, routerTLS: pki.routerTLS}
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		_, _ = http.ReadRequest(reader)
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		_, _ = http.ReadRequest(reader)
		writeResponse(conn, http.StatusAccepted, responseBody)
	}()
	return server
}

func (s *tunnelServer) Close() { _ = s.Listener.Close() }

func TestQueryReportsUnknownSubmission(t *testing.T) {
	server := newQueryServer(t, http.StatusNotFound, `{"error":"Unknown submission"}`)
	defer server.Close()
	client, err := NewClient(server.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", time.Second, server.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if _, _, err := client.Query(context.Background(), 7); !errors.Is(err, ErrSubmissionNotFound) {
		t.Fatalf("expected ErrSubmissionNotFound, got %v", err)
	}
}

func TestQueryKeepsOtherStatusesAsTransportErrors(t *testing.T) {
	server := newQueryServer(t, http.StatusServiceUnavailable, `{"error":"Runtime is not ready"}`)
	defer server.Close()
	client, err := NewClient(server.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", time.Second, server.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	_, _, err = client.Query(context.Background(), 7)
	if err == nil || errors.Is(err, ErrSubmissionNotFound) {
		t.Fatalf("expected an unavailable-Actor error, got %v", err)
	}
}

func TestQueryFailsWhenResponseExceedsConfiguredLimit(t *testing.T) {
	body := `{"status":"completed","result":"` + strings.Repeat("x", 4096) + `"}`
	server := newQueryServer(t, http.StatusOK, body)
	defer server.Close()
	client, err := NewClient(server.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", time.Second, server.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.maxResponseBytes = 512

	_, _, err = client.Query(context.Background(), 7)
	if err == nil || !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}
	if !strings.Contains(err.Error(), "512 bytes") {
		t.Fatalf("oversize error lost the configured limit: %v", err)
	}
}

func TestQueryAcceptsResponseAtConfiguredBoundary(t *testing.T) {
	body := `{"status":"completed","result":"ok"}`
	server := newQueryServer(t, http.StatusOK, body)
	defer server.Close()
	client, err := NewClient(server.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", time.Second, server.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.maxResponseBytes = int64(len(body))

	raw, status, err := client.Query(context.Background(), 7)
	if err != nil {
		t.Fatal(err)
	}
	if status != "completed" || string(raw) != body {
		t.Fatalf("status=%q raw=%s", status, raw)
	}
}

func newQueryServer(t *testing.T, status int, body string) *tunnelServer {
	t.Helper()
	pki := newTestPKI(t)
	listener := pki.listen(t)
	server := &tunnelServer{Listener: listener, routerTLS: pki.routerTLS}
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		if _, err := http.ReadRequest(reader); err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		if _, err := http.ReadRequest(reader); err != nil {
			return
		}
		writeResponse(conn, status, body)
	}()
	return server
}

func TestStreamUsesTunnelWithoutOverallTimeout(t *testing.T) {
	pki := newTestPKI(t)
	listener := pki.listen(t)
	defer listener.Close()
	result := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			result <- err
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		connectRequest, err := http.ReadRequest(reader)
		if err != nil {
			result <- err
			return
		}
		if connectRequest.Method != http.MethodConnect || connectRequest.Header.Get("ate-target-actor") != "space/actor" {
			result <- fmt.Errorf("unexpected CONNECT: %#v", connectRequest)
			return
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			result <- err
			return
		}
		request, err := http.ReadRequest(reader)
		if err != nil {
			result <- err
			return
		}
		if request.URL.Path != "/submissions/42/stream" ||
			request.Header.Get("Authorization") != "Bearer actor-secret-token" ||
			request.Header.Get("Accept") != "text/event-stream" {
			result <- fmt.Errorf("unexpected stream request: path=%s auth=%q accept=%q",
				request.URL.Path, request.Header.Get("Authorization"), request.Header.Get("Accept"))
			return
		}
		request.Body.Close()
		body := "event: progress\ndata: {\"seq\":1}\n\n"
		if _, err := fmt.Fprintf(conn,
			"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: %d\r\nConnection: close\r\n\r\n",
			len(body)); err != nil {
			result <- err
			return
		}
		// The headers arrive immediately, but the body outlives the client's
		// normal request timeout. A streaming request must keep reading.
		time.Sleep(150 * time.Millisecond)
		if _, err := io.WriteString(conn, body); err != nil {
			result <- err
			return
		}
		result <- nil
	}()

	client, err := NewClient(listener.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", 50*time.Millisecond, pki.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	body, err := client.Stream(context.Background(), 42)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(body)
	_ = body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != "event: progress\ndata: {\"seq\":1}\n\n" {
		t.Fatalf("unexpected stream body: %q", raw)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestStreamRejectsNon200(t *testing.T) {
	server := newQueryServer(t, http.StatusNotFound, `{"error":"Unknown submission"}`)
	defer server.Close()
	client, err := NewClient(server.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", time.Second, server.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	body, err := client.Stream(context.Background(), 7)
	if body != nil || err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("expected 404 error and nil body, got body=%v err=%v", body, err)
	}
}

func TestClientPrepareSleepStatuses(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	var status int
	var gotPath, gotAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(status)
	}))
	defer server.Close()
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	client, err := NewClient(router.Addr().String(), "space/runtime", "http://runtime:8787", "actor-secret-token", 2*time.Second, routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	status = http.StatusOK
	if err := client.PrepareSleep(context.Background()); err != nil {
		t.Fatalf("prepare-sleep 200: %v", err)
	}
	if gotPath != "/prepare-sleep" || gotAuth != "Bearer actor-secret-token" {
		t.Fatalf("prepare-sleep path=%q auth=%q", gotPath, gotAuth)
	}
	status = http.StatusConflict
	if err := client.PrepareSleep(context.Background()); !errors.Is(err, ErrActorBusy) {
		t.Fatalf("prepare-sleep 409 error = %v, want ErrActorBusy", err)
	}
	status = http.StatusServiceUnavailable
	if err := client.PrepareSleep(context.Background()); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("prepare-sleep 503 error = %v", err)
	}
}
