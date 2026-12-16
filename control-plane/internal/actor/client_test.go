package actor

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestClientCONNECTAndAdmission(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	errors := make(chan error, 1)
	go func() {
		for index := 0; index < 2; index++ {
			conn, err := listener.Accept()
			if err != nil {
				errors <- err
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
				if input["requestId"] != "request-1" || input["prompt"] != "hello" {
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
		"http://runtime-1:8787", "actor-secret-token", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := client.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	submission, err := client.Submit(ctx, "request-1", "hello")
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

func writeResponse(writer io.Writer, status int, body string) {
	_, _ = fmt.Fprintf(writer,
		"HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		status, http.StatusText(status), len(body), body)
}

func TestSubmissionRejectsMismatchedRequestID(t *testing.T) {
	body := `{"submissionId":2,"requestId":"other"}`
	server := newTunnelServer(t, body)
	defer server.Close()
	client, err := NewClient(server.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Submit(context.Background(), "expected", "prompt"); err == nil ||
		!strings.Contains(err.Error(), "inconsistent identity") {
		t.Fatalf("expected identity error, got %v", err)
	}
}

func TestSilentCONNECTIsBoundedAndClosesSocket(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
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
		"http://actor:8787", "actor-secret-token", 50*time.Millisecond)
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

type tunnelServer struct{ net.Listener }

func newTunnelServer(t *testing.T, responseBody string) *tunnelServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &tunnelServer{Listener: listener}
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
		"http://actor:8787", "actor-secret-token", time.Second)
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
		"http://actor:8787", "actor-secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	_, _, err = client.Query(context.Background(), 7)
	if err == nil || errors.Is(err, ErrSubmissionNotFound) {
		t.Fatalf("expected an unavailable-Actor error, got %v", err)
	}
}

func newQueryServer(t *testing.T, status int, body string) *tunnelServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &tunnelServer{Listener: listener}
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
