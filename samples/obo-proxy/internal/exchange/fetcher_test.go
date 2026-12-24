package exchange

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHTTPFetcherRejectsHTTPURL(t *testing.T) {
	f := NewHTTPFetcher(http.DefaultClient, 0)
	_, err := f.FetchAccessToken(context.Background(), Endpoint{URL: "http://idp.example.com/token"}, nil)
	if err == nil {
		t.Fatal("http endpoint accepted, want rejection")
	}
}

func TestHTTPFetcherSuccess(t *testing.T) {
	var gotBody string
	var gotType string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotType = r.Header.Get("Content-Type")
		_ = r.ParseForm()
		gotBody = r.PostForm.Encode()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"access_token":"upstream-token","token_type":"Bearer","expires_in":1200}`))
	}))
	defer server.Close()

	f := NewHTTPFetcher(server.Client(), 0)
	up, err := f.FetchAccessToken(context.Background(), Endpoint{
		URL: server.URL, ClientID: "cid", ClientSecret: "csecret",
	}, []string{"read", "write"})
	if err != nil {
		t.Fatal(err)
	}
	if up.AccessToken != "upstream-token" || up.ExpiresIn != 1200 {
		t.Fatalf("up = %+v", up)
	}
	if gotType != "application/x-www-form-urlencoded" {
		t.Fatalf("content-type = %q", gotType)
	}
	// The client secret must be in the upstream request (it is the IdP), but
	// never in the response path. Verify only the form fields we expect.
	if !containsForm(gotBody, "client_id=cid") || !containsForm(gotBody, "client_secret=csecret") {
		t.Fatalf("body missing credentials: %q", gotBody)
	}
	if !containsForm(gotBody, "scope=read+write") && !containsForm(gotBody, "scope=read%20write") {
		t.Fatalf("scope not encoded correctly: %q", gotBody)
	}
}

func TestHTTPFetcherMissingOrInvalidExpiresIn(t *testing.T) {
	for _, body := range []string{
		`{"access_token":"upstream-token","token_type":"Bearer"}`,
		`{"access_token":"upstream-token","token_type":"Bearer","expires_in":0}`,
		`{"access_token":"upstream-token","token_type":"Bearer","expires_in":-5}`,
	} {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(body))
		}))
		f := NewHTTPFetcher(server.Client(), 0)
		up, err := f.FetchAccessToken(context.Background(), Endpoint{URL: server.URL}, nil)
		server.Close()
		if err != nil {
			t.Fatalf("FetchAccessToken(%s): %v", body, err)
		}
		if up.AccessToken != "upstream-token" || up.ExpiresIn != 0 {
			t.Fatalf("body=%s up=%+v, want ExpiresIn=0 (no fabricated 3600s TTL)", body, up)
		}
	}
}

func TestHTTPFetcherNon200(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"error":"invalid_client"}`))
	}))
	defer server.Close()

	f := NewHTTPFetcher(server.Client(), 0)
	if _, err := f.FetchAccessToken(context.Background(), Endpoint{URL: server.URL}, nil); !errors.Is(err, ErrUpstreamFailure) {
		t.Fatalf("err = %v, want ErrUpstreamFailure", err)
	}
}

func TestHTTPFetcherBadJSON(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`not-json`))
	}))
	defer server.Close()

	f := NewHTTPFetcher(server.Client(), 0)
	if _, err := f.FetchAccessToken(context.Background(), Endpoint{URL: server.URL}, nil); !errors.Is(err, ErrUpstreamFailure) {
		t.Fatalf("err = %v, want ErrUpstreamFailure", err)
	}
}

func containsForm(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
