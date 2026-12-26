package actor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
)

func TestClientArtifactContentStreamsBodyAndHeaders(t *testing.T) {
	var gotPath, gotAuth string
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotAuth = r.URL.Path, r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/pdf")
		w.Header().Set("Content-Length", "5")
		w.Header().Set("Digest", "sha256:abc")
		_, _ = w.Write([]byte("hello"))
	})
	content, err := client.ArtifactContent(context.Background(), 41, "art_01")
	if err != nil {
		t.Fatal(err)
	}
	defer content.Body.Close()
	if gotPath != "/submissions/41/artifacts/art_01/content" {
		t.Fatalf("path = %q", gotPath)
	}
	if gotAuth != "Bearer actor-secret-token" {
		t.Fatalf("authorization = %q", gotAuth)
	}
	if content.MediaType != "application/pdf" || content.Size != 5 || content.Digest != "sha256:abc" {
		t.Fatalf("content = %+v", content)
	}
	body, err := io.ReadAll(content.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "hello" {
		t.Fatalf("body = %q", body)
	}
}

func TestClientArtifactContentMapsNotFoundAndUnavailable(t *testing.T) {
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"unknown artifact"}`))
	})
	if _, err := client.ArtifactContent(context.Background(), 7, "art_missing"); !errors.Is(err, ErrArtifactContentNotFound) {
		t.Fatalf("expected not found, got %v", err)
	}

	client, _ = newToolCallClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	if _, err := client.ArtifactContent(context.Background(), 7, "art_01"); !errors.Is(err, ErrArtifactContentUnavailable) {
		t.Fatalf("expected unavailable, got %v", err)
	}
}

func TestClientArtifactContentRejectsInvalidIDWithoutRequest(t *testing.T) {
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("invalid artifact id must not reach the Actor")
	})
	if _, err := client.ArtifactContent(context.Background(), 7, "../secret"); !errors.Is(err, ErrArtifactContentUnavailable) {
		t.Fatalf("expected unavailable, got %v", err)
	}
}

func TestClientCapabilitiesDecodeArtifactFeature(t *testing.T) {
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"protocolVersion":"2","harness":"pi-durable","features":{"artifacts":true}}`))
	})
	capabilities, err := client.Capabilities(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !capabilities.Features.Artifacts {
		t.Fatalf("capabilities = %+v", capabilities)
	}
}
