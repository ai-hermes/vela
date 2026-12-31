package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
)

const writeSentinel = "config-bundle-write-credential-sentinel"

func pushConfig(origin string) config.Config {
	return config.Config{ConfigBundleRegistry: origin, ConfigBundleRepositoryPrefix: "test/vela",
		SkillRegistryAllowlist: []string{origin}, ConfigBundleCredentials: fmt.Sprintf(`{"write":{"host":%q,"token":%q}}`, origin, writeSentinel)}
}

func emptyBundle(t *testing.T, tenant string) configbundle.Bundle {
	t.Helper()
	var b configbundle.Builder
	bundle, err := b.Build(context.Background(), tenant, []byte("{}"), digest([]byte("{}")), domain.ConfigMaterialization{})
	if err != nil {
		t.Fatal(err)
	}
	return bundle
}

func TestPushByDigest(t *testing.T) {
	var mu sync.Mutex
	blobs := make(map[string][]byte)
	var uploads atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer "+writeSentinel {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodHead:
			if blobs[r.URL.Path] == nil {
				w.WriteHeader(http.StatusNotFound)
			}
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/blobs/uploads/"):
			w.Header().Set("Location", r.URL.Path+"upload-id?state=keep%2b")
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil || len(body) == 0 || int64(len(body)) != r.ContentLength {
				t.Errorf("invalid body at %s: %v", r.URL.Path, err)
			}
			if repo, ref, ok := strings.Cut(r.URL.Path, "/manifests/"); ok {
				type blobDescriptor struct {
					MediaType, Digest string
					Size              int64
				}
				var manifest struct {
					SchemaVersion int
					MediaType     string
					Config        blobDescriptor
					Layers        []blobDescriptor
				}
				if err := json.Unmarshal(body, &manifest); err != nil || len(manifest.Layers) != 1 ||
					manifest.SchemaVersion != 2 || manifest.MediaType != imageManifestType || r.Header.Get("Content-Type") != imageManifestType || ref != digest(body) {
					t.Errorf("invalid digest PUT or image manifest: %s", body)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				layer := manifest.Layers[0]
				configBody := blobs[repo+"/blobs/"+manifest.Config.Digest]
				if layer.MediaType != layerType || manifest.Config.MediaType != imageConfigType ||
					digest(blobs[repo+"/blobs/"+layer.Digest]) != layer.Digest || int64(len(blobs[repo+"/blobs/"+layer.Digest])) != layer.Size ||
					digest(configBody) != manifest.Config.Digest || int64(len(configBody)) != manifest.Config.Size ||
					!bytes.Contains(configBody, []byte(`"diff_ids":["`+layer.Digest+`"]`)) {
					t.Error("manifest must reference its uploaded config and uncompressed revision layer")
				}
			} else if repo, _, ok := strings.Cut(r.URL.Path, "/blobs/uploads/"); ok {
				if !strings.HasPrefix(r.URL.RawQuery, "state=keep%2b&") || r.URL.Query().Get("digest") != digest(body) || r.Header.Get("Content-Type") != "application/octet-stream" {
					t.Error("invalid monolithic upload")
				}
				blobs[repo+"/blobs/"+digest(body)] = body
				uploads.Add(1)
			} else {
				t.Errorf("unexpected PUT %s", r.URL.Path)
			}
			w.Header().Set("Docker-Content-Digest", digest(body))
			w.WriteHeader(http.StatusCreated)
		default:
			t.Errorf("unexpected registry request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer registry.Close()
	p, err := NewPusher(pushConfig(registry.URL))
	if err != nil {
		t.Fatal(err)
	}
	push := func(tenant string) PublishedBundle {
		t.Helper()
		bundle := emptyBundle(t, tenant)
		result, err := p.Push(context.Background(), bundle)
		wantRepo := strings.TrimPrefix(registry.URL, "http://") + "/test/vela/" + skills.TenantPathComponent(tenant) + "/config-bundles"
		if err != nil || result.Repository != wantRepo || result.LayerBlobDigest != bundle.DiffID || result.SizeBytes != int64(len(bundle.Layer)) {
			t.Fatalf("push result = %+v, error = %v", result, err)
		}
		return result
	}
	first := push("tenant-a")
	if uploads.Load() != 2 || push("tenant-a") != first || uploads.Load() != 2 {
		t.Fatal("repeat push must reuse the uploaded config and layer")
	}
	other := push("tenant-b")
	if uploads.Load() != 4 || other.Repository == first.Repository || other.LayerBlobDigest == first.LayerBlobDigest || other.ManifestDigest == first.ManifestDigest {
		t.Fatal("identical tenant inputs must produce separate repositories, layers and manifests")
	}
}

func TestPushErrorsKeepCredentialsPrivate(t *testing.T) {
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("push contacted a foreign registry origin")
	}))
	defer foreign.Close()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for _, test := range []struct {
		name   string
		status int
		want   PushFailure
	}{
		{"server failure", http.StatusBadGateway, PushRetryable},
		{"manifest rejected", http.StatusBadRequest, PushPermanent},
		{"unauthorized", http.StatusUnauthorized, PushAuthorization},
		{"forbidden", http.StatusForbidden, PushAuthorization},
		{"redirect", http.StatusTemporaryRedirect, PushPermanent},
		{"foreign upload location", http.StatusAccepted, PushPermanent},
		{"timeout", 0, PushRetryable},
	} {
		t.Run(test.name, func(t *testing.T) {
			registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case test.status == 0:
					<-r.Context().Done()
				case test.status == http.StatusAccepted && r.Method == http.MethodHead:
					w.WriteHeader(http.StatusNotFound)
				case test.status == http.StatusBadRequest && r.Method == http.MethodHead:
					w.WriteHeader(http.StatusOK)
				default:
					w.Header().Set("Location", foreign.URL+"/"+writeSentinel)
					w.WriteHeader(test.status)
					_, _ = io.WriteString(w, writeSentinel)
				}
			}))
			defer registry.Close()
			p, err := NewPusher(pushConfig(registry.URL))
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if test.status == 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
				defer cancel()
			}
			_, err = p.Push(ctx, emptyBundle(t, "tenant"))
			var pushErr *PushError
			if !errors.As(err, &pushErr) || pushErr.Kind != test.want || strings.Contains(err.Error(), writeSentinel) {
				t.Fatalf("expected %s credential-free push error, got %T %v", test.want, err, err)
			}
		})
	}
	if strings.Contains(logs.String(), writeSentinel) {
		t.Fatal("registry write credential appeared in logs")
	}
}
