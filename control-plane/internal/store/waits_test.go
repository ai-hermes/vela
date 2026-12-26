package store

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestParentWaitResolutionResultPayloadShapes(t *testing.T) {
	request := db.GetRequestForWaitUpdateRow{}
	usage := `[{"model":"m","inputTokens":1,"outputTokens":2}]`
	tests := []struct {
		name       string
		result     string
		wantOutput string
		wantUsage  bool
	}{
		{
			name: "pi durable answerEntry text",
			result: `{"status":"done","answerEntry":{"model":[{"provider":"p","model":"m","content":[` +
				`{"type":"thinking","thinking":"hidden"},{"type":"text","text":"4"},{"type":"text","text":"2"}]}]},` +
				`"usage":` + usage + `}`,
			wantOutput: `"42"`,
			wantUsage:  true,
		},
		{
			name:       "openai agents string answer fallback",
			result:     `{"status":"done","answer":"fallback answer","usage":` + usage + `}`,
			wantOutput: `"fallback answer"`,
			wantUsage:  true,
		},
		{
			name:       "pi transcript entry id is not an answer",
			result:     `{"status":"done","answer":17,"answerEntry":null}`,
			wantOutput: `null`,
			wantUsage:  false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			kind, raw, err := parentWaitResolution(domain.SettleRequestInput{
				Status: "completed", Result: json.RawMessage(test.result),
			}, request, nil)
			if err != nil {
				t.Fatal(err)
			}
			if kind != "result" {
				t.Fatalf("kind = %q, want result", kind)
			}
			var payload struct {
				Output    json.RawMessage `json:"output"`
				Usage     json.RawMessage `json:"usage"`
				Artifacts json.RawMessage `json:"artifacts"`
			}
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatal(err)
			}
			if string(payload.Output) != test.wantOutput {
				t.Fatalf("output = %s, want %s", payload.Output, test.wantOutput)
			}
			if test.wantUsage != (len(payload.Usage) > 0) {
				t.Fatalf("usage presence = %v, want %v", len(payload.Usage) > 0, test.wantUsage)
			}
			if len(payload.Artifacts) != 0 {
				t.Fatalf("raw result artifacts leaked into parent resolution: %s", raw)
			}
		})
	}
}

func TestParentWaitResolutionIgnoresRawResultArtifacts(t *testing.T) {
	request := db.GetRequestForWaitUpdateRow{}
	tooMany := `[` + strings.TrimSuffix(strings.Repeat(`{"uri":"s3://b/k"},`, domain.MaxCallAgentArtifacts+1), ",") + `]`
	large := `[{"uri":"s3://bucket/` + strings.Repeat("a", domain.MaxArtifactRefBytes) + `"}]`
	for _, artifacts := range []string{
		`[{"uri":"vela-runtime-artifact:art_local","name":"local.txt","size":3}]`,
		`[{"uri":"s3://bucket/valid.txt","name":"valid.txt","size":3}]`,
		large, tooMany, `[{"uri":""}]`, `[{"uri":"s3://b/k","unknown":true}]`, `{}`,
	} {
		result := `{"status":"done","answer":"x","artifacts":` + artifacts + `}`
		kind, raw, err := parentWaitResolution(domain.SettleRequestInput{
			Status: "completed", Result: json.RawMessage(result),
		}, request, nil)
		if err != nil {
			t.Fatalf("artifacts %q failed settlement: %v", artifacts, err)
		}
		if kind != "result" {
			t.Fatalf("kind = %q, want result", kind)
		}
		var payload struct {
			Output    string          `json:"output"`
			Artifacts json.RawMessage `json:"artifacts"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.Output != "x" {
			t.Fatalf("output = %q, want x", payload.Output)
		}
		if len(payload.Artifacts) != 0 {
			t.Fatalf("raw artifacts %q leaked into result: %s", artifacts, payload.Artifacts)
		}
	}
}

func TestParentWaitResolutionInjectsImportedArtifacts(t *testing.T) {
	request := db.GetRequestForWaitUpdateRow{}
	produced := []domain.Artifact{
		{
			ID: uuid.New(), URI: "vela-artifact://artifacts/tenant-a/first", Name: "first.txt",
			State: domain.ArtifactStateUploaded, RuntimeArtifactID: "art_first",
		},
		{
			ID: uuid.New(), URI: "vela-artifact://artifacts/tenant-a/second", Name: "second.txt",
			State: domain.ArtifactStateUploaded, RuntimeArtifactID: "art_second",
		},
	}
	kind, raw, err := parentWaitResolution(domain.SettleRequestInput{
		Status: "completed", Result: json.RawMessage(`{"status":"done","answer":"with refs"}`),
	}, request, produced)
	if err != nil || kind != "result" {
		t.Fatalf("kind=%q err=%v", kind, err)
	}
	var payload struct {
		Output    string               `json:"output"`
		Artifacts []domain.ArtifactRef `json:"artifacts"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Output != "with refs" || len(payload.Artifacts) != 2 ||
		payload.Artifacts[0].URI != produced[0].URI || payload.Artifacts[1].URI != produced[1].URI {
		t.Fatalf("produced artifacts payload = %s", raw)
	}
	if strings.Contains(string(raw), "vela-runtime-artifact:") {
		t.Fatalf("runtime-local ref leaked into parent resolution: %s", raw)
	}

	kind, raw, err = parentWaitResolution(domain.SettleRequestInput{
		Status: "failed", LastError: "boom",
	}, request, produced)
	if err != nil || kind != "error" {
		t.Fatalf("failed kind=%q err=%v", kind, err)
	}
	var failure map[string]json.RawMessage
	if err := json.Unmarshal(raw, &failure); err != nil {
		t.Fatal(err)
	}
	if _, ok := failure["artifacts"]; ok {
		t.Fatalf("failed child carried artifacts: %s", raw)
	}
}

func TestParentWaitResolutionDropsOversizedImportedRefs(t *testing.T) {
	request := db.GetRequestForWaitUpdateRow{}
	produced := []domain.Artifact{
		{
			ID: uuid.New(), URI: "vela-artifact://artifacts/tenant-a/valid", Name: "valid.txt",
			State: domain.ArtifactStateUploaded, RuntimeArtifactID: "art_valid",
		},
		{
			ID: uuid.New(), URI: "vela-artifact://artifacts/tenant-a/oversized",
			Name: strings.Repeat("a", domain.MaxArtifactRefBytes), MediaType: "text/plain",
			State: domain.ArtifactStateUploaded, RuntimeArtifactID: "art_oversized",
		},
	}

	kind, raw, err := parentWaitResolution(domain.SettleRequestInput{
		Status: "completed", Result: json.RawMessage(`{"status":"done","answer":"with refs"}`),
	}, request, produced)
	if err != nil || kind != "result" {
		t.Fatalf("kind=%q err=%v", kind, err)
	}
	var payload struct {
		Artifacts []domain.ArtifactRef `json:"artifacts"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Artifacts) != 1 || payload.Artifacts[0].URI != produced[0].URI {
		t.Fatalf("oversized imported ref was not dropped: %s", raw)
	}
	if produced[1].Name == "" {
		t.Fatal("settlement snapshot item was mutated")
	}
}
