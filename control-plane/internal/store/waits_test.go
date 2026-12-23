package store

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestParentWaitResolutionResultPayloadShapes(t *testing.T) {
	request := db.GetRequestForWaitUpdateRow{}
	usage := `[{"model":"m","inputTokens":1,"outputTokens":2}]`
	tests := []struct {
		name          string
		result        string
		wantOutput    string
		wantUsage     bool
		wantArtifacts bool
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
		{
			name: "child result carries artifacts",
			result: `{"status":"done","answer":"with ref","artifacts":[{"uri":"s3://bucket/out.txt","name":"out.txt","size":3}],` +
				`"usage":` + usage + `}`,
			wantOutput:    `"with ref"`,
			wantUsage:     true,
			wantArtifacts: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			kind, raw, err := parentWaitResolution(domain.SettleRequestInput{
				Status: "completed", Result: json.RawMessage(test.result),
			}, request)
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
			if test.wantArtifacts != (len(payload.Artifacts) > 0) {
				t.Fatalf("artifacts presence = %v, want %v", len(payload.Artifacts) > 0, test.wantArtifacts)
			}
		})
	}
}

func TestParentWaitResolutionDropsInvalidArtifacts(t *testing.T) {
	request := db.GetRequestForWaitUpdateRow{}
	tooMany := `[` + strings.TrimSuffix(strings.Repeat(`{"uri":"s3://b/k"},`, domain.MaxCallAgentArtifacts+1), ",") + `]`
	large := `[{"uri":"s3://bucket/` + strings.Repeat("a", domain.MaxArtifactRefBytes) + `"}]`
	for _, artifacts := range []string{large, `[{"uri":""}]`, `[{"uri":"s3://b/k","unknown":true}]`, `{}`} {
		result := `{"status":"done","answer":"x","artifacts":` + artifacts + `}`
		kind, raw, err := parentWaitResolution(domain.SettleRequestInput{
			Status: "completed", Result: json.RawMessage(result),
		}, request)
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
			t.Fatalf("invalid artifacts %q leaked into result: %s", artifacts, payload.Artifacts)
		}
	}

	// An over-long list is capped to the §7.2 maximum of 64 valid entries.
	kind, raw, err := parentWaitResolution(domain.SettleRequestInput{
		Status: "completed",
		Result: json.RawMessage(`{"status":"done","answer":"many","artifacts":` + tooMany + `}`),
	}, request)
	if err != nil || kind != "result" {
		t.Fatalf("too-many artifacts kind=%q err=%v", kind, err)
	}
	var manyPayload struct {
		Artifacts []struct {
			URI string `json:"uri"`
		} `json:"artifacts"`
	}
	if err := json.Unmarshal(raw, &manyPayload); err != nil || len(manyPayload.Artifacts) != domain.MaxCallAgentArtifacts {
		t.Fatalf("too-many payload artifacts=%d err=%v", len(manyPayload.Artifacts), err)
	}

	// Mixed valid and invalid entries keep only the valid subset.
	mixed := `[{"uri":"s3://bucket/ok.txt","name":"ok.txt","size":3},{"uri":""},` +
		`{"uri":"s3://bucket/bad","unknown":true},` + large[1:len(large)-1] + `]`
	kind, raw, err = parentWaitResolution(domain.SettleRequestInput{
		Status: "completed",
		Result: json.RawMessage(`{"status":"done","answer":"mixed","usage":[{"model":"m","inputTokens":1,"outputTokens":2}],"artifacts":` + mixed + `}`),
	}, request)
	if err != nil || kind != "result" {
		t.Fatalf("mixed artifacts kind=%q err=%v", kind, err)
	}
	var payload struct {
		Output    string `json:"output"`
		Artifacts []struct {
			URI string `json:"uri"`
		} `json:"artifacts"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Output != "mixed" || len(payload.Artifacts) != 1 || payload.Artifacts[0].URI != "s3://bucket/ok.txt" {
		t.Fatalf("mixed payload = %s", raw)
	}
}
