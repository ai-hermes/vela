package api

import (
	"net/http"
	"strings"
	"testing"
)

func TestParseEventRequestValidationAndLimits(t *testing.T) {
	valid := []struct {
		name string
		body string
		key  string
	}{
		{"object", `{"key":"ci:run:1","payload":{"status":"passed","n":1}}`, "ci:run:1"},
		{"string", `{"key":"k","payload":"hello"}`, "k"},
		{"null", `{"key":"k","payload":null}`, "k"},
		{"array", `{"key":"k","payload":[1,true,null]}`, "k"},
		{"number", `{"key":"k","payload":42}`, "k"},
	}
	for _, test := range valid {
		t.Run(test.name, func(t *testing.T) {
			parsed, err := parseEventRequest(strings.NewReader(test.body))
			if err != nil {
				t.Fatalf("parse error: %+v", err)
			}
			if parsed.Key != test.key || len(parsed.Payload) == 0 {
				t.Fatalf("parsed = %+v", parsed)
			}
		})
	}

	exact := `{"key":"k","payload":"` + strings.Repeat("a", maxEventPayloadBytes-2) + `"}`
	if _, err := parseEventRequest(strings.NewReader(exact)); err != nil {
		t.Fatalf("exact 64 KiB payload rejected: %+v", err)
	}

	cases := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{"invalid_json", `{`, http.StatusBadRequest},
		{"null_body", `null`, http.StatusBadRequest},
		{"array_body", `[]`, http.StatusBadRequest},
		{"unknown_field", `{"key":"k","payload":{},"extra":1}`, http.StatusBadRequest},
		{"trailing_json", `{"key":"k","payload":{}} {}`, http.StatusBadRequest},
		{"missing_key", `{"payload":{}}`, http.StatusBadRequest},
		{"blank_key", `{"key":"   ","payload":{}}`, http.StatusBadRequest},
		{"non_string_key", `{"key":1,"payload":{}}`, http.StatusBadRequest},
		{"long_key", `{"key":"` + strings.Repeat("a", 201) + `","payload":{}}`, http.StatusBadRequest},
		{"missing_payload", `{"key":"k"}`, http.StatusBadRequest},
		{"invalid_payload", `{"key":"k","payload":}`, http.StatusBadRequest},
		{"payload_too_large", `{"key":"k","payload":"` + strings.Repeat("a", maxEventPayloadBytes-1) + `"}`, http.StatusRequestEntityTooLarge},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseEventRequest(strings.NewReader(test.body))
			if err == nil || err.status != test.wantStatus {
				t.Fatalf("error = %+v, want status %d", err, test.wantStatus)
			}
		})
	}
}
