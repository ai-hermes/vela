package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/ai-hermes/vela/control-plane/internal/auditverify"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("vela-audit-verify", flag.ContinueOnError)
	flags.SetOutput(stderr)
	records := flags.String("records", "", "audit rows in JSON or NDJSON (required)")
	manifest := flags.String("manifest", "", "signed archive segment manifest JSON")
	head := flags.String("head", "", "latest trusted signed chain head JSON")
	keys := flags.String("keys", "", "trusted Ed25519 public keys JSON")
	afterArchive := flags.Bool("after-archive", false, "start after the signed archive segment")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *records == "" || flags.NArg() != 0 {
		flags.Usage()
		return 2
	}

	chains, err := verifyFiles(*records, *manifest, *head, *keys, *afterArchive)
	report := struct {
		Valid  bool                      `json:"valid"`
		Chains []auditverify.ChainReport `json:"chains,omitempty"`
		Error  string                    `json:"error,omitempty"`
	}{Valid: err == nil, Chains: chains}
	status := 0
	if err != nil {
		report.Error = err.Error()
		status = 1
	}
	if writeErr := json.NewEncoder(stdout).Encode(report); writeErr != nil {
		fmt.Fprintf(stderr, "write verification report: %v\n", writeErr)
		return 1
	}
	return status
}

func verifyFiles(records, manifest, head, keys string, afterArchive bool) ([]auditverify.ChainReport, error) {
	var raw json.RawMessage
	opts := auditverify.Options{AfterArchive: afterArchive}
	for _, file := range []struct {
		path string
		dest *json.RawMessage
	}{{records, &raw}, {manifest, &opts.Manifest}, {head, &opts.Head}, {keys, &opts.Keys}} {
		if file.path != "" {
			data, err := os.ReadFile(file.path)
			if err != nil {
				return nil, err
			}
			*file.dest = data
		}
	}
	data := bytes.TrimSpace(raw)
	var rows []json.RawMessage
	switch {
	case len(data) == 0:
		return nil, errors.New("records file is empty")
	case data[0] == '[':
		if err := json.Unmarshal(data, &rows); err != nil {
			return nil, fmt.Errorf("records: %w", err)
		}
	default:
		for _, line := range bytes.Split(data, []byte("\n")) {
			if len(bytes.TrimSpace(line)) != 0 {
				rows = append(rows, line)
			}
		}
	}
	return auditverify.Verify(rows, opts)
}
