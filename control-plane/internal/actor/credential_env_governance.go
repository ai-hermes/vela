package actor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type CredentialEnvStatus string

const (
	CredentialEnvApprovedActive CredentialEnvStatus = "approved_active"
	CredentialEnvExpired        CredentialEnvStatus = "expired"
	CredentialEnvUnapproved     CredentialEnvStatus = "unapproved"
)

// CredentialEnvExemption approves a set of credential references for one
// profile until ExpiresAt (RFC3339). Keys are the map keys in CredentialEnv.
type CredentialEnvExemption struct {
	Profile   string   `json:"profile"`
	Keys      []string `json:"keys"`
	ExpiresAt string   `json:"expiresAt"`
}

// LoadCredentialEnvExemptions reads and validates the operator-maintained
// approved legacy list from a JSON file. Strict decoding rejects unknown
// fields so a typo fails at startup instead of silently approving nothing.
// Errors never include file paths or list contents.
func LoadCredentialEnvExemptions(path string) (CredentialEnvExemptions, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return CredentialEnvExemptions{}, errors.New("cannot read credentialEnv exemptions file")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var exemptions []CredentialEnvExemption
	if err := decoder.Decode(&exemptions); err != nil {
		return CredentialEnvExemptions{}, errors.New("invalid credentialEnv exemptions JSON")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return CredentialEnvExemptions{}, errors.New("invalid credentialEnv exemptions JSON")
	}
	return NewCredentialEnvExemptions(exemptions)
}

type credentialEnvApproval struct {
	keys      map[string]struct{}
	expiresAt time.Time
}

// CredentialEnvExemptions holds validated approvals. The zero value approves no profiles.
type CredentialEnvExemptions struct {
	approvals map[string]credentialEnvApproval
}

type credentialEnvEvent struct {
	profile  string
	status   CredentialEnvStatus
	keyCount int
}

// CredentialEnvInventory is a redacted snapshot of legacy use in one profile load.
type CredentialEnvInventory struct {
	events []credentialEnvEvent
	counts map[CredentialEnvStatus]int
}

// time.Parse also accepts some timestamps outside RFC3339, such as +24:00.
var credentialEnvExpiryFormat = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

// NewCredentialEnvExemptions validates the entire list before it can be used.
func NewCredentialEnvExemptions(exemptions []CredentialEnvExemption) (CredentialEnvExemptions, error) {
	approvals := make(map[string]credentialEnvApproval, len(exemptions))
	for i, exemption := range exemptions {
		expiresAt, err := time.Parse(time.RFC3339, exemption.ExpiresAt)
		_, duplicate := approvals[exemption.Profile]
		if err != nil || !credentialEnvExpiryFormat.MatchString(exemption.ExpiresAt) || exemption.Profile == "" || len(exemption.Keys) == 0 || duplicate {
			return CredentialEnvExemptions{}, fmt.Errorf("invalid credentialEnv exemption at index %d", i)
		}
		keys := make(map[string]struct{}, len(exemption.Keys))
		for _, key := range exemption.Keys {
			if _, duplicate := keys[key]; key == "" || duplicate {
				return CredentialEnvExemptions{}, fmt.Errorf("invalid credentialEnv exemption key set at index %d", i)
			}
			keys[key] = struct{}{}
		}
		approvals[exemption.Profile] = credentialEnvApproval{keys: keys, expiresAt: expiresAt}
	}
	return CredentialEnvExemptions{approvals: approvals}, nil
}

// Inventory classifies each nonempty CredentialEnv at now using only its map keys.
func (exemptions CredentialEnvExemptions) Inventory(profiles map[string]Profile, now time.Time) CredentialEnvInventory {
	inventory := CredentialEnvInventory{counts: make(map[CredentialEnvStatus]int)}
	for name, profile := range profiles {
		if len(profile.CredentialEnv) == 0 {
			continue
		}
		status := exemptions.approvals[name].status(profile.CredentialEnv, now)
		inventory.events = append(inventory.events, credentialEnvEvent{profile: name, status: status, keyCount: len(profile.CredentialEnv)})
		inventory.counts[status]++
	}
	slices.SortFunc(inventory.events, func(a, b credentialEnvEvent) int {
		return strings.Compare(a.profile, b.profile)
	})
	return inventory
}

func (approval credentialEnvApproval) status(refs map[string]string, now time.Time) CredentialEnvStatus {
	for ref := range refs {
		if _, ok := approval.keys[ref]; !ok {
			return CredentialEnvUnapproved
		}
	}
	if !now.Before(approval.expiresAt) {
		return CredentialEnvExpired
	}
	return CredentialEnvApprovedActive
}

// Status classifies a profile's CredentialEnv refs against the approved list
// at now. The zero exemptions deny every profile (fail closed).
func (exemptions CredentialEnvExemptions) Status(profile string, refs map[string]string, now time.Time) CredentialEnvStatus {
	return exemptions.approvals[profile].status(refs, now)
}

// Count returns the number of profiles in the given status.
func (inventory CredentialEnvInventory) Count(status CredentialEnvStatus) int {
	return inventory.counts[status]
}

// Log emits one event per legacy profile. Expired and unapproved use is
// escalated to ERROR so callers can keep the initial rollout observational.
func (inventory CredentialEnvInventory) Log(ctx context.Context, logger *slog.Logger) {
	for _, event := range inventory.events {
		level := slog.LevelWarn
		if event.status != CredentialEnvApprovedActive {
			level = slog.LevelError
		}
		logger.LogAttrs(ctx, level, "credential_env_in_use",
			slog.String("profile", event.profile),
			slog.String("status", string(event.status)),
			slog.Int("key_count", event.keyCount))
	}
}

// CredentialEnvMetrics records the latest inventory and accumulates the
// number of observed profile uses over configuration loads.
type CredentialEnvMetrics struct {
	mu          sync.Mutex
	current     [len(credentialEnvStatuses)]float64
	total       [len(credentialEnvStatuses)]float64
	currentDesc *prometheus.Desc
	totalDesc   *prometheus.Desc
}

var credentialEnvStatuses = [...]CredentialEnvStatus{CredentialEnvApprovedActive, CredentialEnvExpired, CredentialEnvUnapproved}

func NewCredentialEnvMetrics() *CredentialEnvMetrics {
	return &CredentialEnvMetrics{
		currentDesc: prometheus.NewDesc("vela_credential_env_profiles",
			"Actor profiles using credentialEnv in the latest configuration, by status.", []string{"status"}, nil),
		totalDesc: prometheus.NewDesc("vela_credential_env_in_use_total",
			"Actor profile uses of credentialEnv observed across configuration loads, by status.", []string{"status"}, nil),
	}
}

// Observe publishes a complete inventory for one successful configuration
// load. Even an empty inventory replaces the gauge values.
func (m *CredentialEnvMetrics) Observe(inventory CredentialEnvInventory) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, status := range credentialEnvStatuses {
		count := float64(inventory.Count(status))
		m.current[i] = count
		m.total[i] += count
	}
}

func (m *CredentialEnvMetrics) Describe(ch chan<- *prometheus.Desc) {
	ch <- m.currentDesc
	ch <- m.totalDesc
}

func (m *CredentialEnvMetrics) Collect(ch chan<- prometheus.Metric) {
	m.mu.Lock()
	current, total := m.current, m.total
	m.mu.Unlock()
	for i, status := range credentialEnvStatuses {
		ch <- prometheus.MustNewConstMetric(m.currentDesc, prometheus.GaugeValue, current[i], string(status))
		ch <- prometheus.MustNewConstMetric(m.totalDesc, prometheus.CounterValue, total[i], string(status))
	}
}
