package config

import "testing"

func TestMetricsEnabledConfig(t *testing.T) {
	cfg := loadDefaults(t)
	if !cfg.MetricsEnabled {
		t.Fatal("metrics should be enabled by default")
	}
	t.Setenv("CONTROL_METRICS_ENABLED", "false")
	cfg = loadDefaults(t)
	if cfg.MetricsEnabled {
		t.Fatal("CONTROL_METRICS_ENABLED=false was not honored")
	}
	t.Setenv("CONTROL_METRICS_ENABLED", "not-a-bool")
	if _, err := Load(); err == nil {
		t.Fatal("invalid CONTROL_METRICS_ENABLED accepted")
	}
}

func TestAPIMetricsDisabledWhenDedicatedListenerConfigured(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.APIMetricsDisabled() {
		t.Fatal("API /metrics should be enabled without a dedicated listener")
	}
	t.Setenv("CONTROL_METRICS_LISTEN_ADDR", "0.0.0.0:9090")
	cfg = loadDefaults(t)
	if !cfg.APIMetricsDisabled() {
		t.Fatal("API /metrics should be disabled when a dedicated listener is configured")
	}
	t.Setenv("CONTROL_METRICS_LISTEN_ADDR", "")
	t.Setenv("CONTROL_METRICS_ENABLED", "false")
	cfg = loadDefaults(t)
	if !cfg.APIMetricsDisabled() {
		t.Fatal("API /metrics should be disabled when metrics are globally disabled")
	}
}
