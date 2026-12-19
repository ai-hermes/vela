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
