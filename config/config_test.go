package config

import (
	"os"
	"testing"
	"time"
)

func TestParseConfig_GroupedAndFlat(t *testing.T) {
	yamlData := `
global:
  refresh_interval: 2s
  encoding: "euc-kr"
  view_stats: true

environments:
  dev:
    broker_type: "classic"
    protocol: "stomp"
    host: "127.0.0.1"
    ports:
      stomp: "6161"
      web: "8181"
    timeouts:
      jolokia: 15s
      probe: 3s
      stomp_receive: 4s
      stomp_delete: 2s
    messaging:
      default_ttl: 45s
      browse_limit: 500
      stomp_prefetch: 5000
      temp_queue_prefix: "CUSTOM.TEMP."
    jmx:
      max_depth: 5
      max_collection_size: 5000

  legacy:
    broker_type: "artemis"
    protocol: "amqp"
    host: "192.168.1.10"
    stomp_port: "61613"
    web_port: "8161"
    jolokia_timeout: 8s
    stomp_receive_timeout: 3s
    stomp_delete_timeout: 1s
    default_ttl: 20s
`

	cfg, err := parseConfig([]byte(yamlData))
	if err != nil {
		t.Fatalf("unexpected error parsing config: %v", err)
	}

	if cfg.RefreshInterval != 2*time.Second {
		t.Errorf("expected refresh interval 2s, got %v", cfg.RefreshInterval)
	}
	if cfg.Encoding != "euc-kr" {
		t.Errorf("expected encoding euc-kr, got %s", cfg.Encoding)
	}
	if !cfg.ViewStats {
		t.Errorf("expected view_stats true, got %v", cfg.ViewStats)
	}

	// Check dev (grouped)
	dev := cfg.Environments["dev"]
	if dev.Ports.Stomp != "6161" || dev.StompPort != "6161" {
		t.Errorf("expected stomp port 6161, got %s / %s", dev.Ports.Stomp, dev.StompPort)
	}
	if dev.Ports.Web != "8181" || dev.WebPort != "8181" {
		t.Errorf("expected web port 8181, got %s / %s", dev.Ports.Web, dev.WebPort)
	}
	if dev.Timeouts.Jolokia != 15*time.Second || dev.JolokiaTimeout != 15*time.Second {
		t.Errorf("expected jolokia timeout 15s, got %v", dev.Timeouts.Jolokia)
	}
	if dev.Timeouts.StompReceive != 4*time.Second {
		t.Errorf("expected stomp_receive timeout 4s, got %v", dev.Timeouts.StompReceive)
	}
	if dev.Messaging.DefaultTTL != 45*time.Second || dev.DefaultTTL != 45*time.Second {
		t.Errorf("expected default_ttl 45s, got %v", dev.Messaging.DefaultTTL)
	}
	if dev.Messaging.BrowseLimit != 500 {
		t.Errorf("expected browse_limit 500, got %d", dev.Messaging.BrowseLimit)
	}
	if dev.Messaging.TempQueuePrefix != "CUSTOM.TEMP." {
		t.Errorf("expected temp queue prefix CUSTOM.TEMP., got %s", dev.Messaging.TempQueuePrefix)
	}
	if dev.Jmx.MaxDepth != 5 || dev.Jmx.MaxCollectionSize != 5000 {
		t.Errorf("expected JMX max depth 5 and collection size 5000, got %d / %d", dev.Jmx.MaxDepth, dev.Jmx.MaxCollectionSize)
	}

	// Check legacy (flat backwards compatibility)
	legacy := cfg.Environments["legacy"]
	if legacy.Ports.Stomp != "61613" || legacy.StompPort != "61613" {
		t.Errorf("expected legacy stomp port 61613, got %s", legacy.Ports.Stomp)
	}
	if legacy.Timeouts.Jolokia != 8*time.Second || legacy.JolokiaTimeout != 8*time.Second {
		t.Errorf("expected legacy jolokia timeout 8s, got %v", legacy.Timeouts.Jolokia)
	}
	if legacy.Messaging.DefaultTTL != 20*time.Second || legacy.DefaultTTL != 20*time.Second {
		t.Errorf("expected legacy default_ttl 20s, got %v", legacy.Messaging.DefaultTTL)
	}
}

func TestExpandEnvFunc(t *testing.T) {
	_ = os.Setenv("TEST_AMQ_VAR", "my_value")
	defer func() { _ = os.Unsetenv("TEST_AMQ_VAR") }()

	if val := expandEnvFunc("TEST_AMQ_VAR"); val != "my_value" {
		t.Errorf("expected my_value, got %s", val)
	}
	if val := expandEnvFunc("TEST_AMQ_UNDEFINED:-fallback"); val != "fallback" {
		t.Errorf("expected fallback, got %s", val)
	}
	if val := expandEnvFunc("TEST_AMQ_UNDEFINED"); val != "" {
		t.Errorf("expected empty string for unset env var, got %s", val)
	}
}

func TestCreateDefaultConfig(t *testing.T) {
	tempDir := t.TempDir()
	nestedConfigPath := tempDir + "/nested/amqcli/config.yml"

	if err := createDefaultConfig(nestedConfigPath); err != nil {
		t.Fatalf("createDefaultConfig failed: %v", err)
	}

	cfg, err := LoadConfig(nestedConfigPath)
	if err != nil {
		t.Fatalf("LoadConfig from created default config failed: %v", err)
	}

	if _, ok := cfg.Environments["dev"]; !ok {
		t.Errorf("expected dev environment in default config")
	}
}
