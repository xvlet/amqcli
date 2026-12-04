package config

import (
	"os"
	"path/filepath"
	"strings"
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

func TestExpandBraceEnvAndNewEnvExpander(t *testing.T) {
	t.Run("set, unset, empty, and default placeholders", func(t *testing.T) {
		unsetEnvForTest(t, "TEST_AMQ_UNDEFINED", "TEST_AMQ_DEFAULT_UNSET")
		t.Setenv("TEST_AMQ_VAR", "my_value")
		t.Setenv("TEST_AMQ_EMPTY", "")

		mapper, getMissing := newEnvExpander()

		if got := expandBraceEnv("${TEST_AMQ_VAR}", mapper); got != "my_value" {
			t.Errorf("expected my_value, got %q", got)
		}
		if got := expandBraceEnv("${TEST_AMQ_DEFAULT_UNSET:-fallback}", mapper); got != "fallback" {
			t.Errorf("expected fallback for unset default var, got %q", got)
		}
		if got := expandBraceEnv("${TEST_AMQ_EMPTY:-empty_fallback}", mapper); got != "empty_fallback" {
			t.Errorf("expected empty_fallback for empty default var, got %q", got)
		}
		if got := expandBraceEnv("${TEST_AMQ_VAR:-ignored}", mapper); got != "my_value" {
			t.Errorf("expected my_value when var is non-empty, got %q", got)
		}
		if got := expandBraceEnv("${TEST_AMQ_UNDEFINED}", mapper); got != "" {
			t.Errorf("expected empty string for unset required var, got %q", got)
		}
		if got := expandBraceEnv("${TEST_AMQ_EMPTY}", mapper); got != "" {
			t.Errorf("expected empty string for empty required var, got %q", got)
		}
		// Repeat missing var to confirm deduplication.
		_ = expandBraceEnv("${TEST_AMQ_EMPTY}", mapper)

		missing := getMissing()
		if len(missing) != 2 || missing[0] != "TEST_AMQ_UNDEFINED" || missing[1] != "TEST_AMQ_EMPTY" {
			t.Errorf("expected missing [TEST_AMQ_UNDEFINED TEST_AMQ_EMPTY], got %v", missing)
		}
	})

	t.Run("bare dollar signs, empty braces, and unclosed braces stay literal", func(t *testing.T) {
		t.Setenv("word", "SHOULD_NOT_EXPAND")
		t.Setenv("VAR", "expanded")

		mapper, getMissing := newEnvExpander()
		cases := []struct {
			input string
			want  string
		}{
			{"pa$word", "pa$word"},
			{"$100", "$100"},
			{"$", "$"},
			{"a$b$c", "a$b$c"},
			{"${unclosed", "${unclosed"},
			{"${}", "${}"},
			{"prefix_${VAR}_$word_${unclosed", "prefix_expanded_$word_${unclosed"},
			{"$${VAR}", "$expanded"},
		}
		for _, tc := range cases {
			if got := expandBraceEnv(tc.input, mapper); got != tc.want {
				t.Errorf("expandBraceEnv(%q) = %q, want %q", tc.input, got, tc.want)
			}
		}
		if missing := getMissing(); len(missing) != 0 {
			t.Errorf("expected no missing vars, got %v", missing)
		}
	})
}

func TestLoadConfigExplicit_UnresolvedAndResolvedTemplate(t *testing.T) {
	templateYAML := `
global:
  refresh_interval: 1s
  encoding: "utf-8"
  view_stats: false

environments:
  dev:
    broker_type: auto
    protocol: stomp
    host: "${MQ_HOST}"
    username: "${MQ_USER}"
    password: "${MQ_PASS}"
    readonly: true
`
	cfgPath := filepath.Join(t.TempDir(), "nested", "amqcli", "config.yml")
	if err := os.MkdirAll(filepath.Dir(cfgPath), 0750); err != nil {
		t.Fatalf("failed to create temp config dir: %v", err)
	}
	if err := os.WriteFile(cfgPath, []byte(templateYAML), 0600); err != nil {
		t.Fatalf("failed to write template config: %v", err)
	}

	// Without MQ_HOST/MQ_USER/MQ_PASS set, template must fail closed.
	unsetEnvForTest(t, "MQ_HOST", "MQ_USER", "MQ_PASS")
	if _, err := LoadConfigExplicit(cfgPath, true); err == nil {
		t.Fatalf("expected unresolved env error when loading template without env vars")
	}

	// With empty MQ_PASS, template must still fail closed.
	t.Setenv("MQ_HOST", "broker.internal")
	t.Setenv("MQ_USER", "ops")
	t.Setenv("MQ_PASS", "")
	if _, err := LoadConfigExplicit(cfgPath, true); err == nil {
		t.Fatalf("expected unresolved env error when MQ_PASS is empty")
	}

	// With all env vars supplied, template loads cleanly.
	t.Setenv("MQ_PASS", "secret")
	cfg, err := LoadConfigExplicit(cfgPath, true)
	if err != nil {
		t.Fatalf("LoadConfigExplicit from template config failed: %v", err)
	}

	dev, ok := cfg.Environments["dev"]
	if !ok {
		t.Fatalf("expected dev environment in loaded config")
	}
	if dev.Host != "broker.internal" || dev.Username != "ops" || dev.Password != "secret" || !dev.ReadOnly {
		t.Errorf("unexpected dev config: host=%q user=%q pass=%q readonly=%v", dev.Host, dev.Username, dev.Password, dev.ReadOnly)
	}
}

func TestLoadConfigExplicit_MissingFailsWithoutFallback(t *testing.T) {
	missing := t.TempDir() + "/does-not-exist.yml"
	if _, err := LoadConfigExplicit(missing, true); err == nil {
		t.Fatalf("expected error for missing explicit config path")
	}
}

func TestParseConfig_URLOnlyNormalizationAndProtocolValidation(t *testing.T) {
	yamlData := `
environments:
  urlonly:
    broker_type: "ARTEMIS"
    protocol: "AMQP"
    paths:
      amqp_url: "amqp://broker.example:5672"
      jolokia_url: "https://broker.example:8443/console/jolokia"
`
	cfg, err := parseConfig([]byte(yamlData))
	if err != nil {
		t.Fatalf("unexpected error parsing URL-only config: %v", err)
	}
	env := cfg.Environments["urlonly"]
	if env.Protocol != "amqp" || env.BrokerType != "artemis" {
		t.Errorf("expected normalized protocol/brokerType, got %q/%q", env.Protocol, env.BrokerType)
	}
	if env.Timeouts.Jolokia != 10*time.Second || env.Messaging.BrowseLimit != DefaultBrowseLimit {
		t.Errorf("expected default timeouts/browseLimit for URL-only config, got %v / %d", env.Timeouts.Jolokia, env.Messaging.BrowseLimit)
	}
	if env.JolokiaURL != "https://broker.example:8443/console/jolokia" {
		t.Errorf("unexpected jolokia_url: %q", env.JolokiaURL)
	}

	// Unsupported protocol must fail closed.
	badProto := `
environments:
  bad:
    protocol: "mqtt"
    host: "127.0.0.1"
`
	if _, err := parseConfig([]byte(badProto)); err == nil {
		t.Fatalf("expected error for unsupported protocol mqtt")
	}
}

func unsetEnvForTest(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("failed to unset %s: %v", key, err)
		}
	}
}

func writeSelectiveEnvTestConfig(t *testing.T) string {
	t.Helper()
	yamlData := `
global:
  refresh_interval: 2s
  encoding: "utf-8"
  view_stats: false

environments:
  dev:
    broker_type: "auto"
    protocol: "stomp"
    host: "${MQ_HOST:-127.0.0.1}"
    username: "${MQ_USER}"
    password: "${MQ_PASS}"
    readonly: false
  prod:
    broker_type: "auto"
    protocol: "${MQ_PROD_PROTOCOL}"
    host: "${MQ_PROD_HOST}"
    username: "${MQ_PROD_USER}"
    password: "${MQ_PROD_PASS}"
    readonly: ${MQ_PROD_READONLY}
    messaging:
      browse_limit: ${MQ_PROD_BROWSE_LIMIT}
`
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(cfgPath, []byte(yamlData), 0600); err != nil {
		t.Fatalf("failed to write temp config: %v", err)
	}
	return cfgPath
}

func TestLoadConfigForEnv_SelectiveExpansion(t *testing.T) {
	cfgPath := writeSelectiveEnvTestConfig(t)

	t.Run("dev succeeds when MQ_USER and MQ_PASS set and MQ_PROD_* unset", func(t *testing.T) {
		unsetEnvForTest(t, "MQ_HOST", "MQ_PROD_HOST", "MQ_PROD_USER", "MQ_PROD_PASS", "MQ_PROD_PROTOCOL", "MQ_PROD_READONLY", "MQ_PROD_BROWSE_LIMIT")
		t.Setenv("MQ_USER", "dev-user")
		t.Setenv("MQ_PASS", "01234:pass#word")

		cfg, err := LoadConfigForEnv(cfgPath, true, "dev")
		if err != nil {
			t.Fatalf("expected dev load to succeed, got error: %v", err)
		}
		dev, ok := cfg.Environments["dev"]
		if !ok {
			t.Fatalf("expected dev environment to be present")
		}
		if dev.Host != "127.0.0.1" || dev.Username != "dev-user" || dev.Password != "01234:pass#word" {
			t.Errorf("unexpected dev credentials/host: host=%q user=%q pass=%q", dev.Host, dev.Username, dev.Password)
		}
		if _, hasProd := cfg.Environments["prod"]; hasProd {
			t.Errorf("expected unrelated prod environment to be skipped when loading dev")
		}
	})

	t.Run("dev fails closed when MQ_PASS unset even if MQ_PROD_* set", func(t *testing.T) {
		unsetEnvForTest(t, "MQ_PASS")
		t.Setenv("MQ_USER", "dev-user")
		t.Setenv("MQ_PROD_HOST", "10.0.0.5")
		t.Setenv("MQ_PROD_USER", "prod-user")
		t.Setenv("MQ_PROD_PASS", "prod-secret")
		t.Setenv("MQ_PROD_PROTOCOL", "amqp")
		t.Setenv("MQ_PROD_READONLY", "true")
		t.Setenv("MQ_PROD_BROWSE_LIMIT", "500")

		_, err := LoadConfigForEnv(cfgPath, true, "dev")
		if err == nil {
			t.Fatalf("expected error when MQ_PASS is unset")
		}
		if !strings.Contains(err.Error(), "MQ_PASS") {
			t.Errorf("expected error to mention MQ_PASS, got: %v", err)
		}
	})

	t.Run("prod fails closed when MQ_PROD_PASS unset", func(t *testing.T) {
		unsetEnvForTest(t, "MQ_PROD_PASS")
		t.Setenv("MQ_USER", "dev-user")
		t.Setenv("MQ_PASS", "dev-secret")
		t.Setenv("MQ_PROD_HOST", "10.0.0.5")
		t.Setenv("MQ_PROD_USER", "prod-user")
		t.Setenv("MQ_PROD_PROTOCOL", "amqp")
		t.Setenv("MQ_PROD_READONLY", "true")
		t.Setenv("MQ_PROD_BROWSE_LIMIT", "500")

		_, err := LoadConfigForEnv(cfgPath, true, "prod")
		if err == nil {
			t.Fatalf("expected error when MQ_PROD_PASS is unset")
		}
		if !strings.Contains(err.Error(), "MQ_PROD_PASS") {
			t.Errorf("expected error to mention MQ_PROD_PASS, got: %v", err)
		}
	})

	t.Run("nonexistent env does not fail spuriously on dev/prod unset vars", func(t *testing.T) {
		unsetEnvForTest(t, "MQ_USER", "MQ_PASS", "MQ_PROD_HOST", "MQ_PROD_USER", "MQ_PROD_PASS", "MQ_PROD_PROTOCOL", "MQ_PROD_READONLY", "MQ_PROD_BROWSE_LIMIT")

		cfg, err := LoadConfigForEnv(cfgPath, true, "staging")
		if err != nil {
			t.Fatalf("expected nonexistent env load not to fail on unrelated env vars, got: %v", err)
		}
		if _, ok := cfg.Environments["staging"]; ok {
			t.Errorf("expected staging environment to be absent")
		}
		if len(cfg.Environments) != 0 {
			t.Errorf("expected 0 environments when target env is absent, got %d", len(cfg.Environments))
		}
	})

	t.Run("LoadConfig with empty targetEnv fails closed if any active env has unset vars", func(t *testing.T) {
		unsetEnvForTest(t, "MQ_PROD_PASS", "MQ_PROD_HOST", "MQ_PROD_USER", "MQ_PROD_PROTOCOL", "MQ_PROD_READONLY", "MQ_PROD_BROWSE_LIMIT")
		t.Setenv("MQ_USER", "dev-user")
		t.Setenv("MQ_PASS", "dev-secret")

		if _, err := LoadConfig(cfgPath); err == nil {
			t.Fatalf("expected LoadConfig to fail closed when prod env vars are unset")
		}
	})
}

func TestParseConfigForEnv_GlobalUnsetAndScalarTypes(t *testing.T) {
	yamlWithGlobalVar := `
global:
  refresh_interval: ${TEST_REFRESH_INT:-3s}
  encoding: "${TEST_GLOBAL_ENCODING}"
  view_stats: ${TEST_VIEW_STATS:-true}

environments:
  dev:
    host: "${TEST_HOST:-127.0.0.1}"
    readonly: ${TEST_READONLY:-true}
    ports:
      stomp: ${TEST_STOMP_PORT:-6161}
      web: "${TEST_WEB_PORT:-8161}"
    messaging:
      browse_limit: ${TEST_BROWSE_LIMIT:-250}
`
	t.Run("unresolved global variable fails closed even for nonexistent targetEnv", func(t *testing.T) {
		unsetEnvForTest(t, "TEST_GLOBAL_ENCODING", "TEST_REFRESH_INT", "TEST_VIEW_STATS")
		_, err := parseConfigForEnv([]byte(yamlWithGlobalVar), "staging")
		if err == nil {
			t.Fatalf("expected error for unresolved global variable")
		}
		if !strings.Contains(err.Error(), "TEST_GLOBAL_ENCODING") {
			t.Errorf("expected error to mention TEST_GLOBAL_ENCODING, got: %v", err)
		}
	})

	t.Run("expanded unquoted int, bool, duration, and port scalars unmarshal properly", func(t *testing.T) {
		unsetEnvForTest(t, "TEST_REFRESH_INT", "TEST_VIEW_STATS", "TEST_HOST", "TEST_READONLY", "TEST_STOMP_PORT", "TEST_WEB_PORT", "TEST_BROWSE_LIMIT")
		t.Setenv("TEST_GLOBAL_ENCODING", "cp949")

		cfg, err := parseConfigForEnv([]byte(yamlWithGlobalVar), "dev")
		if err != nil {
			t.Fatalf("unexpected error parsing scalar env expansions: %v", err)
		}
		if cfg.RefreshInterval != 3*time.Second {
			t.Errorf("expected refresh_interval 3s, got %v", cfg.RefreshInterval)
		}
		if cfg.Encoding != "cp949" {
			t.Errorf("expected encoding cp949, got %q", cfg.Encoding)
		}
		if !cfg.ViewStats {
			t.Errorf("expected view_stats true, got false")
		}
		dev := cfg.Environments["dev"]
		if !dev.ReadOnly {
			t.Errorf("expected dev.ReadOnly true, got false")
		}
		if dev.Ports.Stomp != "6161" || dev.Ports.Web != "8161" {
			t.Errorf("unexpected ports: stomp=%q web=%q", dev.Ports.Stomp, dev.Ports.Web)
		}
		if dev.Messaging.BrowseLimit != 250 {
			t.Errorf("expected browse_limit 250, got %d", dev.Messaging.BrowseLimit)
		}
	})
}

func TestRepositoryConfigYML_NoDefaultOrLiteralCredentials(t *testing.T) {
	repoConfigPath := filepath.Join("..", "config.yml")
	raw, err := os.ReadFile(repoConfigPath)
	if err != nil {
		t.Fatalf("failed to read repository config.yml: %v", err)
	}
	content := string(raw)

	forbidden := []string{
		":-admin",
		":-password",
		"prod-password",
		"10.0.0.5",
		`username: "admin"`,
		`password: "admin"`,
	}
	for _, token := range forbidden {
		if strings.Contains(content, token) {
			t.Errorf("repository config.yml must not contain default or literal credential token %q", token)
		}
	}

	unsetEnvForTest(t, "MQ_HOST", "MQ_PROD_HOST", "MQ_PROD_USER", "MQ_PROD_PASS")
	t.Setenv("MQ_USER", "dev-ops")
	t.Setenv("MQ_PASS", "dev-pass")

	cfg, err := LoadConfigForEnv(repoConfigPath, true, "dev")
	if err != nil {
		t.Fatalf("LoadConfigForEnv(../config.yml, true, dev) failed: %v", err)
	}
	dev, ok := cfg.Environments["dev"]
	if !ok {
		t.Fatalf("expected dev environment in repository config.yml")
	}
	if dev.Host != "127.0.0.1" || dev.Username != "dev-ops" || dev.Password != "dev-pass" {
		t.Errorf("unexpected dev config from repository config.yml: host=%q user=%q pass=%q", dev.Host, dev.Username, dev.Password)
	}
}

func TestLoadConfig_EmptyEnvVarFailsClosed(t *testing.T) {
	yamlData := `
environments:
  dev:
    host: "${MQ_HOST:-127.0.0.1}"
    username: "${MQ_USER}"
    password: "${MQ_PASS}"
`
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(cfgPath, []byte(yamlData), 0600); err != nil {
		t.Fatalf("failed to write temp config: %v", err)
	}

	t.Setenv("MQ_HOST", "")
	t.Setenv("MQ_USER", "dev-user")
	t.Setenv("MQ_PASS", "")

	t.Run("LoadConfigForEnv fails closed on empty MQ_PASS", func(t *testing.T) {
		_, err := LoadConfigForEnv(cfgPath, true, "dev")
		if err == nil {
			t.Fatalf("expected LoadConfigForEnv to fail when MQ_PASS is empty")
		}
		if !strings.Contains(err.Error(), "MQ_PASS") {
			t.Errorf("expected error to mention MQ_PASS, got: %v", err)
		}
	})

	t.Run("LoadConfig fails closed on empty MQ_PASS", func(t *testing.T) {
		_, err := LoadConfig(cfgPath)
		if err == nil {
			t.Fatalf("expected LoadConfig to fail when MQ_PASS is empty")
		}
		if !strings.Contains(err.Error(), "MQ_PASS") {
			t.Errorf("expected error to mention MQ_PASS, got: %v", err)
		}
	})

	t.Run("empty MQ_HOST with default falls back to 127.0.0.1 when MQ_PASS set", func(t *testing.T) {
		t.Setenv("MQ_PASS", "dev-secret")
		cfg, err := LoadConfigForEnv(cfgPath, true, "dev")
		if err != nil {
			t.Fatalf("expected load to succeed with default host fallback: %v", err)
		}
		if cfg.Environments["dev"].Host != "127.0.0.1" {
			t.Errorf("expected host fallback 127.0.0.1, got %q", cfg.Environments["dev"].Host)
		}
	})
}

func TestLoadConfig_LiteralDollarPreserved(t *testing.T) {
	yamlData := `
environments:
  literal:
    host: "127.0.0.1"
    username: "user$100"
    password: "pa$word_${unclosed"
    messaging:
      temp_queue_prefix: "a$b$c."
  envval:
    host: "${MQ_HOST:-127.0.0.1}"
    username: "${MQ_USER}"
    password: "${MQ_PASS}"
`
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(cfgPath, []byte(yamlData), 0600); err != nil {
		t.Fatalf("failed to write temp config: %v", err)
	}

	t.Setenv("word", "CORRUPTED")
	t.Setenv("b", "CORRUPTED")
	t.Setenv("MQ_HOST", "")
	t.Setenv("MQ_USER", "ops$100")
	t.Setenv("MQ_PASS", "pa$word_${unclosed")

	t.Run("LoadConfig preserves bare dollar signs", func(t *testing.T) {
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig failed: %v", err)
		}
		lit := cfg.Environments["literal"]
		if lit.Username != "user$100" || lit.Password != "pa$word_${unclosed" || lit.Messaging.TempQueuePrefix != "a$b$c." {
			t.Errorf("literal env mutated: user=%q pass=%q prefix=%q", lit.Username, lit.Password, lit.Messaging.TempQueuePrefix)
		}
		ev := cfg.Environments["envval"]
		if ev.Username != "ops$100" || ev.Password != "pa$word_${unclosed" {
			t.Errorf("envval mutated: user=%q pass=%q", ev.Username, ev.Password)
		}
	})

	t.Run("LoadConfigForEnv preserves bare dollar signs", func(t *testing.T) {
		cfg, err := LoadConfigForEnv(cfgPath, true, "literal")
		if err != nil {
			t.Fatalf("LoadConfigForEnv failed: %v", err)
		}
		lit := cfg.Environments["literal"]
		if lit.Username != "user$100" || lit.Password != "pa$word_${unclosed" || lit.Messaging.TempQueuePrefix != "a$b$c." {
			t.Errorf("literal env mutated in selective load: user=%q pass=%q prefix=%q", lit.Username, lit.Password, lit.Messaging.TempQueuePrefix)
		}
	})
}

func TestParseConfig_AsymmetricCredentialsRejected(t *testing.T) {
	t.Run("username without password fails closed", func(t *testing.T) {
		yamlData := `
environments:
  dev:
    host: "127.0.0.1"
    username: "ops"
`
		for _, targetEnv := range []string{"", "dev"} {
			_, err := parseConfigForEnv([]byte(yamlData), targetEnv)
			if err == nil {
				t.Fatalf("expected error for targetEnv=%q when password is omitted", targetEnv)
			}
			if !strings.Contains(err.Error(), "incomplete credentials") {
				t.Errorf("expected incomplete credentials error, got: %v", err)
			}
		}
	})

	t.Run("password without username fails closed", func(t *testing.T) {
		yamlData := `
environments:
  dev:
    host: "127.0.0.1"
    password: "secret"
`
		for _, targetEnv := range []string{"", "dev"} {
			_, err := parseConfigForEnv([]byte(yamlData), targetEnv)
			if err == nil {
				t.Fatalf("expected error for targetEnv=%q when username is omitted", targetEnv)
			}
			if !strings.Contains(err.Error(), "incomplete credentials") {
				t.Errorf("expected incomplete credentials error, got: %v", err)
			}
		}
	})

	t.Run("both omitted succeeds", func(t *testing.T) {
		yamlData := `
environments:
  dev:
    host: "127.0.0.1"
`
		if _, err := parseConfigForEnv([]byte(yamlData), "dev"); err != nil {
			t.Fatalf("expected omitted credentials to succeed, got: %v", err)
		}
	})

	t.Run("both set succeeds", func(t *testing.T) {
		yamlData := `
environments:
  dev:
    host: "127.0.0.1"
    username: "ops"
    password: "secret"
`
		if _, err := parseConfigForEnv([]byte(yamlData), "dev"); err != nil {
			t.Fatalf("expected complete credentials to succeed, got: %v", err)
		}
	})
}

func TestParseConfig_BrokerTypeAndProtocolRules(t *testing.T) {
	t.Run("artemis defaults protocol to amqp when omitted", func(t *testing.T) {
		yamlData := `
environments:
  art:
    broker_type: "artemis"
    host: "127.0.0.1"
`
		cfg, err := parseConfig([]byte(yamlData))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got := cfg.Environments["art"].Protocol; got != "amqp" {
			t.Errorf("expected artemis default protocol amqp, got %q", got)
		}
	})

	t.Run("classic defaults to stomp and auto leaves protocol empty for detection-time resolution", func(t *testing.T) {
		yamlData := `
environments:
  cls:
    broker_type: "classic"
    host: "127.0.0.1"
  aut:
    broker_type: "auto"
    host: "127.0.0.1"
  omitted:
    host: "127.0.0.1"
`
		cfg, err := parseConfig([]byte(yamlData))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got := cfg.Environments["cls"].Protocol; got != "stomp" {
			t.Errorf("env cls: expected default protocol stomp, got %q", got)
		}
		for _, name := range []string{"aut", "omitted"} {
			if got := cfg.Environments[name].Protocol; got != "" {
				t.Errorf("env %s: expected empty protocol for auto broker_type, got %q", name, got)
			}
		}
		if got := cfg.Environments["omitted"].BrokerType; got != "auto" {
			t.Errorf("expected omitted broker_type to normalize to auto, got %q", got)
		}
	})

	t.Run("invalid broker_type fails closed", func(t *testing.T) {
		yamlData := `
environments:
  bad:
    broker_type: "rabbitmq"
    host: "127.0.0.1"
`
		_, err := parseConfig([]byte(yamlData))
		if err == nil {
			t.Fatalf("expected error for unsupported broker_type")
		}
		if !strings.Contains(err.Error(), "unsupported broker_type") {
			t.Errorf("expected unsupported broker_type error, got: %v", err)
		}
	})

	t.Run("jolokia protocol allowed for artemis and auto", func(t *testing.T) {
		yamlData := `
environments:
  art:
    broker_type: "artemis"
    protocol: "jolokia"
    host: "127.0.0.1"
  aut:
    broker_type: "auto"
    protocol: "JOLOKIA"
    host: "127.0.0.1"
`
		cfg, err := parseConfig([]byte(yamlData))
		if err != nil {
			t.Fatalf("unexpected error for jolokia protocol on artemis/auto: %v", err)
		}
		if cfg.Environments["art"].Protocol != "jolokia" || cfg.Environments["aut"].Protocol != "jolokia" {
			t.Errorf("expected normalized jolokia protocol, got art=%q aut=%q",
				cfg.Environments["art"].Protocol, cfg.Environments["aut"].Protocol)
		}
	})

	t.Run("jolokia protocol rejected for classic broker_type", func(t *testing.T) {
		yamlData := `
environments:
  cls:
    broker_type: "classic"
    protocol: "jolokia"
    host: "127.0.0.1"
`
		_, err := parseConfig([]byte(yamlData))
		if err == nil {
			t.Fatalf("expected error for jolokia protocol on classic broker")
		}
		if !strings.Contains(err.Error(), "jolokia") || !strings.Contains(err.Error(), "Artemis") {
			t.Errorf("unexpected error message: %v", err)
		}
	})

	t.Run("unsupported protocol lists stomp, amqp, jolokia", func(t *testing.T) {
		yamlData := `
environments:
  bad:
    protocol: "mqtt"
    host: "127.0.0.1"
`
		_, err := parseConfig([]byte(yamlData))
		if err == nil {
			t.Fatalf("expected error for mqtt protocol")
		}
		for _, tok := range []string{"stomp", "amqp", "jolokia"} {
			if !strings.Contains(err.Error(), tok) {
				t.Errorf("expected error to mention %q, got: %v", tok, err)
			}
		}
	})
}

func TestPhase2_ConfigTLSThresholdsSnapshotAndLimits(t *testing.T) {
	yamlData := `
global:
  ascii_mode: true
  default_time_delete: "12h"
  thresholds:
    warn_percent: 60
    crit_percent: 80
  snapshot:
    output_dir: "/tmp/amqcli-snaps"
    message_preview_limit: 50

environments:
  secure:
    broker_type: "artemis"
    host: "broker.corp.local"
    danger: true
    ports:
      stomp: "61614"
      amqp: "5671"
      web: "8443"
    tls:
      enabled: true
      ca_file: "/etc/ssl/ca.pem"
      insecure_skip_verify: false
      server_name: "broker.corp.local"
    paths:
      jolokia_path: "custom/jolokia"
      jolokia_origin: "https://console.corp.local"
    timeouts:
      stomp_dial: 12s
      stomp_send: 7s
      stomp_heartbeat: 20s
      amqp_close: 8s
    messaging:
      max_browse_window: 25000
    jmx:
      max_depth: 6
      max_collection_size: 4000
      max_objects: 6000
      page_size: 250
      max_pages: 0
`
	cfg, err := parseConfig([]byte(yamlData))
	if err != nil {
		t.Fatalf("parseConfig failed: %v", err)
	}
	if !cfg.Global.ASCIIMode || cfg.Global.DefaultTimeDelete != "12h" {
		t.Errorf("unexpected global UI flags: %+v", cfg.Global)
	}
	if cfg.Global.Thresholds.WarnPercent != 60 || cfg.Global.Thresholds.CritPercent != 80 {
		t.Errorf("unexpected thresholds: %+v", cfg.Global.Thresholds)
	}
	if cfg.Global.Snapshot.OutputDir != "/tmp/amqcli-snaps" || cfg.Global.Snapshot.MessagePreviewLimit != 50 {
		t.Errorf("unexpected snapshot config: %+v", cfg.Global.Snapshot)
	}

	env := cfg.Environments["secure"]
	if env.Danger == nil || !*env.Danger {
		t.Errorf("expected danger=true, got %v", env.Danger)
	}
	if env.AmqpURL != "amqps://broker.corp.local:5671" {
		t.Errorf("AmqpURL = %q, want amqps://broker.corp.local:5671", env.AmqpURL)
	}
	if env.JolokiaPath != "/custom/jolokia" {
		t.Errorf("JolokiaPath = %q, want /custom/jolokia", env.JolokiaPath)
	}
	if env.JolokiaURL != "https://broker.corp.local:8443/custom/jolokia" {
		t.Errorf("JolokiaURL = %q, want https://broker.corp.local:8443/custom/jolokia", env.JolokiaURL)
	}
	if env.JolokiaOrigin != "https://console.corp.local" {
		t.Errorf("JolokiaOrigin = %q", env.JolokiaOrigin)
	}
	if env.Timeouts.StompDial != 12*time.Second || env.Timeouts.StompSend != 7*time.Second ||
		env.Timeouts.StompHeartbeat != 20*time.Second || env.Timeouts.AmqpClose != 8*time.Second {
		t.Errorf("unexpected timeouts: %+v", env.Timeouts)
	}
	if env.Messaging.MaxBrowseWindow != 25000 {
		t.Errorf("MaxBrowseWindow = %d, want 25000", env.Messaging.MaxBrowseWindow)
	}
	if env.Jmx.MaxObjects != 6000 || env.Jmx.PageSize != 250 || env.Jmx.EffectiveMaxPages() != 0 {
		t.Errorf("unexpected JMX config: %+v (effectiveMaxPages=%d)", env.Jmx, env.Jmx.EffectiveMaxPages())
	}

	// Asymmetric TLS cert_file without key_file must fail closed
	badYAML := `
environments:
  badtls:
    host: "127.0.0.1"
    tls:
      enabled: true
      cert_file: "/tmp/client.crt"
`
	if _, err := parseConfig([]byte(badYAML)); err == nil {
		t.Fatalf("expected error for asymmetric TLS cert_file without key_file")
	}
}

func TestGlobalViewStatsFalseOverridesLegacyAndMaxResponseBytes(t *testing.T) {
	yamlData := `
view_stats: true
global:
  view_stats: false
environments:
  dev:
    host: "127.0.0.1"
    jmx:
      max_response_bytes: 1048576
  default_env:
    host: "127.0.0.1"
`
	cfg, err := parseConfig([]byte(yamlData))
	if err != nil {
		t.Fatalf("parseConfig failed: %v", err)
	}
	if cfg.ViewStats {
		t.Errorf("expected explicit global.view_stats=false to override legacy view_stats=true")
	}
	if got := cfg.Environments["dev"].Jmx.MaxResponseBytes; got != 1048576 {
		t.Errorf("dev jmx.max_response_bytes = %d, want 1048576", got)
	}
	if got := cfg.Environments["default_env"].Jmx.MaxResponseBytes; got != DefaultJmxMaxResponseBytes {
		t.Errorf("default_env jmx.max_response_bytes = %d, want %d", got, DefaultJmxMaxResponseBytes)
	}
}

func TestParseConfig_TLSSubFieldsRequireEnabled(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{
			name: "server_name without enabled",
			yaml: "environments:\n  dev:\n    host: 127.0.0.1\n    tls:\n      enabled: false\n      server_name: broker.internal\n",
		},
		{
			name: "ca_file without enabled",
			yaml: "environments:\n  dev:\n    host: 127.0.0.1\n    tls:\n      ca_file: /etc/ssl/ca.pem\n",
		},
		{
			name: "insecure_skip_verify without enabled",
			yaml: "environments:\n  dev:\n    host: 127.0.0.1\n    tls:\n      insecure_skip_verify: true\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseConfig([]byte(tc.yaml))
			if err == nil || !strings.Contains(err.Error(), "tls.enabled is false") {
				t.Fatalf("expected tls.enabled error, got %v", err)
			}
		})
	}
}
