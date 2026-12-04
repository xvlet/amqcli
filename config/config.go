package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xvlet/amqcli/domain"
	"gopkg.in/yaml.v3"
)

const (
	// DefaultBrowseLimit is the single default pagination limit used across config, usecase, and UI.
	DefaultBrowseLimit = domain.DefaultBrowseLimit
	// DefaultMaxBrowseWindow is the default cap on in-memory infinite-scroll messages.
	DefaultMaxBrowseWindow = 10000
	// DefaultWarnPercent and DefaultCritPercent are the unified resource warning/critical thresholds.
	DefaultWarnPercent = 70
	DefaultCritPercent = 85
	// DefaultSnapshotPreviewLimit is the default number of message previews captured per queue in snapshots.
	DefaultSnapshotPreviewLimit = 20
	// DefaultTimeDelete is the default age filter in the time-based delete popup.
	DefaultTimeDelete = "3d"
	// DefaultJmxPageSize and DefaultJmxMaxPages bound paged Artemis management queries.
	DefaultJmxPageSize = 500
	DefaultJmxMaxPages = 4
	// DefaultJmxMaxResponseBytes caps single Jolokia HTTP response bodies (64 MiB).
	DefaultJmxMaxResponseBytes int64 = 64 * 1024 * 1024
)

var Version = "dev" // Will be overridden by ldflags during build

type ThresholdsConfig struct {
	WarnPercent int `yaml:"warn_percent"`
	CritPercent int `yaml:"crit_percent"`
}

type SnapshotConfig struct {
	OutputDir           string `yaml:"output_dir"`
	MessagePreviewLimit int    `yaml:"message_preview_limit"`
}

type GlobalConfig struct {
	RefreshInterval   time.Duration    `yaml:"refresh_interval"`
	Encoding          string           `yaml:"encoding"`
	ViewStats         *bool            `yaml:"view_stats"`
	ASCIIMode         bool             `yaml:"ascii_mode"`
	DefaultTimeDelete string           `yaml:"default_time_delete"`
	Thresholds        ThresholdsConfig `yaml:"thresholds"`
	Snapshot          SnapshotConfig   `yaml:"snapshot"`
}

type Config struct {
	RefreshInterval time.Duration             `yaml:"refresh_interval"` // Backward compatibility
	Encoding        string                    `yaml:"encoding"`         // Backward compatibility
	ViewStats       bool                      `yaml:"view_stats"`       // Backward compatibility
	Global          GlobalConfig              `yaml:"global"`
	Environments    map[string]ActiveMQConfig `yaml:"environments"`
}

type PortsConfig struct {
	Stomp string `yaml:"stomp"`
	Amqp  string `yaml:"amqp"`
	Web   string `yaml:"web"`
}

type PathsConfig struct {
	StompURL      string `yaml:"stomp_url"`
	AmqpURL       string `yaml:"amqp_url"`
	JolokiaURL    string `yaml:"jolokia_url"`
	JolokiaPath   string `yaml:"jolokia_path"`
	JolokiaOrigin string `yaml:"jolokia_origin"`
}

type TLSConfig struct {
	Enabled            bool   `yaml:"enabled"`
	CAFile             string `yaml:"ca_file"`
	CertFile           string `yaml:"cert_file"`
	KeyFile            string `yaml:"key_file"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
	ServerName         string `yaml:"server_name"`
}

type TimeoutsConfig struct {
	Jolokia        time.Duration `yaml:"jolokia"`
	Probe          time.Duration `yaml:"probe"`
	StompDial      time.Duration `yaml:"stomp_dial"`
	StompSend      time.Duration `yaml:"stomp_send"`
	StompHeartbeat time.Duration `yaml:"stomp_heartbeat"`
	StompReceive   time.Duration `yaml:"stomp_receive"`
	StompDelete    time.Duration `yaml:"stomp_delete"`
	AmqpSession    time.Duration `yaml:"amqp_session"`
	AmqpReceive    time.Duration `yaml:"amqp_receive"`
	AmqpClose      time.Duration `yaml:"amqp_close"`
}

type MessagingConfig struct {
	DefaultTTL      time.Duration `yaml:"default_ttl"`
	BrowseLimit     int           `yaml:"browse_limit"`
	MaxBrowseWindow int           `yaml:"max_browse_window"`
	StompPrefetch   int           `yaml:"stomp_prefetch"`
	TempQueuePrefix string        `yaml:"temp_queue_prefix"`
}

type JmxConfig struct {
	MaxDepth          int   `yaml:"max_depth"`
	MaxCollectionSize int   `yaml:"max_collection_size"`
	MaxObjects        int   `yaml:"max_objects"`
	PageSize          int   `yaml:"page_size"`
	MaxPages          *int  `yaml:"max_pages"`
	MaxResponseBytes  int64 `yaml:"max_response_bytes"`
}

// EffectiveMaxPages returns the configured maximum pages for paged JMX list calls.
// nil defaults to DefaultJmxMaxPages; <= 0 disables the page cap (unlimited).
func (j JmxConfig) EffectiveMaxPages() int {
	if j.MaxPages == nil {
		return DefaultJmxMaxPages
	}
	if *j.MaxPages <= 0 {
		return 0
	}
	return *j.MaxPages
}

type ActiveMQConfig struct {
	BrokerType string `yaml:"broker_type"` // "auto", "classic", or "artemis" (default "auto")
	Protocol   string `yaml:"protocol"`    // "stomp", "amqp", or "jolokia"
	Host       string `yaml:"host"`        // e.g. "1.234.25.133"
	ReadOnly   bool   `yaml:"readonly"`    // environment specific readonly override
	Danger     *bool  `yaml:"danger"`      // explicit prod/danger UI badge override (nil = "prod" heuristic)
	Username   string `yaml:"username"`
	Password   string `yaml:"password"` // #nosec G117 -- plain config field, not a leaked secret

	// Grouped configurations
	Ports     PortsConfig     `yaml:"ports"`
	Paths     PathsConfig     `yaml:"paths"`
	TLS       TLSConfig       `yaml:"tls"`
	Timeouts  TimeoutsConfig  `yaml:"timeouts"`
	Messaging MessagingConfig `yaml:"messaging"`
	Jmx       JmxConfig       `yaml:"jmx"`

	// Flat field backward compatibility
	StompPort           string        `yaml:"stomp_port"`
	AmqpPort            string        `yaml:"amqp_port"`
	WebPort             string        `yaml:"web_port"`
	StompURL            string        `yaml:"stomp_url"`
	AmqpURL             string        `yaml:"amqp_url"`
	JolokiaURL          string        `yaml:"jolokia_url"`
	JolokiaPath         string        `yaml:"jolokia_path"`
	JolokiaOrigin       string        `yaml:"jolokia_origin"`
	JolokiaTimeout      time.Duration `yaml:"jolokia_timeout"`
	StompReceiveTimeout time.Duration `yaml:"stomp_receive_timeout"`
	StompDeleteTimeout  time.Duration `yaml:"stomp_delete_timeout"`
	DefaultTTL          time.Duration `yaml:"default_ttl"`
}

func LoadConfig(path string) (*Config, error) {
	return LoadConfigExplicit(path, false)
}

// LoadConfigExplicit loads configuration from path.
// When explicit is true (e.g. user supplied -config <path>), missing or unreadable
// files fail immediately without falling back to home/system configuration paths.
// When no configuration file exists, it fails closed without auto-creating dummy credentials.
func LoadConfigExplicit(path string, explicit bool) (*Config, error) {
	return LoadConfigForEnv(path, explicit, "")
}

// LoadConfigForEnv loads configuration from path and selectively expands environment variables.
// When targetEnv is non-empty, only top-level/global fields and environments.<targetEnv>
// are expanded and validated, avoiding spurious failures from unrelated sibling environments.
// When targetEnv is empty, all active environments are expanded and validated.
func LoadConfigForEnv(path string, explicit bool, targetEnv string) (*Config, error) {
	cleanPath := filepath.Clean(path)
	// 1. Try reading the specified path (or "config.yml" from current directory)
	// #nosec G304 G703 -- config path is fixed or loaded from user's CLI argument
	data, err := os.ReadFile(cleanPath)
	if err == nil {
		return parseConfigForEnv(data, targetEnv)
	}
	if explicit {
		return nil, fmt.Errorf("specified config file %q not found or unreadable: %w", path, err)
	}

	// 2. Check fallback locations in standard priority order
	for _, fb := range fallbackConfigPaths() {
		if fb == "" {
			continue
		}
		// #nosec G304 G703 -- fallback paths are predefined standard paths
		data, fbErr := os.ReadFile(filepath.Clean(fb))
		if fbErr == nil {
			return parseConfigForEnv(data, targetEnv)
		}
	}

	// 3. Fail closed: never auto-create or auto-connect with hardcoded credentials.
	return nil, fmt.Errorf("config file %q not found in current directory or standard paths; create config.yml (using ${MQ_HOST}, ${MQ_USER}, ${MQ_PASS}) or specify -config <path>: %w", path, err)
}

func fallbackConfigPaths() []string {
	homeDir, homeErr := os.UserHomeDir()

	var xdgConfigPath string
	if xdg := os.Getenv("XDG_CONFIG_HOME"); xdg != "" {
		xdgConfigPath = filepath.Join(xdg, "amqcli", "config.yml")
	} else if homeErr == nil {
		xdgConfigPath = filepath.Join(homeDir, ".config", "amqcli", "config.yml")
	}

	var appDataConfigPath string
	if appData := os.Getenv("APPDATA"); appData != "" {
		appDataConfigPath = filepath.Join(appData, "amqcli", "config.yml")
	}

	homeDotPath := ""
	if homeErr == nil {
		homeDotPath = filepath.Join(homeDir, ".amqcli.yml")
	}

	return []string{
		xdgConfigPath,
		appDataConfigPath,
		homeDotPath,
		"/opt/homebrew/etc/amqcli/config.yml",
		"/usr/local/etc/amqcli/config.yml",
		"/home/linuxbrew/.linuxbrew/etc/amqcli/config.yml",
		"/etc/amqcli/config.yml",
	}
}

func parseConfig(data []byte) (*Config, error) {
	return parseConfigForEnv(data, "")
}

func parseConfigForEnv(data []byte, targetEnv string) (*Config, error) {
	cfg := &Config{
		RefreshInterval: 1 * time.Second, // Default value
		Encoding:        "utf-8",         // Default to utf-8
		ViewStats:       false,           // Default to false
	}

	if err := decodeConfigForEnv(data, targetEnv, cfg); err != nil {
		return nil, err
	}

	applyGlobalDefaults(cfg)

	// Derive and normalize URLs and settings for each environment
	if cfg.Environments == nil {
		cfg.Environments = make(map[string]ActiveMQConfig)
	}

	for key, mq := range cfg.Environments {
		normalized, err := normalizeEnvironmentConfig(key, mq)
		if err != nil {
			return nil, err
		}
		cfg.Environments[key] = normalized
	}

	return cfg, nil
}

func decodeConfigForEnv(data []byte, targetEnv string, cfg *Config) error {
	if targetEnv == "" {
		// Expand environment variables (e.g. ${VAR} or ${VAR:-default}) in non-comment YAML content.
		expandedData, missingVars := expandConfigEnv(string(data))
		if len(missingVars) > 0 {
			return fmt.Errorf("unresolved environment variable(s) in config (set them or use ${VAR:-default}): %s", strings.Join(missingVars, ", "))
		}
		if err := yaml.Unmarshal([]byte(expandedData), cfg); err != nil {
			return fmt.Errorf("failed to parse config file: %w", err)
		}
		return nil
	}

	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("failed to parse config file: %w", err)
	}
	if doc.Kind == 0 || len(doc.Content) == 0 {
		return nil
	}

	mapper, getMissing := newEnvExpander()
	visited := make(map[*yaml.Node]bool)
	expandDocumentForEnv(doc.Content[0], targetEnv, mapper, visited)

	if missingVars := getMissing(); len(missingVars) > 0 {
		return fmt.Errorf("unresolved environment variable(s) in config (set them or use ${VAR:-default}): %s", strings.Join(missingVars, ", "))
	}

	if err := doc.Decode(cfg); err != nil {
		return fmt.Errorf("failed to parse config file: %w", err)
	}
	return nil
}

func expandDocumentForEnv(root *yaml.Node, targetEnv string, mapper func(string) string, visited map[*yaml.Node]bool) {
	if root == nil {
		return
	}
	if root.Kind != yaml.MappingNode {
		expandYAMLNodeEnv(root, mapper, visited)
		return
	}

	for i := 0; i+1 < len(root.Content); i += 2 {
		keyNode := root.Content[i]
		valNode := root.Content[i+1]
		if keyNode.Value == "environments" {
			filterAndExpandEnvironmentsNode(valNode, targetEnv, mapper, visited)
			continue
		}
		expandYAMLNodeEnv(keyNode, mapper, visited)
		expandYAMLNodeEnv(valNode, mapper, visited)
	}
}

func filterAndExpandEnvironmentsNode(envsNode *yaml.Node, targetEnv string, mapper func(string) string, visited map[*yaml.Node]bool) {
	if envsNode == nil {
		return
	}
	if envsNode.Kind == yaml.AliasNode {
		envsNode = envsNode.Alias
	}
	if envsNode == nil || envsNode.Kind != yaml.MappingNode {
		return
	}

	var filtered []*yaml.Node
	for i := 0; i+1 < len(envsNode.Content); i += 2 {
		envKey := envsNode.Content[i]
		envVal := envsNode.Content[i+1]
		if envKey.Value == targetEnv {
			expandYAMLNodeEnv(envVal, mapper, visited)
			filtered = append(filtered, envKey, envVal)
		}
	}
	envsNode.Content = filtered
}

func expandYAMLNodeEnv(node *yaml.Node, mapper func(string) string, visited map[*yaml.Node]bool) {
	if node == nil || visited[node] {
		return
	}
	visited[node] = true

	switch node.Kind {
	case yaml.ScalarNode:
		expanded := expandBraceEnv(node.Value, mapper)
		if expanded != node.Value {
			node.Value = expanded
			if node.Style == 0 {
				node.Tag = ""
			}
		}
	case yaml.AliasNode:
		expandYAMLNodeEnv(node.Alias, mapper, visited)
	case yaml.DocumentNode, yaml.MappingNode, yaml.SequenceNode:
		for _, child := range node.Content {
			expandYAMLNodeEnv(child, mapper, visited)
		}
	}
}

func applyGlobalDefaults(cfg *Config) {
	// Align global settings
	if cfg.Global.RefreshInterval > 0 {
		cfg.RefreshInterval = cfg.Global.RefreshInterval
	}
	if cfg.Global.Encoding != "" {
		cfg.Encoding = cfg.Global.Encoding
	}
	if cfg.Global.ViewStats != nil {
		cfg.ViewStats = *cfg.Global.ViewStats
	}

	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = 1 * time.Second
	}
	if cfg.Encoding == "" {
		cfg.Encoding = "utf-8"
	}

	cfg.Global.DefaultTimeDelete = strings.TrimSpace(cfg.Global.DefaultTimeDelete)
	if cfg.Global.DefaultTimeDelete == "" {
		cfg.Global.DefaultTimeDelete = DefaultTimeDelete
	}

	if cfg.Global.Thresholds.WarnPercent <= 0 || cfg.Global.Thresholds.WarnPercent > 100 {
		cfg.Global.Thresholds.WarnPercent = DefaultWarnPercent
	}
	if cfg.Global.Thresholds.CritPercent <= 0 || cfg.Global.Thresholds.CritPercent > 100 {
		cfg.Global.Thresholds.CritPercent = DefaultCritPercent
	}
	if cfg.Global.Thresholds.WarnPercent > cfg.Global.Thresholds.CritPercent {
		cfg.Global.Thresholds.WarnPercent = cfg.Global.Thresholds.CritPercent
	}

	cfg.Global.Snapshot.OutputDir = strings.TrimSpace(cfg.Global.Snapshot.OutputDir)
	if cfg.Global.Snapshot.OutputDir == "" {
		cfg.Global.Snapshot.OutputDir = "."
	}
	if cfg.Global.Snapshot.MessagePreviewLimit <= 0 {
		cfg.Global.Snapshot.MessagePreviewLimit = DefaultSnapshotPreviewLimit
	}
}

func normalizeEnvironmentConfig(key string, mq ActiveMQConfig) (ActiveMQConfig, error) {
	// Reject asymmetric credentials where only one of username or password is set.
	if (mq.Username == "") != (mq.Password == "") {
		return ActiveMQConfig{}, fmt.Errorf("environment %q has incomplete credentials: both username and password must be set or both omitted", key)
	}
	// Reject asymmetric mTLS client certificate configuration.
	if (strings.TrimSpace(mq.TLS.CertFile) == "") != (strings.TrimSpace(mq.TLS.KeyFile) == "") {
		return ActiveMQConfig{}, fmt.Errorf("environment %q has incomplete TLS client certificate: both cert_file and key_file must be set or both omitted", key)
	}
	// Reject TLS sub-fields when tls.enabled is false to avoid silent plaintext fallback.
	if !mq.TLS.Enabled && (strings.TrimSpace(mq.TLS.CAFile) != "" ||
		strings.TrimSpace(mq.TLS.CertFile) != "" ||
		strings.TrimSpace(mq.TLS.KeyFile) != "" ||
		strings.TrimSpace(mq.TLS.ServerName) != "" ||
		mq.TLS.InsecureSkipVerify) {
		return ActiveMQConfig{}, fmt.Errorf("environment %q sets TLS options while tls.enabled is false; set tls.enabled: true or remove TLS options", key)
	}

	// Normalize broker type and messaging protocol regardless of whether Host or explicit URLs are used.
	mq.BrokerType = strings.ToLower(strings.TrimSpace(mq.BrokerType))
	if mq.BrokerType == "" {
		mq.BrokerType = "auto"
	}
	switch mq.BrokerType {
	case "auto", "classic", "artemis":
	default:
		return ActiveMQConfig{}, fmt.Errorf("environment %q has unsupported broker_type %q (expected \"auto\", \"classic\", or \"artemis\")", key, mq.BrokerType)
	}

	mq.Protocol = strings.ToLower(strings.TrimSpace(mq.Protocol))
	if mq.Protocol == "" {
		switch mq.BrokerType {
		case "artemis":
			mq.Protocol = "amqp"
		case "classic":
			mq.Protocol = "stomp"
		}
	}
	switch mq.Protocol {
	case "", "stomp", "amqp", "jolokia":
	default:
		return ActiveMQConfig{}, fmt.Errorf("environment %q has unsupported protocol %q (expected \"stomp\", \"amqp\", or \"jolokia\")", key, mq.Protocol)
	}
	if mq.Protocol == "jolokia" && mq.BrokerType == "classic" {
		return ActiveMQConfig{}, fmt.Errorf("environment %q: protocol \"jolokia\" is only supported for Artemis brokers (not \"classic\")", key)
	}

	resolveEnvPorts(&mq)
	resolveEnvPaths(&mq)
	resolveEnvTimeouts(&mq)
	resolveEnvMessagingAndJMX(&mq)

	return mq, nil
}

func resolveEnvPorts(mq *ActiveMQConfig) {
	// 1. Ports resolution (grouped vs flat vs default)
	stompPort := mq.Ports.Stomp
	if stompPort == "" {
		stompPort = mq.StompPort
	}
	if stompPort == "" {
		stompPort = "61613"
	}
	mq.Ports.Stomp = stompPort
	mq.StompPort = stompPort

	amqpPort := mq.Ports.Amqp
	if amqpPort == "" {
		amqpPort = mq.AmqpPort
	}
	if amqpPort == "" {
		amqpPort = "5672"
	}
	mq.Ports.Amqp = amqpPort
	mq.AmqpPort = amqpPort

	webPort := mq.Ports.Web
	if webPort == "" {
		webPort = mq.WebPort
	}
	if webPort == "" {
		webPort = "8161"
	}
	mq.Ports.Web = webPort
	mq.WebPort = webPort
}

func resolveEnvPaths(mq *ActiveMQConfig) {
	httpScheme := "http"
	amqpScheme := "amqp"
	if mq.TLS.Enabled {
		httpScheme = "https"
		amqpScheme = "amqps"
	}

	// 2. Paths & URLs resolution (derive from Host only when Host is set)
	stompURL := mq.Paths.StompURL
	if stompURL == "" {
		stompURL = mq.StompURL
	}
	if stompURL == "" && mq.Host != "" {
		stompURL = fmt.Sprintf("%s:%s", mq.Host, mq.Ports.Stomp)
	}
	mq.Paths.StompURL = stompURL
	mq.StompURL = stompURL

	amqpURL := mq.Paths.AmqpURL
	if amqpURL == "" {
		amqpURL = mq.AmqpURL
	}
	if amqpURL == "" && mq.Host != "" {
		amqpURL = fmt.Sprintf("%s://%s:%s", amqpScheme, mq.Host, mq.Ports.Amqp)
	}
	mq.Paths.AmqpURL = amqpURL
	mq.AmqpURL = amqpURL

	jolokiaPath := strings.TrimSpace(mq.Paths.JolokiaPath)
	if jolokiaPath == "" {
		jolokiaPath = strings.TrimSpace(mq.JolokiaPath)
	}
	if jolokiaPath != "" && !strings.HasPrefix(jolokiaPath, "/") {
		jolokiaPath = "/" + jolokiaPath
	}
	mq.Paths.JolokiaPath = jolokiaPath
	mq.JolokiaPath = jolokiaPath

	jolokiaOrigin := strings.TrimSpace(mq.Paths.JolokiaOrigin)
	if jolokiaOrigin == "" {
		jolokiaOrigin = strings.TrimSpace(mq.JolokiaOrigin)
	}
	mq.Paths.JolokiaOrigin = jolokiaOrigin
	mq.JolokiaOrigin = jolokiaOrigin

	jolokiaURL := mq.Paths.JolokiaURL
	if jolokiaURL == "" {
		jolokiaURL = mq.JolokiaURL
	}
	if jolokiaURL == "" && mq.Host != "" {
		if jolokiaPath != "" {
			jolokiaURL = fmt.Sprintf("%s://%s:%s%s", httpScheme, mq.Host, mq.Ports.Web, jolokiaPath)
		} else if strings.EqualFold(mq.BrokerType, "artemis") {
			jolokiaURL = fmt.Sprintf("%s://%s:%s/console/jolokia", httpScheme, mq.Host, mq.Ports.Web)
		} else if strings.EqualFold(mq.BrokerType, "classic") {
			jolokiaURL = fmt.Sprintf("%s://%s:%s/api/jolokia", httpScheme, mq.Host, mq.Ports.Web)
		}
	}
	mq.Paths.JolokiaURL = jolokiaURL
	mq.JolokiaURL = jolokiaURL
}

func resolveEnvTimeouts(mq *ActiveMQConfig) {
	// 3. Timeouts resolution (always applied, including URL-only configs)
	if mq.Timeouts.Jolokia <= 0 {
		mq.Timeouts.Jolokia = mq.JolokiaTimeout
	}
	if mq.Timeouts.Jolokia <= 0 {
		mq.Timeouts.Jolokia = 10 * time.Second
	}
	mq.JolokiaTimeout = mq.Timeouts.Jolokia

	if mq.Timeouts.Probe <= 0 {
		mq.Timeouts.Probe = 2 * time.Second
	}
	if mq.Timeouts.StompDial <= 0 {
		mq.Timeouts.StompDial = 10 * time.Second
	}
	if mq.Timeouts.StompSend <= 0 {
		mq.Timeouts.StompSend = 5 * time.Second
	}
	if mq.Timeouts.StompHeartbeat <= 0 {
		mq.Timeouts.StompHeartbeat = 10 * time.Second
	}

	if mq.Timeouts.StompReceive <= 0 {
		mq.Timeouts.StompReceive = mq.StompReceiveTimeout
	}
	if mq.Timeouts.StompReceive <= 0 {
		mq.Timeouts.StompReceive = 2 * time.Second
	}
	mq.StompReceiveTimeout = mq.Timeouts.StompReceive

	if mq.Timeouts.StompDelete <= 0 {
		mq.Timeouts.StompDelete = mq.StompDeleteTimeout
	}
	if mq.Timeouts.StompDelete <= 0 {
		mq.Timeouts.StompDelete = 1 * time.Second
	}
	mq.StompDeleteTimeout = mq.Timeouts.StompDelete

	if mq.Timeouts.AmqpSession <= 0 {
		mq.Timeouts.AmqpSession = 5 * time.Second
	}
	if mq.Timeouts.AmqpReceive <= 0 {
		mq.Timeouts.AmqpReceive = 2 * time.Second
	}
	if mq.Timeouts.AmqpClose <= 0 {
		mq.Timeouts.AmqpClose = 5 * time.Second
	}
}

func resolveEnvMessagingAndJMX(mq *ActiveMQConfig) {
	// 4. Messaging & Limits resolution
	if mq.Messaging.DefaultTTL <= 0 {
		mq.Messaging.DefaultTTL = mq.DefaultTTL
	}
	if mq.Messaging.DefaultTTL <= 0 {
		mq.Messaging.DefaultTTL = 30 * time.Second
	}
	mq.DefaultTTL = mq.Messaging.DefaultTTL

	if mq.Messaging.BrowseLimit <= 0 {
		mq.Messaging.BrowseLimit = DefaultBrowseLimit
	}
	if mq.Messaging.MaxBrowseWindow <= 0 {
		mq.Messaging.MaxBrowseWindow = DefaultMaxBrowseWindow
	}
	if mq.Messaging.StompPrefetch <= 0 {
		mq.Messaging.StompPrefetch = 10000
	}
	if mq.Messaging.TempQueuePrefix == "" {
		mq.Messaging.TempQueuePrefix = "CLI.TEMP."
	}

	// 5. JMX resolution
	if mq.Jmx.MaxDepth <= 0 {
		mq.Jmx.MaxDepth = 10
	}
	if mq.Jmx.MaxCollectionSize <= 0 {
		mq.Jmx.MaxCollectionSize = 10000
	}
	if mq.Jmx.MaxObjects <= 0 {
		mq.Jmx.MaxObjects = mq.Jmx.MaxCollectionSize
	}
	if mq.Jmx.PageSize <= 0 {
		mq.Jmx.PageSize = DefaultJmxPageSize
	}
	if mq.Jmx.MaxPages == nil {
		defaultPages := DefaultJmxMaxPages
		mq.Jmx.MaxPages = &defaultPages
	}
	if mq.Jmx.MaxResponseBytes <= 0 {
		mq.Jmx.MaxResponseBytes = DefaultJmxMaxResponseBytes
	}
}

func newEnvExpander() (func(string) string, func() []string) {
	missingSet := make(map[string]struct{})
	var missing []string

	mapper := func(k string) string {
		if strings.Contains(k, ":-") {
			parts := strings.SplitN(k, ":-", 2)
			val := os.Getenv(parts[0])
			if val == "" {
				return parts[1]
			}
			return val
		}
		val, ok := os.LookupEnv(k)
		if !ok || val == "" {
			if _, seen := missingSet[k]; !seen {
				missingSet[k] = struct{}{}
				missing = append(missing, k)
			}
			return ""
		}
		return val
	}

	return mapper, func() []string { return missing }
}

// expandBraceEnv expands only explicit ${...} placeholders using mapper.
// Bare '$', '$name', '$100', empty '${}', and unclosed '${...' sequences are preserved literally.
func expandBraceEnv(input string, mapper func(string) string) string {
	if !strings.Contains(input, "${") {
		return input
	}

	var b strings.Builder
	b.Grow(len(input))
	for i := 0; i < len(input); {
		if input[i] == '$' && i+1 < len(input) && input[i+1] == '{' {
			closeOffset := strings.IndexByte(input[i+2:], '}')
			if closeOffset < 0 {
				b.WriteString(input[i:])
				break
			}
			expr := input[i+2 : i+2+closeOffset]
			if expr == "" {
				b.WriteString("${}")
			} else {
				b.WriteString(mapper(expr))
			}
			i += 2 + closeOffset + 1
			continue
		}
		b.WriteByte(input[i])
		i++
	}
	return b.String()
}

func expandConfigEnv(input string) (string, []string) {
	lines := strings.Split(input, "\n")
	mapper, getMissing := newEnvExpander()

	for i, line := range lines {
		commentIdx := findYAMLCommentStart(line)
		if commentIdx >= 0 {
			lines[i] = expandBraceEnv(line[:commentIdx], mapper) + line[commentIdx:]
		} else {
			lines[i] = expandBraceEnv(line, mapper)
		}
	}

	return strings.Join(lines, "\n"), getMissing()
}

func findYAMLCommentStart(line string) int {
	inSingle := false
	inDouble := false
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if ch == '\\' && inDouble {
			i++
			continue
		}
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if ch == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if ch == '#' && !inSingle && !inDouble {
			if i == 0 || line[i-1] == ' ' || line[i-1] == '\t' {
				return i
			}
		}
	}
	return -1
}
