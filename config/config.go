package config

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

var Version = "v0.0.1" // Will be overridden by ldflags during build

type GlobalConfig struct {
	RefreshInterval time.Duration `yaml:"refresh_interval"`
	Encoding        string        `yaml:"encoding"`
	ViewStats       bool          `yaml:"view_stats"`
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
	StompURL    string `yaml:"stomp_url"`
	AmqpURL     string `yaml:"amqp_url"`
	JolokiaURL  string `yaml:"jolokia_url"`
	JolokiaPath string `yaml:"jolokia_path"`
}

type TimeoutsConfig struct {
	Jolokia      time.Duration `yaml:"jolokia"`
	Probe        time.Duration `yaml:"probe"`
	StompReceive time.Duration `yaml:"stomp_receive"`
	StompDelete  time.Duration `yaml:"stomp_delete"`
	AmqpSession  time.Duration `yaml:"amqp_session"`
	AmqpReceive  time.Duration `yaml:"amqp_receive"`
}

type MessagingConfig struct {
	DefaultTTL      time.Duration `yaml:"default_ttl"`
	BrowseLimit     int           `yaml:"browse_limit"`
	StompPrefetch   int           `yaml:"stomp_prefetch"`
	TempQueuePrefix string        `yaml:"temp_queue_prefix"`
}

type JmxConfig struct {
	MaxDepth          int `yaml:"max_depth"`
	MaxCollectionSize int `yaml:"max_collection_size"`
}

type ActiveMQConfig struct {
	BrokerType string `yaml:"broker_type"` // "auto", "classic", or "artemis" (default "auto")
	Protocol   string `yaml:"protocol"`    // "stomp" or "amqp"
	Host       string `yaml:"host"`        // e.g. "1.234.25.133"
	ReadOnly   bool   `yaml:"readonly"`    // environment specific readonly override
	Username   string `yaml:"username"`
	Password   string `yaml:"password"` // #nosec G117 -- plain config field, not a leaked secret

	// Grouped configurations
	Ports     PortsConfig     `yaml:"ports"`
	Paths     PathsConfig     `yaml:"paths"`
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
	JolokiaTimeout      time.Duration `yaml:"jolokia_timeout"`
	StompReceiveTimeout time.Duration `yaml:"stomp_receive_timeout"`
	StompDeleteTimeout  time.Duration `yaml:"stomp_delete_timeout"`
	DefaultTTL          time.Duration `yaml:"default_ttl"`
}

func LoadConfig(path string) (*Config, error) {
	var data []byte
	var err error

	// 1. Try reading the specified path (or "config.yml" from current directory)
	// #nosec G304 G703 -- config path is fixed or loaded from user's CLI argument
	data, err = os.ReadFile(filepath.Clean(path))
	if err == nil {
		return parseConfig(data)
	}

	homeDir, homeErr := os.UserHomeDir()

	// Resolve XDG and OS-specific config paths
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

	// 2. Check fallback locations in standard priority order
	fallbacks := []string{
		xdgConfigPath,
		appDataConfigPath,
		homeDotPath,
		"/opt/homebrew/etc/amqcli/config.yml",
		"/usr/local/etc/amqcli/config.yml",
		"/home/linuxbrew/.linuxbrew/etc/amqcli/config.yml",
		"/etc/amqcli/config.yml",
	}

	for _, fb := range fallbacks {
		if fb == "" {
			continue
		}
		// #nosec G304 G703 -- fallback paths are predefined standard paths
		data, err = os.ReadFile(filepath.Clean(fb))
		if err == nil {
			return parseConfig(data)
		}
	}

	// 3. Create default template if it doesn't exist anywhere
	targetCreatePath := ""
	if runtime.GOOS == "windows" && appDataConfigPath != "" {
		targetCreatePath = appDataConfigPath
	} else if xdgConfigPath != "" {
		targetCreatePath = xdgConfigPath
	} else if homeDotPath != "" {
		targetCreatePath = homeDotPath
	}

	if targetCreatePath != "" {
		fmt.Printf("Config file not found. Creating default template at: %s\n", targetCreatePath)
		if writeErr := createDefaultConfig(targetCreatePath); writeErr != nil {
			return nil, fmt.Errorf("failed to create default config at %s: %w", targetCreatePath, writeErr)
		}
		// #nosec G304 G703 -- config path is safe
		data, err = os.ReadFile(filepath.Clean(targetCreatePath))
		if err == nil {
			return parseConfig(data)
		}
	}

	return nil, fmt.Errorf("failed to read or create config file: %w", err)
}

func parseConfig(data []byte) (*Config, error) {
	// Expand environment variables (e.g. ${VAR} or ${VAR:-default})
	expandedData := os.Expand(string(data), expandEnvFunc)

	cfg := &Config{
		RefreshInterval: 1 * time.Second, // Default value
		Encoding:        "utf-8",         // Default to utf-8
		ViewStats:       false,           // Default to false
	}

	if err := yaml.Unmarshal([]byte(expandedData), cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	// Align global settings
	if cfg.Global.RefreshInterval > 0 {
		cfg.RefreshInterval = cfg.Global.RefreshInterval
	}
	if cfg.Global.Encoding != "" {
		cfg.Encoding = cfg.Global.Encoding
	}
	if cfg.Global.ViewStats {
		cfg.ViewStats = true
	}

	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = 1 * time.Second
	}
	if cfg.Encoding == "" {
		cfg.Encoding = "utf-8"
	}

	// Derive and normalize URLs and settings for each environment
	if cfg.Environments == nil {
		cfg.Environments = make(map[string]ActiveMQConfig)
	}

	for key, mq := range cfg.Environments {
		if mq.Host != "" {
			if mq.BrokerType == "" {
				mq.BrokerType = "auto"
			}
			if mq.Protocol == "" {
				mq.Protocol = "stomp"
			}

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

			// 2. Paths & URLs resolution
			stompURL := mq.Paths.StompURL
			if stompURL == "" {
				stompURL = mq.StompURL
			}
			if stompURL == "" {
				stompURL = fmt.Sprintf("%s:%s", mq.Host, stompPort)
			}
			mq.Paths.StompURL = stompURL
			mq.StompURL = stompURL

			amqpURL := mq.Paths.AmqpURL
			if amqpURL == "" {
				amqpURL = mq.AmqpURL
			}
			if amqpURL == "" {
				amqpURL = fmt.Sprintf("amqp://%s:%s", mq.Host, amqpPort)
			}
			mq.Paths.AmqpURL = amqpURL
			mq.AmqpURL = amqpURL

			jolokiaPath := mq.Paths.JolokiaPath
			if jolokiaPath == "" {
				jolokiaPath = mq.JolokiaPath
			}
			mq.Paths.JolokiaPath = jolokiaPath
			mq.JolokiaPath = jolokiaPath

			jolokiaURL := mq.Paths.JolokiaURL
			if jolokiaURL == "" {
				jolokiaURL = mq.JolokiaURL
			}
			if jolokiaURL == "" {
				if jolokiaPath != "" {
					jolokiaURL = fmt.Sprintf("http://%s:%s%s", mq.Host, webPort, jolokiaPath)
				} else if strings.EqualFold(mq.BrokerType, "artemis") {
					jolokiaURL = fmt.Sprintf("http://%s:%s/console/jolokia", mq.Host, webPort)
				} else if strings.EqualFold(mq.BrokerType, "classic") {
					jolokiaURL = fmt.Sprintf("http://%s:%s/api/jolokia", mq.Host, webPort)
				}
			}
			mq.Paths.JolokiaURL = jolokiaURL
			mq.JolokiaURL = jolokiaURL

			// 3. Timeouts resolution
			if mq.Timeouts.Jolokia == 0 {
				mq.Timeouts.Jolokia = mq.JolokiaTimeout
			}
			if mq.Timeouts.Jolokia == 0 {
				mq.Timeouts.Jolokia = 10 * time.Second
			}
			mq.JolokiaTimeout = mq.Timeouts.Jolokia

			if mq.Timeouts.Probe == 0 {
				mq.Timeouts.Probe = 2 * time.Second
			}

			if mq.Timeouts.StompReceive == 0 {
				mq.Timeouts.StompReceive = mq.StompReceiveTimeout
			}
			if mq.Timeouts.StompReceive == 0 {
				mq.Timeouts.StompReceive = 2 * time.Second
			}
			mq.StompReceiveTimeout = mq.Timeouts.StompReceive

			if mq.Timeouts.StompDelete == 0 {
				mq.Timeouts.StompDelete = mq.StompDeleteTimeout
			}
			if mq.Timeouts.StompDelete == 0 {
				mq.Timeouts.StompDelete = 1 * time.Second
			}
			mq.StompDeleteTimeout = mq.Timeouts.StompDelete

			if mq.Timeouts.AmqpSession == 0 {
				mq.Timeouts.AmqpSession = 5 * time.Second
			}
			if mq.Timeouts.AmqpReceive == 0 {
				mq.Timeouts.AmqpReceive = 2 * time.Second
			}

			// 4. Messaging & Limits resolution
			if mq.Messaging.DefaultTTL == 0 {
				mq.Messaging.DefaultTTL = mq.DefaultTTL
			}
			if mq.Messaging.DefaultTTL == 0 {
				mq.Messaging.DefaultTTL = 30 * time.Second
			}
			mq.DefaultTTL = mq.Messaging.DefaultTTL

			if mq.Messaging.BrowseLimit <= 0 {
				mq.Messaging.BrowseLimit = 1000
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

			cfg.Environments[key] = mq
		}
	}

	return cfg, nil
}

func expandEnvFunc(k string) string {
	if strings.Contains(k, ":-") {
		parts := strings.SplitN(k, ":-", 2)
		val := os.Getenv(parts[0])
		if val == "" {
			return parts[1]
		}
		return val
	}
	return os.Getenv(k)
}

func createDefaultConfig(path string) error {
	defaultTemplate := `# ==============================================================================
# AMQCLI Configuration
# ==============================================================================
global:
  refresh_interval: 1s
  encoding: "utf-8"
  view_stats: false

environments:
  dev:
    broker_type: auto
    protocol: stomp
    host: 127.0.0.1
    username: admin
    password: admin
    readonly: false
    ports:
      stomp: "61613"
      amqp: "5672"
      web: "8161"
    timeouts:
      jolokia: 10s
      probe: 2s
      stomp_receive: 2s
      stomp_delete: 1s
      amqp_session: 5s
      amqp_receive: 2s
    messaging:
      default_ttl: 30s
      browse_limit: 1000
      stomp_prefetch: 10000
      temp_queue_prefix: "CLI.TEMP."
    jmx:
      max_depth: 10
      max_collection_size: 10000

  prod:
    broker_type: auto
    protocol: amqp
    host: 192.168.0.100
    username: myuser
    password: mypassword
    readonly: true
    ports:
      stomp: "61613"
      amqp: "5672"
      web: "8161"
    timeouts:
      amqp_session: 10s
      amqp_receive: 3s
`
	cleanPath := filepath.Clean(path)
	dir := filepath.Dir(cleanPath)
	// #nosec G301 G703 -- config directory permissions 0750 are standard
	if err := os.MkdirAll(dir, 0750); err != nil {
		return fmt.Errorf("failed to create config directory %s: %w", dir, err)
	}
	// #nosec G306 G703 -- user config template 0600 is standard
	return os.WriteFile(cleanPath, []byte(defaultTemplate), 0600)
}
