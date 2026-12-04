package activemq

import (
	"fmt"
	"strings"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

// NewQueueRepository creates an appropriate domain.QueueRepository based on configuration or auto-detection.
// It fails closed with an error if broker_type is invalid or auto-detection cannot reach any broker.
func NewQueueRepository(cfg config.ActiveMQConfig) (domain.QueueRepository, error) {
	if _, err := buildTLSConfig(cfg.TLS); err != nil {
		return nil, err
	}
	bt := strings.ToLower(strings.TrimSpace(cfg.BrokerType))
	switch bt {
	case "artemis":
		return NewArtemisJolokiaClient(cfg), nil
	case "classic":
		return NewJolokiaClient(cfg), nil
	case "", "auto":
		repo, _, err := DetectQueueRepository(cfg)
		return repo, err
	default:
		return nil, fmt.Errorf("unsupported broker_type %q (expected \"auto\", \"artemis\", or \"classic\")", cfg.BrokerType)
	}
}

// DetectQueueRepository probes target endpoints to automatically detect broker type (Classic vs Artemis).
// It never fabricates a fallback broker type if all probes fail.
func DetectQueueRepository(cfg config.ActiveMQConfig) (domain.QueueRepository, string, error) {
	tlsCfg, err := buildTLSConfig(cfg.TLS)
	if err != nil {
		return nil, "", err
	}

	var candidateURLs []string
	if u := strings.TrimSpace(cfg.Paths.JolokiaURL); u != "" {
		candidateURLs = append(candidateURLs, u)
	} else if u := strings.TrimSpace(cfg.JolokiaURL); u != "" {
		candidateURLs = append(candidateURLs, u)
	}

	host := strings.TrimSpace(cfg.Host)
	if host != "" {
		webPort := strings.TrimSpace(cfg.Ports.Web)
		if webPort == "" {
			webPort = strings.TrimSpace(cfg.WebPort)
		}
		if webPort == "" {
			webPort = "8161"
		}
		scheme := "http"
		if cfg.TLS.Enabled {
			scheme = "https"
		}

		var standardPaths []string
		customPath := strings.TrimSpace(cfg.Paths.JolokiaPath)
		if customPath == "" {
			customPath = strings.TrimSpace(cfg.JolokiaPath)
		}
		if customPath != "" {
			if !strings.HasPrefix(customPath, "/") {
				customPath = "/" + customPath
			}
			standardPaths = append(standardPaths, fmt.Sprintf("%s://%s:%s%s", scheme, host, webPort, customPath))
		}
		standardPaths = append(standardPaths,
			fmt.Sprintf("%s://%s:%s/console/jolokia", scheme, host, webPort),
			fmt.Sprintf("%s://%s:%s/api/jolokia", scheme, host, webPort),
			fmt.Sprintf("%s://%s:%s/jolokia", scheme, host, webPort),
		)

		for _, p := range standardPaths {
			found := false
			for _, u := range candidateURLs {
				if strings.EqualFold(strings.Split(u, "?")[0], p) {
					found = true
					break
				}
			}
			if !found {
				candidateURLs = append(candidateURLs, p)
			}
		}
	}

	if len(candidateURLs) == 0 {
		return nil, "", fmt.Errorf("cannot auto-detect broker: neither jolokia_url nor host is configured")
	}

	probeTimeout := cfg.Timeouts.Probe
	if probeTimeout <= 0 {
		probeTimeout = 2 * time.Second
	}
	probeClient := newHTTPClient(probeTimeout, tlsCfg)

	jolokiaTimeout := cfg.Timeouts.Jolokia
	if jolokiaTimeout <= 0 {
		jolokiaTimeout = 10 * time.Second
	}

	var probeErrs []string
	for _, rawURL := range candidateURLs {
		// 1. Probe Artemis (Artemis client only succeeds on genuine Artemis MBean response)
		artemisCfg := cfg
		artemisCfg.JolokiaURL = rawURL
		artemisCfg.Paths.JolokiaURL = rawURL
		artemisClient := NewArtemisJolokiaClient(artemisCfg)
		artemisClient.client = probeClient
		info, artErr := artemisClient.GetBrokerInfo()
		if artErr == nil && strings.TrimSpace(info) != "" {
			artemisClient.client = newHTTPClient(jolokiaTimeout, tlsCfg)
			return artemisClient, "artemis", nil
		}
		if artErr != nil {
			probeErrs = append(probeErrs, fmt.Sprintf("%s (artemis): %v", rawURL, artErr))
		}

		// 2. Probe Classic (Classic client only succeeds on genuine Classic MBean response)
		classicCfg := cfg
		classicCfg.JolokiaURL = rawURL
		classicCfg.Paths.JolokiaURL = rawURL
		classicClient := NewJolokiaClient(classicCfg)
		classicClient.client = probeClient
		cInfo, clsErr := classicClient.GetBrokerInfo()
		if clsErr == nil && strings.TrimSpace(cInfo) != "" {
			classicClient.client = newHTTPClient(jolokiaTimeout, tlsCfg)
			return classicClient, "classic", nil
		}
		if clsErr != nil {
			probeErrs = append(probeErrs, fmt.Sprintf("%s (classic): %v", rawURL, clsErr))
		}
	}

	return nil, "", fmt.Errorf("failed to detect ActiveMQ broker across %d endpoint(s): %s", len(candidateURLs), strings.Join(probeErrs, "; "))
}
