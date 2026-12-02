package activemq

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xvlet/amqcli/config"
)

// hasTLSConfig reports whether any TLS setting is enabled or populated.
func hasTLSConfig(cfg config.TLSConfig) bool {
	return cfg.Enabled ||
		strings.TrimSpace(cfg.CAFile) != "" ||
		strings.TrimSpace(cfg.CertFile) != "" ||
		strings.TrimSpace(cfg.KeyFile) != "" ||
		cfg.InsecureSkipVerify ||
		strings.TrimSpace(cfg.ServerName) != ""
}

// buildTLSConfig constructs a *tls.Config from ActiveMQ TLS settings.
// Returns (nil, nil) when no TLS configuration is specified.
func buildTLSConfig(cfg config.TLSConfig) (*tls.Config, error) {
	if !hasTLSConfig(cfg) {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: strings.TrimSpace(cfg.ServerName),
	}
	if cfg.InsecureSkipVerify {
		// #nosec G402 -- opt-in user configuration tls.insecure_skip_verify for self-signed dev/internal certs
		tlsCfg.InsecureSkipVerify = true
	}

	if caFile := strings.TrimSpace(cfg.CAFile); caFile != "" {
		// #nosec G304 -- CA file path supplied via user configuration
		pemData, err := os.ReadFile(filepath.Clean(caFile))
		if err != nil {
			return nil, fmt.Errorf("failed to read TLS ca_file %q: %w", caFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pemData) {
			return nil, fmt.Errorf("failed to parse PEM certificates from TLS ca_file %q", caFile)
		}
		tlsCfg.RootCAs = pool
	}

	certFile := strings.TrimSpace(cfg.CertFile)
	keyFile := strings.TrimSpace(cfg.KeyFile)
	if (certFile == "") != (keyFile == "") {
		return nil, fmt.Errorf("incomplete TLS client certificate: both cert_file and key_file must be set")
	}
	if certFile != "" {
		cert, err := tls.LoadX509KeyPair(filepath.Clean(certFile), filepath.Clean(keyFile))
		if err != nil {
			return nil, fmt.Errorf("failed to load TLS client keypair (%q, %q): %w", certFile, keyFile, err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}

// newHTTPClient builds an *http.Client with the given timeout and optional TLS settings.
func newHTTPClient(timeout time.Duration, tlsCfg *tls.Config) *http.Client {
	client := &http.Client{Timeout: timeout}
	if tlsCfg != nil {
		if base, ok := http.DefaultTransport.(*http.Transport); ok {
			tr := base.Clone()
			tr.TLSClientConfig = tlsCfg
			client.Transport = tr
		} else {
			client.Transport = &http.Transport{TLSClientConfig: tlsCfg}
		}
	}
	return client
}
