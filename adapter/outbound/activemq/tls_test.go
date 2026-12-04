package activemq

import (
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xvlet/amqcli/config"
)

func writeServerCertPEM(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	cert := srv.Certificate()
	if cert == nil {
		t.Fatalf("test TLS server has nil certificate")
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caPath, pemBytes, 0o600); err != nil {
		t.Fatalf("failed to write test CA PEM: %v", err)
	}
	return caPath
}

func TestTLS_BuildAndHTTPSJolokiaDetectionAndOrigin(t *testing.T) {
	var lastOrigin string
	var lastQuery url.Values

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastOrigin = r.Header.Get("Origin")
		lastQuery = r.URL.Query()
		if r.URL.Path != "/custom/jolokia" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"tls-broker\"":{"Version":"2.55.0"}}}`))
	}))
	defer srv.Close()

	caPath := writeServerCertPEM(t, srv)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse TLS server URL: %v", err)
	}

	cfg := config.ActiveMQConfig{
		BrokerType: "auto",
		Host:       u.Hostname(),
		Ports:      config.PortsConfig{Web: u.Port()},
		Paths: config.PathsConfig{
			JolokiaPath:   "custom/jolokia", // missing leading slash should normalize
			JolokiaOrigin: "https://proxy.corp.local",
		},
		TLS: config.TLSConfig{
			Enabled: true,
			CAFile:  caPath,
		},
		Jmx: config.JmxConfig{
			MaxDepth:          4,
			MaxCollectionSize: 2500,
			MaxObjects:        3000,
		},
		Timeouts: config.TimeoutsConfig{
			Probe:   2 * time.Second,
			Jolokia: 5 * time.Second,
		},
	}

	repo, detected, err := DetectQueueRepository(cfg)
	if err != nil {
		t.Fatalf("HTTPS DetectQueueRepository failed: %v", err)
	}
	if detected != "artemis" || repo == nil {
		t.Fatalf("expected artemis over HTTPS, got (%v, %q)", repo, detected)
	}
	if lastOrigin != "https://proxy.corp.local" {
		t.Errorf("Origin header = %q, want https://proxy.corp.local", lastOrigin)
	}
	if lastQuery.Get("maxDepth") != "4" || lastQuery.Get("maxCollectionSize") != "2500" || lastQuery.Get("maxObjects") != "3000" {
		t.Errorf("unexpected JMX query params: %v", lastQuery)
	}

	// SetURL must preserve configured Jmx params and merge existing query params
	artClient := repo.(*ArtemisJolokiaClient)
	artClient.SetURL("https://broker.local:8443/console/jolokia?canonicalNaming=false")
	gotURL, parseErr := url.Parse(artClient.GetURL())
	if parseErr != nil {
		t.Fatalf("parse updated URL: %v", parseErr)
	}
	q := gotURL.Query()
	if q.Get("canonicalNaming") != "false" || q.Get("maxDepth") != "4" || q.Get("maxCollectionSize") != "2500" || q.Get("maxObjects") != "3000" {
		t.Errorf("SetURL lost or overwrote query params: %v", q)
	}

	// Invalid CA path fails closed in NewQueueRepository
	badCfg := cfg
	badCfg.TLS.CAFile = filepath.Join(t.TempDir(), "does-not-exist.pem")
	if _, err := NewQueueRepository(badCfg); err == nil {
		t.Fatalf("expected error for missing TLS ca_file")
	}
}

func TestJolokiaOriginHeader_NormalizationAndOverride(t *testing.T) {
	if got := jolokiaOriginHeader("http://127.0.0.1:8161/api/jolokia", ""); got != "http://localhost:8161" {
		t.Errorf("IPv4 loopback origin = %q", got)
	}
	if got := jolokiaOriginHeader("https://[::1]:8443/console/jolokia", ""); got != "https://localhost:8443" {
		t.Errorf("IPv6 loopback origin = %q", got)
	}
	if got := jolokiaOriginHeader("http://127.0.0.1:8161/api/jolokia", "https://custom.origin"); got != "https://custom.origin" {
		t.Errorf("explicit origin override = %q", got)
	}
}

func TestArtemisJolokia_ConfiguredBrowseLimitAndPagination(t *testing.T) {
	var browseArgs []interface{}
	pagesSeen := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case req.Operation == "browse(int,int,java.lang.String)":
			browseArgs = req.Arguments
			_, _ = w.Write([]byte(`{"status":200,"value":[]}`))
		case req.Type == "search" && strings.Contains(req.Mbean, "component=addresses"):
			_, _ = w.Write([]byte(`{"status":200,"value":["org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\""]}`))
		case req.Operation == "listConnections(java.lang.String,int,int)":
			pagesSeen++
			pageNum := int(req.Arguments[1].(float64))
			pageSize := int(req.Arguments[2].(float64))
			if pageSize != 2 {
				t.Errorf("listConnections pageSize = %d, want 2", pageSize)
			}
			// Return 2 items per page, total 5 items across 3 pages
			if pageNum <= 2 {
				_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":5,\"data\":[{\"connectionID\":\"c1\"},{\"connectionID\":\"c2\"}]}"}`))
			} else {
				_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":5,\"data\":[{\"connectionID\":\"c5\"}]}"}`))
			}
		default:
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\"":{"Version":"2.55.0"}}}`))
		}
	}))
	defer srv.Close()

	unlimited := 0
	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		JolokiaURL: srv.URL,
		Messaging:  config.MessagingConfig{BrowseLimit: 350},
		Jmx:        config.JmxConfig{PageSize: 2, MaxPages: &unlimited},
	})
	client.setBrokerName("b1")

	if _, err := client.BrowseQueueViaJolokia("Q1", 0, ""); err != nil {
		t.Fatalf("BrowseQueueViaJolokia failed: %v", err)
	}
	if len(browseArgs) != 3 || int(browseArgs[1].(float64)) != 350 {
		t.Errorf("BrowseQueueViaJolokia default limit args = %v, want pageSize 350", browseArgs)
	}

	conns, err := client.GetConnections()
	if err != nil {
		t.Fatalf("GetConnections failed: %v", err)
	}
	if pagesSeen != 3 || len(conns) != 5 {
		t.Errorf("unlimited pagination: pagesSeen=%d len(conns)=%d, want 3 and 5", pagesSeen, len(conns))
	}
}

func TestStompAndAmqpClients_Phase2TimeoutsAndTLSWiring(t *testing.T) {
	stompClient := NewStompClient(config.ActiveMQConfig{
		Paths: config.PathsConfig{StompURL: "127.0.0.1:61614"},
		Timeouts: config.TimeoutsConfig{
			StompDial:      7 * time.Second,
			StompSend:      8 * time.Second,
			StompHeartbeat: 15 * time.Second,
		},
		TLS: config.TLSConfig{Enabled: true, InsecureSkipVerify: true},
	})
	if stompClient.url != "127.0.0.1:61614" || stompClient.dialTimeout != 7*time.Second || stompClient.sendTimeout != 8*time.Second || stompClient.heartbeat != 15*time.Second {
		t.Errorf("unexpected StompClient timeouts/url: %+v", stompClient)
	}
	if stompClient.tlsConfig == nil || !stompClient.tlsConfig.InsecureSkipVerify {
		t.Errorf("expected StompClient tlsConfig initialized")
	}

	amqpClient := NewAmqpClient(config.ActiveMQConfig{
		Paths: config.PathsConfig{AmqpURL: "amqps://127.0.0.1:5671"},
		Timeouts: config.TimeoutsConfig{
			AmqpClose: 9 * time.Second,
		},
		TLS: config.TLSConfig{Enabled: true, ServerName: "broker.internal"},
	})
	if amqpClient.url != "amqps://127.0.0.1:5671" || amqpClient.closeTimeout != 9*time.Second {
		t.Errorf("unexpected AmqpClient closeTimeout/url: %+v", amqpClient)
	}
	opts := amqpClient.buildConnOptions()
	if opts.TLSConfig == nil || opts.TLSConfig.ServerName != "broker.internal" {
		t.Errorf("expected AmqpClient ConnOptions.TLSConfig with ServerName=broker.internal")
	}
}
