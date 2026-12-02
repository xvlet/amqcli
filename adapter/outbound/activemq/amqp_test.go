package activemq

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/xvlet/amqcli/config"
)

func TestAmqpClient_NewAndDefaults(t *testing.T) {
	// Test empty config uses defaults
	cfg := config.ActiveMQConfig{
		AmqpURL:  "amqp://localhost:5672",
		Username: "admin",
		Password: "password",
	}

	client := NewAmqpClient(cfg)
	if client.sessionTimeout != 5*time.Second {
		t.Errorf("Expected sessionTimeout 5s, got %v", client.sessionTimeout)
	}
	if client.receiveTimeout != 2*time.Second {
		t.Errorf("Expected receiveTimeout 2s, got %v", client.receiveTimeout)
	}
	if client.browseLimit != 1000 {
		t.Errorf("Expected browseLimit 1000, got %d", client.browseLimit)
	}

	// Test customized timeouts and limits
	customCfg := config.ActiveMQConfig{
		AmqpURL:    "amqp://localhost:5672",
		Username:   "admin",
		Password:   "password",
		BrokerType: "ARTEMIS",
		Timeouts: config.TimeoutsConfig{
			AmqpSession: 15 * time.Second,
			AmqpReceive: 4 * time.Second,
		},
		Messaging: config.MessagingConfig{
			BrowseLimit: 500,
		},
	}

	customClient := NewAmqpClient(customCfg)
	if customClient.sessionTimeout != 15*time.Second {
		t.Errorf("Expected sessionTimeout 15s, got %v", customClient.sessionTimeout)
	}
	if customClient.receiveTimeout != 4*time.Second {
		t.Errorf("Expected receiveTimeout 4s, got %v", customClient.receiveTimeout)
	}
	if customClient.browseLimit != 500 {
		t.Errorf("Expected browseLimit 500, got %d", customClient.browseLimit)
	}
	if !customClient.isArtemis() {
		t.Errorf("Expected isArtemis() == true for BrokerType ARTEMIS")
	}
}

func TestAmqpClient_ConnectionFailure(t *testing.T) {
	// Connect to non-existent AMQP broker with very short timeout
	cfg := config.ActiveMQConfig{
		AmqpURL:  "amqp://127.0.0.1:59999",
		Username: "bad",
		Password: "bad",
		Timeouts: config.TimeoutsConfig{
			AmqpSession: 50 * time.Millisecond,
			AmqpReceive: 50 * time.Millisecond,
		},
	}
	client := NewAmqpClient(cfg)

	err := client.DeleteMessagesBySelector("TEST.Q", "JMSCorrelationID='test'")
	if err == nil {
		t.Errorf("Expected connection failure error, got nil")
	}

	_, err = client.BrowseMessagesByCorrelationID("TEST.Q", "test")
	if err == nil {
		t.Errorf("Expected connection failure error, got nil")
	}

	_, err = client.ConsumeMessageDestructive("TEST.Q")
	if err == nil {
		t.Errorf("Expected connection failure error, got nil")
	}
}

func TestAmqpClient_ResolveTarget_ClassicAndArtemis(t *testing.T) {
	classicClient := NewAmqpClient(config.ActiveMQConfig{BrokerType: "classic"})

	// Classic queue: bare name, nil SenderOptions
	target, opts := classicClient.resolveTarget("ORDER.Q", false)
	if target != "ORDER.Q" || opts != nil {
		t.Errorf("Classic queue target=(%q, %+v), want (ORDER.Q, nil)", target, opts)
	}

	// Classic topic: prepends topic://, nil SenderOptions
	target, opts = classicClient.resolveTarget("NEWS.TOPIC", true)
	if target != "topic://NEWS.TOPIC" || opts != nil {
		t.Errorf("Classic topic target=(%q, %+v), want (topic://NEWS.TOPIC, nil)", target, opts)
	}
	target, opts = classicClient.resolveTarget("topic://NEWS.TOPIC", true)
	if target != "topic://NEWS.TOPIC" || opts != nil {
		t.Errorf("Classic topic already prefixed=(%q, %+v), want (topic://NEWS.TOPIC, nil)", target, opts)
	}

	// Artemis via SetBrokerType after auto-detection
	artemisClient := NewAmqpClient(config.ActiveMQConfig{BrokerType: "auto"})
	if artemisClient.isArtemis() {
		t.Fatalf("expected isArtemis() == false before SetBrokerType")
	}
	artemisClient.SetBrokerType("artemis")
	if !artemisClient.isArtemis() {
		t.Fatalf("expected isArtemis() == true after SetBrokerType(artemis)")
	}

	// Artemis queue: bare name + TargetCapabilities ["queue"]
	target, opts = artemisClient.resolveTarget("ORDER.Q", false)
	if target != "ORDER.Q" || opts == nil || len(opts.TargetCapabilities) != 1 || opts.TargetCapabilities[0] != "queue" {
		t.Errorf("Artemis queue target=(%q, %+v), want (ORDER.Q, TargetCapabilities:[queue])", target, opts)
	}

	// Artemis topic: bare name (strips accidental topic://) + TargetCapabilities ["topic"]
	target, opts = artemisClient.resolveTarget("NEWS.TOPIC", true)
	if target != "NEWS.TOPIC" || opts == nil || len(opts.TargetCapabilities) != 1 || opts.TargetCapabilities[0] != "topic" {
		t.Errorf("Artemis topic target=(%q, %+v), want (NEWS.TOPIC, TargetCapabilities:[topic])", target, opts)
	}
	target, opts = artemisClient.resolveTarget("topic://NEWS.TOPIC", true)
	if target != "NEWS.TOPIC" || opts == nil || len(opts.TargetCapabilities) != 1 || opts.TargetCapabilities[0] != "topic" {
		t.Errorf("Artemis topic stripped=(%q, %+v), want (NEWS.TOPIC, TargetCapabilities:[topic])", target, opts)
	}
}

func TestBuildAmqpMessage_DurabilityAndHeaders(t *testing.T) {
	t.Run("defaults to durable=true and maps explicit correlationID and TTL", func(t *testing.T) {
		msg := buildAmqpMessage("corr-1", 10*time.Second, map[string]string{"x-env": "prod"}, "hello")
		if msg.Header == nil || !msg.Header.Durable || msg.Header.TTL != 10*time.Second || msg.Header.Priority != 4 {
			t.Fatalf("unexpected header: %+v", msg.Header)
		}
		if msg.Properties == nil || msg.Properties.CorrelationID != "corr-1" {
			t.Fatalf("unexpected properties: %+v", msg.Properties)
		}
		if msg.ApplicationProperties["x-env"] != "prod" {
			t.Errorf("expected x-env=prod, got %+v", msg.ApplicationProperties)
		}
	})

	t.Run("persistent=false and durable=false override durability and do not leak", func(t *testing.T) {
		for _, hdrKey := range []string{"persistent", "Persistent", "durable", "DURABLE"} {
			msg := buildAmqpMessage("", 0, map[string]string{hdrKey: "false", "k": "v"}, "body")
			if msg.Header == nil || msg.Header.Durable {
				t.Errorf("key %q=false: expected Durable=false, got %+v", hdrKey, msg.Header)
			}
			if _, exists := msg.ApplicationProperties[hdrKey]; exists {
				t.Errorf("key %q should not leak into ApplicationProperties", hdrKey)
			}
			if msg.Header.TTL != 0 {
				t.Errorf("expected TTL=0 when ttl=0, got %v", msg.Header.TTL)
			}
		}
	})

	t.Run("maps correlation-id and JMSCorrelationID from headers when arg is empty", func(t *testing.T) {
		for _, hdrKey := range []string{"correlation-id", "Correlation-ID", "JMSCorrelationID", "jmscorrelationid"} {
			msg := buildAmqpMessage("", 0, map[string]string{hdrKey: "hdr-corr-42", "custom": "1"}, "body")
			if msg.Properties == nil || msg.Properties.CorrelationID != "hdr-corr-42" {
				t.Errorf("key %q: expected Properties.CorrelationID=hdr-corr-42, got %+v", hdrKey, msg.Properties)
			}
			if _, exists := msg.ApplicationProperties[hdrKey]; exists {
				t.Errorf("key %q should not be duplicated into ApplicationProperties", hdrKey)
			}
		}

		// Explicit correlationID arg takes precedence over header
		msg := buildAmqpMessage("explicit-corr", 0, map[string]string{"JMSCorrelationID": "hdr-corr"}, "body")
		if msg.Properties == nil || msg.Properties.CorrelationID != "explicit-corr" {
			t.Errorf("expected explicit correlationID to win, got %+v", msg.Properties)
		}
	})
}

func TestExtractAmqpBody_AndToDomain(t *testing.T) {
	if got := extractAmqpBody(nil); got != "" {
		t.Errorf("expected empty string for nil msg, got %q", got)
	}
	if got := extractAmqpBody(amqp.NewMessage([]byte("binary-data"))); got != "binary-data" {
		t.Errorf("expected binary-data, got %q", got)
	}
	if got := extractAmqpBody(&amqp.Message{Value: "artemis-text-value"}); got != "artemis-text-value" {
		t.Errorf("expected artemis-text-value, got %q", got)
	}
	if got := extractAmqpBody(&amqp.Message{Value: []byte("artemis-byte-value")}); got != "artemis-byte-value" {
		t.Errorf("expected artemis-byte-value, got %q", got)
	}
	if got := extractAmqpBody(&amqp.Message{Value: 98765}); got != "98765" {
		t.Errorf("expected 98765, got %q", got)
	}

	// Verify amqpMessageToDomain uses extractAmqpBody for Value messages
	dm := amqpMessageToDomain(&amqp.Message{
		Header:     &amqp.MessageHeader{Durable: true, Priority: 7, DeliveryCount: 2},
		Properties: &amqp.MessageProperties{MessageID: "id-1", CorrelationID: "corr-9"},
		Value:      "core-text-message",
	})
	if dm.Body != "core-text-message" || dm.MessageID != "id-1" || dm.CorrelationID != "corr-9" || dm.Priority != 7 || dm.Persistence != "Persistent" || !dm.Redelivered {
		t.Errorf("unexpected mapped domain.Message: %+v", dm)
	}
}

func TestAmqpClient_AnonymousSASLAndSelectorEscaping(t *testing.T) {
	anonClient := NewAmqpClient(config.ActiveMQConfig{AmqpURL: "amqp://127.0.0.1:5672"})
	if opts := anonClient.buildConnOptions(); opts.SASLType != nil {
		t.Errorf("expected nil SASLType for anonymous credentials")
	}

	authClient := NewAmqpClient(config.ActiveMQConfig{AmqpURL: "amqp://127.0.0.1:5672", Username: "u", Password: "p"})
	if opts := authClient.buildConnOptions(); opts.SASLType == nil {
		t.Errorf("expected non-nil SASLType when credentials are provided")
	}

	if got := escapeSQLSelectorValue("id'with'quotes"); got != "id''with''quotes" {
		t.Errorf("escapeSQLSelectorValue mismatch: got %q", got)
	}
}

func TestFactory_DetectQueueRepository_PortsWebPrecedence(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/console/jolokia" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\"":{"Version":"2.36.0"}}}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("failed to parse test server URL: %v", err)
	}

	// Ports.Web should take precedence over flat WebPort (matching config.go:resolveEnvPorts)
	cfg := config.ActiveMQConfig{
		Host:    u.Hostname(),
		WebPort: "1", // bogus flat port
		Ports: config.PortsConfig{
			Web: u.Port(), // real port in grouped Ports.Web
		},
		Timeouts: config.TimeoutsConfig{
			Probe: 1 * time.Second,
		},
	}

	repo, detected, err := DetectQueueRepository(cfg)
	if err != nil {
		t.Fatalf("expected DetectQueueRepository to prefer Ports.Web over WebPort, got error: %v", err)
	}
	if detected != "artemis" || repo == nil {
		t.Fatalf("expected artemis detection, got (%v, %q)", repo, detected)
	}
}

func TestAmqpClient_ReceiverOptionsAndAuthErrClassification(t *testing.T) {
	artClient := NewAmqpClient(config.ActiveMQConfig{AmqpURL: "amqp://127.0.0.1:5672"})
	artClient.SetBrokerType("artemis")

	browseOpts := artClient.newBrowseReceiverOptions(50, "color='red'")
	if browseOpts.Credit != 50 {
		t.Errorf("browse Credit = %d, want 50", browseOpts.Credit)
	}
	if browseOpts.RequestedSenderSettleMode == nil || *browseOpts.RequestedSenderSettleMode != amqp.SenderSettleModeSettled {
		t.Errorf("expected RequestedSenderSettleMode=Settled, got %v", browseOpts.RequestedSenderSettleMode)
	}
	if len(browseOpts.SourceCapabilities) != 1 || browseOpts.SourceCapabilities[0] != "queue" {
		t.Errorf("expected Artemis SourceCapabilities=[queue], got %v", browseOpts.SourceCapabilities)
	}
	if len(browseOpts.Filters) != 1 {
		t.Errorf("expected 1 selector filter, got %d", len(browseOpts.Filters))
	}

	cappedOpts := artClient.newBrowseReceiverOptions(1000, "")
	if cappedOpts.Credit != amqpMaxBrowseCredit {
		t.Errorf("browse Credit cap = %d, want %d", cappedOpts.Credit, amqpMaxBrowseCredit)
	}

	delOpts := artClient.newQueueReceiverOptions("")
	if len(delOpts.SourceCapabilities) != 1 || delOpts.SourceCapabilities[0] != "queue" {
		t.Errorf("expected Artemis queue receiver SourceCapabilities=[queue], got %v", delOpts.SourceCapabilities)
	}

	classicClient := NewAmqpClient(config.ActiveMQConfig{AmqpURL: "amqp://127.0.0.1:5672"})
	classicClient.SetBrokerType("classic")
	if len(classicClient.newBrowseReceiverOptions(10, "").SourceCapabilities) != 0 {
		t.Errorf("Classic browse receiver should not set Artemis SourceCapabilities")
	}

	if !isAuthOrSecurityConnectErr(fmt.Errorf("SASL authentication failed: unauthorized")) {
		t.Errorf("expected SASL auth failure to be classified as auth/security error")
	}
	if isAuthOrSecurityConnectErr(fmt.Errorf("dial tcp 127.0.0.1:5672: connect: connection refused")) {
		t.Errorf("expected dial refused NOT to be classified as auth/security error")
	}
}
