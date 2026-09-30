package activemq

import (
	"testing"
	"time"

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
		AmqpURL:  "amqp://localhost:5672",
		Username: "admin",
		Password: "password",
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
