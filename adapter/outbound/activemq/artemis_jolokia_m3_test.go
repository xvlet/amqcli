package activemq

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xvlet/amqcli/config"
)

func TestArtemisJolokiaClient_CloseConnection_Success(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Type == "exec" && req.Operation == "closeConnectionWithID(java.lang.String)" {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  true,
			})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL}
	client := NewArtemisJolokiaClient(cfg)

	if err := client.CloseConnection("conn-123"); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	if err := client.CloseConnection("   "); err == nil {
		t.Fatalf("expected error on empty connection ID")
	}
}

func TestArtemisJolokiaClient_CloseConnection_Fallback(t *testing.T) {
	callCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		callCount++
		if req.Operation == "closeConnectionWithID(java.lang.String)" {
			// Simulate method not found on older broker
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 404,
				"error":  "NoSuchMethodException",
			})
			return
		}
		if req.Operation == "closeConnectionWithID" {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  true,
			})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL}
	client := NewArtemisJolokiaClient(cfg)

	if err := client.CloseConnection("conn-456"); err != nil {
		t.Fatalf("expected fallback success, got %v", err)
	}
	if callCount < 2 {
		t.Fatalf("expected multiple attempts during fallback, got %d", callCount)
	}
}

func TestArtemisJolokiaClient_CloseConsumer_Success(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Type == "exec" && req.Operation == "closeConsumerWithID(java.lang.String)" {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  true,
			})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL}
	client := NewArtemisJolokiaClient(cfg)

	if err := client.CloseConsumer("cons-123"); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	if err := client.CloseConsumer(""); err == nil {
		t.Fatalf("expected error on empty consumer ID")
	}
}

func TestArtemisJolokiaClient_GetConnections_Attributes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Operation == "listConnectionsAsJSON()" {
			raw := `[
				{
					"connectionID": "conn-alpha",
					"clientAddress": "/127.0.0.1:54321",
					"creationTime": 1700000000000,
					"protocol": "CORE",
					"clientID": "artemis-client-1",
					"sessionCount": 3
				}
			]`
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  raw,
			})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL}
	client := NewArtemisJolokiaClient(cfg)

	conns, err := client.GetConnections()
	if err != nil {
		t.Fatalf("GetConnections failed: %v", err)
	}
	if len(conns) != 1 {
		t.Fatalf("expected 1 connection, got %d", len(conns))
	}
	c := conns[0]
	if c.Name != "conn-alpha" {
		t.Errorf("expected Name conn-alpha, got %s", c.Name)
	}
	if c.RemoteAddress != "127.0.0.1:54321" {
		t.Errorf("expected RemoteAddress 127.0.0.1:54321, got %s", c.RemoteAddress)
	}
	if c.CreationTime != 1700000000000 {
		t.Errorf("expected CreationTime 1700000000000, got %d", c.CreationTime)
	}
	if c.Protocol != "CORE" {
		t.Errorf("expected Protocol CORE, got %s", c.Protocol)
	}
	if c.ClientID != "artemis-client-1" {
		t.Errorf("expected ClientID artemis-client-1, got %s", c.ClientID)
	}
	if c.SessionCount != 3 {
		t.Errorf("expected SessionCount 3, got %d", c.SessionCount)
	}
}

func TestArtemisJolokiaClient_GetAllConsumers_Attributes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if strings.HasPrefix(req.Operation, "listConsumersAsJSON") {
			raw := `[
				{
					"consumerID": "cons-beta",
					"connectionID": "conn-alpha",
					"sessionID": "sess-beta",
					"queueName": "ORDER.QUEUE",
					"remoteAddress": "/127.0.0.1:54321",
					"deliveringCount": 5,
					"messagesAcknowledged": 42,
					"creationTime": 1700000000000,
					"filter": "color = 'blue'"
				}
			]`
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  raw,
			})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL}
	client := NewArtemisJolokiaClient(cfg)

	consumers, err := client.GetAllConsumers()
	if err != nil {
		t.Fatalf("GetAllConsumers failed: %v", err)
	}
	if len(consumers) != 1 {
		t.Fatalf("expected 1 consumer, got %d", len(consumers))
	}
	c := consumers[0]
	if c.ConsumerID != "cons-beta" {
		t.Errorf("expected ConsumerID cons-beta, got %s", c.ConsumerID)
	}
	if c.DestinationName != "ORDER.QUEUE" {
		t.Errorf("expected DestinationName ORDER.QUEUE, got %s", c.DestinationName)
	}
	if c.SessionID != "sess-beta" {
		t.Errorf("expected SessionID sess-beta, got %q", c.SessionID)
	}
	if c.ClientID != "" {
		t.Errorf("Zero-Fake violation: ClientID must not alias SessionID when absent, got %q", c.ClientID)
	}
	if c.Filter != "color = 'blue'" {
		t.Errorf("expected Filter 'color = 'blue'', got %s", c.Filter)
	}
	if c.Dequeues != 42 {
		t.Errorf("expected Dequeues 42, got %d", c.Dequeues)
	}
	if c.PendingQueueSize != 0 {
		t.Errorf("Zero-Fake violation: PendingQueueSize must not copy deliveringCount, got %d", c.PendingQueueSize)
	}
	if c.CreationTime != 1700000000000 {
		t.Errorf("expected CreationTime 1700000000000, got %d", c.CreationTime)
	}
}
