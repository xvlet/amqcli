package activemq

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
