package activemq

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/xvlet/amqcli/config"
)

func TestArtemisJolokiaClient_M2Operations_Success(t *testing.T) {
	var mu sync.Mutex
	executedOps := make([]string, 0)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")

		// 1. MBean search reads
		if req.Type == "read" {
			if strings.Contains(req.Mbean, "subcomponent=queues") {
				// Queue MBean lookup
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status": 200,
					"value": map[string]interface{}{
						"org.apache.activemq.artemis:broker=\"test-broker\",component=addresses,address=\"ORDER.QUEUE\",queue=\"ORDER.QUEUE\",routing-type=\"anycast\",subcomponent=queues": map[string]interface{}{
							"Name": "ORDER.QUEUE",
						},
					},
				})
				return
			}
			if strings.Contains(req.Mbean, "component=addresses") {
				// Address MBean lookup
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status": 200,
					"value": map[string]interface{}{
						"org.apache.activemq.artemis:broker=\"test-broker\",component=addresses,address=\"ORDER.QUEUE\"": map[string]interface{}{
							"Address": "ORDER.QUEUE",
						},
					},
				})
				return
			}
		}

		// 2. Exec operations
		if req.Type == "exec" {
			mu.Lock()
			executedOps = append(executedOps, req.Operation)
			mu.Unlock()

			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  nil,
			})
			return
		}

		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 404,
			"error":  "MBean or operation not found",
		})
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}
	client := NewArtemisJolokiaClient(cfg)

	// Test 1: PauseQueue
	if err := client.PauseQueue("ORDER.QUEUE", "ANYCAST"); err != nil {
		t.Fatalf("PauseQueue failed: %v", err)
	}

	// Test 2: ResumeQueue
	if err := client.ResumeQueue("ORDER.QUEUE", "ANYCAST"); err != nil {
		t.Fatalf("ResumeQueue failed: %v", err)
	}

	// Test 3: ResetQueueMessageCounter
	if err := client.ResetQueueMessageCounter("ORDER.QUEUE", "ANYCAST"); err != nil {
		t.Fatalf("ResetQueueMessageCounter failed: %v", err)
	}

	// Test 4: PauseAddress
	if err := client.PauseAddress("ORDER.QUEUE"); err != nil {
		t.Fatalf("PauseAddress failed: %v", err)
	}

	// Test 5: ResumeAddress
	if err := client.ResumeAddress("ORDER.QUEUE"); err != nil {
		t.Fatalf("ResumeAddress failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	expectedOps := []string{"pause()", "resume()", "resetMessageCounter()", "pause()", "resume()"}
	if len(executedOps) != len(expectedOps) {
		t.Fatalf("Expected %d operations, got %d: %v", len(expectedOps), len(executedOps), executedOps)
	}
	for i, op := range expectedOps {
		if executedOps[i] != op {
			t.Errorf("Op %d: expected %q, got %q", i, op, executedOps[i])
		}
	}
}

func TestArtemisJolokiaClient_M2Operations_ErrorHandling(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			// Return successful MBean search so exec is reached
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value": map[string]interface{}{
					"org.apache.activemq.artemis:broker=\"test-broker\",component=addresses,address=\"FAIL.QUEUE\",queue=\"FAIL.QUEUE\",routing-type=\"anycast\",subcomponent=queues": map[string]interface{}{},
					"org.apache.activemq.artemis:broker=\"test-broker\",component=addresses,address=\"FAIL.QUEUE\"":                                                                   map[string]interface{}{},
				},
			})
			return
		}

		// Fail on all exec operations with Jolokia 500 error
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 500,
			"error":  "javax.management.JMException: Simulated broker operational failure",
		})
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}
	client := NewArtemisJolokiaClient(cfg)

	if err := client.PauseQueue("FAIL.QUEUE", "ANYCAST"); err == nil {
		t.Errorf("Expected error from PauseQueue on broker failure, got nil")
	} else if !strings.Contains(err.Error(), "Simulated broker operational failure") {
		t.Errorf("Unexpected error message: %v", err)
	}

	if err := client.ResumeQueue("FAIL.QUEUE", "ANYCAST"); err == nil {
		t.Errorf("Expected error from ResumeQueue on broker failure, got nil")
	}

	if err := client.ResetQueueMessageCounter("FAIL.QUEUE", "ANYCAST"); err == nil {
		t.Errorf("Expected error from ResetQueueMessageCounter on broker failure, got nil")
	}

	if err := client.PauseAddress("FAIL.QUEUE"); err == nil {
		t.Errorf("Expected error from PauseAddress on broker failure, got nil")
	}

	if err := client.ResumeAddress("FAIL.QUEUE"); err == nil {
		t.Errorf("Expected error from ResumeAddress on broker failure, got nil")
	}
}

func TestArtemisJolokiaClient_M2Operations_AddressLookupNotFoundFailsClosed(t *testing.T) {
	execCalled := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			// Return empty value -> Zero-Fake Policy must fail closed instead of fabricating a guessed MBean
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  map[string]interface{}{},
			})
			return
		}

		if req.Type == "exec" {
			execCalled = true
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  nil,
			})
			return
		}
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}
	client := NewArtemisJolokiaClient(cfg)

	err := client.PauseAddress("CUSTOM.ADDR")
	if err == nil {
		t.Fatalf("Expected error from PauseAddress when address MBean is not found, got nil")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("Expected 'not found' error, got %v", err)
	}
	if execCalled {
		t.Errorf("Zero-Fake violation: exec must NOT be invoked against a guessed MBean")
	}
}
