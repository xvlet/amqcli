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

// TestAdversarial_NonExistentQueueOperations verifies that Pause, Resume, and Reset
// on a non-existent queue fail closed at MBean lookup and never exec a guessed MBean.
func TestAdversarial_NonExistentQueueOperations(t *testing.T) {
	execCalled := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			// Jolokia returns empty value map when MBean pattern matches 0 queues
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  map[string]interface{}{},
			})
			return
		}

		if req.Type == "exec" {
			execCalled = true
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 404,
				"error":  "javax.management.InstanceNotFoundException: Queue MBean does not exist",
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

	// 1. PauseQueue on non-existent queue
	err := client.PauseQueue("NON_EXISTENT_QUEUE", "ANYCAST")
	if err == nil {
		t.Fatalf("Expected error pausing non-existent queue, got nil")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("Expected 'not found' in error, got: %v", err)
	}

	// 2. ResumeQueue on non-existent queue
	err = client.ResumeQueue("NON_EXISTENT_QUEUE", "ANYCAST")
	if err == nil {
		t.Fatalf("Expected error resuming non-existent queue, got nil")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("Expected 'not found' in error, got: %v", err)
	}

	// 3. ResetQueueMessageCounter on non-existent queue
	err = client.ResetQueueMessageCounter("NON_EXISTENT_QUEUE", "ANYCAST")
	if err == nil {
		t.Fatalf("Expected error resetting counter on non-existent queue, got nil")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("Expected 'not found' in error, got: %v", err)
	}

	if execCalled {
		t.Errorf("Zero-Fake violation: exec should not be called when queue MBean lookup returns empty")
	}
}

// TestAdversarial_NonExistentAddressOperations verifies that PauseAddress and ResumeAddress
// on a non-existent address fail closed at MBean lookup and never exec a guessed MBean.
func TestAdversarial_NonExistentAddressOperations(t *testing.T) {
	execCalled := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  map[string]interface{}{},
			})
			return
		}

		if req.Type == "exec" {
			execCalled = true
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 404,
				"error":  "javax.management.InstanceNotFoundException: Address MBean does not exist",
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

	// 1. PauseAddress on non-existent address
	err := client.PauseAddress("NON_EXISTENT_ADDR")
	if err == nil {
		t.Fatalf("Expected error pausing non-existent address, got nil")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("Expected 'not found' in error, got: %v", err)
	}

	// 2. ResumeAddress on non-existent address
	err = client.ResumeAddress("NON_EXISTENT_ADDR")
	if err == nil {
		t.Fatalf("Expected error resuming non-existent address, got nil")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("Expected 'not found' in error, got: %v", err)
	}

	if execCalled {
		t.Errorf("Zero-Fake violation: exec should not be called when address MBean lookup returns empty")
	}
}

// TestAdversarial_AlreadyPausedIdempotency verifies that pausing an already paused queue or address
// completes successfully if the broker treats pause() idempotently.
func TestAdversarial_AlreadyPausedIdempotency(t *testing.T) {
	type queueState struct {
		paused bool
	}
	queues := map[string]*queueState{
		"ALREADY.PAUSED.Q": {paused: true},
	}
	addresses := map[string]*queueState{
		"ALREADY.PAUSED.ADDR": {paused: true},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			if strings.Contains(req.Mbean, "ALREADY.PAUSED.Q") {
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status": 200,
					"value": map[string]interface{}{
						"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"ALREADY.PAUSED.Q\",queue=\"ALREADY.PAUSED.Q\",routing-type=\"anycast\",subcomponent=queues": map[string]interface{}{
							"Paused": queues["ALREADY.PAUSED.Q"].paused,
						},
					},
				})
				return
			}
			if strings.Contains(req.Mbean, "ALREADY.PAUSED.ADDR") {
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status": 200,
					"value": map[string]interface{}{
						"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"ALREADY.PAUSED.ADDR\"": map[string]interface{}{
							"Paused": addresses["ALREADY.PAUSED.ADDR"].paused,
						},
					},
				})
				return
			}
		}

		if req.Type == "exec" {
			if req.Operation == "pause()" {
				// Idempotent pause
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status": 200,
					"value":  nil,
				})
				return
			}
			if req.Operation == "resume()" {
				// Idempotent resume
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status": 200,
					"value":  nil,
				})
				return
			}
		}

		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}
	client := NewArtemisJolokiaClient(cfg)

	// Pause already paused queue - should succeed without error
	if err := client.PauseQueue("ALREADY.PAUSED.Q", "ANYCAST"); err != nil {
		t.Fatalf("Idempotent PauseQueue failed: %v", err)
	}

	// Pause again
	if err := client.PauseQueue("ALREADY.PAUSED.Q", "ANYCAST"); err != nil {
		t.Fatalf("Second PauseQueue failed: %v", err)
	}

	// Pause already paused address - should succeed without error
	if err := client.PauseAddress("ALREADY.PAUSED.ADDR"); err != nil {
		t.Fatalf("Idempotent PauseAddress failed: %v", err)
	}

	// Resume already unpaused
	if err := client.ResumeQueue("ALREADY.PAUSED.Q", "ANYCAST"); err != nil {
		t.Fatalf("ResumeQueue failed: %v", err)
	}
	if err := client.ResumeQueue("ALREADY.PAUSED.Q", "ANYCAST"); err != nil {
		t.Fatalf("Second ResumeQueue failed: %v", err)
	}
}

// TestAdversarial_SpecialCharacterAndBoundaryNames verifies handling of queues and addresses
// with unusual names (dots, slashes, spaces, colons) and fail-closed on empty name.
func TestAdversarial_SpecialCharacterAndBoundaryNames(t *testing.T) {
	specialNames := []string{
		"my.app.queue.v1",
		"finance/orders/ny",
		"queue with spaces",
		"addr::sub::queue",
		"hyphen-and_underscore",
	}

	capturedMBeans := make([]string, 0)
	var mu sync.Mutex

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			// Resolve real MBean for non-empty names; return empty for empty name ""
			if strings.Contains(req.Mbean, `queue=""`) || strings.Contains(req.Mbean, `address=""`) || strings.HasSuffix(req.Mbean, "queue=") || strings.HasSuffix(req.Mbean, "address=") {
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status": 200,
					"value":  map[string]interface{}{},
				})
				return
			}
			// Echo a concrete MBean matching the requested pattern
			concrete := strings.Replace(req.Mbean, "broker=*", `broker="b1"`, 1)
			concrete = strings.Replace(concrete, "address=*,", `address="resolved",`, 1)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value": map[string]interface{}{
					concrete: map[string]interface{}{},
				},
			})
			return
		}

		mu.Lock()
		if req.Type == "exec" {
			capturedMBeans = append(capturedMBeans, req.Mbean)
		}
		mu.Unlock()

		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value":  nil,
		})
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}
	client := NewArtemisJolokiaClient(cfg)

	for _, name := range specialNames {
		if err := client.PauseQueue(name, "ANYCAST"); err != nil {
			t.Errorf("PauseQueue failed for special name %q: %v", name, err)
		}
		if err := client.PauseAddress(name); err != nil {
			t.Errorf("PauseAddress failed for special name %q: %v", name, err)
		}
		if err := client.ResetQueueMessageCounter(name, "ANYCAST"); err != nil {
			t.Errorf("ResetQueueMessageCounter failed for special name %q: %v", name, err)
		}
	}

	// Empty name must fail closed without executing against guessed MBean
	if err := client.PauseQueue("", "ANYCAST"); err == nil {
		t.Errorf("Expected error for empty queue name in PauseQueue")
	}
	if err := client.PauseAddress(""); err == nil {
		t.Errorf("Expected error for empty address name in PauseAddress")
	}
	if err := client.ResetQueueMessageCounter("", "ANYCAST"); err == nil {
		t.Errorf("Expected error for empty queue name in ResetQueueMessageCounter")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(capturedMBeans) != len(specialNames)*3 {
		t.Errorf("Expected %d executed operations, got %d", len(specialNames)*3, len(capturedMBeans))
	}
}

// TestAdversarial_ConcurrentOperationalStress performs rapid concurrent Pause/Resume/Reset
// operations to check for race conditions, deadlock, or socket leak.
func TestAdversarial_ConcurrentOperationalStress(t *testing.T) {
	opCount := 0
	var mu sync.Mutex

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		mu.Lock()
		opCount++
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			w.WriteHeader(http.StatusOK)
			if strings.Contains(req.Mbean, "subcomponent=queues") {
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status": 200,
					"value": map[string]interface{}{
						`org.apache.activemq.artemis:broker="b1",component=addresses,address="CONCURRENT.QUEUE",subcomponent=queues,routing-type="anycast",queue="CONCURRENT.QUEUE"`: map[string]interface{}{},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value": map[string]interface{}{
					`org.apache.activemq.artemis:broker="b1",component=addresses,address="CONCURRENT.QUEUE"`: map[string]interface{}{},
				},
			})
			return
		}

		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value":  nil,
		})
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}
	client := NewArtemisJolokiaClient(cfg)

	concurrency := 40
	var wg sync.WaitGroup
	errCh := make(chan error, concurrency*5)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			qName := "CONCURRENT.QUEUE"

			if err := client.PauseQueue(qName, "ANYCAST"); err != nil {
				errCh <- err
			}
			if err := client.ResumeQueue(qName, "ANYCAST"); err != nil {
				errCh <- err
			}
			if err := client.ResetQueueMessageCounter(qName, "ANYCAST"); err != nil {
				errCh <- err
			}
			if err := client.PauseAddress(qName); err != nil {
				errCh <- err
			}
			if err := client.ResumeAddress(qName); err != nil {
				errCh <- err
			}
		}(i)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("Concurrent operation failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	// Each operation executes an MBean lookup (read) followed by an operation execution (exec),
	// totaling 2 HTTP requests per operation.
	expectedTotal := concurrency * 5 * 2
	if opCount != expectedTotal {
		t.Errorf("Expected %d total broker requests (lookup + exec), got %d", expectedTotal, opCount)
	}
}
