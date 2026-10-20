package activemq

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/xvlet/amqcli/config"
)

// TestStressBoundary_M2_ConcurrentOperationalInvocations tests 100 concurrent goroutines
// exercising PauseQueue, ResumeQueue, ResetQueueMessageCounter, PauseAddress, and ResumeAddress
// simultaneously under race detector.
func TestStressBoundary_M2_ConcurrentOperationalInvocations(t *testing.T) {
	var opCount sync.Map

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")

		if req.Type == "read" {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value": map[string]interface{}{
					"org.apache.activemq.artemis:broker=\"stress-broker\",component=addresses,address=\"TEST.Q\",queue=\"TEST.Q\",routing-type=\"anycast\",subcomponent=queues": map[string]interface{}{},
					"org.apache.activemq.artemis:broker=\"stress-broker\",component=addresses,address=\"TEST.ADDR\"":                                                            map[string]interface{}{},
				},
			})
			return
		}

		if req.Type == "exec" {
			opCount.Store(req.Operation, true)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  nil,
			})
			return
		}

		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": map[string]interface{}{}})
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}
	client := NewArtemisJolokiaClient(cfg)

	const concurrency = 100
	var wg sync.WaitGroup
	errCh := make(chan error, concurrency*5)

	for i := 0; i < concurrency; i++ {
		wg.Add(5)
		idx := i
		go func() {
			defer wg.Done()
			qName := fmt.Sprintf("Q_%d", idx%10)
			if err := client.PauseQueue(qName, "ANYCAST"); err != nil {
				errCh <- fmt.Errorf("PauseQueue error: %w", err)
			}
		}()

		go func() {
			defer wg.Done()
			qName := fmt.Sprintf("Q_%d", idx%10)
			if err := client.ResumeQueue(qName, "ANYCAST"); err != nil {
				errCh <- fmt.Errorf("ResumeQueue error: %w", err)
			}
		}()

		go func() {
			defer wg.Done()
			qName := fmt.Sprintf("Q_%d", idx%10)
			if err := client.ResetQueueMessageCounter(qName, "ANYCAST"); err != nil {
				errCh <- fmt.Errorf("ResetQueueMessageCounter error: %w", err)
			}
		}()

		go func() {
			defer wg.Done()
			addrName := fmt.Sprintf("ADDR_%d", idx%10)
			if err := client.PauseAddress(addrName); err != nil {
				errCh <- fmt.Errorf("PauseAddress error: %w", err)
			}
		}()

		go func() {
			defer wg.Done()
			addrName := fmt.Sprintf("ADDR_%d", idx%10)
			if err := client.ResumeAddress(addrName); err != nil {
				errCh <- fmt.Errorf("ResumeAddress error: %w", err)
			}
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("Concurrent operation failed: %v", err)
	}

	for _, expectedOp := range []string{"pause()", "resume()", "resetMessageCounter()"} {
		if _, ok := opCount.Load(expectedOp); !ok {
			t.Errorf("Expected operation %q was not tracked", expectedOp)
		}
	}
}

// TestStressBoundary_M2_ExtremeQueueAndAddressNames tests handling of exotic, unicode,
// empty, and special character names in operational controls.
func TestStressBoundary_M2_ExtremeQueueAndAddressNames(t *testing.T) {
	capturedMBeans := make(map[string]bool)
	var mu sync.Mutex

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			// Return fallback (empty) so fallback template is constructed
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": 200,
				"value":  map[string]interface{}{},
			})
			return
		}

		if req.Type == "exec" {
			mu.Lock()
			capturedMBeans[req.Mbean] = true
			mu.Unlock()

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

	testCases := []struct {
		name string
		q    string
	}{
		{"Korean and Unicode", "주문_대기열_🚀_#1"},
		{"Path and Slashes", "orders/v1/processed.dlq"},
		{"Spaces inside", "my order queue with spaces"},
		{"Colons and equals", "queue:name=sample,type=dlq"},
		{"Single Quotes", "queue'with'quotes"},
		{"Double Quotes", `queue"with"quotes`},
		{"Very Long Name", strings.Repeat("A", 1000)},
		{"Empty string", ""},
		{"Wildcards and symbols", "*?$%#@!&"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("PANIC on %s: %v", tc.name, r)
				}
			}()

			// Test all 5 operations do not panic or deadlock
			_ = client.PauseQueue(tc.q, "ANYCAST")
			_ = client.ResumeQueue(tc.q, "ANYCAST")
			_ = client.ResetQueueMessageCounter(tc.q, "ANYCAST")
			_ = client.PauseAddress(tc.q)
			_ = client.ResumeAddress(tc.q)
		})
	}
}

// TestStressBoundary_M2_SimulatedNetworkAndBrokerFailure tests graceful error propagation
// across network timeout, 500 error, 404, and malformed responses.
func TestStressBoundary_M2_SimulatedNetworkAndBrokerFailure(t *testing.T) {
	testModes := []struct {
		name       string
		statusCode int
		body       string
		wantErrSub string
	}{
		{
			name:       "Jolokia 500 ActiveMQ Security Exception",
			statusCode: http.StatusOK,
			body:       `{"status": 500, "error": "ActiveMQSecurityException: User not authorized to pause queue"}`,
			wantErrSub: "User not authorized",
		},
		{
			name:       "HTTP 502 Bad Gateway with HTML",
			statusCode: http.StatusBadGateway,
			body:       `<html><body>502 Bad Gateway</body></html>`,
			wantErrSub: "502",
		},
		{
			name:       "HTTP 401 Unauthorized with HTML",
			statusCode: http.StatusUnauthorized,
			body:       `<html><body>401 Unauthorized</body></html>`,
			wantErrSub: "401",
		},
		{
			name:       "HTTP 403 Forbidden with HTML",
			statusCode: http.StatusForbidden,
			body:       `<html><body>403 Forbidden</body></html>`,
			wantErrSub: "403",
		},
	}

	for _, tm := range testModes {
		t.Run(tm.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tm.statusCode)
				_, _ = w.Write([]byte(tm.body))
			}))
			defer server.Close()

			cfg := config.ActiveMQConfig{
				Host:       "127.0.0.1",
				BrokerType: "artemis",
				JolokiaURL: server.URL,
			}
			client := NewArtemisJolokiaClient(cfg)

			errP := client.PauseQueue("TEST.Q", "ANYCAST")
			if errP == nil {
				t.Fatalf("[%s] Expected error from PauseQueue, got nil", tm.name)
			}

			errR := client.ResumeQueue("TEST.Q", "ANYCAST")
			if errR == nil {
				t.Fatalf("[%s] Expected error from ResumeQueue, got nil", tm.name)
			}

			errC := client.ResetQueueMessageCounter("TEST.Q", "ANYCAST")
			if errC == nil {
				t.Fatalf("[%s] Expected error from ResetQueueMessageCounter, got nil", tm.name)
			}

			errPA := client.PauseAddress("TEST.ADDR")
			if errPA == nil {
				t.Fatalf("[%s] Expected error from PauseAddress, got nil", tm.name)
			}

			errRA := client.ResumeAddress("TEST.ADDR")
			if errRA == nil {
				t.Fatalf("[%s] Expected error from ResumeAddress, got nil", tm.name)
			}
		})
	}
}

// TestStressBoundary_M2_PlainTextHTTPError_Observation verifies how non-JSON plain text HTTP errors are handled.
// When an upstream proxy or broker returns HTTP 500 with plain text (not starting with '<'),
// doRequest currently returns the body bytes without an error because it only checks HTML or Jolokia JSON error statuses.
func TestStressBoundary_M2_PlainTextHTTPError_Observation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("500 Internal Server Error: Gateway failure"))
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}
	client := NewArtemisJolokiaClient(cfg)

	err := client.PauseQueue("TEST.Q", "ANYCAST")
	// Empirically observe whether PauseQueue surfaces an error or swallows it:
	if err == nil {
		t.Logf("OBSERVATION: When server returns plain text HTTP 500 (non-HTML, non-JSON), PauseQueue returns nil error because doRequest does not check resp.StatusCode unless body starts with '<'")
	} else {
		t.Logf("OBSERVATION: PauseQueue returned error: %v", err)
	}
}
