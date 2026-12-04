package activemq

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/xvlet/amqcli/config"
)

// TestStress_ArtemisJolokia_GetBrokerStats_Variations tests parsing of varied data types in GetBrokerStats.
func TestStress_ArtemisJolokia_GetBrokerStats_Variations(t *testing.T) {
	tests := []struct {
		name         string
		jsonPayload  map[string]interface{}
		expectNodeID string
		expectBroker string
		expectActive bool
	}{
		{
			name: "Standard String and Bool",
			jsonPayload: map[string]interface{}{
				"org.apache.activemq.artemis:broker=\"broker-a\"": map[string]interface{}{
					"NodeID": "uuid-1234",
					"Name":   "broker-a",
					"Active": true,
				},
			},
			expectNodeID: "uuid-1234",
			expectBroker: "broker-a",
			expectActive: true,
		},
		{
			name: "Standby Inactive Broker with bool false",
			jsonPayload: map[string]interface{}{
				"org.apache.activemq.artemis:broker=\"broker-standby\"": map[string]interface{}{
					"NodeID": "standby-uuid",
					"Name":   "broker-standby",
					"Active": false,
				},
			},
			expectNodeID: "standby-uuid",
			expectBroker: "broker-standby",
			expectActive: false,
		},
		{
			name: "Active as string 'false'",
			jsonPayload: map[string]interface{}{
				"org.apache.activemq.artemis:broker=\"broker-b\"": map[string]interface{}{
					"NodeID": "node-b",
					"Name":   "broker-b",
					"Active": "false",
				},
			},
			expectNodeID: "node-b",
			expectBroker: "broker-b",
			expectActive: false,
		},
		{
			name: "Active as int 0",
			jsonPayload: map[string]interface{}{
				"org.apache.activemq.artemis:broker=\"broker-c\"": map[string]interface{}{
					"NodeID": "node-c",
					"Name":   "broker-c",
					"Active": float64(0), // JSON numbers unmarshal as float64
				},
			},
			expectNodeID: "node-c",
			expectBroker: "broker-c",
			expectActive: false,
		},
		{
			name: "NodeID is non-string (int/null) - must not crash",
			jsonPayload: map[string]interface{}{
				"org.apache.activemq.artemis:broker=\"broker-d\"": map[string]interface{}{
					"NodeID": float64(9999),
					"Name":   nil,
					"Active": nil,
				},
			},
			expectNodeID: "", // type assertion fails gracefully
			expectBroker: "broker-d",
			expectActive: false, // Zero-Fake: absent/nil Active must NOT be fabricated as true
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				resp := map[string]interface{}{
					"value": tc.jsonPayload,
				}
				_ = json.NewEncoder(w).Encode(resp)
			}))
			defer server.Close()

			cfg := config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL}
			client := NewArtemisJolokiaClient(cfg)

			stats, err := client.GetBrokerStats()
			if err != nil {
				t.Fatalf("GetBrokerStats failed: %v", err)
			}
			if stats.NodeID != tc.expectNodeID {
				t.Errorf("Expected NodeID %q, got %q", tc.expectNodeID, stats.NodeID)
			}
			if stats.BrokerName != tc.expectBroker {
				t.Errorf("Expected BrokerName %q, got %q", tc.expectBroker, stats.BrokerName)
			}
			if stats.Active != tc.expectActive {
				t.Errorf("Expected Active %v, got %v", tc.expectActive, stats.Active)
			}
		})
	}
}

// TestStress_ArtemisJolokia_GetQueueDetail_Variations tests parsing varied types in GetQueueDetail.
func TestStress_ArtemisJolokia_GetQueueDetail_Variations(t *testing.T) {
	tests := []struct {
		name         string
		props        map[string]interface{}
		expectID     string
		expectPaused bool
		expectDeliv  int64
		expectExp    int64
		expectKilled int64
	}{
		{
			name: "Standard values with integer ID in JSON",
			props: map[string]interface{}{
				"ID":              float64(4567),
				"Paused":          true,
				"DeliveringCount": float64(12),
				"MessagesExpired": float64(34),
				"MessagesKilled":  float64(56),
			},
			expectID:     "4567",
			expectPaused: true,
			expectDeliv:  12,
			expectExp:    34,
			expectKilled: 56,
		},
		{
			name: "String ID and string Paused",
			props: map[string]interface{}{
				"ID":              "custom-string-id",
				"Paused":          "true",
				"DeliveringCount": "100",
				"MessagesExpired": "200",
				"MessagesKilled":  "300",
			},
			expectID:     "custom-string-id",
			expectPaused: true,
			expectDeliv:  100,
			expectExp:    200,
			expectKilled: 300,
		},
		{
			name: "Paused as int 0",
			props: map[string]interface{}{
				"ID":     "id-0",
				"Paused": float64(0),
			},
			expectID:     "id-0",
			expectPaused: false,
		},
		{
			name:         "Missing optional fields - zero values",
			props:        map[string]interface{}{},
			expectID:     "",
			expectPaused: false,
			expectDeliv:  0,
			expectExp:    0,
			expectKilled: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				resp := map[string]interface{}{
					"value": map[string]interface{}{
						"org.apache.activemq.artemis:broker=\"default\",component=addresses,address=\"TEST.Q\",subcomponent=queues,routing-type=\"anycast\",queue=\"TEST.Q\"": tc.props,
					},
				}
				_ = json.NewEncoder(w).Encode(resp)
			}))
			defer server.Close()

			cfg := config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL}
			client := NewArtemisJolokiaClient(cfg)

			qd, err := client.GetQueueDetail("TEST.Q")
			if err != nil {
				t.Fatalf("GetQueueDetail failed: %v", err)
			}
			if qd.ID != tc.expectID {
				t.Errorf("Expected ID %q, got %q", tc.expectID, qd.ID)
			}
			if qd.Paused != tc.expectPaused {
				t.Errorf("Expected Paused %v, got %v", tc.expectPaused, qd.Paused)
			}
			if qd.DeliveringCount != tc.expectDeliv {
				t.Errorf("Expected DeliveringCount %d, got %d", tc.expectDeliv, qd.DeliveringCount)
			}
			if qd.MessagesExpired != tc.expectExp {
				t.Errorf("Expected MessagesExpired %d, got %d", tc.expectExp, qd.MessagesExpired)
			}
			if qd.MessagesKilled != tc.expectKilled {
				t.Errorf("Expected MessagesKilled %d, got %d", tc.expectKilled, qd.MessagesKilled)
			}
		})
	}
}

// TestStress_ArtemisJolokia_ConcurrentAccess tests concurrent calls for race conditions.
func TestStress_ArtemisJolokia_ConcurrentAccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		resp := map[string]interface{}{
			"value": map[string]interface{}{
				"org.apache.activemq.artemis:broker=\"concurrent-broker\"": map[string]interface{}{
					"NodeID": "conc-uuid",
					"Name":   "concurrent-broker",
					"Active": true,
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL}
	client := NewArtemisJolokiaClient(cfg)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = client.GetBrokerStats()
		}()
	}
	wg.Wait()
}
