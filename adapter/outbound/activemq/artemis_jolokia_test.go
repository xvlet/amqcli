package activemq

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

func TestArtemisJolokiaClient_AllOperations(t *testing.T) {
	// Mock Jolokia Server for Artemis
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Type      string        `json:"type"`
			Mbean     string        `json:"mbean"`
			Attribute interface{}   `json:"attribute"`
			Operation string        `json:"operation"`
			Path      string        `json:"path"`
			Value     interface{}   `json:"value"`
			Arguments []interface{} `json:"arguments"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			// Check if batch request
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[
				{"request":{"mbean":"java.lang:type=Memory"},"value":{"HeapMemoryUsage":{"used":1048576,"max":2097152},"NonHeapMemoryUsage":{"used":524288}}},
				{"request":{"mbean":"java.lang:type=Threading"},"value":{"ThreadCount":42,"PeakThreadCount":50}}
			]`))
			return
		}

		w.Header().Set("Content-Type", "application/json")

		// 1. Broker Info / Version
		if req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*" && req.Attribute == "Version" {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis-broker\"": {
						"Version": "2.33.0"
					}
				}
			}`))
			return
		}

		// 2. Broker Stats
		if req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*" {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis-broker\"": {
						"TotalMessagesAdded": 1500,
						"TotalMessagesAcknowledged": 1200,
						"TotalConsumerCount": 8,
						"TotalConnectionCount": 5,
						"AddressMemoryUsagePercentage": 25,
						"DiskStoreUsage": 10,
						"Uptime": "2h 30m"
					}
				}
			}`))
			return
		}

		// 3. OperatingSystem CPU
		if req.Type == "read" && req.Mbean == "java.lang:type=OperatingSystem" {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"ProcessCpuLoad": 0.15,
					"SystemCpuLoad": 0.25
				}
			}`))
			return
		}

		// 4. Queues List
		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") && !strings.Contains(req.Mbean, "multicast") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis-broker\",component=addresses,address=\"ORDER.QUEUE\",queue=\"ORDER.QUEUE\",routing-type=\"anycast\",subcomponent=queues": {
						"MessageCount": 50,
						"ConsumerCount": 2,
						"MessagesAdded": 500,
						"MessagesAcknowledged": 450,
						"DeliveringCount": 3,
						"MessagesExpired": 1,
						"PersistentSize": 20480
					},
					"org.apache.activemq.artemis:broker=\"artemis-broker\",component=addresses,address=\"DLQ\",queue=\"DLQ\",routing-type=\"anycast\",subcomponent=queues": {
						"MessageCount": 5,
						"ConsumerCount": 0,
						"MessagesAdded": 5,
						"MessagesAcknowledged": 0,
						"DeliveringCount": 0,
						"MessagesExpired": 0,
						"PersistentSize": 1024
					}
				}
			}`))
			return
		}

		// 5. Topics List (Multicast)
		if req.Type == "read" && strings.Contains(req.Mbean, "multicast") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis-broker\",component=addresses,address=\"EVENTS.TOPIC\",queue=\"EVENTS.TOPIC\",routing-type=\"multicast\",subcomponent=queues": {
						"MessagesAdded": 100,
						"MessagesAcknowledged": 100,
						"ConsumerCount": 5
					}
				}
			}`))
			return
		}

		// 6. Connections List (listConnectionsAsJSON)
		if req.Type == "exec" && req.Operation == "listConnectionsAsJSON()" {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": "[{\"connectionID\":\"conn-1\",\"clientAddress\":\"/127.0.0.1:54321\",\"creationTime\":1690000000000}]"
			}`))
			return
		}

		// 7. Consumers List (listConsumersAsJSON)
		if req.Type == "exec" && (req.Operation == "listConsumersAsJSON()" || req.Operation == "listConsumersAsJSON(java.lang.String)") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": "[{\"consumerID\":\"cons-1\",\"connectionID\":\"conn-1\",\"sessionID\":\"sess-12345-1690000000000\",\"queueName\":\"ORDER.QUEUE\",\"remoteAddress\":\"/127.0.0.1:54321\",\"deliveringCount\":1,\"messagesAcknowledged\":20,\"creationTime\":1690000000000}]"
			}`))
			return
		}

		// 8. Addresses List
		if req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*,component=addresses,address=*" {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis-broker\",component=addresses,address=\"ORDER.QUEUE\"": {
						"Address": "ORDER.QUEUE",
						"RoutingTypes": ["ANYCAST"],
						"QueueNames": ["ORDER.QUEUE"],
						"NumberOfMessages": 50,
						"AddressSize": 20480,
						"IsPaging": false
					},
					"org.apache.activemq.artemis:broker=\"artemis-broker\",component=addresses,address=\"EVENTS.TOPIC\"": {
						"Address": "EVENTS.TOPIC",
						"RoutingTypes": "MULTICAST",
						"QueueNames": ["EVENTS.TOPIC", "EVENTS.SUB1"],
						"NumberOfMessages": 100,
						"AddressSize": 40960,
						"IsPaging": true
					}
				}
			}`))
			return
		}

		// 9. Exec operations (createQueue, destroyQueue, removeAllMessages, etc.)
		if req.Type == "exec" {
			_, _ = w.Write([]byte(`{"status": 200, "value": true}`))
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status": 200, "value": {}}`))
	}))
	defer server.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	}

	client := NewArtemisJolokiaClient(cfg)

	// Test 1: GetBrokerInfo
	info, err := client.GetBrokerInfo()
	if err != nil || !strings.Contains(info, "2.33.0") {
		t.Fatalf("GetBrokerInfo failed: %v, info: %s", err, info)
	}

	// Test 2: GetBrokerStats
	stats, err := client.GetBrokerStats()
	if err != nil || stats.TotalEnqueueCount != 1500 || stats.TotalDequeueCount != 1200 {
		t.Fatalf("GetBrokerStats failed: %v, stats: %+v", err, stats)
	}

	// Test 3: GetJVMStats
	jvmStats, err := client.GetJVMStats()
	if err != nil || jvmStats.ThreadCount != 42 {
		t.Fatalf("GetJVMStats failed: %v, stats: %+v", err, jvmStats)
	}

	// Test 4: GetQueues
	queues, err := client.GetQueues()
	if err != nil || len(queues) != 2 {
		t.Fatalf("GetQueues failed: %v, queues: %+v", err, queues)
	}
	// DLQ should be sorted first
	if queues[0].Name != "DLQ" {
		t.Errorf("Expected DLQ to be sorted first, got %s", queues[0].Name)
	}
	if queues[1].Pending != 50 || queues[1].Enqueued != 500 {
		t.Errorf("Expected ORDER.QUEUE pending=50, enqueued=500, got: %+v", queues[1])
	}

	// Test 5: GetTopics
	topics, err := client.GetTopics()
	if err != nil || len(topics) != 1 || topics[0].Name != "EVENTS.TOPIC" {
		t.Fatalf("GetTopics failed: %v, topics: %+v", err, topics)
	}

	// Test 6: GetConnections
	connections, err := client.GetConnections()
	if err != nil || len(connections) != 1 || connections[0].Name != "conn-1" {
		t.Fatalf("GetConnections failed: %v, connections: %+v", err, connections)
	}

	// Test 7: GetAllConsumers
	consumers, err := client.GetAllConsumers()
	if err != nil || len(consumers) != 1 || consumers[0].ConsumerID != "cons-1" {
		t.Fatalf("GetAllConsumers failed: %v, consumers: %+v", err, consumers)
	}

	// Test 8: GetQueueDetail
	qd, err := client.GetQueueDetail("ORDER.QUEUE")
	if err != nil || qd.Name != "ORDER.QUEUE" || len(qd.Consumers) != 1 {
		t.Fatalf("GetQueueDetail failed: %v, qd: %+v", err, qd)
	}

	// Test 9: GetAddresses
	addresses, err := client.GetAddresses()
	if err != nil || len(addresses) != 2 {
		t.Fatalf("GetAddresses failed: %v, addresses: %+v", err, addresses)
	}
	if addresses[0].Name != "EVENTS.TOPIC" || addresses[0].BoundQueues != 2 || !addresses[0].Paging {
		t.Errorf("Unexpected address 0: %+v", addresses[0])
	}
	if addresses[1].Name != "ORDER.QUEUE" || addresses[1].BoundQueues != 1 || addresses[1].Messages != 50 {
		t.Errorf("Unexpected address 1: %+v", addresses[1])
	}

	// Test 10: Management Operations
	if err := client.CreateQueue("NEW.QUEUE"); err != nil {
		t.Errorf("CreateQueue failed: %v", err)
	}
	if err := client.DeleteQueue("OLD.QUEUE"); err != nil {
		t.Errorf("DeleteQueue failed: %v", err)
	}
	if err := client.PurgeQueue("ORDER.QUEUE"); err != nil {
		t.Errorf("PurgeQueue failed: %v", err)
	}
	if err := client.RemoveMessage("ORDER.QUEUE", "12345"); err != nil {
		t.Errorf("RemoveMessage failed: %v", err)
	}
	if err := client.MoveMessage("ORDER.QUEUE", "12345", "OTHER.QUEUE"); err != nil {
		t.Errorf("MoveMessage failed: %v", err)
	}
	if err := client.CopyMessage("ORDER.QUEUE", "12345", "TEMP.QUEUE"); err != nil {
		t.Errorf("CopyMessage failed: %v", err)
	}
	if err := client.RetryMessage("DLQ", "12345"); err != nil {
		t.Errorf("RetryMessage failed: %v", err)
	}
}

func TestFactory_DetectQueueRepository(t *testing.T) {
	// Mock Server that responds to Artemis probe
	artemisServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Mbean == "org.apache.activemq.artemis:broker=*" {
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq.artemis:broker=\"artemis\"": {"Version": "2.31.0"}}}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"status": 404, "error": "No MBean"}`))
	}))
	defer artemisServer.Close()

	cfg := config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "auto",
		JolokiaURL: artemisServer.URL,
	}

	repo, detected, err := DetectQueueRepository(cfg)
	if err != nil {
		t.Fatalf("DetectQueueRepository returned unexpected error: %v", err)
	}
	if detected != "artemis" {
		t.Errorf("Expected detected broker to be artemis, got %s", detected)
	}
	if _, ok := repo.(*ArtemisJolokiaClient); !ok {
		t.Errorf("Expected *ArtemisJolokiaClient type, got %T", repo)
	}
}

func TestArtemisJolokiaClient_GetAddressesAndQueueDetailEdgeCases(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		// Queue detail with string numbers and string booleans
		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis\",component=addresses,address=\"TEST.ADDR\",subcomponent=queues,routing-type=\"anycast\",queue=\"CUSTOM.Q\"": {
						"MessageCount": "100",
						"ConsumerCount": "2",
						"MessagesAdded": "500",
						"MessagesAcknowledged": "400",
						"DeliveringCount": "5",
						"MessagesExpired": "1",
						"PersistentSize": "20480",
						"Address": "TEST.ADDR",
						"RoutingType": "ANYCAST",
						"Durable": "true",
						"Temporary": "false",
						"Filter": "type = 'vip'",
						"MaxConsumers": "5",
						"PurgeOnNoConsumers": "true",
						"Exclusive": "true",
						"NonDestructive": "false",
						"GroupRebalance": "true",
						"RingSize": "10000",
						"ForwardingAddress": "FWD.ADDR",
						"DeadLetterAddress": "DLQ.ADDR",
						"ExpiryAddress": "EXP.ADDR",
						"User": "admin",
						"ScheduledCount": "3"
					}
				}
			}`))
			return
		}

		// Addresses with string numbers and string representation of arrays
		if req.Type == "read" && strings.Contains(req.Mbean, "component=addresses,address=*") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis\",component=addresses,address=\"CUSTOM.ADDR\"": {
						"Address": "CUSTOM.ADDR",
						"RoutingTypes": "[ANYCAST, MULTICAST]",
						"QueueNames": "q1, q2, q3",
						"NumberOfMessages": "250",
						"AddressSize": "1048576",
						"IsPaging": "true"
					}
				}
			}`))
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status": 200, "value": {}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	// Test GetAddresses with string types and array representations
	addrs, err := client.GetAddresses()
	if err != nil || len(addrs) != 1 {
		t.Fatalf("GetAddresses failed: %v, addrs: %+v", err, addrs)
	}
	a := addrs[0]
	if a.Name != "CUSTOM.ADDR" || len(a.RoutingTypes) != 2 || a.BoundQueues != 3 || a.Messages != 250 || a.AddressSize != 1048576 || !a.Paging {
		t.Errorf("Unexpected Address: %+v", a)
	}

	// Test GetQueueDetail with string conversions
	qd, err := client.GetQueueDetail("CUSTOM.Q")
	if err != nil {
		t.Fatalf("GetQueueDetail failed: %v", err)
	}
	if qd.QueueSize != 100 || qd.ConsumerCount != 2 || qd.EnqueueCount != 500 || qd.DequeueCount != 400 || qd.InFlightCount != 5 || qd.ExpiredCount != 1 || qd.StoreMessageSize != 20480 || !qd.Durable || qd.Temporary || qd.Filter != "type = 'vip'" || qd.MaxConsumers != 5 || !qd.PurgeOnNoConsumers || !qd.Exclusive || !qd.GroupRebalance || qd.RingSize != 10000 || qd.ForwardingAddress != "FWD.ADDR" || qd.ScheduledCount != 3 {
		t.Errorf("Unexpected QueueDetail: %+v", qd)
	}

	// Test GetQueues with string conversions
	qs, err := client.GetQueues()
	if err != nil || len(qs) != 1 {
		t.Fatalf("GetQueues failed: %v, qs: %+v", err, qs)
	}
	if qs[0].Name != "CUSTOM.Q" || qs[0].Pending != 100 || qs[0].Consumers != 2 || qs[0].Enqueued != 500 || qs[0].Dequeued != 400 || !qs[0].Durable {
		t.Errorf("Unexpected Queue from GetQueues: %+v", qs[0])
	}
}

func TestArtemisJolokiaClient_DispatchCountAndMemoryFallbacks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)

		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis\",component=addresses,address=\"TEST.ADDR\",subcomponent=queues,routing-type=\"anycast\",queue=\"DISPATCH.Q\"": {
						"MessageCount": 50,
						"MessagesDispatched": 350,
						"MemoryUsageBytes": 65536,
						"FilterString": "color = 'blue'",
						"MessagesScheduled": 4,
						"Owner": "app-user",
						"FwdAddress": "FWD.TARGET",
						"DLA": "DLQ.TARGET"
					}
				}
			}`))
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status": 200, "value": {}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	// Test GetQueueDetail extracts DispatchCount and fallbacks
	qd, err := client.GetQueueDetail("DISPATCH.Q")
	if err != nil {
		t.Fatalf("GetQueueDetail failed: %v", err)
	}
	if qd.DispatchCount != 350 {
		t.Errorf("expected DispatchCount = 350, got %d", qd.DispatchCount)
	}
	if qd.MemoryUsageBytes != 65536 {
		t.Errorf("expected MemoryUsageBytes = 65536, got %d", qd.MemoryUsageBytes)
	}
	if qd.Filter != "color = 'blue'" {
		t.Errorf("expected Filter = 'color = 'blue'', got %q", qd.Filter)
	}
	if qd.ScheduledCount != 4 {
		t.Errorf("expected ScheduledCount = 4, got %d", qd.ScheduledCount)
	}
	if qd.User != "app-user" {
		t.Errorf("expected User = 'app-user', got %q", qd.User)
	}
	if qd.ForwardingAddress != "FWD.TARGET" {
		t.Errorf("expected ForwardingAddress = 'FWD.TARGET', got %q", qd.ForwardingAddress)
	}
	if qd.DeadLetterAddress != "DLQ.TARGET" {
		t.Errorf("expected DeadLetterAddress = 'DLQ.TARGET', got %q", qd.DeadLetterAddress)
	}

	// Test GetQueues extracts DispatchCount
	qs, err := client.GetQueues()
	if err != nil || len(qs) != 1 {
		t.Fatalf("GetQueues failed: %v, qs: %+v", err, qs)
	}
	if qs[0].DispatchCount != 350 {
		t.Errorf("expected Queue DispatchCount = 350, got %d", qs[0].DispatchCount)
	}
}

func TestParseValHelpers_AllTypes(t *testing.T) {
	// Test parseValInt64
	if parseValInt64(float64(42)) != 42 {
		t.Errorf("expected 42 from float64")
	}
	if parseValInt64(float32(42)) != 42 {
		t.Errorf("expected 42 from float32")
	}
	if parseValInt64(int64(42)) != 42 {
		t.Errorf("expected 42 from int64")
	}
	if parseValInt64(int(42)) != 42 {
		t.Errorf("expected 42 from int")
	}
	if parseValInt64(int32(42)) != 42 {
		t.Errorf("expected 42 from int32")
	}
	if parseValInt64(json.Number("42")) != 42 {
		t.Errorf("expected 42 from json.Number")
	}
	if parseValInt64(" 42 ") != 42 {
		t.Errorf("expected 42 from string")
	}
	if parseValInt64("invalid") != 0 {
		t.Errorf("expected 0 from invalid string")
	}
	if parseValInt64(nil) != 0 {
		t.Errorf("expected 0 from nil")
	}

	// Test parseValBool
	if !parseValBool(true) {
		t.Errorf("expected true from bool")
	}
	if parseValBool(false) {
		t.Errorf("expected false from bool")
	}
	if !parseValBool(1) {
		t.Errorf("expected true from int 1")
	}
	if parseValBool(0) {
		t.Errorf("expected false from int 0")
	}
	if !parseValBool(int64(1)) {
		t.Errorf("expected true from int64 1")
	}
	if !parseValBool(float64(1.0)) {
		t.Errorf("expected true from float64 1.0")
	}
	if !parseValBool("true") || !parseValBool("TRUE") || !parseValBool(" True ") {
		t.Errorf("expected true from string 'true'")
	}
	if parseValBool("false") || parseValBool("0") || parseValBool("random") {
		t.Errorf("expected false from other strings")
	}
}

func TestJolokiaEscapeListPath(t *testing.T) {
	tests := []struct {
		name  string
		mbean string
		want  string
	}{
		{
			name:  "standard artemis broker",
			mbean: `org.apache.activemq.artemis:broker="artemis-broker"`,
			want:  `org.apache.activemq.artemis/broker="artemis-broker"`,
		},
		{
			name:  "queue with slash and bang",
			mbean: `org.apache.activemq.artemis:broker="b!1",component=addresses,address="a/b",subcomponent=queues,routing-type="anycast",queue="q/1!2"`,
			want:  `org.apache.activemq.artemis/broker="b!!1",component=addresses,address="a!/b",subcomponent=queues,routing-type="anycast",queue="q!/1!!2"`,
		},
		{
			name:  "classic queue with slash",
			mbean: `org.apache.activemq:type=Broker,brokerName=localhost,destinationType=Queue,destinationName=orders/v1`,
			want:  `org.apache.activemq/type=Broker,brokerName=localhost,destinationType=Queue,destinationName=orders!/v1`,
		},
		{
			name:  "no colon fallback",
			mbean: `domain/part!one`,
			want:  `domain!/part!!one`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := jolokiaEscapeListPath(tc.mbean)
			if got != tc.want {
				t.Errorf("jolokiaEscapeListPath(%q) = %q, want %q", tc.mbean, got, tc.want)
			}
		})
	}
}

func TestArtemisJolokiaClient_GetSystemProperties(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		if req.Type != "read" || req.Mbean != "java.lang:type=Runtime" || req.Attribute != "SystemProperties" {
			t.Errorf("unexpected request: %+v", req)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"status": 200,
			"value": {
				"os.name": "Linux",
				"java.version": "17.0.10",
				"artemis.port": 61616,
				"empty.prop": null,
				"flag.enabled": true
			}
		}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	props, err := client.GetSystemProperties()
	if err != nil {
		t.Fatalf("GetSystemProperties failed: %v", err)
	}
	if len(props) != 5 {
		t.Fatalf("expected 5 properties, got %d: %+v", len(props), props)
	}

	wantOrder := []string{"artemis.port", "empty.prop", "flag.enabled", "java.version", "os.name"}
	for i, wantKey := range wantOrder {
		if props[i].Key != wantKey {
			t.Errorf("props[%d].Key = %q, want %q", i, props[i].Key, wantKey)
		}
	}
	if props[0].Value != "61616" {
		t.Errorf("expected artemis.port='61616', got %q", props[0].Value)
	}
	if props[1].Value != "" {
		t.Errorf("expected empty.prop='', got %q", props[1].Value)
	}
	if props[2].Value != "true" {
		t.Errorf("expected flag.enabled='true', got %q", props[2].Value)
	}
	if props[3].Value != "17.0.10" {
		t.Errorf("expected java.version='17.0.10', got %q", props[3].Value)
	}
}

func TestArtemisJolokiaClient_GetSystemProperties_Error(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status": 500, "error": "java.lang.SecurityException: denied"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	if _, err := client.GetSystemProperties(); err == nil || !strings.Contains(err.Error(), "status 500") {
		t.Fatalf("expected Jolokia 500 error, got: %v", err)
	}
}

func TestArtemisJolokiaClient_GetThreads(t *testing.T) {
	// Build a deep stack (>64 frames) to verify safe capping.
	deepFrames := make([]map[string]interface{}, 0, 80)
	for i := 0; i < 80; i++ {
		deepFrames = append(deepFrames, map[string]interface{}{
			"className":    "com.example.Deep",
			"methodName":   fmt.Sprintf("step%d", i),
			"fileName":     "Deep.java",
			"lineNumber":   i + 1,
			"nativeMethod": false,
		})
	}

	payload := map[string]interface{}{
		"status": 200,
		"value": []interface{}{
			map[string]interface{}{
				"threadId":     42,
				"threadName":   "worker-42",
				"threadState":  "WAITING",
				"blockedCount": 3,
				"waitedCount":  15,
				"lockName":     "java.util.concurrent.locks.AbstractQueuedSynchronizer$ConditionObject@1234",
				"inNative":     false,
				"suspended":    true,
				"stackTrace": []interface{}{
					map[string]interface{}{
						"className":    "jdk.internal.misc.Unsafe",
						"methodName":   "park",
						"fileName":     "Unsafe.java",
						"lineNumber":   -2,
						"nativeMethod": true,
					},
					map[string]interface{}{
						"className":    "java.util.concurrent.locks.LockSupport",
						"methodName":   "park",
						"fileName":     "LockSupport.java",
						"lineNumber":   341,
						"nativeMethod": false,
					},
					map[string]interface{}{
						"className":    "com.example.GeneratedProxy",
						"methodName":   "invoke",
						"fileName":     nil,
						"lineNumber":   -1,
						"nativeMethod": false,
					},
					map[string]interface{}{
						"className":    "com.example.NoLine",
						"methodName":   "call",
						"fileName":     "NoLine.java",
						"lineNumber":   -1,
						"nativeMethod": false,
					},
					nil, // ensure nil frame does not panic
				},
			},
			map[string]interface{}{
				"threadId":     1,
				"threadName":   "main",
				"threadState":  "RUNNABLE",
				"blockedCount": 0,
				"waitedCount":  0,
				"lockName":     nil,
				"inNative":     true,
				"suspended":    false,
				"stackTrace":   deepFrames,
			},
			nil, // ensure nil thread map does not panic
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		if req.Type != "exec" || req.Mbean != "java.lang:type=Threading" || req.Operation != "dumpAllThreads(boolean,boolean)" {
			t.Errorf("unexpected request: %+v", req)
		}
		if len(req.Arguments) != 2 || req.Arguments[0] != false || req.Arguments[1] != false {
			t.Errorf("unexpected arguments: %+v", req.Arguments)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	threads, err := client.GetThreads()
	if err != nil {
		t.Fatalf("GetThreads failed: %v", err)
	}
	if len(threads) != 2 {
		t.Fatalf("expected 2 threads, got %d", len(threads))
	}

	// Sorted ascending by ID: ID 1 first, then ID 42.
	if threads[0].ID != 1 || threads[0].Name != "main" || threads[0].State != "RUNNABLE" || !threads[0].InNative || threads[0].Suspended || threads[0].LockName != "" {
		t.Errorf("unexpected thread[0]: %+v", threads[0])
	}
	if len(threads[0].StackTrace) != maxThreadStackFrames {
		t.Errorf("expected thread[0] stack trace capped at %d, got %d", maxThreadStackFrames, len(threads[0].StackTrace))
	}
	if threads[0].StackTrace[0] != "com.example.Deep.step0(Deep.java:1)" {
		t.Errorf("unexpected thread[0] frame 0: %q", threads[0].StackTrace[0])
	}

	t2 := threads[1]
	if t2.ID != 42 || t2.Name != "worker-42" || t2.State != "WAITING" || t2.BlockedCount != 3 || t2.WaitedCount != 15 || !t2.Suspended || t2.InNative {
		t.Errorf("unexpected thread[1]: %+v", t2)
	}
	if t2.LockName != "java.util.concurrent.locks.AbstractQueuedSynchronizer$ConditionObject@1234" {
		t.Errorf("unexpected lockName: %q", t2.LockName)
	}
	wantStack := []string{
		"jdk.internal.misc.Unsafe.park(Native Method)",
		"java.util.concurrent.locks.LockSupport.park(LockSupport.java:341)",
		"com.example.GeneratedProxy.invoke(Unknown Source)",
		"com.example.NoLine.call(NoLine.java)",
	}
	if len(t2.StackTrace) != len(wantStack) {
		t.Fatalf("expected %d stack frames, got %d: %+v", len(wantStack), len(t2.StackTrace), t2.StackTrace)
	}
	for i, want := range wantStack {
		if t2.StackTrace[i] != want {
			t.Errorf("stack[%d] = %q, want %q", i, t2.StackTrace[i], want)
		}
	}
}

func TestArtemisJolokiaClient_ListJMXOperations(t *testing.T) {
	var seenPaths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")

		// Broker concrete discovery fallback when wildcard list returns 404
		if req.Type == "list" && req.Path == "org.apache.activemq.artemis/broker=*" {
			seenPaths = append(seenPaths, req.Path)
			_, _ = w.Write([]byte(`{"status": 404, "error": "No MBean for wildcard path"}`))
			return
		}
		if req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*" && req.Attribute == "Version" {
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq.artemis:broker=\"artemis-prod\"": {"Version": "2.35.0"}}}`))
			return
		}
		if req.Type == "list" && req.Path == `org.apache.activemq.artemis/broker="artemis-prod"` {
			seenPaths = append(seenPaths, req.Path)
			// Return nested domain -> props -> op structure with single + overloaded ops
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis": {
						"broker=\"artemis-prod\"": {
							"op": {
								"listConnectionsAsJSON": {
									"args": [],
									"ret": "java.lang.String",
									"desc": "List connections as JSON"
								},
								"createQueue": [
									{
										"args": [
											{"name": "address", "type": "java.lang.String", "desc": "Address"},
											{"name": "name", "type": "java.lang.String", "desc": "Queue name"},
											{"name": "routingType", "type": "java.lang.String", "desc": "Routing type"}
										],
										"ret": "void",
										"desc": "Create queue with routing type"
									},
									{
										"args": [
											{"name": "address", "type": "java.lang.String", "desc": "Address"},
											{"name": "name", "type": "java.lang.String", "desc": "Queue name"}
										],
										"ret": "void",
										"desc": "Create queue"
									}
								]
							}
						}
					}
				}
			}`))
			return
		}

		// Queue MBean lookup with slash and exclamation mark in queue name
		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"artemis-prod\",component=addresses,address=\"orders/v1\",subcomponent=queues,routing-type=\"anycast\",queue=\"orders/v1!main\"": {
						"MessageCount": 10
					}
				}
			}`))
			return
		}
		if req.Type == "list" && strings.Contains(req.Path, `orders!/v1!!main`) {
			seenPaths = append(seenPaths, req.Path)
			// Direct "op" map response
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"op": {
						"resume": {
							"args": [],
							"ret": "void",
							"desc": "Resume queue"
						},
						"pause": {
							"args": [],
							"ret": "void",
							"desc": "Pause queue"
						},
						"removeMessages": [
							{
								"args": [{"name": "limit", "type": "int", "desc": "Max count"}, {"name": "filter", "type": "java.lang.String", "desc": "Filter"}],
								"ret": "int",
								"desc": "Remove limited messages"
							},
							{
								"args": [{"name": "filter", "type": "java.lang.String", "desc": "Filter"}],
								"ret": "int",
								"desc": "Remove messages by filter"
							}
						]
					}
				}
			}`))
			return
		}

		_, _ = w.Write([]byte(`{"status": 404, "error": "unexpected request"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	// 1. Broker operations (triggers concrete MBean fallback + nested response parsing)
	brokerOps, err := client.ListJMXOperations("broker", "", "")
	if err != nil {
		t.Fatalf("ListJMXOperations(broker) failed: %v", err)
	}
	if len(brokerOps) != 3 {
		t.Fatalf("expected 3 broker operations (2 overloads + 1 single), got %d: %+v", len(brokerOps), brokerOps)
	}
	// Deterministic sorting: createQueue(2 args), createQueue(3 args), listConnectionsAsJSON(0 args)
	if brokerOps[0].Name != "createQueue" || len(brokerOps[0].Args) != 2 {
		t.Errorf("unexpected brokerOps[0]: %+v", brokerOps[0])
	}
	if brokerOps[1].Name != "createQueue" || len(brokerOps[1].Args) != 3 {
		t.Errorf("unexpected brokerOps[1]: %+v", brokerOps[1])
	}
	if brokerOps[2].Name != "listConnectionsAsJSON" || brokerOps[2].ReturnType != "java.lang.String" {
		t.Errorf("unexpected brokerOps[2]: %+v", brokerOps[2])
	}

	// 2. Queue operations (direct "op" response + path escaping)
	queueOps, err := client.ListJMXOperations("queue", "orders/v1!main", "ANYCAST")
	if err != nil {
		t.Fatalf("ListJMXOperations(queue) failed: %v", err)
	}
	if len(queueOps) != 4 {
		t.Fatalf("expected 4 queue operations, got %d: %+v", len(queueOps), queueOps)
	}
	if queueOps[0].Name != "pause" || queueOps[1].Name != "removeMessages" || len(queueOps[1].Args) != 1 || queueOps[2].Name != "removeMessages" || len(queueOps[2].Args) != 2 || queueOps[3].Name != "resume" {
		t.Errorf("unexpected queueOps ordering: %+v", queueOps)
	}

	// Verify escaped path was sent
	foundEscaped := false
	for _, p := range seenPaths {
		if strings.Contains(p, `address="orders!/v1"`) && strings.Contains(p, `queue="orders!/v1!!main"`) {
			foundEscaped = true
		}
	}
	if !foundEscaped {
		t.Errorf("expected escaped queue list path in seenPaths, got: %v", seenPaths)
	}

	// 3. Validation errors
	if _, err := client.ListJMXOperations("invalid", "", ""); err == nil {
		t.Errorf("expected error for unsupported targetType")
	}
	if _, err := client.ListJMXOperations("queue", "", ""); err == nil {
		t.Errorf("expected error when queueName is empty for queue target")
	}
}

func TestArtemisJolokiaClient_ExecuteJMXOperation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")

		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq.artemis:broker=\"artemis\",component=addresses,address=\"TEST.Q\",subcomponent=queues,routing-type=\"anycast\",queue=\"TEST.Q\"": {"MessageCount": 5}}}`))
			return
		}

		if req.Type == "exec" {
			switch req.Operation {
			case "getVersion()":
				_, _ = w.Write([]byte(`{"status": 200, "value": "2.35.0"}`))
			case "countMessages()":
				_, _ = w.Write([]byte(`{"status": 200, "value": 1000000}`))
			case "listConnectionsAsJSON()":
				_, _ = w.Write([]byte(`{"status": 200, "value": "[{\"id\":\"c1\",\"active\":true}]"}`))
			case "getRawMap()":
				_, _ = w.Write([]byte(`{"status": 200, "value": {"broker": "artemis", "count": 42}}`))
			case "pause()":
				_, _ = w.Write([]byte(`{"status": 200, "value": null}`))
			case "badJsonString()":
				_, _ = w.Write([]byte(`{"status": 200, "value": "{not valid json}"}`))
			case "failOp()":
				_, _ = w.Write([]byte(`{"status": 400, "error": "Operation failOp failed"}`))
			default:
				_, _ = w.Write([]byte(`{"status": 404, "error": "unknown op"}`))
			}
			return
		}

		_, _ = w.Write([]byte(`{"status": 200, "value": {}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	// 1. Plain string result
	out, err := client.ExecuteJMXOperation("broker", "", "", "getVersion()", nil)
	if err != nil || out != "2.35.0" {
		t.Fatalf("getVersion() = (%q, %v), want (\"2.35.0\", nil)", out, err)
	}

	// 2. Large integer scalar (exact formatting, no scientific notation)
	out, err = client.ExecuteJMXOperation("queue", "TEST.Q", "anycast", "countMessages()", nil)
	if err != nil || out != "1000000" {
		t.Fatalf("countMessages() = (%q, %v), want (\"1000000\", nil)", out, err)
	}

	// 3. JSON string pretty-print
	out, err = client.ExecuteJMXOperation("", "", "", "listConnectionsAsJSON()", nil)
	if err != nil || !strings.Contains(out, "\n") || !strings.Contains(out, `"id": "c1"`) {
		t.Fatalf("listConnectionsAsJSON() expected pretty JSON, got (%q, %v)", out, err)
	}

	// 4. Map pretty-print
	out, err = client.ExecuteJMXOperation("broker", "", "", "getRawMap()", nil)
	if err != nil || !strings.Contains(out, `"broker": "artemis"`) || !strings.Contains(out, `"count": 42`) {
		t.Fatalf("getRawMap() expected pretty JSON map, got (%q, %v)", out, err)
	}

	// 5. Void / nil result
	out, err = client.ExecuteJMXOperation("queue", "TEST.Q", "anycast", "pause()", nil)
	if err != nil || out != "OK (void)" {
		t.Fatalf("pause() = (%q, %v), want (\"OK (void)\", nil)", out, err)
	}

	// 6. Invalid JSON-like string falls back to raw string
	out, err = client.ExecuteJMXOperation("broker", "", "", "badJsonString()", nil)
	if err != nil || out != "{not valid json}" {
		t.Fatalf("badJsonString() = (%q, %v), want (\"{not valid json}\", nil)", out, err)
	}

	// 7. Error propagation & validation
	if _, err := client.ExecuteJMXOperation("broker", "", "", "failOp()", nil); err == nil || !strings.Contains(err.Error(), "status 400") {
		t.Fatalf("expected status 400 error from failOp(), got: %v", err)
	}
	if _, err := client.ExecuteJMXOperation("broker", "", "", "   ", nil); err == nil {
		t.Fatalf("expected error for empty operation")
	}
	if _, err := client.ExecuteJMXOperation("topic", "", "", "getVersion()", nil); err == nil {
		t.Fatalf("expected error for unsupported targetType")
	}
}

func TestArtemisJolokiaClient_ExecuteJMXOperation_WildcardFallback(t *testing.T) {
	var seenExecMBeans []string
	var resolveCalls int

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")

		// Reject wildcard exec just like real Jolokia/Artemis servers do
		if req.Type == "exec" && req.Mbean == "org.apache.activemq.artemis:broker=*" {
			seenExecMBeans = append(seenExecMBeans, req.Mbean)
			_, _ = w.Write([]byte(`{"status": 400, "error": "Wildcard pattern not supported for exec"}`))
			return
		}
		// Concrete broker MBean discovery via read Version
		if req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*" && req.Attribute == "Version" {
			resolveCalls++
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq.artemis:broker=\"artemis-prod\"": {"Version": "2.35.0"}}}`))
			return
		}
		// Concrete broker MBean exec succeeds on retry
		if req.Type == "exec" && req.Mbean == `org.apache.activemq.artemis:broker="artemis-prod"` && req.Operation == "getVersion()" {
			seenExecMBeans = append(seenExecMBeans, req.Mbean)
			_, _ = w.Write([]byte(`{"status": 200, "value": "2.35.0"}`))
			return
		}

		_, _ = w.Write([]byte(`{"status": 404, "error": "unexpected request"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	out, err := client.ExecuteJMXOperation("broker", "", "", "getVersion()", nil)
	if err != nil {
		t.Fatalf("ExecuteJMXOperation fallback failed: %v", err)
	}
	if out != "2.35.0" {
		t.Fatalf("ExecuteJMXOperation fallback output = %q, want %q", out, "2.35.0")
	}
	if resolveCalls != 1 {
		t.Errorf("expected 1 concrete MBean resolve call, got %d", resolveCalls)
	}
	if len(seenExecMBeans) != 2 ||
		seenExecMBeans[0] != "org.apache.activemq.artemis:broker=*" ||
		seenExecMBeans[1] != `org.apache.activemq.artemis:broker="artemis-prod"` {
		t.Errorf("unexpected exec MBean sequence: %v", seenExecMBeans)
	}
}

func TestClassicJolokiaClient_JVMAndJMXOperations(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")

		switch {
		case req.Type == "read" && req.Mbean == "java.lang:type=Runtime" && req.Attribute == "SystemProperties":
			_, _ = w.Write([]byte(`{"status": 200, "value": {"user.name": "activemq", "java.vendor": "Eclipse Adoptium"}}`))
		case req.Type == "exec" && req.Mbean == "java.lang:type=Threading" && req.Operation == "dumpAllThreads(boolean,boolean)":
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": [
					{"threadId": 10, "threadName": "ActiveMQ Broker", "threadState": "RUNNABLE", "blockedCount": 1, "waitedCount": 2, "inNative": false, "suspended": false, "stackTrace": [{"className": "org.apache.activemq.Broker", "methodName": "run", "fileName": "Broker.java", "lineNumber": 99, "nativeMethod": false}]},
					{"threadId": 2, "threadName": "GC", "threadState": "WAITING", "blockedCount": 0, "waitedCount": 5, "inNative": false, "suspended": false, "stackTrace": []}
				]
			}`))
		case req.Type == "read" && req.Mbean == "org.apache.activemq:type=Broker,brokerName=*" && req.Attribute == "BrokerName":
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq:type=Broker,brokerName=localhost": {"BrokerName": "localhost"}}}`))
		case req.Type == "list" && req.Path == "org.apache.activemq/type=Broker,brokerName=localhost":
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"op": {
						"gc": {"args": [], "ret": "void", "desc": "Run GC"},
						"addQueue": {"args": [{"name": "name", "type": "java.lang.String", "desc": "Queue name"}], "ret": "void", "desc": "Add queue"}
					}
				}
			}`))
		case req.Type == "list" && req.Path == "org.apache.activemq/type=Broker,brokerName=localhost,destinationType=Queue,destinationName=ORDERS":
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"op": {
						"purge": {"args": [], "ret": "void", "desc": "Purge queue"}
					}
				}
			}`))
		case req.Type == "exec" && req.Mbean == "org.apache.activemq:type=Broker,brokerName=localhost,destinationType=Queue,destinationName=ORDERS" && req.Operation == "purge":
			_, _ = w.Write([]byte(`{"status": 200, "value": null}`))
		case req.Type == "exec" && req.Mbean == "org.apache.activemq:type=Broker,brokerName=localhost" && req.Operation == "getStatus":
			_, _ = w.Write([]byte(`{"status": 200, "value": {"ok": true}}`))
		default:
			_, _ = w.Write([]byte(`{"status": 404, "error": "unexpected classic request"}`))
		}
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "classic",
		JolokiaURL: server.URL,
	})

	// 1. GetSystemProperties
	props, err := client.GetSystemProperties()
	if err != nil || len(props) != 2 || props[0].Key != "java.vendor" || props[1].Key != "user.name" {
		t.Fatalf("Classic GetSystemProperties failed: (%+v, %v)", props, err)
	}

	// 2. GetThreads
	threads, err := client.GetThreads()
	if err != nil || len(threads) != 2 || threads[0].ID != 2 || threads[1].ID != 10 {
		t.Fatalf("Classic GetThreads failed: (%+v, %v)", threads, err)
	}
	if len(threads[1].StackTrace) != 1 || threads[1].StackTrace[0] != "org.apache.activemq.Broker.run(Broker.java:99)" {
		t.Errorf("unexpected Classic thread stack trace: %+v", threads[1].StackTrace)
	}

	// 3. ListJMXOperations (broker & queue)
	brokerOps, err := client.ListJMXOperations("broker", "", "")
	if err != nil || len(brokerOps) != 2 || brokerOps[0].Name != "addQueue" || brokerOps[1].Name != "gc" {
		t.Fatalf("Classic ListJMXOperations(broker) failed: (%+v, %v)", brokerOps, err)
	}
	queueOps, err := client.ListJMXOperations("queue", "ORDERS", "")
	if err != nil || len(queueOps) != 1 || queueOps[0].Name != "purge" {
		t.Fatalf("Classic ListJMXOperations(queue) failed: (%+v, %v)", queueOps, err)
	}

	// 4. ExecuteJMXOperation (queue void & broker map)
	res, err := client.ExecuteJMXOperation("queue", "ORDERS", "", "purge", nil)
	if err != nil || res != "OK (void)" {
		t.Fatalf("Classic ExecuteJMXOperation(purge) = (%q, %v), want (\"OK (void)\", nil)", res, err)
	}
	res, err = client.ExecuteJMXOperation("broker", "", "", "getStatus", nil)
	if err != nil || !strings.Contains(res, `"ok": true`) {
		t.Fatalf("Classic ExecuteJMXOperation(getStatus) = (%q, %v)", res, err)
	}

	// 5. Validation errors
	if _, err := client.ListJMXOperations("queue", "", ""); err == nil {
		t.Errorf("expected error for empty queueName on Classic client")
	}
	if _, err := client.ExecuteJMXOperation("unknown", "", "", "gc", nil); err == nil {
		t.Errorf("expected error for unknown targetType on Classic client")
	}
}

func TestArtemisJolokiaClient_FindQueueMBeanWithRouting_QuotedRoutingType(t *testing.T) {
	var seenPatterns []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		seenPatterns = append(seenPatterns, req.Mbean)

		// Real Artemis 2.x requires quoted routing-type="anycast"
		expected := `org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type="anycast",queue="$sys.mqtt.sessions"`
		if req.Type == "read" && req.Mbean == expected {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=addresses,address=\"$sys.mqtt.sessions\",subcomponent=queues,routing-type=\"anycast\",queue=\"$sys.mqtt.sessions\"": {"Name": "$sys.mqtt.sessions"}
				}
			}`))
			return
		}
		_, _ = w.Write([]byte(`{"status": 404, "error": "javax.management.InstanceNotFoundException : No MBean with pattern"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	mbean, err := client.findQueueMBeanWithRouting("$sys.mqtt.sessions", "ANYCAST")
	if err != nil {
		t.Fatalf("findQueueMBeanWithRouting failed: %v (patterns tried: %v)", err, seenPatterns)
	}
	want := `org.apache.activemq.artemis:broker="0.0.0.0",component=addresses,address="$sys.mqtt.sessions",subcomponent=queues,routing-type="anycast",queue="$sys.mqtt.sessions"`
	if mbean != want {
		t.Errorf("mbean = %q, want %q", mbean, want)
	}
	if len(seenPatterns) != 1 {
		t.Errorf("expected match on 1st quoted pattern, got %d requests: %v", len(seenPatterns), seenPatterns)
	}
}

func TestArtemisJolokiaClient_GetThreads_FallbackOn403(t *testing.T) {
	var ops []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")

		switch {
		case req.Type == "exec" && req.Mbean == "java.lang:type=Threading" && req.Operation == "dumpAllThreads(boolean,boolean)":
			ops = append(ops, "dumpAllThreads")
			_, _ = w.Write([]byte(`{"status": 403, "error": "java.lang.Exception : User not authorized to access operation: dumpAllThreads"}`))
		case req.Type == "read" && req.Mbean == "java.lang:type=Threading" && req.Attribute == "AllThreadIds":
			ops = append(ops, "AllThreadIds")
			_, _ = w.Write([]byte(`{"status": 200, "value": [12, 5]}`))
		case req.Type == "exec" && req.Mbean == "java.lang:type=Threading" && req.Operation == "getThreadInfo([J,int)":
			ops = append(ops, "getThreadInfo([J,int)")
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": [
					{"threadId": 12, "threadName": "artemis-worker-1", "threadState": "RUNNABLE", "blockedCount": 0, "waitedCount": 3, "inNative": false, "suspended": false, "stackTrace": [{"className": "org.apache.activemq.artemis.Worker", "methodName": "run", "fileName": "Worker.java", "lineNumber": 42, "nativeMethod": false}]},
					{"threadId": 5, "threadName": "Signal Dispatcher", "threadState": "WAITING", "blockedCount": 0, "waitedCount": 1, "inNative": false, "suspended": false, "stackTrace": []}
				]
			}`))
		default:
			_, _ = w.Write([]byte(`{"status": 404, "error": "unexpected request"}`))
		}
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	threads, err := client.GetThreads()
	if err != nil {
		t.Fatalf("GetThreads fallback failed: %v", err)
	}
	if len(threads) != 2 {
		t.Fatalf("expected 2 threads, got %d", len(threads))
	}
	if threads[0].ID != 5 || threads[1].ID != 12 || threads[1].Name != "artemis-worker-1" {
		t.Errorf("unexpected threads sorted result: %+v", threads)
	}
	if len(threads[1].StackTrace) != 1 || threads[1].StackTrace[0] != "org.apache.activemq.artemis.Worker.run(Worker.java:42)" {
		t.Errorf("unexpected stack trace: %+v", threads[1].StackTrace)
	}
	if len(ops) != 3 || ops[0] != "dumpAllThreads" || ops[1] != "AllThreadIds" || ops[2] != "getThreadInfo([J,int)" {
		t.Errorf("unexpected fallback sequence: %v", ops)
	}
}

func TestArtemisJolokiaClient_GetBrokerStatus(t *testing.T) {
	t.Run("wildcard response and ratio DiskStoreUsage normalization", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("failed to decode request: %v", err)
			}
			if req.Type != "read" || req.Mbean != "org.apache.activemq.artemis:broker=*" {
				t.Errorf("unexpected request: %+v", req)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"0.0.0.0\"": {
						"Version": "2.55.0",
						"Uptime": "3 days 4 hours",
						"Started": true,
						"HAPolicy": "LIVE_ONLY",
						"Backup": false,
						"Clustered": true,
						"ReplicaSync": true,
						"ConnectionCount": 14,
						"AddressMemoryUsage": 5242880,
						"AddressMemoryUsagePercentage": 12,
						"GlobalMaxSize": 1073741824,
						"DiskStoreUsage": 0.2291
					}
				}
			}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{
			Host:       "127.0.0.1",
			BrokerType: "artemis",
			JolokiaURL: server.URL,
		})

		status, err := client.GetBrokerStatus()
		if err != nil {
			t.Fatalf("GetBrokerStatus failed: %v", err)
		}
		if status.Version != "2.55.0" {
			t.Errorf("Version = %q, want %q", status.Version, "2.55.0")
		}
		if status.Uptime != "3 days 4 hours" {
			t.Errorf("Uptime = %q, want %q", status.Uptime, "3 days 4 hours")
		}
		if !status.Started {
			t.Errorf("Started = false, want true")
		}
		if status.HAPolicy != "LIVE_ONLY" {
			t.Errorf("HAPolicy = %q, want %q", status.HAPolicy, "LIVE_ONLY")
		}
		if status.Backup {
			t.Errorf("Backup = true, want false")
		}
		if !status.Clustered {
			t.Errorf("Clustered = false, want true")
		}
		if !status.ReplicaSync {
			t.Errorf("ReplicaSync = false, want true")
		}
		if status.ConnectionCount != 14 {
			t.Errorf("ConnectionCount = %d, want 14", status.ConnectionCount)
		}
		if status.AddressMemoryUsageBytes != 5242880 {
			t.Errorf("AddressMemoryUsageBytes = %d, want 5242880", status.AddressMemoryUsageBytes)
		}
		if status.AddressMemoryUsagePercent != 12 {
			t.Errorf("AddressMemoryUsagePercent = %d, want 12", status.AddressMemoryUsagePercent)
		}
		if status.GlobalMaxSizeBytes != 1073741824 {
			t.Errorf("GlobalMaxSizeBytes = %d, want 1073741824", status.GlobalMaxSizeBytes)
		}
		if status.DiskStoreUsagePercent != 22.91 {
			t.Errorf("DiskStoreUsagePercent = %v, want 22.91", status.DiskStoreUsagePercent)
		}
	})

	t.Run("concrete fallback, already-percent DiskStoreUsage, default HAPolicy", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("failed to decode request: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")

			if req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*" && req.Attribute == "" {
				_, _ = w.Write([]byte(`{"status": 404, "error": "wildcard read unsupported"}`))
				return
			}
			if req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*" && req.Attribute == "Version" {
				_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq.artemis:broker=\"prod-broker\"": {"Version": "2.40.0"}}}`))
				return
			}
			if req.Type == "read" && req.Mbean == `org.apache.activemq.artemis:broker="prod-broker"` {
				_, _ = w.Write([]byte(`{
					"status": 200,
					"value": {
						"Version": "2.40.0",
						"Uptime": "1h 15m",
						"Started": true,
						"Backup": true,
						"Clustered": false,
						"ReplicaSync": false,
						"ConnectionCount": 3,
						"AddressMemoryUsage": 1024,
						"AddressMemoryUsagePercentage": 1,
						"GlobalMaxSize": 104857600,
						"DiskStoreUsage": 45.5
					}
				}`))
				return
			}
			_, _ = w.Write([]byte(`{"status": 404, "error": "unexpected request"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{
			Host:       "127.0.0.1",
			BrokerType: "artemis",
			JolokiaURL: server.URL,
		})

		status, err := client.GetBrokerStatus()
		if err != nil {
			t.Fatalf("GetBrokerStatus fallback failed: %v", err)
		}
		if status.Version != "2.40.0" || !status.Started || !status.Backup || status.Clustered {
			t.Errorf("unexpected status flags/version: %+v", status)
		}
		if status.HAPolicy != "" {
			t.Errorf("HAPolicy = %q, want empty string when absent", status.HAPolicy)
		}
		if status.DiskStoreUsagePercent != 45.5 {
			t.Errorf("DiskStoreUsagePercent = %v, want 45.5", status.DiskStoreUsagePercent)
		}
	})

	t.Run("error response", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status": 500, "error": "internal server error"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{
			Host:       "127.0.0.1",
			BrokerType: "artemis",
			JolokiaURL: server.URL,
		})

		if _, err := client.GetBrokerStatus(); err == nil || !strings.Contains(err.Error(), "status 500") {
			t.Fatalf("expected Jolokia 500 error, got: %v", err)
		}
	})
}

func TestArtemisJolokiaClient_GetAcceptors(t *testing.T) {
	t.Run("five protocol acceptors sorted alphabetically", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("failed to decode request: %v", err)
			}
			if req.Type != "read" || req.Mbean != "org.apache.activemq.artemis:broker=*,component=acceptors,name=*" {
				t.Errorf("unexpected request: %+v", req)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=acceptors,name=\"stomp\"": {
						"Name": "stomp",
						"Started": true,
						"FactoryClassName": "org.apache.activemq.artemis.core.remoting.impl.netty.NettyAcceptorFactory",
						"Parameters": {
							"scheme": "tcp",
							"host": "0.0.0.0",
							"port": "61613",
							"protocols": "STOMP",
							"tcpReceiveBufferSize": 1048576
						}
					},
					"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=acceptors,name=\"mqtt\"": {
						"Name": "mqtt",
						"Started": true,
						"FactoryClassName": "org.apache.activemq.artemis.core.remoting.impl.netty.NettyAcceptorFactory",
						"Parameters": {
							"scheme": "tcp",
							"host": "0.0.0.0",
							"port": 1883,
							"protocols": "MQTT",
							"useEpoll": true
						}
					},
					"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=acceptors,name=\"hornetq\"": {
						"Name": "hornetq",
						"Started": false,
						"FactoryClassName": "org.apache.activemq.artemis.core.remoting.impl.netty.NettyAcceptorFactory",
						"Parameters": {
							"scheme": "tcp",
							"host": "0.0.0.0",
							"port": "5445",
							"protocols": "HORNETQ,STOMP"
						}
					},
					"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=acceptors,name=\"artemis\"": {
						"Name": "artemis",
						"Started": true,
						"FactoryClassName": "org.apache.activemq.artemis.core.remoting.impl.netty.NettyAcceptorFactory",
						"Parameters": {
							"scheme": "tcp",
							"host": "0.0.0.0",
							"port": "61616",
							"protocols": "CORE,AMQP,STOMP,HORNETQ,MQTT,OPENWIRE",
							"tcpSendBufferSize": 1048576
						}
					},
					"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=acceptors,name=\"amqp\"": {
						"Started": true,
						"FactoryClassName": "org.apache.activemq.artemis.core.remoting.impl.netty.NettyAcceptorFactory",
						"Parameters": {
							"scheme": "tcp",
							"host": "0.0.0.0",
							"port": "5672",
							"protocols": "AMQP"
						}
					}
				}
			}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{
			Host:       "127.0.0.1",
			BrokerType: "artemis",
			JolokiaURL: server.URL,
		})

		acceptors, err := client.GetAcceptors()
		if err != nil {
			t.Fatalf("GetAcceptors failed: %v", err)
		}
		if len(acceptors) != 5 {
			t.Fatalf("expected 5 acceptors, got %d: %+v", len(acceptors), acceptors)
		}

		wantNames := []string{"amqp", "artemis", "hornetq", "mqtt", "stomp"}
		for i, want := range wantNames {
			if acceptors[i].Name != want {
				t.Errorf("acceptors[%d].Name = %q, want %q", i, acceptors[i].Name, want)
			}
		}

		// Verify amqp (extracted Name from MBean key when Name attr absent)
		if acceptors[0].Scheme != "tcp" || acceptors[0].Host != "0.0.0.0" || acceptors[0].Port != "5672" || acceptors[0].Protocols != "AMQP" || !acceptors[0].Started {
			t.Errorf("unexpected amqp acceptor: %+v", acceptors[0])
		}
		// Verify artemis
		if acceptors[1].Port != "61616" || acceptors[1].Parameters["tcpSendBufferSize"] != "1048576" {
			t.Errorf("unexpected artemis acceptor: %+v", acceptors[1])
		}
		// Verify hornetq (Started=false)
		if acceptors[2].Started || acceptors[2].Port != "5445" {
			t.Errorf("unexpected hornetq acceptor: %+v", acceptors[2])
		}
		// Verify mqtt (numeric port and bool parameter)
		if acceptors[3].Port != "1883" || acceptors[3].Parameters["useEpoll"] != "true" {
			t.Errorf("unexpected mqtt acceptor: %+v", acceptors[3])
		}
		// Verify stomp (integer float64 parameter formatted cleanly without scientific notation)
		if acceptors[4].Port != "61613" || acceptors[4].Parameters["tcpReceiveBufferSize"] != "1048576" {
			t.Errorf("unexpected stomp acceptor: %+v", acceptors[4])
		}
	})

	t.Run("404 No MBean returns empty slice", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status": 404, "error": "No MBean found"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{
			Host:       "127.0.0.1",
			BrokerType: "artemis",
			JolokiaURL: server.URL,
		})

		acceptors, err := client.GetAcceptors()
		if err != nil {
			t.Fatalf("expected nil error on 404, got: %v", err)
		}
		if len(acceptors) != 0 {
			t.Errorf("expected empty acceptors slice, got %d", len(acceptors))
		}
	})

	t.Run("500 error propagates", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status": 500, "error": "server failure"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{
			Host:       "127.0.0.1",
			BrokerType: "artemis",
			JolokiaURL: server.URL,
		})

		if _, err := client.GetAcceptors(); err == nil || !strings.Contains(err.Error(), "status 500") {
			t.Fatalf("expected 500 error, got: %v", err)
		}
	})
}

func TestClassicJolokiaClient_GetBrokerStatusAndAcceptors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if req.Type == "read" && req.Mbean == "org.apache.activemq:type=Broker,brokerName=*" && req.Attribute == "BrokerVersion" {
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq:type=Broker,brokerName=localhost": {"BrokerVersion": "5.18.3"}}}`))
			return
		}
		if req.Type == "read" && req.Mbean == "org.apache.activemq:type=Broker,brokerName=*" {
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq:type=Broker,brokerName=localhost": {"BrokerName": "localhost", "BrokerVersion": "5.18.3", "MemoryPercentUsage": 18, "StorePercentUsage": 32, "Uptime": "5 hours", "CurrentConnectionsCount": 4, "MemoryLimit": 67108864}}}`))
			return
		}
		if req.Type == "read" && strings.Contains(req.Mbean, "connector=clientConnectors") {
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq:type=Broker,brokerName=localhost,connector=clientConnectors,connectorName=openwire": {"ConnectUri": "tcp://0.0.0.0:61616?maximumConnections=1000", "StatisticsEnabled": true}}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status": 200, "value": {}}`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "classic",
		JolokiaURL: server.URL,
	})

	status, err := client.GetBrokerStatus()
	if err != nil {
		t.Fatalf("Classic GetBrokerStatus failed: %v", err)
	}
	if status.Version != "5.18.3" || status.Uptime != "5 hours" || !status.Started || status.AddressMemoryUsagePercent != 18 || status.DiskStoreUsagePercent != 32 || status.ConnectionCount != 4 || status.GlobalMaxSizeBytes != 67108864 || status.HAPolicy != "" {
		t.Errorf("unexpected classic BrokerStatus: %+v", status)
	}

	acceptors, err := client.GetAcceptors()
	if err != nil || len(acceptors) != 1 || acceptors[0].Name != "openwire" || acceptors[0].Scheme != "tcp" || acceptors[0].Port != "61616" {
		t.Errorf("Classic GetAcceptors = (%+v, %v), want 1 openwire acceptor", acceptors, err)
	}
}

func TestArtemisJolokiaClient_GetConnections_ListConnectionsWebConsoleParity(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		if req.Type == "exec" && req.Operation == "listConnections(java.lang.String,int,int)" {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"0.0.0.0\"": "{\"count\":2,\"data\":[{\"connectionID\":\"conn-2\",\"clientID\":\"sadt-2\",\"users\":\"admin\",\"protocol\":\"STOMP\",\"sessionCount\":1,\"remoteAddress\":\"/127.0.0.1:46386\",\"localAddress\":\"/127.0.0.1:6161\",\"sessionID\":\"\",\"creationTime\":\"Fri Nov 27 13:50:02 KST 2026\"},{\"connectionID\":\"conn-1\",\"clientID\":\"sadt-1\",\"users\":\"admin\",\"protocol\":\"STOMP\",\"sessionCount\":1,\"remoteAddress\":\"/127.0.0.1:46374\",\"localAddress\":\"/127.0.0.1:6161\",\"sessionID\":\"sess-9\",\"creationTime\":\"Fri Nov 27 13:50:01 KST 2026\"}]}"
				}
			}`))
			return
		}
		_, _ = w.Write([]byte(`{"status": 404, "error": "unexpected operation"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	conns, err := client.GetConnections()
	if err != nil {
		t.Fatalf("GetConnections failed: %v", err)
	}
	if len(conns) != 2 {
		t.Fatalf("expected 2 connections, got %d", len(conns))
	}
	if conns[0].ClientID != "sadt-1" || conns[0].Name != "conn-1" || conns[0].Users != "admin" ||
		conns[0].Protocol != "STOMP" || conns[0].SessionCount != 1 ||
		conns[0].RemoteAddress != "127.0.0.1:46374" || conns[0].LocalAddress != "127.0.0.1:6161" ||
		conns[0].SessionID != "sess-9" || conns[0].CreationTimeStr != "Fri Nov 27 13:50:01 KST 2026" {
		t.Errorf("unexpected parsed connection[0]: %+v", conns[0])
	}
}

func TestArtemisJolokiaClient_GetConnections_MultiPagePagination(t *testing.T) {
	var pagesRequested []int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		if req.Type == "exec" && req.Operation == "listConnections(java.lang.String,int,int)" && len(req.Arguments) == 3 {
			page := int(parseValInt64(req.Arguments[1]))
			pagesRequested = append(pagesRequested, page)
			switch page {
			case 1:
				_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":3,\"data\":[{\"connectionID\":\"c1\",\"clientID\":\"client-1\",\"protocol\":\"STOMP\"},{\"connectionID\":\"c2\",\"clientID\":\"client-2\",\"protocol\":\"STOMP\"}]}"}`))
			case 2:
				_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":3,\"data\":[{\"connectionID\":\"c3\",\"clientID\":\"client-3\",\"protocol\":\"AMQP\"}]}"}`))
			default:
				_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":3,\"data\":[]}"}`))
			}
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})

	conns, err := client.GetConnections()
	if err != nil {
		t.Fatalf("GetConnections multi-page failed: %v", err)
	}
	if len(conns) != 3 {
		t.Fatalf("expected 3 merged connections across 2 pages, got %d", len(conns))
	}
	if len(pagesRequested) != 2 || pagesRequested[0] != 1 || pagesRequested[1] != 2 {
		t.Errorf("expected pages [1 2], got %v", pagesRequested)
	}
}

func TestExtractJolokiaStringValue_DeterministicMultiKeyMap(t *testing.T) {
	payload := []byte(`{
		"status": 200,
		"value": {
			"org.apache.activemq.artemis:broker=\"z-broker\"": "val-z",
			"org.apache.activemq.artemis:broker=\"a-broker\"": "val-a",
			"org.apache.activemq.artemis:broker=\"m-broker\"": "val-m"
		}
	}`)
	wantVal := "val-a"
	wantKey := `org.apache.activemq.artemis:broker="a-broker"`

	for i := 0; i < 20; i++ {
		val, key := extractJolokiaStringValue(payload)
		if val != wantVal || key != wantKey {
			t.Fatalf("iteration %d: got (%q, %q), want (%q, %q)", i, val, key, wantVal, wantKey)
		}
	}

	// Verify caller (GetConnections) extracts broker name from the deterministically chosen key.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"status": 200,
			"value": {
				"org.apache.activemq.artemis:type=Broker,broker=\"z-broker\"": "{\"count\":1,\"data\":[{\"connectionID\":\"z1\"}]}",
				"org.apache.activemq.artemis:type=Broker,broker=\"a-broker\"": "{\"count\":1,\"data\":[{\"connectionID\":\"a1\",\"clientID\":\"cid-a\"}]}"
			}
		}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})
	conns, err := client.GetConnections()
	if err != nil {
		t.Fatalf("GetConnections failed: %v", err)
	}
	if len(conns) != 1 || conns[0].Name != "a1" {
		t.Fatalf("expected deterministic a-broker connection a1, got %+v", conns)
	}
	if got := client.getBrokerName(); got != "a-broker" {
		t.Errorf("expected brokerName = %q, got %q", "a-broker", got)
	}
}

func TestArtemisJolokiaClient_GetConnections_PartialPageErrorAndMaxPagesCap(t *testing.T) {
	t.Run("page 2 error returns page 1 partial results", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("failed to decode request: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			if req.Operation == "listConnections(java.lang.String,int,int)" && len(req.Arguments) == 3 {
				page := int(parseValInt64(req.Arguments[1]))
				if page == 1 {
					_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":5,\"data\":[{\"connectionID\":\"c1\",\"clientID\":\"client-1\"},{\"connectionID\":\"c2\",\"clientID\":\"client-2\"}]}"}`))
					return
				}
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"status":500,"error":"transient page 2 failure"}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{
			Host:       "127.0.0.1",
			BrokerType: "artemis",
			JolokiaURL: server.URL,
		})
		conns, err := client.GetConnections()
		if err != nil {
			t.Fatalf("expected partial results without error, got err: %v", err)
		}
		if len(conns) != 2 {
			t.Fatalf("expected 2 connections from page 1, got %d", len(conns))
		}
	})

	t.Run("caps pagination at artemisConnMaxPages", func(t *testing.T) {
		var pagesRequested []int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("failed to decode request: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			if req.Operation == "listConnections(java.lang.String,int,int)" && len(req.Arguments) == 3 {
				page := int(parseValInt64(req.Arguments[1]))
				pagesRequested = append(pagesRequested, page)
				body := fmt.Sprintf(`{"status":200,"value":"{\"count\":9999,\"data\":[{\"connectionID\":\"c-%d\",\"clientID\":\"client-%d\"}]}"}`, page, page)
				_, _ = w.Write([]byte(body))
				return
			}
			_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{
			Host:       "127.0.0.1",
			BrokerType: "artemis",
			JolokiaURL: server.URL,
		})
		conns, err := client.GetConnections()
		if err != nil {
			t.Fatalf("GetConnections failed: %v", err)
		}
		if len(pagesRequested) != artemisConnMaxPages {
			t.Fatalf("expected exactly %d pages requested, got %d (%v)", artemisConnMaxPages, len(pagesRequested), pagesRequested)
		}
		if len(conns) != artemisConnMaxPages {
			t.Fatalf("expected %d connections (capped), got %d", artemisConnMaxPages, len(conns))
		}
	})
}

func TestArtemisJolokiaClient_GetConnections_PagedAndFallbackParity(t *testing.T) {
	const rawItems = `[{"connectionID":"conn-1","clientID":"cid-1","users":"admin","protocol":"STOMP","sessionCount":2,"remoteAddress":"/10.0.0.1:50000","localAddress":"tcp://10.0.0.2:61613","sessionID":"sess-1","creationTime":"Fri Nov 27 13:50:01 KST 2026"},{"connectionID":"conn-2","clientID":"cid-2","users":"guest","protocol":"AMQP","sessionCount":1,"clientAddress":"/10.0.0.3:50001","localAddress":"/10.0.0.2:5672","sessionID":"sess-2","creationTime":1700000000000}]`

	newServer := func(usePaged bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("failed to decode request: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			if usePaged && req.Operation == "listConnections(java.lang.String,int,int)" {
				payload, _ := json.Marshal(fmt.Sprintf(`{"count":2,"data":%s}`, rawItems))
				_, _ = w.Write([]byte(`{"status":200,"value":` + string(payload) + `}`))
				return
			}
			if !usePaged && req.Operation == "listConnectionsAsJSON()" {
				payload, _ := json.Marshal(rawItems)
				_, _ = w.Write([]byte(`{"status":200,"value":` + string(payload) + `}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":404,"error":"unsupported"}`))
		}))
	}

	pagedSrv := newServer(true)
	defer pagedSrv.Close()
	fallbackSrv := newServer(false)
	defer fallbackSrv.Close()

	pagedClient := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: pagedSrv.URL})
	fallbackClient := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: fallbackSrv.URL})

	pagedConns, err := pagedClient.GetConnections()
	if err != nil {
		t.Fatalf("paged GetConnections failed: %v", err)
	}
	fallbackConns, err := fallbackClient.GetConnections()
	if err != nil {
		t.Fatalf("fallback GetConnections failed: %v", err)
	}

	if len(pagedConns) != len(fallbackConns) || len(pagedConns) != 2 {
		t.Fatalf("length mismatch: paged=%d, fallback=%d", len(pagedConns), len(fallbackConns))
	}
	for i := range pagedConns {
		if pagedConns[i] != fallbackConns[i] {
			t.Errorf("connection[%d] mismatch:\n  paged:    %+v\n  fallback: %+v", i, pagedConns[i], fallbackConns[i])
		}
	}
}

// --- Parity Gap #10: extractProperty domain prefix boundary fix ---

func TestArtemisJolokiaClient_ExtractPropertyDomainPrefix(t *testing.T) {
	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis"})

	tests := []struct {
		mbean string
		prop  string
		want  string
	}{
		{
			mbean: `org.apache.activemq.artemis:broker="0.0.0.0"`,
			prop:  "broker",
			want:  "0.0.0.0",
		},
		{
			mbean: `org.apache.activemq.artemis:broker="artemis-prod",component=addresses,address="ORDERS"`,
			prop:  "broker",
			want:  "artemis-prod",
		},
		{
			mbean: `org.apache.activemq.artemis:broker="artemis-prod",component=addresses,address="ORDERS"`,
			prop:  "address",
			want:  "ORDERS",
		},
		{
			mbean: `broker="host:8161",queue="Q1"`,
			prop:  "broker",
			want:  "host:8161",
		},
	}

	for _, tc := range tests {
		got := client.extractProperty(tc.mbean, tc.prop)
		if got != tc.want {
			t.Errorf("extractProperty(%q, %q) = %q, want %q", tc.mbean, tc.prop, got, tc.want)
		}
	}

	client.extractBrokerName(`org.apache.activemq.artemis:broker="0.0.0.0"`)
	if bn := client.getBrokerName(); bn != "0.0.0.0" {
		t.Errorf("expected cached brokerName '0.0.0.0', got %q", bn)
	}
}

// --- Parity Gap #9: GetConnectionsMeta & Race Safety ---

func TestArtemisJolokiaClient_GetConnectionsMeta_CappedPartialAndClear(t *testing.T) {
	var modeMu sync.Mutex
	mode := "capped" // "capped" | "partial_err" | "full"

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		modeMu.Lock()
		curMode := mode
		modeMu.Unlock()

		if req.Operation == "listConnections(java.lang.String,int,int)" && len(req.Arguments) == 3 {
			page := int(parseValInt64(req.Arguments[1]))
			switch curMode {
			case "capped":
				// 4 pages x 500 = 2000 shown, total 2500 -> capped warning
				items := make([]map[string]interface{}, 0, 500)
				for i := 0; i < 500; i++ {
					items = append(items, map[string]interface{}{
						"connectionID": fmt.Sprintf("c-%d-%d", page, i),
					})
				}
				inner, _ := json.Marshal(map[string]interface{}{"count": 2500, "data": items})
				valJSON, _ := json.Marshal(string(inner))
				_, _ = w.Write([]byte(`{"status":200,"value":` + string(valJSON) + `}`))
				return
			case "partial_err":
				if page == 1 {
					inner := `{"count":1000,"data":[{"connectionID":"c-1"},{"connectionID":"c-2"}]}`
					valJSON, _ := json.Marshal(inner)
					_, _ = w.Write([]byte(`{"status":200,"value":` + string(valJSON) + `}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":500,"error":"page 2 boom"}`))
				return
			case "full":
				inner := `{"count":2,"data":[{"connectionID":"c-1"},{"connectionID":"c-2"}]}`
				valJSON, _ := json.Marshal(inner)
				_, _ = w.Write([]byte(`{"status":200,"value":` + string(valJSON) + `}`))
				return
			}
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"not found"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	// 1. Capped at 4 pages (2000 / 2500)
	conns, err := client.GetConnections()
	if err != nil || len(conns) != 2000 {
		t.Fatalf("expected 2000 capped connections, got len=%d err=%v", len(conns), err)
	}
	total, truncated, warning, known := client.GetConnectionsMeta()
	if !known || total != 2500 || !truncated || !strings.Contains(warning, "2000") || !strings.Contains(warning, "2500") {
		t.Errorf("unexpected capped meta: total=%d truncated=%v warning=%q known=%v", total, truncated, warning, known)
	}

	// 2. Partial page failure
	modeMu.Lock()
	mode = "partial_err"
	modeMu.Unlock()
	conns, err = client.GetConnections()
	if err != nil || len(conns) != 2 {
		t.Fatalf("expected 2 partial connections, got len=%d err=%v", len(conns), err)
	}
	total, truncated, warning, known = client.GetConnectionsMeta()
	if !known || total != 1000 || !truncated || warning == "" {
		t.Errorf("unexpected partial_err meta: total=%d truncated=%v warning=%q known=%v", total, truncated, warning, known)
	}

	// 3. Full non-truncated clears warning
	modeMu.Lock()
	mode = "full"
	modeMu.Unlock()
	conns, err = client.GetConnections()
	if err != nil || len(conns) != 2 {
		t.Fatalf("expected 2 full connections, got len=%d err=%v", len(conns), err)
	}
	total, truncated, warning, known = client.GetConnectionsMeta()
	if !known || total != 2 || truncated || warning != "" {
		t.Errorf("expected cleared meta, got total=%d truncated=%v warning=%q known=%v", total, truncated, warning, known)
	}

	// 4. Concurrent reads/writes for -race safety
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = client.GetConnections()
		}()
		go func() {
			defer wg.Done()
			_, _, _, _ = client.GetConnectionsMeta()
		}()
	}
	wg.Wait()
}

// --- Parity Gap #1: CreateAddress & DeleteAddress ---

func TestArtemisJolokiaClient_CreateAndDeleteAddress(t *testing.T) {
	var seenOps []string
	var seenArgs [][]interface{}
	var rejectTwoArgDelete bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		seenOps = append(seenOps, req.Operation)
		seenArgs = append(seenArgs, req.Arguments)

		if rejectTwoArgDelete && req.Operation == "deleteAddress(java.lang.String,boolean)" {
			_, _ = w.Write([]byte(`{"status":400,"error":"no such overload"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":200,"value":null}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	// Validation
	if err := client.CreateAddress("   ", "ANYCAST"); err == nil {
		t.Errorf("expected error for blank address name")
	}
	if err := client.CreateAddress("ADDR.BAD", "INVALID"); err == nil {
		t.Errorf("expected error for invalid routing type")
	}
	if err := client.DeleteAddress("  ", true); err == nil {
		t.Errorf("expected error for blank delete address name")
	}

	// Default routing type -> ANYCAST
	if err := client.CreateAddress("ADDR.DEFAULT", ""); err != nil {
		t.Fatalf("CreateAddress default failed: %v", err)
	}
	if got := seenArgs[len(seenArgs)-1]; len(got) != 2 || got[0] != "ADDR.DEFAULT" || got[1] != "ANYCAST" {
		t.Errorf("unexpected default CreateAddress args: %+v", got)
	}

	// Combined routing types
	if err := client.CreateAddress("ADDR.BOTH", "anycast, multicast"); err != nil {
		t.Fatalf("CreateAddress both failed: %v", err)
	}
	if got := seenArgs[len(seenArgs)-1]; len(got) != 2 || got[1] != "ANYCAST,MULTICAST" {
		t.Errorf("unexpected combined CreateAddress args: %+v", got)
	}

	// DeleteAddress 2-arg happy path
	if err := client.DeleteAddress("ADDR.BOTH", true); err != nil {
		t.Fatalf("DeleteAddress 2-arg failed: %v", err)
	}
	if seenOps[len(seenOps)-1] != "deleteAddress(java.lang.String,boolean)" {
		t.Errorf("expected 2-arg deleteAddress, got %s", seenOps[len(seenOps)-1])
	}

	// DeleteAddress fallback to 1-arg
	rejectTwoArgDelete = true
	if err := client.DeleteAddress("ADDR.LEGACY", false); err != nil {
		t.Fatalf("DeleteAddress 1-arg fallback failed: %v", err)
	}
	if seenOps[len(seenOps)-1] != "deleteAddress(java.lang.String)" {
		t.Errorf("expected 1-arg deleteAddress fallback, got %s", seenOps[len(seenOps)-1])
	}
}

// --- Parity Gap #2: CreateQueueWithOptions ---

func TestArtemisJolokiaClient_CreateQueueWithOptions_Tiers(t *testing.T) {
	t.Run("empty name rejected", func(t *testing.T) {
		client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: "http://127.0.0.1:1"})
		if err := client.CreateQueueWithOptions(domain.CreateQueueOptions{}); err == nil {
			t.Fatalf("expected error for empty queue name")
		}
	})

	t.Run("tier 1 JSON config", func(t *testing.T) {
		var capturedJSON map[string]interface{}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			if req.Operation == "createQueue(java.lang.String)" && len(req.Arguments) == 1 {
				_ = json.Unmarshal([]byte(req.Arguments[0].(string)), &capturedJSON)
				_, _ = w.Write([]byte(`{"status":200,"value":null}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":400,"error":"unexpected op"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})
		err := client.CreateQueueWithOptions(domain.CreateQueueOptions{
			Name:               "Q.OPT",
			Filter:             "tier='gold'",
			Durable:            true,
			PurgeOnNoConsumers: true,
			AutoCreateAddress:  true,
		})
		if err != nil {
			t.Fatalf("CreateQueueWithOptions tier 1 failed: %v", err)
		}
		if capturedJSON["name"] != "Q.OPT" || capturedJSON["address"] != "Q.OPT" || capturedJSON["routing-type"] != "ANYCAST" || parseValInt64(capturedJSON["max-consumers"]) != -1 {
			t.Errorf("unexpected JSON payload: %+v", capturedJSON)
		}
	})

	t.Run("fallback to tier 2 8-arg and tier 3 3-arg", func(t *testing.T) {
		allowOp := "createQueue(java.lang.String,java.lang.String,java.lang.String,java.lang.String,boolean,int,boolean,boolean)"
		var matchedOp string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			if req.Operation == allowOp {
				matchedOp = req.Operation
				_, _ = w.Write([]byte(`{"status":200,"value":null}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":400,"error":"unsupported"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})
		if err := client.CreateQueueWithOptions(domain.CreateQueueOptions{Address: "ADDR.A", Name: "Q.A", RoutingType: "multicast", MaxConsumers: 5}); err != nil {
			t.Fatalf("tier 2 fallback failed: %v", err)
		}
		if matchedOp != allowOp {
			t.Errorf("expected tier 2 op %q, got %q", allowOp, matchedOp)
		}

		allowOp = "createQueue(java.lang.String,java.lang.String,java.lang.String)"
		matchedOp = ""
		if err := client.CreateQueue("Q.LEGACY3"); err != nil {
			t.Fatalf("tier 3 fallback via CreateQueue failed: %v", err)
		}
		if matchedOp != allowOp {
			t.Errorf("expected tier 3 op %q, got %q", allowOp, matchedOp)
		}
	})
}

// --- Parity Gap #3: CloseSession + SessionID mapping ---

func TestArtemisJolokiaClient_CloseSession(t *testing.T) {
	var seenOps []string
	var rejectTwoArg bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		seenOps = append(seenOps, req.Operation)

		if rejectTwoArg && req.Operation == "closeSessionWithID(java.lang.String,java.lang.String)" {
			_, _ = w.Write([]byte(`{"status":400,"error":"not supported"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":200,"value":true}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	if err := client.CloseSession("conn-1", ""); err == nil {
		t.Errorf("expected error for empty sessionID")
	}

	if err := client.CloseSession("conn-1", "sess-1"); err != nil {
		t.Fatalf("CloseSession 2-arg failed: %v", err)
	}
	if seenOps[len(seenOps)-1] != "closeSessionWithID(java.lang.String,java.lang.String)" {
		t.Errorf("expected 2-arg closeSessionWithID, got %s", seenOps[len(seenOps)-1])
	}

	rejectTwoArg = true
	if err := client.CloseSession("conn-1", "sess-2"); err != nil {
		t.Fatalf("CloseSession 1-arg fallback failed: %v", err)
	}
	if seenOps[len(seenOps)-1] != "closeSessionWithID(java.lang.String)" {
		t.Errorf("expected 1-arg closeSessionWithID fallback, got %s", seenOps[len(seenOps)-1])
	}

	if err := client.CloseSession("", "sess-3"); err != nil {
		t.Fatalf("CloseSession empty connID failed: %v", err)
	}
}

// --- Parity Gap #4: Multi-page listSessions / listConsumers / listProducers + SessionID ---

func TestArtemisJolokiaClient_MultiPageSessionsConsumersProducers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		page := 1
		if len(req.Arguments) == 3 {
			page = int(parseValInt64(req.Arguments[1]))
		}

		switch req.Operation {
		case "listSessions(java.lang.String,int,int)":
			var inner string
			if page == 1 {
				inner = `{"count":2,"data":[{"id":"sess-b","connectionID":"conn-1","user":"alice","consumerCount":1,"producerCount":2}]}`
			} else {
				inner = `{"count":2,"data":[{"sessionID":"sess-a","connectionID":"conn-2","user":"bob","consumerCount":0,"producerCount":1}]}`
			}
			v, _ := json.Marshal(inner)
			_, _ = w.Write([]byte(`{"status":200,"value":` + string(v) + `}`))
			return
		case "listConsumers(java.lang.String,int,int)":
			var inner string
			if page == 1 {
				inner = `{"count":2,"data":[{"consumerID":"c-1","connectionID":"conn-1","session":"sess-alt-1","queueName":"Q.B"}]}`
			} else {
				inner = `{"count":2,"data":[{"consumerID":"c-2","connectionID":"conn-2","sessionID":"sess-2","queueName":"Q.A"}]}`
			}
			v, _ := json.Marshal(inner)
			_, _ = w.Write([]byte(`{"status":200,"value":` + string(v) + `}`))
			return
		case "listProducers(java.lang.String,int,int)":
			var inner string
			if page == 1 {
				inner = `{"count":2,"data":[{"producerID":"p-1","connectionID":"conn-1","session":"sess-p1","address":"ADDR.B","msgSent":10}]}`
			} else {
				inner = `{"count":2,"data":[{"id":"p-2","connectionID":"conn-2","sessionID":"sess-p2","address":"ADDR.A","messagesSent":20}]}`
			}
			v, _ := json.Marshal(inner)
			_, _ = w.Write([]byte(`{"status":200,"value":` + string(v) + `}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"not found"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	sessions, err := client.GetSessions()
	if err != nil || len(sessions) != 2 {
		t.Fatalf("GetSessions paged failed: len=%d err=%v", len(sessions), err)
	}
	if sessions[0].ID != "sess-a" || sessions[1].ID != "sess-b" {
		t.Errorf("unexpected sorted sessions: %+v", sessions)
	}

	consumers, err := client.GetAllConsumers()
	if err != nil || len(consumers) != 2 {
		t.Fatalf("GetAllConsumers paged failed: len=%d err=%v", len(consumers), err)
	}
	if consumers[0].SessionID != "sess-2" || consumers[1].SessionID != "sess-alt-1" {
		t.Errorf("expected SessionID populated on consumers, got %+v", consumers)
	}

	producers, err := client.GetAllProducers()
	if err != nil || len(producers) != 2 {
		t.Fatalf("GetAllProducers paged failed: len=%d err=%v", len(producers), err)
	}
	if producers[0].SessionID != "sess-p2" || producers[0].SentCount != 20 || producers[1].SessionID != "sess-p1" || producers[1].SentCount != 10 {
		t.Errorf("unexpected paged producers: %+v", producers)
	}
}

// --- Parity Gap #5: ExpireMessages, ChangeMessagePriority, QueueDetail counters ---

func TestArtemisJolokiaClient_ExpireAndChangePriorityAndQueueCounters(t *testing.T) {
	var seenOps []string
	var rejectLongPriority bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q.EXP\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q.EXP\"": {
						"MessageCount": 12,
						"MessagesAdded": 100,
						"MessagesAcknowledged": 80,
						"MessagesExpired": 5,
						"MessagesKilled": 3
					}
				}
			}`))
			return
		}

		if req.Type == "exec" {
			seenOps = append(seenOps, req.Operation)
			switch req.Operation {
			case "expireMessages(java.lang.String)":
				_, _ = w.Write([]byte(`{"status":200,"value":7}`))
				return
			case "changeMessagePriority(long,int)":
				if rejectLongPriority {
					_, _ = w.Write([]byte(`{"status":400,"error":"not found"}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":200,"value":true}`))
				return
			case "countMessages(java.lang.String)":
				_, _ = w.Write([]byte(`{"status":200,"value":1}`))
				return
			case "changeMessagesPriority(java.lang.String,int)":
				_, _ = w.Write([]byte(`{"status":200,"value":1}`))
				return
			}
		}
		_, _ = w.Write([]byte(`{"status":200,"value":{}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	// QueueDetail extended counters
	qd, err := client.GetQueueDetail("Q.EXP")
	if err != nil {
		t.Fatalf("GetQueueDetail failed: %v", err)
	}
	if qd.MessagesAdded != 100 || qd.MessagesAcknowledged != 80 || qd.MessagesExpired != 5 || qd.MessagesKilled != 3 {
		t.Errorf("unexpected extended counters: added=%d acked=%d expired=%d killed=%d",
			qd.MessagesAdded, qd.MessagesAcknowledged, qd.MessagesExpired, qd.MessagesKilled)
	}

	// ExpireMessages
	expired, err := client.ExpireMessages("Q.EXP", "ANYCAST", "priority < 4")
	if err != nil || expired != 7 {
		t.Fatalf("ExpireMessages expected (7, nil), got (%d, %v)", expired, err)
	}

	// ChangeMessagePriority numeric ID -> long overload
	if err := client.ChangeMessagePriority("Q.EXP", "ANYCAST", "42", 8); err != nil {
		t.Fatalf("ChangeMessagePriority long failed: %v", err)
	}
	if seenOps[len(seenOps)-1] != "changeMessagePriority(long,int)" {
		t.Errorf("expected changeMessagePriority(long,int), got %s", seenOps[len(seenOps)-1])
	}

	// ChangeMessagePriority fallback to filter
	rejectLongPriority = true
	if err := client.ChangeMessagePriority("Q.EXP", "ANYCAST", "ID:abc-123", 9); err != nil {
		t.Fatalf("ChangeMessagePriority filter fallback failed: %v", err)
	}
	if seenOps[len(seenOps)-1] != "changeMessagesPriority(java.lang.String,int)" {
		t.Errorf("expected changeMessagesPriority(java.lang.String,int), got %s", seenOps[len(seenOps)-1])
	}

	// Validation
	if err := client.ChangeMessagePriority("Q.EXP", "ANYCAST", "", 5); err == nil {
		t.Errorf("expected error for empty messageID")
	}
	if err := client.ChangeMessagePriority("Q.EXP", "ANYCAST", "42", 10); err == nil {
		t.Errorf("expected error for out-of-range priority")
	}
}

// --- Parity Gap #6: BrowseQueueViaJolokia & SendMessageViaJolokia ---

func TestArtemisJolokiaClient_BrowseAndSendViaJolokia(t *testing.T) {
	var failQueueSend bool
	var lastSendMBean string
	var browseTier int

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q.MSG\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q.MSG\"":{}}}`))
			return
		}
		if req.Type == "read" && strings.Contains(req.Mbean, "component=addresses,address=") {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q.MSG\"":{}}}`))
			return
		}

		if req.Type == "exec" && strings.HasPrefix(req.Operation, "browse") {
			if browseTier == 2 && req.Operation == "browse(int,int,java.lang.String)" {
				_, _ = w.Write([]byte(`{"status":400,"error":"unsupported"}`))
				return
			}
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": [
					{
						"messageID": 1001,
						"address": "Q.MSG",
						"timestamp": 1700000000000,
						"expiration": 1700003600000,
						"priority": 7,
						"type": 3,
						"text": "hello jolokia",
						"correlationID": "corr-99",
						"durable": true,
						"redelivered": true,
						"StringProperties": {"env": "prod"},
						"Headers": {"custom": "val"}
					},
					{
						"messageID": 1002,
						"body": "second msg",
						"durable": false
					}
				]
			}`))
			return
		}

		if req.Type == "exec" && req.Operation == "sendMessage(java.util.Map,int,java.lang.String,boolean,java.lang.String,java.lang.String)" {
			if failQueueSend && strings.Contains(req.Mbean, "subcomponent=queues") {
				_, _ = w.Write([]byte(`{"status":500,"error":"queue send denied"}`))
				return
			}
			lastSendMBean = req.Mbean
			_, _ = w.Write([]byte(`{"status":200,"value":"ID:sent-1"}`))
			return
		}

		_, _ = w.Write([]byte(`{"status":200,"value":{}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		Username:   "admin",
		Password:   "secret",
		JolokiaURL: server.URL,
	})

	// Browse tier 1 with limit=1
	msgs, err := client.BrowseQueueViaJolokia("Q.MSG", 1, "priority >= 5")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("BrowseQueueViaJolokia failed: len=%d err=%v", len(msgs), err)
	}
	m := msgs[0]
	if m.MessageID != "1001" || m.Body != "hello jolokia" || m.Priority != 7 || m.CorrelationID != "corr-99" || m.Persistence != "Persistent" || !m.Redelivered || m.Properties["env"] != "prod" || m.Headers["custom"] != "val" {
		t.Errorf("unexpected browsed message: %+v", m)
	}

	// Browse tier 2 fallback
	browseTier = 2
	msgs, err = client.BrowseQueueViaJolokia("Q.MSG", 10, "")
	if err != nil || len(msgs) != 2 || msgs[1].Persistence != "Non-Persistent" {
		t.Fatalf("BrowseQueueViaJolokia tier 2 fallback failed: msgs=%+v err=%v", msgs, err)
	}

	// SendMessageViaJolokia via QueueControl
	if err := client.SendMessageViaJolokia("Q.MSG", "ANYCAST", "payload-1", map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendMessageViaJolokia queue failed: %v", err)
	}
	if !strings.Contains(lastSendMBean, "subcomponent=queues") {
		t.Errorf("expected QueueControl MBean, got %q", lastSendMBean)
	}

	// SendMessageViaJolokia fallback to AddressControl
	failQueueSend = true
	if err := client.SendMessageViaJolokia("Q.MSG", "ANYCAST", "payload-2", nil); err != nil {
		t.Fatalf("SendMessageViaJolokia address fallback failed: %v", err)
	}
	if strings.Contains(lastSendMBean, "subcomponent=queues") || !strings.Contains(lastSendMBean, "component=addresses") {
		t.Errorf("expected AddressControl MBean fallback, got %q", lastSendMBean)
	}
}

// --- Parity Gap #7: GetTopologyResources ---

func TestArtemisJolokiaClient_GetTopologyResources(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		switch {
		case strings.Contains(req.Mbean, "component=cluster-connections"):
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=cluster-connections,name=\"my-cluster\"":{"Name":"my-cluster","Started":true,"Address":"jms","MaxHops":1}}}`))
		case strings.Contains(req.Mbean, "component=bridges"):
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=bridges,name=\"bridge-1\"":{"Name":"bridge-1","Started":true,"QueueName":"SRC.Q","ForwardingAddress":"DST.ADDR"}}}`))
		case strings.Contains(req.Mbean, "component=diverts"):
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=diverts,name=\"div-1\"":{"Name":"div-1","Address":"IN.ADDR","ForwardingAddress":"OUT.ADDR","Exclusive":true}}}`))
		default:
			// Missing broadcast-groups / discovery-groups should be best-effort
			_, _ = w.Write([]byte(`{"status":404,"error":"No MBean"}`))
		}
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})
	resources, err := client.GetTopologyResources()
	if err != nil {
		t.Fatalf("GetTopologyResources failed: %v", err)
	}
	if len(resources) != 3 {
		t.Fatalf("expected 3 topology resources, got %d: %+v", len(resources), resources)
	}
	// Sorted by Kind: Bridge, ClusterConnection, Divert
	if resources[0].Kind != "Bridge" || resources[0].Name != "bridge-1" || resources[0].ForwardingAddress != "DST.ADDR" || resources[0].Started == nil || !*resources[0].Started {
		t.Errorf("unexpected resource[0]: %+v", resources[0])
	}
	if resources[1].Kind != "ClusterConnection" || resources[1].Name != "my-cluster" || resources[1].Started == nil || !*resources[1].Started || resources[1].Details["MaxHops"] != "1" {
		t.Errorf("unexpected resource[1]: %+v", resources[1])
	}
	if resources[2].Kind != "Divert" || resources[2].Name != "div-1" || resources[2].Started != nil || resources[2].Details["Exclusive"] != "true" {
		t.Errorf("unexpected resource[2]: %+v", resources[2])
	}
}

// --- Parity Gap #8: WriteJMXAttribute ---

func TestArtemisJolokiaClient_WriteJMXAttribute(t *testing.T) {
	var seenReqs []JolokiaRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{}}}`))
			return
		}
		if req.Type == "read" && strings.Contains(req.Mbean, "component=addresses,address=") {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"A1\"":{}}}`))
			return
		}
		if req.Type == "write" {
			seenReqs = append(seenReqs, req)
			if req.Attribute == "ReadOnlyAttr" {
				_, _ = w.Write([]byte(`{"status":400,"error":"attribute is read-only"}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":200,"value":null}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":200,"value":{}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	if err := client.WriteJMXAttribute("broker", "", "", "   ", 1); err == nil {
		t.Errorf("expected error for blank attribute")
	}
	if err := client.WriteJMXAttribute("broker", "", "", "MessageCounterSamplePeriod", 5000); err != nil {
		t.Fatalf("WriteJMXAttribute broker failed: %v", err)
	}
	if err := client.WriteJMXAttribute("queue", "Q1", "ANYCAST", "MaxConsumers", 10); err != nil {
		t.Fatalf("WriteJMXAttribute queue failed: %v", err)
	}
	if err := client.WriteJMXAttribute("address", "A1", "", "RetroactiveMessageCount", 50); err != nil {
		t.Fatalf("WriteJMXAttribute address failed: %v", err)
	}
	if err := client.WriteJMXAttribute("broker", "", "", "ReadOnlyAttr", 1); err == nil || !strings.Contains(err.Error(), "status 400") {
		t.Errorf("expected Jolokia 400 error, got: %v", err)
	}
	if len(seenReqs) < 3 {
		t.Fatalf("expected at least 3 write requests, got %d", len(seenReqs))
	}
}

func TestArtemisJolokiaClient_SendMessageViaJolokia_MulticastPrioritizesAddressControl(t *testing.T) {
	var sentMBeans []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Type {
		case "read":
			if strings.Contains(req.Mbean, "subcomponent=queues") {
				_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=addresses,address=\"EVENTS.TOPIC\",subcomponent=queues,routing-type=\"anycast\",queue=\"EVENTS.TOPIC\"":{"Name":"EVENTS.TOPIC"}}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=addresses,address=\"EVENTS.TOPIC\"":{"Name":"EVENTS.TOPIC"}}}`))
			return
		case "exec":
			if strings.HasPrefix(req.Operation, "sendMessage(") {
				sentMBeans = append(sentMBeans, req.Mbean)
				_, _ = w.Write([]byte(`{"status":200,"value":"msg-id"}`))
				return
			}
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	if err := client.SendMessageViaJolokia("EVENTS.TOPIC", "MULTICAST", "hello subscribers", nil); err != nil {
		t.Fatalf("MULTICAST SendMessageViaJolokia failed: %v", err)
	}
	if len(sentMBeans) != 1 || strings.Contains(sentMBeans[0], "subcomponent=queues") {
		t.Fatalf("expected MULTICAST send to hit AddressControl first, got: %v", sentMBeans)
	}

	if err := client.SendMessageViaJolokia("EVENTS.TOPIC", "ANYCAST", "hello queue", nil); err != nil {
		t.Fatalf("ANYCAST SendMessageViaJolokia failed: %v", err)
	}
	if len(sentMBeans) != 2 || !strings.Contains(sentMBeans[1], "subcomponent=queues") {
		t.Fatalf("expected ANYCAST send to hit QueueControl first, got: %v", sentMBeans)
	}
}

func TestArtemisJolokiaClient_GetQueueDetail_CachesConnectionsAndPreservesConnMeta(t *testing.T) {
	listConnCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		if req.Type == "exec" && req.Operation == "listConnections(java.lang.String,int,int)" {
			listConnCalls++
			// Return count > data on page 1, empty on page 2 to simulate partial/truncated metadata.
			page := int(parseValInt64(req.Arguments[1]))
			if page == 1 {
				_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":2500,\"data\":[{\"connectionID\":\"conn-1\",\"remoteAddress\":\"/10.0.0.1:9000\"}]}"}`))
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"status":500,"error":"page 2 fail"}`))
			return
		}
		if req.Type == "read" && strings.Contains(req.Mbean, "queue=\"Q1\"") {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{"Name":"Q1","MessageCount":5}}}`))
			return
		}
		if req.Type == "exec" && req.Operation == "listConsumersAsJSON()" {
			_, _ = w.Write([]byte(`{"status":200,"value":"[{\"consumerID\":\"1\",\"connectionID\":\"conn-1\",\"sessionID\":\"sess-1\"}]"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":200,"value":"[]"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	// 1. Seed truncated metadata via GetConnections() (calls page 1 + page 2 = 2 calls)
	if _, err := client.GetConnections(); err != nil {
		t.Fatalf("GetConnections failed: %v", err)
	}
	total, truncated, warn, known := client.GetConnectionsMeta()
	if !known || !truncated || total != 2500 || warn == "" {
		t.Fatalf("expected truncated metadata from GetConnections, got (%d, %v, %q, known=%v)", total, truncated, warn, known)
	}
	callsAfterGetConns := listConnCalls

	// 2. Call GetQueueDetail twice -> should hit 5s address cache (0 extra listConnections calls!)
	for i := 0; i < 2; i++ {
		qd, err := client.GetQueueDetail("Q1")
		if err != nil {
			t.Fatalf("GetQueueDetail #%d failed: %v", i, err)
		}
		if len(qd.Consumers) != 1 || qd.Consumers[0].RemoteAddress != "10.0.0.1:9000" {
			t.Fatalf("expected cached remote address 10.0.0.1:9000, got %+v", qd.Consumers)
		}
	}
	if listConnCalls != callsAfterGetConns {
		t.Errorf("expected GetQueueDetail to reuse cached connection addresses (calls=%d), got %d", callsAfterGetConns, listConnCalls)
	}

	// 3. Force cache expiry and call GetQueueDetail -> must NOT overwrite GetConnectionsMeta
	client.connAddrCacheMu.Lock()
	client.connAddrCacheAt = time.Now().Add(-10 * time.Second)
	client.connAddrCacheMu.Unlock()
	client.setConnectionsMeta(9999, true, "custom-preserved-warning")

	if _, err := client.GetQueueDetail("Q1"); err != nil {
		t.Fatalf("GetQueueDetail after cache expiry failed: %v", err)
	}
	total2, trunc2, warn2, known2 := client.GetConnectionsMeta()
	if !known2 || total2 != 9999 || !trunc2 || warn2 != "custom-preserved-warning" {
		t.Errorf("GetQueueDetail overwrote GetConnectionsMeta: got (%d, %v, %q, known=%v)", total2, trunc2, warn2, known2)
	}
}

func TestArtemisJolokiaClient_SendMessageViaJolokia_EmptyCredentialsPassNil(t *testing.T) {
	var capturedArgs []interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{"Name":"Q1"}}}`))
			return
		}
		if req.Type == "exec" && strings.HasPrefix(req.Operation, "sendMessage(") {
			capturedArgs = req.Arguments
			_, _ = w.Write([]byte(`{"status":200,"value":"ok"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		Host:       "127.0.0.1",
		BrokerType: "artemis",
		JolokiaURL: server.URL,
	})
	if err := client.SendMessageViaJolokia("Q1", "ANYCAST", "hello", nil); err != nil {
		t.Fatalf("SendMessageViaJolokia failed: %v", err)
	}
	if len(capturedArgs) != 6 {
		t.Fatalf("expected 6 args, got %d", len(capturedArgs))
	}
	if capturedArgs[4] != nil || capturedArgs[5] != nil {
		t.Errorf("expected nil user/password args when credentials empty, got (%#v, %#v)", capturedArgs[4], capturedArgs[5])
	}
}

func TestArtemisJolokiaClient_MapJolokiaBrowseMessage_RealBrokerBytesMessageFixture(t *testing.T) {
	// Real Artemis 2.55.0 browse() payload for a go-stomp BytesMessage (type=4, BodyPreview, StringProperties.JMSCorrelationID)
	rawJSON := `{
		"address": "AMQCLI.TEST.Q",
		"messageID": "25773437279",
		"priority": 4,
		"type": 4,
		"userID": "",
		"redelivered": false,
		"durable": true,
		"expiration": 0,
		"StringProperties": {
			"content-length": "12",
			"destination": "/queue/AMQCLI.TEST.Q",
			"JMSCorrelationID": "corr-b",
			"_AMQ_CONTENT_TYPE": "text/plain"
		},
		"BodyPreview": [98, 121, 116, 101, 115, 45, 98, 111, 100, 121, 45, 49],
		"timestamp": 1796015968619
	}`
	var item map[string]interface{}
	if err := json.Unmarshal([]byte(rawJSON), &item); err != nil {
		t.Fatalf("unmarshal fixture: %v", err)
	}
	msg := mapJolokiaBrowseMessage(item)
	if msg.Body != "bytes-body-1" {
		t.Errorf("Body = %q, want %q", msg.Body, "bytes-body-1")
	}
	if msg.CorrelationID != "corr-b" {
		t.Errorf("CorrelationID = %q, want %q", msg.CorrelationID, "corr-b")
	}
	if msg.MessageID != "25773437279" || msg.Priority != 4 {
		t.Errorf("unexpected metadata: %+v", msg)
	}

	// Signed Java byte values (-128..127) for UTF-8 multibyte text ("한글")
	koreanBytes := []byte("한글")
	signedArr := make([]interface{}, len(koreanBytes))
	for i, b := range koreanBytes {
		signedArr[i] = float64(int8(b))
	}
	if got := decodeJolokiaBodyPreview(signedArr); got != "한글" {
		t.Errorf("signed Java byte BodyPreview = %q, want %q", got, "한글")
	}

	// Truncation guard at 64 KiB
	oversized := make([]interface{}, maxJolokiaBrowseBodyBytes+16)
	for i := range oversized {
		oversized[i] = float64('a')
	}
	gotTrunc := decodeJolokiaBodyPreview(oversized)
	if !strings.HasSuffix(gotTrunc, "... (truncated)") {
		t.Errorf("expected truncation suffix for >64KiB BodyPreview, len=%d", len(gotTrunc))
	}
}

func TestArtemisJolokiaClient_MoveAndCopyMessage_RealArtemisSignatures(t *testing.T) {
	var opsCalled []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=addresses,address=\"SRC.Q\",subcomponent=queues,routing-type=\"anycast\",queue=\"SRC.Q\"":{"Name":"SRC.Q"}}}`))
			return
		}
		if req.Type == "exec" {
			opsCalled = append(opsCalled, req.Operation)
			switch req.Operation {
			case "moveMessage(long,java.lang.String)":
				id := parseValInt64(req.Arguments[0])
				if id == 1001 {
					_, _ = w.Write([]byte(`{"status":200,"value":true}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":200,"value":false}`))
				return
			case "countMessages(java.lang.String)":
				_, _ = w.Write([]byte(`{"status":200,"value":1}`))
				return
			case "moveMessages(java.lang.String,java.lang.String)":
				filter, _ := req.Arguments[0].(string)
				if strings.Contains(filter, "ID:matched") {
					_, _ = w.Write([]byte(`{"status":200,"value":1}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":200,"value":0}`))
				return
			case "copyMessage(long,java.lang.String)":
				id := parseValInt64(req.Arguments[0])
				if id == 2001 {
					_, _ = w.Write([]byte(`{"status":200,"value":true}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":200,"value":false}`))
				return
			}
		}
		_, _ = w.Write([]byte(`{"status":400,"error":"No operation found"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	if err := client.MoveMessage("SRC.Q", "1001", "DEST.Q"); err != nil {
		t.Fatalf("MoveMessage(1001) failed: %v", err)
	}
	if err := client.MoveMessage("SRC.Q", "9999", "DEST.Q"); err == nil {
		t.Errorf("MoveMessage(9999 -> false) expected error, got nil")
	}
	if err := client.MoveMessage("SRC.Q", "ID:matched", "DEST.Q"); err != nil {
		t.Fatalf("MoveMessage(ID:matched) failed: %v", err)
	}
	if err := client.MoveMessage("SRC.Q", "ID:zero-match", "DEST.Q"); err == nil {
		t.Errorf("MoveMessage(0 matched) expected error, got nil")
	}
	if err := client.CopyMessage("SRC.Q", "2001", "DEST.Q"); err != nil {
		t.Fatalf("CopyMessage(2001) failed: %v", err)
	}
	if err := client.CopyMessage("SRC.Q", "2999", "DEST.Q"); err == nil {
		t.Errorf("CopyMessage(2999 -> false) expected error, got nil")
	}
	if err := client.CopyMessage("SRC.Q", "ID:non-numeric", "DEST.Q"); err == nil {
		t.Errorf("CopyMessage(non-numeric) expected error, got nil")
	}
	_ = opsCalled
}

func TestArtemisJolokiaClient_AcceptorAndJMXAttributes(t *testing.T) {
	var execMBean, execOp string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		switch req.Type {
		case "search":
			if strings.Contains(req.Mbean, "component=acceptors") {
				_, _ = w.Write([]byte(`{"status":200,"value":["org.apache.activemq.artemis:broker=\"0.0.0.0\",component=acceptors,name=\"amqp\"","org.apache.activemq.artemis:broker=\"0.0.0.0\",component=acceptors,name=\"stomp\""]}`))
				return
			}
		case "list":
			if strings.Contains(req.Path, "component=acceptors") {
				_, _ = w.Write([]byte(`{"status":200,"value":{"op":{"reload":{"args":[],"ret":"void","desc":"Reload acceptor"},"start":{"args":[],"ret":"void","desc":"Start acceptor"},"stop":{"args":[],"ret":"void","desc":"Stop acceptor"}}}}`))
				return
			}
		case "exec":
			execMBean = req.Mbean
			execOp = req.Operation
			_, _ = w.Write([]byte(`{"status":200,"value":null}`))
			return
		case "read":
			if req.Attribute == "Version" && req.Mbean == "org.apache.activemq.artemis:broker=*" {
				_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\"":{"Version":"2.55.0"}}}`))
				return
			}
			if req.Attribute == "" && req.Mbean == `org.apache.activemq.artemis:broker="0.0.0.0"` {
				_, _ = w.Write([]byte(`{"status":200,"value":{"GlobalMaxSize":1073741824,"JournalType":"ASYNCIO","MessageCounterSamplePeriod":10000,"SecurityEnabled":true,"NullAttr":null}}`))
				return
			}
			if req.Attribute == "" && strings.Contains(req.Mbean, `component=acceptors,name="stomp"`) {
				_, _ = w.Write([]byte(`{"status":200,"value":{"FactoryClassName":"NettyAcceptorFactory","Name":"stomp","Started":true,"Parameters":{"port":"6161"}}}`))
				return
			}
			if strings.Contains(req.Mbean, "broker=*,component=addresses,address=") {
				_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\",component=addresses,address=\"ORDERS\"":{"Address":"ORDERS"}}}`))
				return
			}
			if req.Attribute == "" && strings.Contains(req.Mbean, `broker="0.0.0.0",component=addresses,address="ORDERS"`) {
				_, _ = w.Write([]byte(`{"status":200,"value":{"Address":"ORDERS","Paused":false,"RoutedMessageCount":12}}`))
				return
			}
		}
		_, _ = w.Write([]byte(`{"status":200,"value":{}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "artemis", JolokiaURL: server.URL})

	// 1. Acceptor operations list & execute
	ops, err := client.ListJMXOperations("acceptor", "stomp", "")
	if err != nil {
		t.Fatalf("ListJMXOperations(acceptor, stomp) failed: %v", err)
	}
	if len(ops) != 3 {
		t.Fatalf("expected 3 acceptor ops, got %d: %+v", len(ops), ops)
	}
	if _, err := client.ExecuteJMXOperation("acceptor", "stomp", "", "reload()", nil); err != nil {
		t.Fatalf("ExecuteJMXOperation(acceptor, stomp, reload) failed: %v", err)
	}
	if !strings.Contains(execMBean, `component=acceptors,name="stomp"`) || execOp != "reload()" {
		t.Fatalf("unexpected exec target: mbean=%q op=%q", execMBean, execOp)
	}
	if _, err := client.ListJMXOperations("acceptor", "missing-acc", ""); err == nil {
		t.Errorf("expected error for nonexistent acceptor")
	}

	// 2. GetJMXAttributes for broker (full attributes + writable flag + int formatting)
	brokerAttrs, err := client.GetJMXAttributes("broker", "", "")
	if err != nil {
		t.Fatalf("GetJMXAttributes(broker) failed: %v", err)
	}
	byName := map[string]domain.JMXAttribute{}
	for _, a := range brokerAttrs {
		byName[a.Name] = a
	}
	if byName["GlobalMaxSize"].Value != "1073741824" || byName["GlobalMaxSize"].Writable {
		t.Errorf("unexpected GlobalMaxSize attr: %+v", byName["GlobalMaxSize"])
	}
	if byName["MessageCounterSamplePeriod"].Value != "10000" || !byName["MessageCounterSamplePeriod"].Writable {
		t.Errorf("unexpected MessageCounterSamplePeriod attr: %+v", byName["MessageCounterSamplePeriod"])
	}
	if byName["NullAttr"].Value != "-" {
		t.Errorf("expected nil attr formatted as '-', got %q", byName["NullAttr"].Value)
	}

	// 3. GetJMXAttributes for acceptor & address
	accAttrs, err := client.GetJMXAttributes("acceptor", "stomp", "")
	if err != nil || len(accAttrs) != 4 {
		t.Fatalf("GetJMXAttributes(acceptor, stomp) = (%d, %v), want 4 attrs", len(accAttrs), err)
	}
	addrAttrs, err := client.GetJMXAttributes("address", "ORDERS", "")
	if err != nil || len(addrAttrs) != 3 {
		t.Fatalf("GetJMXAttributes(address, ORDERS) = (%d, %v), want 3 attrs", len(addrAttrs), err)
	}

	// 4. Classic client rejects GetJMXAttributes and acceptor target with domain.ErrUnsupported
	classic := NewJolokiaClient(config.ActiveMQConfig{Host: "127.0.0.1", BrokerType: "classic", JolokiaURL: server.URL})
	if _, err := classic.GetJMXAttributes("broker", "", ""); !errors.Is(err, domain.ErrUnsupported) {
		t.Errorf("classic GetJMXAttributes expected ErrUnsupported, got %v", err)
	}
	if _, err := classic.ListJMXOperations("acceptor", "stomp", ""); !errors.Is(err, domain.ErrUnsupported) {
		t.Errorf("classic ListJMXOperations(acceptor) expected ErrUnsupported, got %v", err)
	}

	// 5. Concrete MBean attribute map whose key contains ':' must NOT be misidentified as a wildcard response.
	colonPayload := []byte(`{"status":200,"value":{"ns:CustomMap":{"k":"v"}}}`)
	parsed, err := parseJolokiaReadAttrMap(colonPayload, `org.apache.activemq.artemis:broker="0.0.0.0"`)
	if err != nil {
		t.Fatalf("parseJolokiaReadAttrMap(concrete colon key): %v", err)
	}
	if _, ok := parsed["ns:CustomMap"]; !ok {
		t.Fatalf("concrete attribute 'ns:CustomMap' was mistakenly unwrapped as wildcard: %+v", parsed)
	}
}
