package activemq

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xvlet/amqcli/config"
)

func TestArtemisJolokiaClient_AllOperations(t *testing.T) {
	// Mock Jolokia Server for Artemis
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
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

	repo, detected := DetectQueueRepository(cfg)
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
		if status.HAPolicy != "-" {
			t.Errorf("HAPolicy = %q, want %q", status.HAPolicy, "-")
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
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq:type=Broker,brokerName=localhost": {"MemoryPercentUsage": 18, "StorePercentUsage": 32, "Uptime": "5 hours"}}}`))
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
	if status.Version != "Apache ActiveMQ 5.18.3" || status.Uptime != "5 hours" || !status.Started || status.AddressMemoryUsagePercent != 18 || status.DiskStoreUsagePercent != 32 {
		t.Errorf("unexpected classic BrokerStatus: %+v", status)
	}

	acceptors, err := client.GetAcceptors()
	if err != nil || len(acceptors) != 0 {
		t.Errorf("Classic GetAcceptors = (%+v, %v), want ([], nil)", acceptors, err)
	}
}
