package activemq

import (
	"encoding/json"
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
