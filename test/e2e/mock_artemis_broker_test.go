package e2e_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
)

// MockQueueState models in-memory state of an Artemis queue.
type MockQueueState struct {
	Name                 string
	Address              string
	RoutingType          string
	DeliveringCount      int64
	Filter               string
	ID                   string
	MessagesExpired      int64
	MessagesKilled       int64
	Paused               bool
	Temporary            bool
	User                 string
	MessageCount         int64
	ConsumerCount        int64
	MessagesAdded        int64
	MessagesAcknowledged int64
	Durable              bool
	PurgeOnNoConsumers   bool
	MaxConsumers         int
	StoreMessageSize     int64
}

// MockAddressState models in-memory state of an Artemis address.
type MockAddressState struct {
	Name             string
	RoutingTypes     []string
	QueueNames       []string
	NumberOfMessages int64
	AddressSize      int64
	IsPaging         bool
	Paused           bool
}

// MockConnectionState models an active client connection.
type MockConnectionState struct {
	ConnectionID string `json:"connectionID"`
	ClientAddress string `json:"clientAddress"`
	CreationTime int64  `json:"creationTime"`
}

// MockConsumerState models an active queue consumer.
type MockConsumerState struct {
	ConsumerID           string `json:"consumerID"`
	ConnectionID         string `json:"connectionID"`
	SessionID            string `json:"sessionID"`
	QueueName            string `json:"queueName"`
	RemoteAddress        string `json:"remoteAddress"`
	DeliveringCount      int64  `json:"deliveringCount"`
	MessagesAcknowledged int64  `json:"messagesAcknowledged"`
	CreationTime         int64  `json:"creationTime"`
}

// MockArtemisBroker represents a full in-process Artemis broker mock over Jolokia JSON HTTP protocol.
type MockArtemisBroker struct {
	Server             *httptest.Server
	URL                string
	BrokerName         string
	NodeID             string
	Version            string
	Active             bool
	Queues             map[string]*MockQueueState
	Addresses          map[string]*MockAddressState
	Connections        map[string]*MockConnectionState
	Consumers          map[string]*MockConsumerState
	ExecutedOps        []string
	SimulateForbidden  bool
	SimulateError      bool
	SimulateStandby    bool
	mu                 sync.RWMutex
}

// NewMockArtemisBroker constructs a MockArtemisBroker preloaded with default test fixtures.
func NewMockArtemisBroker() *MockArtemisBroker {
	b := &MockArtemisBroker{
		BrokerName:  "artemis-broker",
		NodeID:      "artemis-node-01",
		Version:     "2.33.0",
		Active:      true,
		Queues:      make(map[string]*MockQueueState),
		Addresses:   make(map[string]*MockAddressState),
		Connections: make(map[string]*MockConnectionState),
		Consumers:   make(map[string]*MockConsumerState),
		ExecutedOps: make([]string, 0),
	}

	// Default queue fixtures
	b.Queues["ORDER.QUEUE"] = &MockQueueState{
		Name:                 "ORDER.QUEUE",
		Address:              "ORDER.QUEUE",
		RoutingType:          "ANYCAST",
		DeliveringCount:      5,
		Filter:               "type = 'vip'",
		ID:                   "1001",
		MessagesExpired:      2,
		MessagesKilled:       1,
		Paused:               false,
		Temporary:            false,
		User:                 "app-user",
		MessageCount:         50,
		ConsumerCount:        2,
		MessagesAdded:        500,
		MessagesAcknowledged: 450,
		Durable:              true,
		PurgeOnNoConsumers:   false,
		MaxConsumers:         10,
		StoreMessageSize:     20480,
	}

	b.Queues["DLQ"] = &MockQueueState{
		Name:                 "DLQ",
		Address:              "DLQ",
		RoutingType:          "ANYCAST",
		DeliveringCount:      0,
		Filter:               "",
		ID:                   "1002",
		MessagesExpired:      0,
		MessagesKilled:       0,
		Paused:               false,
		Temporary:            false,
		User:                 "admin",
		MessageCount:         5,
		ConsumerCount:        0,
		MessagesAdded:        5,
		MessagesAcknowledged: 0,
		Durable:              true,
		PurgeOnNoConsumers:   false,
		MaxConsumers:         -1,
		StoreMessageSize:     1024,
	}

	// Default address fixtures
	b.Addresses["ORDER.QUEUE"] = &MockAddressState{
		Name:             "ORDER.QUEUE",
		RoutingTypes:     []string{"ANYCAST"},
		QueueNames:       []string{"ORDER.QUEUE"},
		NumberOfMessages: 50,
		AddressSize:      20480,
		IsPaging:         false,
		Paused:           false,
	}

	b.Addresses["EVENTS.TOPIC"] = &MockAddressState{
		Name:             "EVENTS.TOPIC",
		RoutingTypes:     []string{"MULTICAST"},
		QueueNames:       []string{"EVENTS.TOPIC"},
		NumberOfMessages: 100,
		AddressSize:      40960,
		IsPaging:         false,
		Paused:           false,
	}

	// Default connection fixtures
	b.Connections["conn-1"] = &MockConnectionState{
		ConnectionID:  "conn-1",
		ClientAddress: "/127.0.0.1:54321",
		CreationTime:  1690000000000,
	}
	b.Connections["conn-2"] = &MockConnectionState{
		ConnectionID:  "conn-2",
		ClientAddress: "/127.0.0.1:54322",
		CreationTime:  1690000050000,
	}

	// Default consumer fixtures
	b.Consumers["cons-1"] = &MockConsumerState{
		ConsumerID:           "cons-1",
		ConnectionID:         "conn-1",
		SessionID:            "sess-12345-1690000000000",
		QueueName:            "ORDER.QUEUE",
		RemoteAddress:        "/127.0.0.1:54321",
		DeliveringCount:      1,
		MessagesAcknowledged: 20,
		CreationTime:         1690000000000,
	}
	b.Consumers["cons-2"] = &MockConsumerState{
		ConsumerID:           "cons-2",
		ConnectionID:         "conn-1",
		SessionID:            "sess-12345-1690000000000",
		QueueName:            "ORDER.QUEUE",
		RemoteAddress:        "/127.0.0.1:54321",
		DeliveringCount:      0,
		MessagesAcknowledged: 15,
		CreationTime:         1690000010000,
	}

	// Start httptest server
	server := httptest.NewServer(http.HandlerFunc(b.handleHTTP))
	b.Server = server
	b.URL = server.URL
	return b
}

func (b *MockArtemisBroker) Close() {
	if b.Server != nil {
		b.Server.Close()
	}
}

func (b *MockArtemisBroker) RecordOp(op string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ExecutedOps = append(b.ExecutedOps, op)
}

func (b *MockArtemisBroker) Ops() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	dst := make([]string, len(b.ExecutedOps))
	copy(dst, b.ExecutedOps)
	return dst
}

func (b *MockArtemisBroker) handleHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")

	// Error simulation
	if b.SimulateForbidden {
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 403,
			"error":  "org.apache.activemq.artemis.api.core.ActiveMQSecurityException: Forbidden",
		})
		return
	}

	if b.SimulateError {
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 500,
			"error":  "Internal Server Error",
		})
		return
	}

	var raw json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 400, "error": err.Error()})
		return
	}

	// Check if batch request
	var batch []map[string]interface{}
	if err := json.Unmarshal(raw, &batch); err == nil && len(batch) > 0 {
		b.handleBatch(w, batch)
		return
	}

	// Single request
	var req struct {
		Type      string        `json:"type"`
		Mbean     string        `json:"mbean"`
		Attribute string        `json:"attribute"`
		Operation string        `json:"operation"`
		Arguments []interface{} `json:"arguments"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 400, "error": err.Error()})
		return
	}

	if req.Type == "read" {
		b.handleRead(w, req.Mbean, req.Attribute)
		return
	}

	if req.Type == "exec" {
		b.handleExec(w, req.Mbean, req.Operation, req.Arguments)
		return
	}

	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": map[string]interface{}{}})
}

func (b *MockArtemisBroker) handleBatch(w http.ResponseWriter, batch []map[string]interface{}) {
	var results []map[string]interface{}
	for _, req := range batch {
		mbean, _ := req["mbean"].(string)
		switch {
		case strings.Contains(mbean, "type=Memory"):
			results = append(results, map[string]interface{}{
				"request": req,
				"value": map[string]interface{}{
					"HeapMemoryUsage":    map[string]interface{}{"used": 1048576, "max": 2097152},
					"NonHeapMemoryUsage": map[string]interface{}{"used": 524288},
				},
			})
		case strings.Contains(mbean, "type=Threading"):
			results = append(results, map[string]interface{}{
				"request": req,
				"value": map[string]interface{}{
					"ThreadCount":     42,
					"PeakThreadCount": 50,
				},
			})
		case strings.Contains(mbean, "type=OperatingSystem"):
			results = append(results, map[string]interface{}{
				"request": req,
				"value": map[string]interface{}{
					"ProcessCpuLoad":         0.12,
					"SystemCpuLoad":          0.20,
					"OpenFileDescriptorCount": 128,
					"MaxFileDescriptorCount":  65536,
					"AvailableProcessors":    8,
					"SystemLoadAverage":      1.5,
				},
			})
		case strings.Contains(mbean, "type=ClassLoading"):
			results = append(results, map[string]interface{}{
				"request": req,
				"value": map[string]interface{}{
					"LoadedClassCount": 4200,
				},
			})
		default:
			results = append(results, map[string]interface{}{
				"request": req,
				"value":   map[string]interface{}{},
			})
		}
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(results)
}

func (b *MockArtemisBroker) handleRead(w http.ResponseWriter, mbean, attribute string) {
	// 1. Broker Version check
	if strings.HasPrefix(mbean, "org.apache.activemq.artemis:broker=") && attribute == "Version" {
		brokerKey := fmt.Sprintf("org.apache.activemq.artemis:broker=%q", b.BrokerName)
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value": map[string]interface{}{
				brokerKey: map[string]interface{}{
					"Version": b.Version,
				},
			},
		})
		return
	}

	// 2. Broker Stats check
	if mbean == "org.apache.activemq.artemis:broker=*" || mbean == fmt.Sprintf("org.apache.activemq.artemis:broker=%q", b.BrokerName) {
		brokerKey := fmt.Sprintf("org.apache.activemq.artemis:broker=%q", b.BrokerName)
		activeStatus := b.Active
		if b.SimulateStandby {
			activeStatus = false
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value": map[string]interface{}{
				brokerKey: map[string]interface{}{
					"TotalMessagesAdded":           1500,
					"TotalMessagesAcknowledged":    1200,
					"TotalConsumerCount":           len(b.Consumers),
					"TotalConnectionCount":         len(b.Connections),
					"AddressMemoryUsagePercentage": 25,
					"DiskStoreUsage":               10,
					"Uptime":                       "2h 30m",
					"NodeID":                       b.NodeID,
					"Name":                         b.BrokerName,
					"Active":                       activeStatus,
				},
			},
		})
		return
	}

	// 3. JVM Operating System read
	if mbean == "java.lang:type=OperatingSystem" {
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value": map[string]interface{}{
				"ProcessCpuLoad": 0.15,
				"SystemCpuLoad":  0.25,
			},
		})
		return
	}

	// 4. Queues List & Detail read
	if strings.Contains(mbean, "subcomponent=queues") {
		matchedQueues := make(map[string]interface{})
		for _, q := range b.Queues {
			// Check if mbean matches this queue specifically or wildcard
			if strings.Contains(mbean, "queue=*") || strings.Contains(mbean, fmt.Sprintf("queue=%q", q.Name)) || strings.Contains(mbean, "queue="+q.Name) {
				mbeanKey := fmt.Sprintf("org.apache.activemq.artemis:broker=%q,component=addresses,address=%q,subcomponent=queues,routing-type=%q,queue=%q",
					b.BrokerName, q.Address, strings.ToLower(q.RoutingType), q.Name)
				matchedQueues[mbeanKey] = map[string]interface{}{
					"Name":                 q.Name,
					"Address":              q.Address,
					"RoutingType":          q.RoutingType,
					"MessageCount":         q.MessageCount,
					"ConsumerCount":        q.ConsumerCount,
					"MessagesAdded":        q.MessagesAdded,
					"MessagesAcknowledged": q.MessagesAcknowledged,
					"DeliveringCount":      q.DeliveringCount,
					"MessagesExpired":      q.MessagesExpired,
					"MessagesKilled":       q.MessagesKilled,
					"Paused":               q.Paused,
					"Temporary":            q.Temporary,
					"Filter":               q.Filter,
					"ID":                   q.ID,
					"User":                 q.User,
					"Durable":              q.Durable,
					"PurgeOnNoConsumers":   q.PurgeOnNoConsumers,
					"MaxConsumers":         q.MaxConsumers,
					"PersistentSize":       q.StoreMessageSize,
					"MemoryUsageBytes":     q.StoreMessageSize,
					"ScheduledCount":       0,
				}
			}
		}

		if len(matchedQueues) == 0 {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 404, "error": "No MBean found"})
			return
		}

		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value":  matchedQueues,
		})
		return
	}

	// 5. Addresses list read
	if strings.Contains(mbean, "component=addresses,address=*") || strings.Contains(mbean, "component=addresses") {
		matchedAddrs := make(map[string]interface{})
		for _, addr := range b.Addresses {
			mbeanKey := fmt.Sprintf("org.apache.activemq.artemis:broker=%q,component=addresses,address=%q", b.BrokerName, addr.Name)
			matchedAddrs[mbeanKey] = map[string]interface{}{
				"Address":          addr.Name,
				"RoutingTypes":     addr.RoutingTypes,
				"QueueNames":       addr.QueueNames,
				"NumberOfMessages": addr.NumberOfMessages,
				"AddressSize":      addr.AddressSize,
				"IsPaging":         addr.IsPaging,
				"Paused":           addr.Paused,
			}
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value":  matchedAddrs,
		})
		return
	}

	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 404, "error": "MBean not found"})
}

func (b *MockArtemisBroker) handleExec(w http.ResponseWriter, mbean, op string, args []interface{}) {
	b.ExecutedOps = append(b.ExecutedOps, fmt.Sprintf("%s -> %s(%v)", mbean, op, args))

	// 1. Connection listing
	if op == "listConnectionsAsJSON()" {
		var list []MockConnectionState
		for _, c := range b.Connections {
			list = append(list, *c)
		}
		data, _ := json.Marshal(list)
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value":  string(data),
		})
		return
	}

	// 2. Consumer listing
	if op == "listConsumersAsJSON()" || strings.HasPrefix(op, "listConsumersAsJSON(") {
		var list []MockConsumerState
		for _, c := range b.Consumers {
			list = append(list, *c)
		}
		data, _ := json.Marshal(list)
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": 200,
			"value":  string(data),
		})
		return
	}

	// 3. QueueControl operations
	if strings.Contains(mbean, "subcomponent=queues") {
		// Identify target queue
		var targetQueue *MockQueueState
		for qName, q := range b.Queues {
			if strings.Contains(mbean, fmt.Sprintf("queue=%q", qName)) || strings.Contains(mbean, "queue="+qName) {
				targetQueue = q
				break
			}
		}

		if targetQueue == nil {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 404, "error": "Queue MBean not found"})
			return
		}

		switch op {
		case "pause()":
			targetQueue.Paused = true
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": nil})
			return
		case "resume()":
			targetQueue.Paused = false
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": nil})
			return
		case "resetMessageCounter()":
			targetQueue.MessagesAdded = targetQueue.MessageCount
			targetQueue.MessagesAcknowledged = 0
			targetQueue.MessagesExpired = 0
			targetQueue.MessagesKilled = 0
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": nil})
			return
		case "removeAllMessages()":
			targetQueue.MessageCount = 0
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": 0})
			return
		}
	}

	// 4. AddressControl operations
	if strings.Contains(mbean, "component=addresses") && !strings.Contains(mbean, "subcomponent=queues") {
		var targetAddress *MockAddressState
		for addrName, addr := range b.Addresses {
			if strings.Contains(mbean, fmt.Sprintf("address=%q", addrName)) || strings.Contains(mbean, "address="+addrName) {
				targetAddress = addr
				break
			}
		}

		if targetAddress == nil {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 404, "error": "Address MBean not found"})
			return
		}

		switch op {
		case "pause()":
			targetAddress.Paused = true
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": nil})
			return
		case "resume()":
			targetAddress.Paused = false
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": nil})
			return
		}
	}

	// 5. ActiveMQServerControl operations
	if strings.HasPrefix(op, "closeConnectionWithID(") {
		if len(args) > 0 {
			connID, _ := args[0].(string)
			delete(b.Connections, connID)
			// Drop related consumers
			for cid, c := range b.Consumers {
				if c.ConnectionID == connID {
					delete(b.Consumers, cid)
				}
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": true})
			return
		}
	}

	if strings.HasPrefix(op, "closeConsumerWithID(") || op == "closeConsumer(java.lang.String)" {
		if len(args) == 2 {
			// sessionID, consumerID
			consID, _ := args[1].(string)
			delete(b.Consumers, consID)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": true})
			return
		} else if len(args) == 1 {
			consID, _ := args[0].(string)
			delete(b.Consumers, consID)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": true})
			return
		}
	}

	// Fallback generic operations
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": 200, "value": true})
}
