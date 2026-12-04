package activemq

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

func TestJolokiaClient_GetJVMStats_FullSuccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=Memory"},
				"value": {
					"HeapMemoryUsage": {"used": 1048576, "max": 2097152},
					"NonHeapMemoryUsage": {"used": 524288}
				}
			},
			{
				"request": {"mbean": "java.lang:type=Threading"},
				"value": {
					"ThreadCount": 42,
					"PeakThreadCount": 50
				}
			},
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": {
					"OpenFileDescriptorCount": 128,
					"MaxFileDescriptorCount": 1048576
				}
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("GetJVMStats returned unexpected error: %v", err)
	}

	if stats.HeapMemoryUsed != 1048576 || stats.HeapMemoryMax != 2097152 {
		t.Errorf("Heap memory mismatch: got used=%d, max=%d", stats.HeapMemoryUsed, stats.HeapMemoryMax)
	}
	if stats.NonHeapMemoryUsed != 524288 {
		t.Errorf("Non-heap memory mismatch: got used=%d", stats.NonHeapMemoryUsed)
	}
	if stats.ThreadCount != 42 || stats.PeakThreadCount != 50 {
		t.Errorf("Thread count mismatch: got current=%d, peak=%d", stats.ThreadCount, stats.PeakThreadCount)
	}
	if stats.OpenFileDescriptorCount != 128 || stats.MaxFileDescriptorCount != 1048576 {
		t.Errorf("File descriptor count mismatch: got open=%d, max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_EmptyOrMissingOS(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=Memory"},
				"value": {
					"HeapMemoryUsage": {"used": 1048576, "max": 2097152}
				}
			},
			{
				"request": {"mbean": "java.lang:type=Threading"},
				"value": {
					"ThreadCount": 10
				}
			},
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": null
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.OpenFileDescriptorCount != 0 || stats.MaxFileDescriptorCount != 0 {
		t.Errorf("expected 0 for missing OS attributes, got open=%d max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_FloatFDConversion(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": {
					"OpenFileDescriptorCount": 256.0,
					"MaxFileDescriptorCount": 65536.0
				}
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.OpenFileDescriptorCount != 256 || stats.MaxFileDescriptorCount != 65536 {
		t.Errorf("failed to parse float FD numbers: got open=%d max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_InvalidJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`not json`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	_, err := client.GetJVMStats()
	if err == nil {
		t.Fatal("expected error on invalid JSON, got nil")
	}
}

func TestJolokiaClient_GetJVMStats_HTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	_, err := client.GetJVMStats()
	if err == nil {
		t.Fatal("expected error on HTTP 500 status, got nil")
	}
}

func TestJolokiaClient_GetJVMStats_IndividualErrorResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		// Individual error for OS MBean (e.g. unsupported platform)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=Memory"},
				"value": {
					"HeapMemoryUsage": {"used": 1024, "max": 2048}
				}
			},
			{
				"request": {"mbean": "java.lang:type=Threading"},
				"value": {
					"ThreadCount": 5
				}
			},
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"status": 404,
				"error": "javax.management.InstanceNotFoundException"
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	_, err := client.GetJVMStats()
	if err == nil {
		t.Fatal("Zero-Fake violation: expected error when individual batch MBean returns status 404, got nil")
	}
	if !strings.Contains(err.Error(), "OperatingSystem") && !strings.Contains(err.Error(), "404") {
		t.Errorf("expected error to reference failing MBean/status, got: %v", err)
	}
}

func TestJolokiaClient_GetJVMStats_NegativeFDs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": {
					"OpenFileDescriptorCount": -1,
					"MaxFileDescriptorCount": -1
				}
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stats.OpenFileDescriptorCount != 0 || stats.MaxFileDescriptorCount != 0 {
		t.Errorf("expected negative FDs to be ignored (remain 0), got open=%d max=%d", stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	}
}

func TestJolokiaClient_GetJVMStats_SingleObjectResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		// Error object returned instead of array
		_, _ = w.Write([]byte(`{
			"status": 500,
			"error": "internal error"
		}`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	_, err := client.GetJVMStats()
	if err == nil {
		t.Fatal("expected error when single object error returned instead of array, got nil")
	}
}

func TestJolokiaClient_GetJVMStats_RuntimeAndOSMetrics(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[
			{
				"status": 200,
				"request": {"mbean": "java.lang:type=OperatingSystem"},
				"value": {
					"Arch": "amd64",
					"AvailableProcessors": 8,
					"SystemLoadAverage": 1.25,
					"SystemCpuLoad": 0.42,
					"TotalPhysicalMemorySize": 16000000000,
					"FreePhysicalMemorySize": 6000000000
				}
			},
			{
				"status": 200,
				"request": {"mbean": "java.lang:type=Runtime"},
				"value": {
					"StartTime": 1700000000000,
					"Uptime": 3600000
				}
			}
		]`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	stats, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("GetJVMStats failed: %v", err)
	}
	if stats.Arch != "amd64" {
		t.Errorf("Arch = %q, want amd64", stats.Arch)
	}
	if stats.StartTime != 1700000000000 || stats.UptimeMillis != 3600000 {
		t.Errorf("Runtime mismatch: StartTime=%d UptimeMillis=%d", stats.StartTime, stats.UptimeMillis)
	}
	if stats.SystemCPUUsage < 41.9 || stats.SystemCPUUsage > 42.1 {
		t.Errorf("SystemCPUUsage = %v, want ~42.0", stats.SystemCPUUsage)
	}
	if stats.SystemMemoryTotal != 16000000000 || stats.SystemMemoryUsed != 10000000000 {
		t.Errorf("SystemMemory mismatch: total=%d used=%d", stats.SystemMemoryTotal, stats.SystemMemoryUsed)
	}
}

func TestJolokiaClient_ZeroFake_LazyBrokerNameAndRealClassicOps(t *testing.T) {
	var ops []string
	var mbeans []string
	resolveCalls := 0

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Type      string        `json:"type"`
			Mbean     string        `json:"mbean"`
			Attribute interface{}   `json:"attribute"`
			Operation string        `json:"operation"`
			Arguments []interface{} `json:"arguments"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		attrList, isAttrArray := req.Attribute.([]interface{})
		isClientConnAttrs := isAttrArray && len(attrList) == 2 && attrList[0] == "ClientId" && attrList[1] == "RemoteAddress"

		switch {
		case req.Type == "read" && req.Mbean == "org.apache.activemq:type=Broker,brokerName=*" && req.Attribute == "BrokerName":
			resolveCalls++
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq:type=Broker,brokerName=prod-classic-01":{"BrokerName":"prod-classic-01"}}}`))
		case req.Type == "read" && strings.Contains(req.Mbean, "connector=clientConnectors") && isClientConnAttrs:
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq:type=Broker,brokerName=prod-classic-01,connector=clientConnectors,connectorName=openwire,connectionViewType=clientId,connectionName=client-42":{"ClientId":"client-42","RemoteAddress":"tcp://10.0.0.5:51234"}}}`))
		case req.Type == "exec":
			ops = append(ops, req.Operation)
			mbeans = append(mbeans, req.Mbean)
			_, _ = w.Write([]byte(`{"status":200,"value":null}`))
		default:
			_, _ = w.Write([]byte(`{"status":404,"error":"InstanceNotFoundException"}`))
		}
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	if got := client.getBrokerName(); got != "" {
		t.Fatalf("Zero-Fake violation: NewJolokiaClient must start with empty brokerName, got %q", got)
	}

	if err := client.PauseQueue("ORDERS", ""); err != nil {
		t.Fatalf("PauseQueue failed: %v", err)
	}
	if err := client.ResumeQueue("ORDERS", ""); err != nil {
		t.Fatalf("ResumeQueue failed: %v", err)
	}
	if err := client.ResetQueueMessageCounter("ORDERS", ""); err != nil {
		t.Fatalf("ResetQueueMessageCounter failed: %v", err)
	}
	if err := client.CloseConnection("client-42"); err != nil {
		t.Fatalf("CloseConnection failed: %v", err)
	}

	if resolveCalls != 1 {
		t.Errorf("expected brokerName to be resolved lazily once and cached, got %d calls", resolveCalls)
	}
	if got := client.getBrokerName(); got != "prod-classic-01" {
		t.Errorf("expected resolved brokerName 'prod-classic-01', got %q", got)
	}

	wantOps := []string{"pause", "resume", "resetStatistics", "stop"}
	if len(ops) != len(wantOps) {
		t.Fatalf("expected %d exec ops %v, got %v", len(wantOps), wantOps, ops)
	}
	for i, want := range wantOps {
		if ops[i] != want {
			t.Errorf("op[%d] = %q, want %q", i, ops[i], want)
		}
		if !strings.Contains(mbeans[i], "brokerName=prod-classic-01") {
			t.Errorf("mbean[%d] = %q, expected resolved brokerName=prod-classic-01", i, mbeans[i])
		}
	}
}

func TestJolokiaClient_ZeroFake_UnsupportedOpsReturnErrUnsupported(t *testing.T) {
	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: "http://127.0.0.1:1/api/jolokia"})

	checks := []struct {
		name string
		err  error
	}{
		{"PauseAddress", client.PauseAddress("ADDR")},
		{"ResumeAddress", client.ResumeAddress("ADDR")},
		{"CloseConsumer", client.CloseConsumer("cons-1")},
		{"CloseSession", client.CloseSession("conn-1", "sess-1")},
		{"CreateAddress", client.CreateAddress("ADDR", "ANYCAST")},
		{"DeleteAddress", client.DeleteAddress("ADDR", false)},
		{"ChangeMessagePriority", client.ChangeMessagePriority("Q1", "", "m1", 5)},
	}

	if _, err := client.GetAddresses(); !errors.Is(err, domain.ErrUnsupported) {
		t.Errorf("GetAddresses: expected ErrUnsupported, got %v", err)
	}
	if _, err := client.GetSessions(); !errors.Is(err, domain.ErrUnsupported) {
		t.Errorf("GetSessions: expected ErrUnsupported, got %v", err)
	}
	if _, err := client.GetSessionsByConnection("conn-1"); !errors.Is(err, domain.ErrUnsupported) {
		t.Errorf("GetSessionsByConnection: expected ErrUnsupported, got %v", err)
	}
	if _, err := client.GetTopologyResources(); !errors.Is(err, domain.ErrUnsupported) {
		t.Errorf("GetTopologyResources: expected ErrUnsupported, got %v", err)
	}
	if _, err := client.ExpireMessages("Q1", "", ""); !errors.Is(err, domain.ErrUnsupported) {
		t.Errorf("ExpireMessages: expected ErrUnsupported, got %v", err)
	}

	for _, tc := range checks {
		if !errors.Is(tc.err, domain.ErrUnsupported) {
			t.Errorf("%s: expected errors.Is(err, domain.ErrUnsupported), got %v", tc.name, tc.err)
		}
	}
}

func TestJolokiaClient_ParseClientIDMetrics(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if strings.Contains(req.Mbean, "destinationType=Queue") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq:type=Broker,brokerName=b1,destinationType=Queue,destinationName=ORDERS,endpoint=Consumer,clientId=ID_app-45678-1700000000000-1_1,consumerId=c1": {
						"ClientId": "ID:DIR-N-0200-41131-1700000000000-3:1",
						"ConnectionId": "ID:DIR-N-0200-41131-1700000000000-3:1",
						"EnqueueCounter": 10,
						"DequeueCounter": 7,
						"PendingQueueSize": 3
					},
					"org.apache.activemq:type=Broker,brokerName=b1,destinationType=Queue,destinationName=ORDERS,endpoint=Consumer,clientId=radt-2098605-1700000000000-435,consumerId=c2": {
						"ClientId": "radt-2098605-1700000000000-435",
						"ConnectionId": "ID:DIR-N-0200-52004-1700000000000-1:1",
						"EnqueueCounter": 5,
						"DequeueCounter": 5,
						"PendingQueueSize": 0
					},
					"org.apache.activemq:type=Broker,brokerName=b1,destinationType=Queue,destinationName=ORDERS,endpoint=Consumer,clientId=simple-client,consumerId=c3": {
						"ClientId": "simple-client",
						"ConnectionId": "ID:DIR-N-0200-52005-1700000000000-2:1",
						"EnqueueCounter": 1,
						"DequeueCounter": 1,
						"PendingQueueSize": 0
					}
				}
			}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	consumers, err := client.GetAllConsumers()
	if err != nil {
		t.Fatalf("GetAllConsumers failed: %v", err)
	}
	if len(consumers) != 3 {
		t.Fatalf("expected 3 consumers, got %d", len(consumers))
	}

	byClient := make(map[string]domain.Consumer, len(consumers))
	for _, c := range consumers {
		byClient[c.ClientID] = c
	}

	// 1. Default ActiveMQ ID: prefix -> must NOT extract port 41131 as PID, but Uptime parses timestamp
	def := byClient["ID:DIR-N-0200-41131-1700000000000-3:1"]
	if def.PID != "" {
		t.Errorf("default ID: ClientId must not extract port as PID, got %q", def.PID)
	}
	if def.Uptime == "" {
		t.Errorf("default ID: ClientId with embedded timestamp should populate Uptime, got empty")
	}

	// 2. Documented [App]-[PID]-[UnixTimestamp]-[Worker] format -> PID & Uptime extracted
	radt := byClient["radt-2098605-1700000000000-435"]
	if radt.PID != "2098605" {
		t.Errorf("custom ClientId PID = %q, want %q", radt.PID, "2098605")
	}
	if radt.Uptime == "" {
		t.Errorf("custom ClientId Uptime should be populated, got empty")
	}

	// 3. Plain ClientId without PID/timestamp -> both empty (UI renders "-")
	plain := byClient["simple-client"]
	if plain.PID != "" || plain.Uptime != "" {
		t.Errorf("plain ClientId expected empty PID/Uptime, got PID=%q Uptime=%q", plain.PID, plain.Uptime)
	}
}

func TestJolokiaClient_ZeroFake_HTTPErrorPropagation(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusInternalServerError} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code)
				_, _ = w.Write([]byte("error body"))
			}))
			defer server.Close()

			client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
			client.setBrokerName("b1")

			if _, err := client.GetQueues(); err == nil {
				t.Errorf("GetQueues swallowed HTTP %d", code)
			}
			if _, err := client.GetTopics(); err == nil {
				t.Errorf("GetTopics swallowed HTTP %d", code)
			}
			if _, err := client.GetConnections(); err == nil {
				t.Errorf("GetConnections swallowed HTTP %d", code)
			}
			if _, err := client.GetAllConsumers(); err == nil {
				t.Errorf("GetAllConsumers swallowed HTTP %d", code)
			}
			if _, err := client.GetAcceptors(); err == nil {
				t.Errorf("GetAcceptors swallowed HTTP %d", code)
			}
		})
	}
}

func TestJolokiaClient_GetAllProducers_DynamicAndStatic(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		switch {
		case strings.Contains(req.Mbean, "endpoint=Producer,"):
			_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
		case strings.Contains(req.Mbean, "endpoint=dynamicProducer,"):
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq:brokerName=b1,clientId=ID_DIR-N-0200-41131-1700000000000-3_312,endpoint=dynamicProducer,producerId=ID_DIR-N-0200-41131-1700000000000-3_312_-1_1,type=Broker": {
						"ProducerId": "ID:DIR-N-0200-41131-1700000000000-3:312:-1:1",
						"ClientId": "ID:DIR-N-0200-41131-1700000000000-3:312",
						"ConnectionId": "ID:DIR-N-0200-41131-1700000000000-3:312",
						"DestinationName": "APIRCV.RTN.A.LQ",
						"DestinationQueue": true,
						"DestinationTopic": false,
						"SentCount": 59,
						"TotalTimeBlocked": 12
					},
					"org.apache.activemq:brokerName=b1,clientId=radt-2098605-1700000000000-456,endpoint=dynamicProducer,producerId=ID_DIR-N-0200-41131-1700000000000-3_124_-1_1,type=Broker": {
						"ProducerId": "ID:DIR-N-0200-41131-1700000000000-3:124:-1:1",
						"ClientId": "radt-2098605-1700000000000-456",
						"ConnectionId": "ID:DIR-N-0200-41131-1700000000000-3:124",
						"DestinationName": "NOTSET",
						"DestinationQueue": false,
						"SentCount": 0
					}
				}
			}`))
		case strings.Contains(req.Mbean, "connectionViewType=clientId"):
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq:brokerName=b1,connectionName=ID_312,connectionViewType=clientId,connector=clientConnectors,connectorName=stomp,type=Broker": {
						"ClientId": "ID:DIR-N-0200-41131-1700000000000-3:312",
						"RemoteAddress": "tcp://127.0.0.1:45640"
					}
				}
			}`))
		case strings.Contains(req.Mbean, "destinationName=APIRCV.RTN.A.LQ") && !strings.Contains(req.Mbean, "endpoint=Consumer"):
			_, _ = w.Write([]byte(`{"status":200,"value":{"QueueSize":0,"ConsumerCount":30,"ProducerCount":0,"EnqueueCount":6000,"DequeueCount":6000}}`))
		default:
			_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
		}
	}))
	defer server.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: server.URL})
	client.setBrokerName("b1")

	qd, err := client.GetQueueDetail("APIRCV.RTN.A.LQ")
	if err != nil {
		t.Fatalf("GetQueueDetail failed: %v", err)
	}
	if len(qd.Producers) != 1 {
		t.Fatalf("expected 1 matched producer (NOTSET excluded), got %d: %+v", len(qd.Producers), qd.Producers)
	}
	p := qd.Producers[0]
	if p.ProducerID != "ID:DIR-N-0200-41131-1700000000000-3:312:-1:1" {
		t.Errorf("ProducerID = %q, want clean unescaped ProducerId attribute", p.ProducerID)
	}
	if p.DestinationType != "Queue" || p.SentCount != 59 || p.BlockedTime != 12 {
		t.Errorf("unexpected producer fields: %+v", p)
	}
	if p.RemoteAddress != "127.0.0.1:45640" {
		t.Errorf("RemoteAddress = %q, want 127.0.0.1:45640", p.RemoteAddress)
	}
	if qd.ProducerCount != 1 {
		t.Errorf("ProducerCount = %d, want 1 (synced from matched dynamic producers)", qd.ProducerCount)
	}
}

func TestJolokiaClient_GetTopicsAndDetail_MemoryAndStoreMetrics(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(req.Mbean, "destinationType=Topic,destinationName=*"):
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq:type=Broker,brokerName=localhost,destinationType=Topic,destinationName=ORDERS.EVENTS": {
						"Name": "ORDERS.EVENTS",
						"ConsumerCount": 3,
						"EnqueueCount": 120,
						"DequeueCount": 95,
						"MemoryPercentUsage": 24,
						"MemoryUsageByteCount": 262144,
						"MemoryLimit": 1048576,
						"StoreMessageSize": 524288
					}
				}
			}`))
		case strings.Contains(req.Mbean, "destinationType=Topic,destinationName=ORDERS.EVENTS") && !strings.Contains(req.Mbean, "endpoint=Consumer"):
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"Name": "ORDERS.EVENTS",
					"ConsumerCount": 3,
					"EnqueueCount": 120,
					"DequeueCount": 95,
					"MemoryPercentUsage": 24,
					"MemoryUsageByteCount": 262144,
					"StoreMessageSize": 524288
				}
			}`))
		case strings.Contains(req.Mbean, "endpoint=Consumer") || strings.Contains(req.Mbean, "endpoint=Producer") || strings.Contains(req.Mbean, "endpoint=dynamicProducer"):
			_, _ = w.Write([]byte(`{"status": 404, "error_type": "javax.management.InstanceNotFoundException", "error": "not found"}`))
		default:
			_, _ = w.Write([]byte(`{"status": 200, "value": {"org.apache.activemq:type=Broker,brokerName=localhost": {"BrokerName": "localhost"}}}`))
		}
	}))
	defer srv.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: srv.URL})
	client.setBrokerName("localhost")

	topics, err := client.GetTopics()
	if err != nil {
		t.Fatalf("GetTopics failed: %v", err)
	}
	if len(topics) != 1 {
		t.Fatalf("expected 1 topic, got %d", len(topics))
	}
	got := topics[0]
	if got.Name != "ORDERS.EVENTS" || got.MemoryPercentUsage != 24 || got.MemoryUsageBytes != 262144 || got.MemoryLimit != 1048576 || got.StoreMessageSize != 524288 {
		t.Errorf("unexpected topic metrics: %+v", got)
	}

	td, err := client.GetTopicDetail("ORDERS.EVENTS")
	if err != nil {
		t.Fatalf("GetTopicDetail failed: %v", err)
	}
	if td.MemoryPercentUsage != 24 || td.MemoryUsageBytes != 262144 || td.StoreMessageSize != 524288 {
		t.Errorf("unexpected TopicDetail metrics: %+v", td)
	}
}
