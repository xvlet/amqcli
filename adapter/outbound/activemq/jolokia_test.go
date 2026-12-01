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
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		switch {
		case req.Type == "read" && req.Mbean == "org.apache.activemq:type=Broker,brokerName=*" && req.Attribute == "BrokerName":
			resolveCalls++
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq:type=Broker,brokerName=prod-classic-01":{"BrokerName":"prod-classic-01"}}}`))
		case req.Type == "read" && strings.Contains(req.Mbean, "connector=clientConnectors") && req.Attribute == "ClientId,RemoteAddress":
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

func TestJolokiaClient_ZeroFake_NoRegexPIDOrUptimeFabrication(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if strings.Contains(req.Mbean, "destinationType=Queue") {
			_, _ = w.Write([]byte(`{
				"status": 200,
				"value": {
					"org.apache.activemq:type=Broker,brokerName=b1,destinationType=Queue,destinationName=ORDERS,endpoint=Consumer,clientId=ID_app-45678-1700000000000-1_1,consumerId=ID_app-45678-1700000000000-1_1_1_1": {
						"ClientId": "ID:app-45678-1700000000000-1:1",
						"ConnectionId": "ID:app-45678-1700000000000-1:1",
						"EnqueueCounter": 10,
						"DequeueCounter": 7,
						"PendingQueueSize": 3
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
	if len(consumers) != 1 {
		t.Fatalf("expected 1 consumer, got %d", len(consumers))
	}
	if consumers[0].PID != "" {
		t.Errorf("Zero-Fake violation: PID must not be regex-fabricated from ClientId, got %q", consumers[0].PID)
	}
	if consumers[0].Uptime != "" {
		t.Errorf("Zero-Fake violation: Uptime must not be regex-fabricated from ClientId timestamp, got %q", consumers[0].Uptime)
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
