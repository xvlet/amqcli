package activemq

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/xvlet/amqcli/config"
)

func TestZeroFake_Factory_DetectQueueRepository_FailClosed(t *testing.T) {
	t.Run("all probes fail returns error instead of classic fallback", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("broker down"))
		}))
		defer server.Close()

		cfg := config.ActiveMQConfig{
			BrokerType: "auto",
			JolokiaURL: server.URL,
			Timeouts:   config.TimeoutsConfig{Probe: 500 * time.Millisecond},
		}

		repo, detected, err := DetectQueueRepository(cfg)
		if err == nil {
			t.Fatalf("Zero-Fake violation: expected error when all probes fail, got repo=%T detected=%q", repo, detected)
		}
		if repo != nil || detected != "" {
			t.Errorf("expected nil repo and empty detected type on failure, got (%T, %q)", repo, detected)
		}
	})

	t.Run("missing url and host returns error", func(t *testing.T) {
		repo, detected, err := DetectQueueRepository(config.ActiveMQConfig{})
		if err == nil || repo != nil || detected != "" {
			t.Fatalf("expected fail-closed error for empty config, got (%T, %q, %v)", repo, detected, err)
		}
	})

	t.Run("classic broker detected when artemis fails and classic succeeds", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			if strings.HasPrefix(req.Mbean, "org.apache.activemq:") {
				_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq:type=Broker,brokerName=classic-1":{"BrokerVersion":"5.18.4"}}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
		}))
		defer server.Close()

		cfg := config.ActiveMQConfig{
			BrokerType: "auto",
			JolokiaURL: server.URL,
		}
		repo, detected, err := DetectQueueRepository(cfg)
		if err != nil {
			t.Fatalf("DetectQueueRepository failed: %v", err)
		}
		if detected != "classic" {
			t.Errorf("detected = %q, want classic", detected)
		}
		if _, ok := repo.(*JolokiaClient); !ok {
			t.Errorf("expected *JolokiaClient, got %T", repo)
		}
	})

	t.Run("NewQueueRepository rejects unknown broker_type", func(t *testing.T) {
		repo, err := NewQueueRepository(config.ActiveMQConfig{BrokerType: "kafka"})
		if err == nil || repo != nil {
			t.Fatalf("expected error for unsupported broker_type, got (%T, %v)", repo, err)
		}
	})
}

func TestZeroFake_Artemis_GetConnectionsMeta_UnknownBeforeFetch(t *testing.T) {
	client := NewArtemisJolokiaClient(config.ActiveMQConfig{
		BrokerType: "artemis",
		JolokiaURL: "http://127.0.0.1:1/console/jolokia",
	})

	total, truncated, warning, known := client.GetConnectionsMeta()
	if known || total != 0 || truncated || warning != "" {
		t.Fatalf("expected (0, false, \"\", false) before fetch, got (%d, %v, %q, %v)", total, truncated, warning, known)
	}
}

func TestZeroFake_Artemis_TopologyResource_StartedPointerStates(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(req.Mbean, "component=bridges"):
			_, _ = w.Write([]byte(`{"status":200,"value":{
				"org.apache.activemq.artemis:broker=\"b1\",component=bridges,name=\"bridge-up\"":{"Name":"bridge-up","Started":true,"QueueName":"Q1","ForwardingAddress":"A1"},
				"org.apache.activemq.artemis:broker=\"b1\",component=bridges,name=\"bridge-down\"":{"Name":"bridge-down","Started":false,"QueueName":"Q2","ForwardingAddress":"A2"}
			}}`))
		case strings.Contains(req.Mbean, "component=diverts"):
			_, _ = w.Write([]byte(`{"status":200,"value":{
				"org.apache.activemq.artemis:broker=\"b1\",component=diverts,name=\"div-1\"":{"Name":"div-1","Address":"IN","ForwardingAddress":"OUT"}
			}}`))
		default:
			_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
		}
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	resources, err := client.GetTopologyResources()
	if err != nil {
		t.Fatalf("GetTopologyResources failed: %v", err)
	}
	if len(resources) != 3 {
		t.Fatalf("expected 3 resources, got %d", len(resources))
	}

	byName := make(map[string]*bool)
	for _, r := range resources {
		byName[r.Name] = r.Started
	}
	if byName["bridge-up"] == nil || !*byName["bridge-up"] {
		t.Errorf("expected bridge-up Started == &true, got %v", byName["bridge-up"])
	}
	if byName["bridge-down"] == nil || *byName["bridge-down"] {
		t.Errorf("expected bridge-down Started == &false, got %v", byName["bridge-down"])
	}
	if byName["div-1"] != nil {
		t.Errorf("Zero-Fake violation: stateless Divert must have Started == nil, got %v", *byName["div-1"])
	}
}

func TestZeroFake_Artemis_GetBrokerStats_RealFieldsAndNoFabrication(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Mbean == "org.apache.activemq.artemis:broker=*" {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"prod\"":{
				"NodeID":"node-1",
				"Name":"prod",
				"TotalConnectionCount":17,
				"TotalMessageCount":4200,
				"TotalMessagesAdded":5000,
				"TotalMessagesAcknowledged":800,
				"TotalConsumerCount":9,
				"FailoverOnServerShutdown":true,
				"MessageCounterMaxDayCount":10,
				"MessageCounterSamplePeriod":60000,
				"DiskStoreUsage":0.256
			}}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":200,"value":{"ProcessCpuLoad":0.15}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	stats, err := client.GetBrokerStats()
	if err != nil {
		t.Fatalf("GetBrokerStats failed: %v", err)
	}

	if stats.Active {
		t.Errorf("Zero-Fake violation: Active must remain false when Active/Started attributes are absent")
	}
	if stats.HasTotalProducerCount || stats.TotalProducerCount != 0 {
		t.Errorf("Zero-Fake violation: TotalProducerCount must NOT proxy TotalConnectionCount (got %d, has=%v)", stats.TotalProducerCount, stats.HasTotalProducerCount)
	}
	if stats.TotalConnectionCount != 17 {
		t.Errorf("TotalConnectionCount = %d, want 17", stats.TotalConnectionCount)
	}
	if stats.TotalMessageCount != 4200 {
		t.Errorf("TotalMessageCount = %d, want 4200", stats.TotalMessageCount)
	}
	if stats.StorePercentUsage != 26 {
		t.Errorf("StorePercentUsage = %d, want 26 (rounded from 0.256)", stats.StorePercentUsage)
	}
	if stats.FailoverOnServerShutdown == nil || !*stats.FailoverOnServerShutdown {
		t.Errorf("FailoverOnServerShutdown = %v, want &true", stats.FailoverOnServerShutdown)
	}
	if stats.MessageCounterMaxDayCount == nil || *stats.MessageCounterMaxDayCount != 10 {
		t.Errorf("MessageCounterMaxDayCount = %v, want &10", stats.MessageCounterMaxDayCount)
	}
	if stats.MessageCounterSamplePeriod == nil || *stats.MessageCounterSamplePeriod != 60000 {
		t.Errorf("MessageCounterSamplePeriod = %v, want &60000", stats.MessageCounterSamplePeriod)
	}
}

func TestZeroFake_Artemis_GetBrokerStatus_NoFallbacksToSubMBeansOrTotalConn(t *testing.T) {
	t.Run("does not fall back to TotalConnectionCount or fake HAPolicy", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\"":{
				"Version":"2.35.0",
				"Started":true,
				"TotalConnectionCount":99
			}}}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		status, err := client.GetBrokerStatus()
		if err != nil {
			t.Fatalf("GetBrokerStatus failed: %v", err)
		}
		if status.HAPolicy != "" {
			t.Errorf("Zero-Fake violation: HAPolicy = %q, want empty string", status.HAPolicy)
		}
		if status.ConnectionCount != 0 {
			t.Errorf("Zero-Fake violation: ConnectionCount = %d, must NOT fall back to TotalConnectionCount=99", status.ConnectionCount)
		}
	})

	t.Run("never reads component= sub-MBeans as broker status", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=acceptors,name=\"artemis\"":{
				"Started":true,
				"Name":"artemis"
			}}}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		if _, err := client.GetBrokerStatus(); err == nil {
			t.Fatalf("Zero-Fake violation: expected error when only component= sub-MBeans are returned")
		}
	})
}

func TestZeroFake_Artemis_GetJVMStats_BatchErrorOriginAndExtendedFields(t *testing.T) {
	t.Run("sends Origin header and reads all extended JVM fields", func(t *testing.T) {
		var gotOrigin string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotOrigin = r.Header.Get("Origin")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[
				{"status":200,"request":{"mbean":"java.lang:type=Memory"},"value":{"HeapMemoryUsage":{"used":100,"max":200},"NonHeapMemoryUsage":{"used":50}}},
				{"status":200,"request":{"mbean":"java.lang:type=Threading"},"value":{"ThreadCount":12,"PeakThreadCount":20}},
				{"status":200,"request":{"mbean":"java.lang:type=OperatingSystem"},"value":{"Arch":"aarch64","SystemCpuLoad":0.35,"TotalPhysicalMemorySize":8000,"FreePhysicalMemorySize":3000,"OpenFileDescriptorCount":64,"MaxFileDescriptorCount":4096}},
				{"status":200,"request":{"mbean":"java.lang:type=ClassLoading"},"value":{"LoadedClassCount":1234}},
				{"status":200,"request":{"mbean":"java.lang:type=Runtime"},"value":{"StartTime":1700000111000,"Uptime":90000}}
			]`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		stats, err := client.GetJVMStats()
		if err != nil {
			t.Fatalf("GetJVMStats failed: %v", err)
		}
		if gotOrigin == "" {
			t.Errorf("expected Origin header to be sent on Artemis GetJVMStats batch request")
		}
		if stats.StartTime != 1700000111000 || stats.UptimeMillis != 90000 {
			t.Errorf("Runtime fields mismatch: StartTime=%d UptimeMillis=%d", stats.StartTime, stats.UptimeMillis)
		}
		if stats.Arch != "aarch64" {
			t.Errorf("Arch = %q, want aarch64", stats.Arch)
		}
		if stats.SystemCPUUsage < 34.9 || stats.SystemCPUUsage > 35.1 {
			t.Errorf("SystemCPUUsage = %v, want ~35.0", stats.SystemCPUUsage)
		}
		if stats.SystemMemoryTotal != 8000 || stats.SystemMemoryUsed != 5000 {
			t.Errorf("SystemMemory mismatch: total=%d used=%d", stats.SystemMemoryTotal, stats.SystemMemoryUsed)
		}
		if stats.LoadedClassCount != 1234 {
			t.Errorf("LoadedClassCount = %d, want 1234", stats.LoadedClassCount)
		}
	})

	t.Run("batch item error propagates instead of silent partial zeros", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[
				{"status":200,"request":{"mbean":"java.lang:type=Memory"},"value":{"HeapMemoryUsage":{"used":100,"max":200}}},
				{"status":500,"error":"SecurityException","request":{"mbean":"java.lang:type=Runtime"}}
			]`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		if _, err := client.GetJVMStats(); err == nil {
			t.Fatalf("Zero-Fake violation: expected error when a JVM batch item returns status 500")
		}
	})
}

func TestZeroFake_Artemis_GetBrokerInfo_ErrorsOnEmptyOrNonArtemis(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"empty value map", `{"status":200,"value":{}}`},
		{"empty version string", `{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\"":{"Version":""}}}`},
		{"only component sub-MBean", `{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"A1\"":{"Version":"2.31.0"}}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()

			client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
			info, err := client.GetBrokerInfo()
			if err == nil {
				t.Fatalf("Zero-Fake violation: expected error for %s, got info=%q", tc.name, info)
			}
		})
	}
}

func TestZeroFake_Artemis_GetQueueDetail_And_GetTopicDetail(t *testing.T) {
	t.Run("GetQueueDetail errors when not found", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":200,"value":{}}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		if _, err := client.GetQueueDetail("MISSING.Q"); err == nil {
			t.Fatalf("Zero-Fake violation: expected error when queue is not found")
		}
	})

	t.Run("GetTopicDetail errors when not found", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":200,"value":{}}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		if _, err := client.GetTopicDetail("MISSING.T"); err == nil {
			t.Fatalf("Zero-Fake violation: expected error when topic is not found")
		}
	})

	t.Run("GetQueueDetail reads Paging and never fakes 127.0.0.1 or MemoryUsageBytes", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req JolokiaRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")

			if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
				_, _ = w.Write([]byte(`{"status":200,"value":{
					"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{
						"MessageCount":10,
						"PersistentSize":4096,
						"Paging":true
					}
				}}`))
				return
			}
			if req.Type == "exec" && req.Operation == "listConsumersAsJSON()" {
				_, _ = w.Write([]byte(`{"status":200,"value":"[{\"consumerID\":\"c1\",\"connectionID\":\"conn-no-addr\",\"sessionID\":\"s1\"}]"}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		qd, err := client.GetQueueDetail("Q1")
		if err != nil {
			t.Fatalf("GetQueueDetail failed: %v", err)
		}
		if !qd.Paging {
			t.Errorf("expected Paging=true")
		}
		if qd.StoreMessageSize != 4096 {
			t.Errorf("StoreMessageSize = %d, want 4096", qd.StoreMessageSize)
		}
		if qd.MemoryUsageBytes != 0 {
			t.Errorf("Zero-Fake violation: MemoryUsageBytes = %d, must NOT copy StoreMessageSize", qd.MemoryUsageBytes)
		}
		if len(qd.Consumers) != 1 {
			t.Fatalf("expected 1 consumer, got %d", len(qd.Consumers))
		}
		if qd.Consumers[0].RemoteAddress == "127.0.0.1" {
			t.Errorf("Zero-Fake violation: RemoteAddress must NOT be fabricated as 127.0.0.1")
		}
	})
}

func TestZeroFake_Artemis_GetQueues_ExpiredAndMaxConsumers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":200,"value":{
			"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q.NO_MAX\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q.NO_MAX\"":{
				"Name":"Q.NO_MAX",
				"MessagesExpired":0,
				"MessagesKilled":15
			},
			"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q.WITH_MAX\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q.WITH_MAX\"":{
				"Name":"Q.WITH_MAX",
				"MessagesExpired":3,
				"MessagesKilled":15,
				"MaxConsumers":-1
			}
		}}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	queues, err := client.GetQueues()
	if err != nil {
		t.Fatalf("GetQueues failed: %v", err)
	}
	if len(queues) != 2 {
		t.Fatalf("expected 2 queues, got %d", len(queues))
	}

	byName := make(map[string]int)
	for i, q := range queues {
		byName[q.Name] = i
	}

	qNoMax := queues[byName["Q.NO_MAX"]]
	if qNoMax.ExpiredCount != 0 {
		t.Errorf("Zero-Fake violation: ExpiredCount = %d, must NOT be overwritten by MessagesKilled=15", qNoMax.ExpiredCount)
	}
	if qNoMax.HasMaxConsumers || qNoMax.MaxConsumers != 0 {
		t.Errorf("Zero-Fake violation: absent MaxConsumers must not be fabricated as -1 (got %d, has=%v)", qNoMax.MaxConsumers, qNoMax.HasMaxConsumers)
	}

	qWithMax := queues[byName["Q.WITH_MAX"]]
	if qWithMax.ExpiredCount != 3 {
		t.Errorf("ExpiredCount = %d, want 3", qWithMax.ExpiredCount)
	}
	if !qWithMax.HasMaxConsumers || qWithMax.MaxConsumers != -1 {
		t.Errorf("expected HasMaxConsumers=true and MaxConsumers=-1, got (%v, %d)", qWithMax.HasMaxConsumers, qWithMax.MaxConsumers)
	}
}

func TestZeroFake_Artemis_Connection_ActiveSetAndSlowSet(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Operation == "listConnections(java.lang.String,int,int)" {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\"":"{\"count\":2,\"data\":[{\"connectionID\":\"c-unknown\",\"clientID\":\"a-unknown\"},{\"connectionID\":\"c-known\",\"clientID\":\"b-known\",\"active\":true,\"slow\":true}]}"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	conns, err := client.GetConnections()
	if err != nil {
		t.Fatalf("GetConnections failed: %v", err)
	}
	if len(conns) != 2 {
		t.Fatalf("expected 2 connections, got %d", len(conns))
	}

	// Sorted by ClientID: a-unknown, b-known
	cUnknown := conns[0]
	if cUnknown.ActiveSet || cUnknown.SlowSet || cUnknown.Active || cUnknown.Slow {
		t.Errorf("Zero-Fake violation: absent active/slow must keep ActiveSet=false, SlowSet=false; got %+v", cUnknown)
	}
	cKnown := conns[1]
	if !cKnown.ActiveSet || !cKnown.Active || !cKnown.SlowSet || !cKnown.Slow {
		t.Errorf("expected explicit active=true, slow=true to set ActiveSet/SlowSet, got %+v", cKnown)
	}
}

func TestZeroFake_Artemis_Consumer_NoRegexPIDOrUptimeAndNoAliasing(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(req.Operation, "listConsumersAsJSON") {
			_, _ = w.Write([]byte(`{"status":200,"value":"[{\"consumerID\":\"cons-54321-1700000000000\",\"connectionID\":\"conn-99999\",\"sessionID\":\"sess-88888-1700000000000\",\"queueName\":\"Q1\",\"deliveringCount\":7,\"messagesAcknowledged\":11}]"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	consumers, err := client.GetAllConsumers()
	if err != nil {
		t.Fatalf("GetAllConsumers failed: %v", err)
	}
	if len(consumers) != 1 {
		t.Fatalf("expected 1 consumer, got %d", len(consumers))
	}
	c := consumers[0]
	if c.PID != "" {
		t.Errorf("Zero-Fake violation: PID fabricated via regex: %q", c.PID)
	}
	if c.Uptime != "" {
		t.Errorf("Zero-Fake violation: Uptime fabricated without CreationTime: %q", c.Uptime)
	}
	if c.ClientID != "" {
		t.Errorf("Zero-Fake violation: ClientID aliased SessionID: %q", c.ClientID)
	}
	if c.SessionID != "sess-88888-1700000000000" {
		t.Errorf("SessionID = %q, want sess-88888-1700000000000", c.SessionID)
	}
	if c.PendingQueueSize != 0 {
		t.Errorf("Zero-Fake violation: PendingQueueSize = %d, must NOT copy deliveringCount=7", c.PendingQueueSize)
	}
}

func TestZeroFake_Artemis_RemoveAndRetryMessage_FailOnFalseOrZero(t *testing.T) {
	modes := []struct {
		name string
		val  string
	}{
		{"boolean false", `false`},
		{"zero count", `0`},
		{"negative count", `-1`},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req JolokiaRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				w.Header().Set("Content-Type", "application/json")
				if req.Type == "read" {
					_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{}}}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":200,"value":` + tc.val + `}`))
			}))
			defer server.Close()

			client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})

			if err := client.RemoveMessage("Q1", "12345"); err == nil {
				t.Errorf("Zero-Fake violation: RemoveMessage(numeric) succeeded when broker returned %s", tc.val)
			}
			if err := client.RemoveMessage("Q1", "ID:abc-1"); err == nil {
				t.Errorf("Zero-Fake violation: RemoveMessage(filter) succeeded when broker returned %s", tc.val)
			}
			if err := client.RetryMessage("Q1", "12345"); err == nil {
				t.Errorf("Zero-Fake violation: RetryMessage(numeric) succeeded when broker returned %s", tc.val)
			}
			if err := client.RetryMessage("Q1", "ID:abc-1"); err == nil {
				t.Errorf("Zero-Fake violation: RetryMessage(filter) succeeded when broker returned %s", tc.val)
			}
		})
	}
}

func TestZeroFake_Artemis_BrowseQueueViaJolokia_NeverFallsBackToUnfiltered(t *testing.T) {
	var seenOps []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Type == "read" {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{}}}`))
			return
		}
		seenOps = append(seenOps, req.Operation)
		if req.Operation == "browse()" {
			_, _ = w.Write([]byte(`{"status":200,"value":[{"messageID":1,"text":"unfiltered-leak"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":500,"error":"invalid filter syntax"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	msgs, err := client.BrowseQueueViaJolokia("Q1", 10, "JMSCorrelationID = 'abc'")
	if err == nil {
		t.Fatalf("Zero-Fake violation: expected error when filtered browse fails, got %d messages", len(msgs))
	}
	for _, op := range seenOps {
		if op == "browse()" {
			t.Errorf("Zero-Fake violation: BrowseQueueViaJolokia fell back to unfiltered browse() when filter was set")
		}
	}
}

func TestZeroFake_Artemis_SendMessageViaJolokia_HonorsPersistentAndDurableHeader(t *testing.T) {
	cases := []struct {
		name        string
		headers     map[string]string
		wantDurable bool
	}{
		{"default durable true", map[string]string{"x-foo": "bar"}, true},
		{"persistent false", map[string]string{"persistent": "false", "x-foo": "bar"}, false},
		{"durable false", map[string]string{"durable": "false"}, false},
		{"persistent 0", map[string]string{"persistent": "0"}, false},
		{"persistent true", map[string]string{"persistent": "true"}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var capturedArgs []interface{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req JolokiaRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				w.Header().Set("Content-Type", "application/json")
				if req.Type == "read" {
					_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{}}}`))
					return
				}
				capturedArgs = req.Arguments
				_, _ = w.Write([]byte(`{"status":200,"value":"ok"}`))
			}))
			defer server.Close()

			client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
			if err := client.SendMessageViaJolokia("Q1", "ANYCAST", "hello", tc.headers); err != nil {
				t.Fatalf("SendMessageViaJolokia failed: %v", err)
			}
			if len(capturedArgs) < 4 {
				t.Fatalf("expected >=4 args, got %v", capturedArgs)
			}
			gotDurable, ok := capturedArgs[3].(bool)
			if !ok || gotDurable != tc.wantDurable {
				t.Errorf("durable arg = %v (ok=%v), want %v", capturedArgs[3], ok, tc.wantDurable)
			}
			hdrMap, _ := capturedArgs[0].(map[string]interface{})
			if _, exists := hdrMap["persistent"]; exists {
				t.Errorf("expected persistent header to be consumed into durable flag, still in headers map: %v", hdrMap)
			}
			if _, exists := hdrMap["durable"]; exists {
				t.Errorf("expected durable header to be consumed into durable flag, still in headers map: %v", hdrMap)
			}
		})
	}
}

func TestZeroFake_Artemis_HTTPErrorPropagation_Vs_InstanceNotFound(t *testing.T) {
	t.Run("HTTP 401/403/404/500 propagate errors across list methods", func(t *testing.T) {
		for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusInternalServerError} {
			t.Run(http.StatusText(code), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(code)
					_, _ = w.Write([]byte("upstream http failure"))
				}))
				defer server.Close()

				client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})

				if _, err := client.GetQueues(); err == nil {
					t.Errorf("GetQueues swallowed HTTP %d", code)
				}
				if _, err := client.GetTopics(); err == nil {
					t.Errorf("GetTopics swallowed HTTP %d", code)
				}
				if _, err := client.GetAddresses(); err == nil {
					t.Errorf("GetAddresses swallowed HTTP %d", code)
				}
				if _, err := client.GetAcceptors(); err == nil {
					t.Errorf("GetAcceptors swallowed HTTP %d", code)
				}
				if _, err := client.GetConnections(); err == nil {
					t.Errorf("GetConnections swallowed HTTP %d", code)
				}
				if _, err := client.GetAllConsumers(); err == nil {
					t.Errorf("GetAllConsumers swallowed HTTP %d", code)
				}
				if _, err := client.GetAllProducers(); err == nil {
					t.Errorf("GetAllProducers swallowed HTTP %d", code)
				}
				if _, err := client.GetTopologyResources(); err == nil {
					t.Errorf("GetTopologyResources swallowed HTTP %d", code)
				}
			})
		}
	})

	t.Run("Jolokia InstanceNotFoundException yields empty slices", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException: No MBean"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})

		if queues, err := client.GetQueues(); err != nil || len(queues) != 0 {
			t.Errorf("GetQueues on InstanceNotFoundException = (%d, %v), want (0, nil)", len(queues), err)
		}
		if topics, err := client.GetTopics(); err != nil || len(topics) != 0 {
			t.Errorf("GetTopics on InstanceNotFoundException = (%d, %v), want (0, nil)", len(topics), err)
		}
		if addrs, err := client.GetAddresses(); err != nil || len(addrs) != 0 {
			t.Errorf("GetAddresses on InstanceNotFoundException = (%d, %v), want (0, nil)", len(addrs), err)
		}
		if accs, err := client.GetAcceptors(); err != nil || len(accs) != 0 {
			t.Errorf("GetAcceptors on InstanceNotFoundException = (%d, %v), want (0, nil)", len(accs), err)
		}
		if topo, err := client.GetTopologyResources(); err != nil || len(topo) != 0 {
			t.Errorf("GetTopologyResources on InstanceNotFoundException = (%d, %v), want (0, nil)", len(topo), err)
		}
	})
}

func TestBuildJolokiaOrigin(t *testing.T) {
	tests := []struct {
		name   string
		rawURL string
		want   string
	}{
		{
			name:   "http 127.0.0.1 with port",
			rawURL: "http://127.0.0.1:8161/console/jolokia",
			want:   "http://localhost:8161",
		},
		{
			name:   "https 127.0.0.1 with port",
			rawURL: "https://127.0.0.1:8443/x",
			want:   "https://localhost:8443",
		},
		{
			name:   "non-127.0.0.1 host preserved",
			rawURL: "http://broker.internal:8161/api/jolokia",
			want:   "http://broker.internal:8161",
		},
		{
			name:   "empty string falls back to default origin",
			rawURL: "",
			want:   "http://localhost:8161",
		},
		{
			name:   "malformed URL falls back to default origin",
			rawURL: "not-a-valid-url",
			want:   "http://localhost:8161",
		},
		{
			name:   "non-http scheme falls back to default origin",
			rawURL: "ftp://127.0.0.1:8161/jolokia",
			want:   "http://localhost:8161",
		},
		{
			name:   "http 127.0.0.1 without port",
			rawURL: "http://127.0.0.1/jolokia",
			want:   "http://localhost",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := buildJolokiaOrigin(tc.rawURL)
			if got != tc.want {
				t.Errorf("buildJolokiaOrigin(%q) = %q, want %q", tc.rawURL, got, tc.want)
			}

			// Verify both Classic and Artemis clients produce the exact same Origin header.
			classic := &JolokiaClient{url: tc.rawURL}
			req, err := http.NewRequest(http.MethodPost, "http://example.invalid/jolokia", nil)
			if err != nil {
				t.Fatalf("failed to build request: %v", err)
			}
			classic.setCommonHeaders(req)
			if gotClassic := req.Header.Get("Origin"); gotClassic != tc.want {
				t.Errorf("JolokiaClient.setCommonHeaders Origin for %q = %q, want %q", tc.rawURL, gotClassic, tc.want)
			}

			artemis := &ArtemisJolokiaClient{url: tc.rawURL}
			if gotArtemis := artemis.buildOrigin(); gotArtemis != tc.want {
				t.Errorf("ArtemisJolokiaClient.buildOrigin for %q = %q, want %q", tc.rawURL, gotArtemis, tc.want)
			}
		})
	}
}
