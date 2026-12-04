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
	"github.com/xvlet/amqcli/domain"
)

type rawJolokiaReq struct {
	Type      string        `json:"type"`
	Mbean     string        `json:"mbean"`
	Attribute interface{}   `json:"attribute"`
	Operation string        `json:"operation"`
	Path      string        `json:"path"`
	Value     interface{}   `json:"value"`
	Arguments []interface{} `json:"arguments"`
}

// --- R2.1: Cold-Start broker=* Resolution ---

func TestR2_1_ColdStart_All11ExecMethodsResolveConcreteMBean(t *testing.T) {
	const concreteMBean = `org.apache.activemq.artemis:broker="prod-01"`

	methods := []struct {
		name string
		call func(c *ArtemisJolokiaClient) error
	}{
		{"CreateQueue", func(c *ArtemisJolokiaClient) error { return c.CreateQueue("Q.COLD") }},
		{"CreateQueueWithOptions", func(c *ArtemisJolokiaClient) error {
			return c.CreateQueueWithOptions(domain.CreateQueueOptions{Name: "Q.OPT", RoutingType: "ANYCAST"})
		}},
		{"CreateAddress", func(c *ArtemisJolokiaClient) error { return c.CreateAddress("ADDR.COLD", "ANYCAST") }},
		{"DeleteAddress", func(c *ArtemisJolokiaClient) error { return c.DeleteAddress("ADDR.COLD", true) }},
		{"DeleteQueue", func(c *ArtemisJolokiaClient) error { return c.DeleteQueue("Q.COLD") }},
		{"CreateTopic", func(c *ArtemisJolokiaClient) error { return c.CreateTopic("T.COLD") }},
		{"DeleteTopic", func(c *ArtemisJolokiaClient) error { return c.DeleteTopic("T.COLD") }},
		{"CloseConnection", func(c *ArtemisJolokiaClient) error { return c.CloseConnection("conn-1") }},
		{"CloseSession", func(c *ArtemisJolokiaClient) error { return c.CloseSession("conn-1", "sess-1") }},
		{"CloseConsumer", func(c *ArtemisJolokiaClient) error { return c.CloseConsumer("cons-1") }},
		{"GetSessionsByConnection", func(c *ArtemisJolokiaClient) error {
			sessions, err := c.GetSessionsByConnection("conn-1")
			if err != nil {
				return err
			}
			if len(sessions) != 1 || sessions[0].ID != "sess-1" {
				return fmt.Errorf("unexpected sessions: %+v", sessions)
			}
			return nil
		}},
	}

	for _, tc := range methods {
		t.Run(tc.name, func(t *testing.T) {
			var sawWildcardExec bool
			var sawConcreteExec bool

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req rawJolokiaReq
				_ = json.NewDecoder(r.Body).Decode(&req)
				w.Header().Set("Content-Type", "application/json")

				if req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*" && req.Attribute == "Version" {
					_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"prod-01\"":{"Version":"2.36.0"}}}`))
					return
				}
				if req.Type == "exec" {
					if strings.Contains(req.Mbean, "*") {
						sawWildcardExec = true
						_, _ = w.Write([]byte(`{"status":400,"error":"wildcards not supported for exec"}`))
						return
					}
					if req.Mbean != concreteMBean {
						_, _ = w.Write([]byte(`{"status":404,"error":"wrong mbean"}`))
						return
					}
					sawConcreteExec = true
					if req.Operation == "listSessionsAsJSON(java.lang.String)" {
						_, _ = w.Write([]byte(`{"status":200,"value":"[{\"id\":\"sess-1\",\"connectionID\":\"conn-1\"}]"}`))
						return
					}
					_, _ = w.Write([]byte(`{"status":200,"value":true}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":404,"error":"unexpected request"}`))
			}))
			defer server.Close()

			client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
			if err := tc.call(client); err != nil {
				t.Fatalf("%s failed on cold start: %v", tc.name, err)
			}
			if sawWildcardExec {
				t.Errorf("%s issued exec with wildcard broker=* on cold start", tc.name)
			}
			if !sawConcreteExec {
				t.Errorf("%s did not issue exec against concrete MBean %q", tc.name, concreteMBean)
			}
		})
	}
}

func TestR2_1_CloseConsumer_Tier2AndTier3UseConcreteMBean(t *testing.T) {
	const concreteMBean = `org.apache.activemq.artemis:broker="prod-02"`

	t.Run("tier 2 2-arg uses concrete MBean", func(t *testing.T) {
		var tier2MBean string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req rawJolokiaReq
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")

			if req.Type == "read" && req.Attribute == "Version" {
				_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"prod-02\"":{"Version":"2.36.0"}}}`))
				return
			}
			if req.Type == "exec" {
				switch req.Operation {
				case "closeConsumerWithID(java.lang.String)":
					_, _ = w.Write([]byte(`{"status":400,"error":"NoSuchMethodException"}`))
					return
				case "listConsumers(java.lang.String,int,int)":
					_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":1,\"data\":[{\"consumerID\":77,\"sessionID\":\"sess-77\",\"connectionID\":\"conn-77\",\"queueName\":\"Q1\"}]}"}`))
					return
				case "closeConsumerWithID(java.lang.String,java.lang.String)":
					tier2MBean = req.Mbean
					_, _ = w.Write([]byte(`{"status":200,"value":true}`))
					return
				}
			}
			_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		if err := client.CloseConsumer("77"); err != nil {
			t.Fatalf("CloseConsumer tier 2 failed: %v", err)
		}
		if tier2MBean != concreteMBean {
			t.Errorf("tier 2 mbean = %q, want %q", tier2MBean, concreteMBean)
		}
	})

	t.Run("tier 3 fallback uses concrete MBean", func(t *testing.T) {
		var tier3MBean string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req rawJolokiaReq
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")

			if req.Type == "read" && req.Attribute == "Version" {
				_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"prod-02\"":{"Version":"2.36.0"}}}`))
				return
			}
			if req.Type == "exec" && req.Operation == "closeConsumer(java.lang.String)" {
				tier3MBean = req.Mbean
				_, _ = w.Write([]byte(`{"status":200,"value":true}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":400,"error":"unsupported"}`))
		}))
		defer server.Close()

		client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
		if err := client.CloseConsumer("88"); err != nil {
			t.Fatalf("CloseConsumer tier 3 failed: %v", err)
		}
		if tier3MBean != concreteMBean {
			t.Errorf("tier 3 mbean = %q, want %q", tier3MBean, concreteMBean)
		}
	})
}

func TestR2_1_ListJMXOperations_ColdStartRetriesOnEmptyMap(t *testing.T) {
	listCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rawJolokiaReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if req.Type == "list" {
			listCalls++
			if strings.Contains(req.Path, "broker=*") {
				_, _ = w.Write([]byte(`{"status":200,"value":{}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":200,"value":{"op":{"getVersion":{"ret":"java.lang.String","desc":"Broker version","args":[]}}}}`))
			return
		}
		if req.Type == "read" && req.Attribute == "Version" {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"0.0.0.0\"":{"Version":"2.36.0"}}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	ops, err := client.ListJMXOperations("broker", "", "")
	if err != nil {
		t.Fatalf("ListJMXOperations failed: %v", err)
	}
	if len(ops) != 1 || ops[0].Name != "getVersion" {
		t.Fatalf("expected [getVersion], got %+v", ops)
	}
	if listCalls != 2 {
		t.Errorf("expected 2 list calls (wildcard empty -> concrete retry), got %d", listCalls)
	}
}

// --- R2.2: JMX ObjectName Quoting, Parsing & Routing Safety ---

func TestR2_2_QuoteJMXValue_And_ParseObjectNameProperties(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"plain", `"plain"`},
		{"주문.큐", `"주문.큐"`},
		{"café,queue", `"café,queue"`},
		{`a\b"c*d?e` + "\nf", `"a\\b\"c\*d\?e\nf"`},
	}

	for _, tc := range tests {
		got := quoteJMXValue(tc.input)
		if got != tc.want {
			t.Errorf("quoteJMXValue(%q) = %s, want %s", tc.input, got, tc.want)
		}
		if strings.Contains(got, `\u`) {
			t.Errorf("quoteJMXValue(%q) emitted illegal JMX \\u escape: %s", tc.input, got)
		}

		// Round-trip through parseObjectNameProperties
		mbean := fmt.Sprintf(`org.apache.activemq.artemis:broker=%s,component=addresses,address=%s,queue=%s`,
			quoteJMXValue("prod,01:61616"), quoteJMXValue(tc.input), quoteJMXValue(tc.input))
		props := parseObjectNameProperties(mbean)
		if props["broker"] != "prod,01:61616" {
			t.Errorf("broker = %q, want %q", props["broker"], "prod,01:61616")
		}
		if props["address"] != tc.input {
			t.Errorf("address round-trip = %q, want %q", props["address"], tc.input)
		}
		if props["queue"] != tc.input {
			t.Errorf("queue round-trip = %q, want %q", props["queue"], tc.input)
		}
	}
}

func TestR2_2_FindQueueMBeanWithRouting_NeverFallsBackToWildcardRouting(t *testing.T) {
	var seenPatterns []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rawJolokiaReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		seenPatterns = append(seenPatterns, req.Mbean)

		// Only an ANYCAST queue exists; MULTICAST does not.
		if strings.Contains(req.Mbean, `routing-type="anycast"`) || strings.Contains(req.Mbean, `routing-type=*`) {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"SHARED\",subcomponent=queues,routing-type=\"anycast\",queue=\"SHARED\"":{}}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	if mbean, err := client.findQueueMBeanWithRouting("SHARED", "MULTICAST"); err == nil {
		t.Fatalf("expected error when MULTICAST queue absent, got mbean %q", mbean)
	}
	for _, p := range seenPatterns {
		if strings.Contains(p, "routing-type=*") {
			t.Errorf("explicit routingType='MULTICAST' illegally fell back to routing-type=*: %s", p)
		}
	}

	// Empty routingType still searches wildcard and succeeds
	if mbean, err := client.findQueueMBeanWithRouting("SHARED", ""); err != nil || !strings.Contains(mbean, "SHARED") {
		t.Fatalf("empty routingType expected match, got (%q, %v)", mbean, err)
	}
}

// --- R2.3: Broker CPU, Message Ops & Filter Keys ---

func TestR2_3_CPUUsage_SendsAttributeJSONArray(t *testing.T) {
	var osAttr interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rawJolokiaReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if req.Mbean == "org.apache.activemq.artemis:broker=*" {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\"":{"Name":"b1","Active":true}}}`))
			return
		}
		if req.Mbean == "java.lang:type=OperatingSystem" {
			osAttr = req.Attribute
			_, _ = w.Write([]byte(`{"status":200,"value":{"ProcessCpuLoad":0.25,"SystemCpuLoad":0.5}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	stats, err := client.GetBrokerStats()
	if err != nil {
		t.Fatalf("GetBrokerStats failed: %v", err)
	}
	arr, ok := osAttr.([]interface{})
	if !ok || len(arr) != 2 || arr[0] != "ProcessCpuLoad" || arr[1] != "SystemCpuLoad" {
		t.Fatalf("expected JSON array [ProcessCpuLoad SystemCpuLoad], got %T %#v", osAttr, osAttr)
	}
	if stats.CPUUsage != 25.0 {
		t.Errorf("CPUUsage = %v, want 25.0", stats.CPUUsage)
	}
}

func TestR2_3_BrowseQueueViaJolokia_64BitID_BytesMessage_TypedProps_Cap(t *testing.T) {
	hugeText := strings.Repeat("A", maxJolokiaBrowseBodyBytes+500)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rawJolokiaReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{}}}`))
			return
		}
		if req.Type == "exec" && req.Operation == "browse(int,int,java.lang.String)" {
			payload := fmt.Sprintf(`{"status":200,"value":[
				{
					"messageID": 9007199254740993,
					"body": [72, 101, 108, 108, 111],
					"IntProperties": {"retry": 3},
					"LongProperties": {"bigNum": 9007199254740995},
					"BooleanProperties": {"flag": true},
					"DoubleProperties": {"ratio": 1.5},
					"FloatProperties": {"fval": 2.25},
					"ShortProperties": {"sval": 7},
					"ByteProperties": {"bval": 9},
					"StringProperties": {"env": "prod"}
				},
				{
					"messageID": 9007199254740994,
					"text": %q
				}
			]}`, hugeText)
			_, _ = w.Write([]byte(payload))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})
	msgs, err := client.BrowseQueueViaJolokia("Q1", 10, "")
	if err != nil {
		t.Fatalf("BrowseQueueViaJolokia failed: %v", err)
	}
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(msgs))
	}
	if msgs[0].MessageID != "9007199254740993" {
		t.Errorf("64-bit messageID precision lost: got %q", msgs[0].MessageID)
	}
	if msgs[0].Body != "Hello" {
		t.Errorf("BytesMessage body = %q, want %q", msgs[0].Body, "Hello")
	}
	wantProps := map[string]string{
		"retry":  "3",
		"bigNum": "9007199254740995",
		"flag":   "true",
		"ratio":  "1.5",
		"fval":   "2.25",
		"sval":   "7",
		"bval":   "9",
		"env":    "prod",
	}
	for k, want := range wantProps {
		if msgs[0].Properties[k] != want {
			t.Errorf("Properties[%q] = %q, want %q", k, msgs[0].Properties[k], want)
		}
	}
	if !strings.HasSuffix(msgs[1].Body, "... (truncated)") || len(msgs[1].Body) > maxJolokiaBrowseBodyBytes+32 {
		t.Errorf("expected 64KB truncated body, got len=%d", len(msgs[1].Body))
	}
}

func TestR2_3_AMQUserID_RemoveMessagesByFilter_MoveAll_CopyNonNumeric_And_ExecValidation(t *testing.T) {
	var seenFilters []string
	var copiedLongID float64
	var returnFalseForExec bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rawJolokiaReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		if req.Type == "read" && req.Attribute == "Version" {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\"":{"Version":"2.36.0"}}}`))
			return
		}
		if req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues") {
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{}}}`))
			return
		}
		if req.Type == "exec" {
			switch req.Operation {
			case "countMessages(java.lang.String)":
				_, _ = w.Write([]byte(`{"status":200,"value":1}`))
				return
			case "removeMessages(java.lang.String)", "moveMessages(java.lang.String,java.lang.String)", "retryMessages(java.lang.String)", "changeMessagesPriority(java.lang.String,int)":
				if len(req.Arguments) > 0 {
					if s, ok := req.Arguments[0].(string); ok {
						seenFilters = append(seenFilters, s)
					}
				}
				if returnFalseForExec {
					_, _ = w.Write([]byte(`{"status":200,"value":0}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":200,"value":3}`))
				return
			case "browse(int,int,java.lang.String)":
				_, _ = w.Write([]byte(`{"status":200,"value":[{"messageID":424242,"userID":"ID:uuid-99","text":"hi"}]}`))
				return
			case "copyMessage(long,java.lang.String)":
				copiedLongID, _ = req.Arguments[0].(float64)
				_, _ = w.Write([]byte(`{"status":200,"value":true}`))
				return
			case "changeMessagePriority(long,int)",
				"closeConnectionWithID(java.lang.String)",
				"closeSessionWithID(java.lang.String,java.lang.String)",
				"closeConsumerWithID(java.lang.String)":
				if returnFalseForExec {
					_, _ = w.Write([]byte(`{"status":200,"value":false}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":200,"value":true}`))
				return
			}
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"unexpected"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})

	// 1. AMQUserID filters
	if err := client.RemoveMessage("Q1", "ID:abc-1"); err != nil {
		t.Fatalf("RemoveMessage failed: %v", err)
	}
	if err := client.MoveMessage("Q1", "ID:abc-2", "Q2"); err != nil {
		t.Fatalf("MoveMessage failed: %v", err)
	}
	if err := client.RetryMessage("Q1", "ID:abc-3"); err != nil {
		t.Fatalf("RetryMessage failed: %v", err)
	}
	if err := client.ChangeMessagePriority("Q1", "ANYCAST", "ID:abc-4", 7); err != nil {
		t.Fatalf("ChangeMessagePriority failed: %v", err)
	}
	for _, f := range seenFilters {
		if strings.Contains(f, "AMQMessageID") || !strings.Contains(f, "AMQUserID") {
			t.Errorf("filter must use AMQUserID (not AMQMessageID): %q", f)
		}
	}

	// 2. RemoveMessagesByFilter (domain.JolokiaMessageFilterRemover)
	var remover domain.JolokiaMessageFilterRemover = client
	if _, err := remover.RemoveMessagesByFilter("  ", "priority > 5"); err == nil {
		t.Errorf("expected error for empty queueName")
	}
	cnt, err := remover.RemoveMessagesByFilter("Q1", "priority > 5")
	if err != nil || cnt != 3 {
		t.Fatalf("RemoveMessagesByFilter = (%d, %v), want (3, nil)", cnt, err)
	}

	// 3. MoveAllMessages validates non-empty destQueue
	if _, err := client.MoveAllMessages("Q1", "   "); err == nil {
		t.Errorf("MoveAllMessages expected error for empty destQueue")
	}

	// 4. CopyMessage resolves non-numeric ID via BrowseQueueViaJolokia
	if err := client.CopyMessage("Q1", "ID:uuid-99", "Q2"); err != nil {
		t.Fatalf("CopyMessage non-numeric resolution failed: %v", err)
	}
	if int64(copiedLongID) != 424242 {
		t.Errorf("CopyMessage passed long ID %v, want 424242", copiedLongID)
	}

	// 5. Boolean false / int 0 return validation on priority & close ops
	returnFalseForExec = true
	if err := client.ChangeMessagePriority("Q1", "ANYCAST", "10", 5); err == nil {
		t.Errorf("ChangeMessagePriority(false) expected error")
	}
	if err := client.ChangeMessagePriority("Q1", "ANYCAST", "ID:missing", 5); err == nil {
		t.Errorf("ChangeMessagePriority(0 matched) expected error")
	}
	if err := client.CloseConnection("conn-missing"); err == nil {
		t.Errorf("CloseConnection(false) expected error")
	}
	if err := client.CloseSession("conn-1", "sess-missing"); err == nil {
		t.Errorf("CloseSession(false) expected error")
	}
	if err := client.CloseConsumer("cons-missing"); err == nil {
		t.Errorf("CloseConsumer(false) expected error")
	}
}

// --- R2.4: Resources, Topics, Diverts & Clients Accuracy ---

func TestR2_4_Topics_Diverts_CreateQueueTier3_And_QueueSort(t *testing.T) {
	var seenTier3Args []interface{}
	var seenDivertMBean string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rawJolokiaReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")

		switch {
		case req.Type == "read" && req.Mbean == "org.apache.activemq.artemis:broker=*,component=addresses,address=*":
			_, _ = w.Write([]byte(`{"status":200,"value":{
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"TOPIC.EMPTY\"":{"Address":"TOPIC.EMPTY","RoutingTypes":["MULTICAST"]},
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"TOPIC.MULTI\"":{"Address":"TOPIC.MULTI","RoutingTypes":["MULTICAST"]},
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"QUEUE.ONLY\"":{"Address":"QUEUE.ONLY","RoutingTypes":["ANYCAST"]}
			}}`))
			return
		case req.Type == "read" && strings.Contains(req.Mbean, `routing-type="multicast"`):
			_, _ = w.Write([]byte(`{"status":200,"value":{
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"TOPIC.MULTI\",subcomponent=queues,routing-type=\"multicast\",queue=\"sub-1\"":{"Address":"TOPIC.MULTI","MessagesAdded":10,"MessagesAcknowledged":8,"ConsumerCount":1},
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"TOPIC.MULTI\",subcomponent=queues,routing-type=\"multicast\",queue=\"sub-2\"":{"Address":"TOPIC.MULTI","MessagesAdded":15,"MessagesAcknowledged":12,"ConsumerCount":2}
			}}`))
			return
		case req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=diverts,divert=*"):
			seenDivertMBean = req.Mbean
			_, _ = w.Write([]byte(`{"status":200,"value":{
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"SRC.ADDR\",subcomponent=diverts,divert=\"div-order\"":{"ForwardingAddress":"DST.ADDR","Exclusive":true}
			}}`))
			return
		case req.Type == "read" && strings.Contains(req.Mbean, "routing-type=*,queue=*"):
			_, _ = w.Write([]byte(`{"status":200,"value":{
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q.Z\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q.Z\"":{"Name":"Q.Z"},
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"DLQ\",subcomponent=queues,routing-type=\"anycast\",queue=\"DLQ\"":{"Name":"DLQ"},
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"ActiveMQ.DLQ\",subcomponent=queues,routing-type=\"anycast\",queue=\"ActiveMQ.DLQ\"":{"Name":"ActiveMQ.DLQ"},
				"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q.A\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q.A\"":{"Name":"Q.A"}
			}}`))
			return
		case req.Type == "exec" && req.Operation == "listConsumers(java.lang.String,int,int)":
			_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":2,\"data\":[{\"consumerID\":1234567,\"queueName\":\"uuid-sub-1\",\"address\":\"TOPIC.MULTI\",\"creationTime\":\"Mon Jan 05 09:00:00 UTC 2026\"},{\"consumerID\":7654321,\"queueName\":\"other-q\",\"addressName\":\"OTHER.TOPIC\"}]}"}`))
			return
		case req.Type == "exec" && req.Operation == "listProducers(java.lang.String,int,int)":
			_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":0,\"data\":[]}"}`))
			return
		case req.Type == "exec" && req.Operation == "createQueue(java.lang.String,java.lang.String,java.lang.String)":
			seenTier3Args = req.Arguments
			_, _ = w.Write([]byte(`{"status":200,"value":null}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: server.URL})

	// 1. GetTopics includes 0-subscriber topic & deduplicates + aggregates N-subscriber topic
	topics, err := client.GetTopics()
	if err != nil {
		t.Fatalf("GetTopics failed: %v", err)
	}
	if len(topics) != 2 {
		t.Fatalf("expected 2 deduplicated topics, got %+v", topics)
	}
	if topics[0].Name != "TOPIC.EMPTY" || topics[0].ConsumerCount != 0 {
		t.Errorf("expected 0-subscriber TOPIC.EMPTY, got %+v", topics[0])
	}
	if topics[1].Name != "TOPIC.MULTI" || topics[1].ConsumerCount != 3 || topics[1].EnqueueCount != 25 || topics[1].DequeueCount != 20 {
		t.Errorf("expected aggregated TOPIC.MULTI (3,25,20), got %+v", topics[1])
	}

	// 2. GetTopicDetail matches Subscribers by Consumer.Address even when queueName is UUID
	td, err := client.GetTopicDetail("TOPIC.MULTI")
	if err != nil {
		t.Fatalf("GetTopicDetail failed: %v", err)
	}
	if len(td.Subscribers) != 1 || td.Subscribers[0].ConsumerID != "1234567" || td.Subscribers[0].Address != "TOPIC.MULTI" {
		t.Errorf("unexpected TopicDetail subscribers: %+v", td.Subscribers)
	}
	if td.Subscribers[0].CreationTime <= 0 || td.Subscribers[0].Uptime == "" {
		t.Errorf("expected Java Date.toString() parsed CreationTime/Uptime, got ct=%d uptime=%q", td.Subscribers[0].CreationTime, td.Subscribers[0].Uptime)
	}

	// 3. GetTopologyResources uses Artemis 2.x subcomponent=diverts,divert=* pattern
	topo, err := client.GetTopologyResources()
	if err != nil {
		t.Fatalf("GetTopologyResources failed: %v", err)
	}
	if !strings.Contains(seenDivertMBean, "subcomponent=diverts,divert=*") {
		t.Errorf("expected Artemis 2.x divert pattern, got %q", seenDivertMBean)
	}
	if len(topo) != 1 || topo[0].Kind != "Divert" || topo[0].Name != "div-order" || topo[0].Address != "SRC.ADDR" {
		t.Errorf("unexpected Divert topology resource: %+v", topo)
	}

	// 4. CreateQueueWithOptions Tier 3 passes opts.Filter (not routingType)
	if err := client.CreateQueueWithOptions(domain.CreateQueueOptions{
		Address:     "A1",
		Name:        "Q1",
		RoutingType: "ANYCAST",
		Filter:      "region='kr'",
	}); err != nil {
		t.Fatalf("CreateQueueWithOptions tier 3 failed: %v", err)
	}
	if len(seenTier3Args) != 3 || seenTier3Args[2] != "region='kr'" {
		t.Errorf("Tier 3 args = %#v, want 3rd arg filter \"region='kr'\"", seenTier3Args)
	}

	// 5. GetQueues strict weak ordering with two DLQs
	queues, err := client.GetQueues()
	if err != nil {
		t.Fatalf("GetQueues failed: %v", err)
	}
	if len(queues) != 4 || queues[0].Name != "ActiveMQ.DLQ" || queues[1].Name != "DLQ" || queues[2].Name != "Q.A" || queues[3].Name != "Q.Z" {
		t.Errorf("unexpected queue sort order: %+v", queues)
	}
}

func TestR2_4_QueueDetail_ClientsTier2_CloseSessionResolve_SetURL_And_JVMNegLoad(t *testing.T) {
	var seenConsumerTier2Op string
	var seenProducerTier2Op string
	var seenCloseSessionArgs []interface{}
	var seenIllegalDuplicateSubcomponent bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req rawJolokiaReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			// Batch JVMStats request
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[
				{"status":200,"request":{"mbean":"java.lang:type=OperatingSystem"},"value":{"SystemLoadAverage":-1.0,"AvailableProcessors":4}}
			]`))
			return
		}
		w.Header().Set("Content-Type", "application/json")

		if strings.Count(req.Mbean, "subcomponent=") > 1 {
			seenIllegalDuplicateSubcomponent = true
		}

		switch {
		case req.Type == "read" && req.Attribute == "Version":
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b-new\"":{"Version":"2.36.0"}}}`))
			return
		case req.Type == "read" && strings.Contains(req.Mbean, `queue="SUB.Q"`):
			_, _ = w.Write([]byte(`{"status":200,"value":{
				"org.apache.activemq.artemis:broker=\"b-new\",component=addresses,address=\"PARENT.ADDR\",subcomponent=queues,routing-type=\"anycast\",queue=\"SUB.Q\"":{
					"ID": 1234567890,
					"Address": "PARENT.ADDR",
					"MessageCount": 1
				}
			}}`))
			return
		case req.Type == "exec" && req.Operation == "listAllConsumersAsJSON()":
			seenConsumerTier2Op = req.Operation
			_, _ = w.Write([]byte(`{"status":200,"value":"[{\"consumerID\":9876543210,\"queueName\":\"SUB.Q\",\"address\":\"PARENT.ADDR\",\"creationTime\":\"Mon Jan 05 09:00:00 UTC 2026\"}]"}`))
			return
		case req.Type == "exec" && req.Operation == "listProducersInfoAsJSON()":
			seenProducerTier2Op = req.Operation
			_, _ = w.Write([]byte(`{"status":200,"value":"[{\"id\":2345678,\"address\":\"PARENT.ADDR\",\"msgSent\":42}]"}`))
			return
		case req.Type == "exec" && req.Operation == "listSessions(java.lang.String,int,int)":
			_, _ = w.Write([]byte(`{"status":200,"value":"{\"count\":1,\"data\":[{\"id\":5555555,\"connectionID\":\"conn-resolved\",\"creationTime\":\"Mon Jan 05 09:00:00 UTC 2026\"}]}"}`))
			return
		case req.Type == "exec" && req.Operation == "closeSessionWithID(java.lang.String,java.lang.String)":
			seenCloseSessionArgs = req.Arguments
			_, _ = w.Write([]byte(`{"status":200,"value":true}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":404,"error":"javax.management.InstanceNotFoundException"}`))
	}))
	defer server.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: "http://stale.invalid:8161/console/jolokia"})
	client.setBrokerName("stale-broker")

	// SetURL resets cached brokerName and is safe under concurrent access
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			client.SetURL(server.URL)
		}()
		go func() {
			defer wg.Done()
			_ = client.GetURL()
		}()
	}
	wg.Wait()
	if got := client.getBrokerName(); got != "" {
		t.Errorf("SetURL must reset cached brokerName, got %q", got)
	}

	// GetQueueDetail matches Producers by qd.Address, populates ProducerCount, formats ID without scientific notation
	qd, err := client.GetQueueDetail("SUB.Q")
	if err != nil {
		t.Fatalf("GetQueueDetail failed: %v", err)
	}
	if qd.ID != "1234567890" {
		t.Errorf("qd.ID = %q, want 1234567890", qd.ID)
	}
	if qd.ProducerCount != 1 || len(qd.Producers) != 1 || qd.Producers[0].ProducerID != "2345678" {
		t.Errorf("expected 1 producer matched via PARENT.ADDR, got count=%d prods=%+v", qd.ProducerCount, qd.Producers)
	}
	if seenProducerTier2Op != "listProducersInfoAsJSON()" {
		t.Errorf("GetAllProducers Tier 2 op = %q, want listProducersInfoAsJSON()", seenProducerTier2Op)
	}

	// GetAllConsumers Tier 2 uses listAllConsumersAsJSON() and never sends duplicate subcomponent=
	consumers, err := client.GetAllConsumers()
	if err != nil || len(consumers) != 1 {
		t.Fatalf("GetAllConsumers Tier 2 failed: len=%d err=%v", len(consumers), err)
	}
	if seenConsumerTier2Op != "listAllConsumersAsJSON()" {
		t.Errorf("GetAllConsumers Tier 2 op = %q, want listAllConsumersAsJSON()", seenConsumerTier2Op)
	}
	if consumers[0].ConsumerID != "9876543210" || consumers[0].Address != "PARENT.ADDR" {
		t.Errorf("unexpected consumer: %+v", consumers[0])
	}
	if seenIllegalDuplicateSubcomponent {
		t.Errorf("GetAllConsumers emitted illegal duplicate subcomponent= MBean")
	}

	// GetSessions parses Java Date.toString() creationTime & formats numeric ID cleanly
	sessions, err := client.GetSessions()
	if err != nil || len(sessions) != 1 {
		t.Fatalf("GetSessions failed: len=%d err=%v", len(sessions), err)
	}
	if sessions[0].ID != "5555555" || sessions[0].CreationTime <= 0 {
		t.Errorf("unexpected session: %+v", sessions[0])
	}

	// CloseSession("", "5555555") resolves connectionID via GetSessions
	if err := client.CloseSession("", "5555555"); err != nil {
		t.Fatalf("CloseSession empty connID failed: %v", err)
	}
	if len(seenCloseSessionArgs) != 2 || seenCloseSessionArgs[0] != "conn-resolved" || seenCloseSessionArgs[1] != "5555555" {
		t.Errorf("CloseSession resolved args = %#v, want [conn-resolved 5555555]", seenCloseSessionArgs)
	}

	// GetJVMStats clamps negative SystemLoadAverage (-1.0 -> 0)
	jvm, err := client.GetJVMStats()
	if err != nil {
		t.Fatalf("GetJVMStats failed: %v", err)
	}
	if jvm.SystemLoadAverage != 0 {
		t.Errorf("SystemLoadAverage = %v, want 0 (clamped from -1.0)", jvm.SystemLoadAverage)
	}
}

func TestArtemisJolokia_MapBrowseMessage_AMQPPropertiesCorrelationID(t *testing.T) {
	item := map[string]interface{}{
		"messageID": json.Number("2147484500"),
		"text":      "amqp-anycast-body",
		"StringProperties": map[string]interface{}{
			"properties.correlationId":  "amqp-corr-1",
			"applicationProperties.env": "live",
		},
	}
	msg := mapJolokiaBrowseMessage(item)
	if msg.CorrelationID != "amqp-corr-1" {
		t.Errorf("CorrelationID = %q, want amqp-corr-1", msg.CorrelationID)
	}
	if msg.Body != "amqp-anycast-body" {
		t.Errorf("Body = %q, want amqp-anycast-body", msg.Body)
	}

	topLevel := mapJolokiaBrowseMessage(map[string]interface{}{
		"messageID":     json.Number("2147484501"),
		"correlationId": "top-corr-2",
	})
	if topLevel.CorrelationID != "top-corr-2" {
		t.Errorf("top-level correlationId = %q, want top-corr-2", topLevel.CorrelationID)
	}
}

func TestArtemisJolokia_CrosscheckHardening(t *testing.T) {
	// 1. RemoveMessagesByFilter rejects blank/whitespace filter to prevent accidental queue purge.
	c := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: "http://127.0.0.1:1/jolokia"})
	if _, err := c.RemoveMessagesByFilter("Q1", "   "); err == nil {
		t.Errorf("RemoveMessagesByFilter with blank filter must return error")
	}

	// 2. hasUnescapedJMXWildcard distinguishes escaped \* inside quotes from true wildcards.
	if !hasUnescapedJMXWildcard("org.apache.activemq.artemis:broker=*") {
		t.Errorf("expected true for unescaped broker=*")
	}
	if hasUnescapedJMXWildcard(`org.apache.activemq.artemis:broker="my\*broker",queue="q\*1"`) {
		t.Errorf("expected false for JMX-escaped \\* inside quotes")
	}
	if !hasUnescapedJMXWildcard(`org.apache.activemq.artemis:broker="my\\*"`) {
		t.Errorf("expected true for unescaped * after escaped backslash")
	}

	// 3. parseJolokiaReadAttrMap does not unwrap Parameters on a concrete MBean with escaped \*.
	escapedMBean := `org.apache.activemq.artemis:broker="b1",component=acceptors,name="acc\*1"`
	rawResp := []byte(`{"status":200,"value":{"Name":"acc*1","Started":true,"Parameters":{"host":"0.0.0.0"}}}`)
	attrs, err := parseJolokiaReadAttrMap(rawResp, escapedMBean)
	if err != nil {
		t.Fatalf("parseJolokiaReadAttrMap failed: %v", err)
	}
	if attrs["Name"] != "acc*1" || attrs["Started"] != true {
		t.Errorf("expected direct MBean attrs, got %+v", attrs)
	}

	// 4. resolveConcreteServerControlMBean rejects single-MBean attribute maps (no broker= ObjectName key).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":200,"value":{"Version":"2.55.0"}}`))
	}))
	defer srv.Close()
	c2 := NewArtemisJolokiaClient(config.ActiveMQConfig{BrokerType: "artemis", JolokiaURL: srv.URL})
	if mbean, err := c2.resolveConcreteServerControlMBean(); err == nil {
		t.Errorf("expected error when response has no broker= ObjectName, got %q", mbean)
	}
}
