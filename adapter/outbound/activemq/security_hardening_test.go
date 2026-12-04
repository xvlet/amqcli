package activemq

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xvlet/amqcli/config"
)

func TestJolokiaClients_TLSConfigErrorFailClosed(t *testing.T) {
	badTLS := config.TLSConfig{
		Enabled: true,
		CAFile:  filepath.Join(t.TempDir(), "missing-ca.pem"),
	}

	classic := NewJolokiaClient(config.ActiveMQConfig{
		JolokiaURL: "https://127.0.0.1:8161/api/jolokia",
		TLS:        badTLS,
	})
	if _, err := classic.doRequest(JolokiaRequest{Type: "version"}); err == nil || !strings.Contains(err.Error(), "ca_file") {
		t.Fatalf("Classic doRequest expected TLS ca_file error, got %v", err)
	}
	if _, err := classic.GetJVMStats(); err == nil || !strings.Contains(err.Error(), "ca_file") {
		t.Fatalf("Classic GetJVMStats expected TLS ca_file error, got %v", err)
	}

	artemis := NewArtemisJolokiaClient(config.ActiveMQConfig{
		JolokiaURL: "https://127.0.0.1:8161/console/jolokia",
		TLS:        badTLS,
	})
	if _, err := artemis.doRequest(JolokiaRequest{Type: "version"}); err == nil || !strings.Contains(err.Error(), "ca_file") {
		t.Fatalf("Artemis doRequest expected TLS ca_file error, got %v", err)
	}
	if _, err := artemis.GetJVMStats(); err == nil || !strings.Contains(err.Error(), "ca_file") {
		t.Fatalf("Artemis GetJVMStats expected TLS ca_file error, got %v", err)
	}
}

func TestAmqpAndStomp_TLSEnabledConsistency(t *testing.T) {
	// A-2: tls.enabled=true with explicit plaintext amqp:// must fail closed.
	amqpPlain := NewAmqpClient(config.ActiveMQConfig{
		Paths: config.PathsConfig{AmqpURL: "amqp://127.0.0.1:5672"},
		TLS:   config.TLSConfig{Enabled: true},
	})
	if _, err := amqpPlain.connect(context.Background()); err == nil || !strings.Contains(err.Error(), "plaintext amqp://") {
		t.Fatalf("expected plaintext amqp:// error when tls.enabled=true, got %v", err)
	}

	// Enabled=false with only ServerName populated should NOT force TLS on STOMP or reject amqp://.
	stompDisabled := NewStompClient(config.ActiveMQConfig{
		Paths: config.PathsConfig{StompURL: "127.0.0.1:61613"},
		TLS:   config.TLSConfig{Enabled: false, ServerName: "broker.internal"},
	})
	if stompDisabled.tlsEnabled {
		t.Fatalf("expected stompDisabled.tlsEnabled=false when TLS.Enabled is false")
	}
}

func TestClassicJMXValueAndExtractMBeanProperty_RoundTrip(t *testing.T) {
	// Plain names remain unquoted for ActiveMQ Classic compatibility.
	if got := classicJMXValue("TEST.QUEUE"); got != "TEST.QUEUE" {
		t.Errorf("classicJMXValue(TEST.QUEUE) = %q, want TEST.QUEUE", got)
	}
	if got := classicJMXValue("localhost"); got != "localhost" {
		t.Errorf("classicJMXValue(localhost) = %q, want localhost", got)
	}

	// Special characters (comma, wildcard, question mark, equals, quotes) are JMX-quoted and round-trip cleanly.
	cases := []string{
		"orders,priority=high",
		"queue*wild?",
		`quoted"name\slash`,
	}
	for _, name := range cases {
		quoted := classicJMXValue(name)
		if !strings.HasPrefix(quoted, `"`) || !strings.HasSuffix(quoted, `"`) {
			t.Errorf("classicJMXValue(%q) = %q, expected quoted value", name, quoted)
		}
		mbean := "org.apache.activemq:type=Broker,brokerName=localhost,destinationType=Queue,destinationName=" + quoted
		if extracted := extractMBeanProperty(mbean, "destinationName"); extracted != name {
			t.Errorf("round-trip failed for %q: mbean=%s extracted=%q", name, mbean, extracted)
		}
		if bn := extractMBeanProperty(mbean, "brokerName"); bn != "localhost" {
			t.Errorf("brokerName extraction affected by quoted destinationName: got %q", bn)
		}
	}
}

func TestReadBoundedBody_EnforcesLimit(t *testing.T) {
	okData, err := readBoundedBody(strings.NewReader("hello"), 5)
	if err != nil || string(okData) != "hello" {
		t.Fatalf("expected exact-limit read to succeed, got (%q, %v)", string(okData), err)
	}
	if _, err := readBoundedBody(strings.NewReader("hello!"), 5); err == nil || !strings.Contains(err.Error(), "exceeded limit") {
		t.Fatalf("expected limit-exceeded error, got %v", err)
	}

	// Integration through JolokiaClient with small custom MaxResponseBytes
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":200,"value":"` + strings.Repeat("x", 256) + `"}`))
	}))
	defer srv.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{
		JolokiaURL: srv.URL,
		Jmx:        config.JmxConfig{MaxResponseBytes: 64},
	})
	if _, err := client.doRequest(JolokiaRequest{Type: "version"}); err == nil || !strings.Contains(err.Error(), "exceeded limit") {
		t.Fatalf("expected JolokiaClient bounded body error, got %v", err)
	}
}

func TestArtemisRemoveMessage_BlocksAmbiguousAMQUserIDBeforeDeletion(t *testing.T) {
	destructiveCalled := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues"):
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{"Name":"Q1"}}}`))
		case req.Operation == "browse(int,int,java.lang.String)":
			// Two distinct messages share the same non-unique AMQUserID
			_, _ = w.Write([]byte(`{"status":200,"value":[{"messageID":101,"userID":"dup-user-id"},{"messageID":102,"userID":"dup-user-id"}]}`))
		case req.Operation == "removeMessages(java.lang.String)" || req.Operation == "removeMessage(long)":
			destructiveCalled = true
			_, _ = w.Write([]byte(`{"status":200,"value":2}`))
		default:
			_, _ = w.Write([]byte(`{"status":200,"value":0}`))
		}
	}))
	defer srv.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{JolokiaURL: srv.URL})
	client.setBrokerName("b1")

	err := client.RemoveMessage("Q1", "dup-user-id")
	if !errors.Is(err, errAmbiguousMessageID) {
		t.Fatalf("expected errAmbiguousMessageID, got %v", err)
	}
	if destructiveCalled {
		t.Fatalf("destructive operation must NOT execute when AMQUserID matches multiple messages")
	}
}

func TestArtemisRemoveMessage_CountPreCheckBlocksMultiDeleteWhenBrowseFails(t *testing.T) {
	destructiveCalled := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues"):
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{"Name":"Q1"}}}`))
		case req.Operation == "browse(int,int,java.lang.String)":
			_, _ = w.Write([]byte(`{"status":200,"value":[]}`))
		case req.Operation == "countMessages(java.lang.String)":
			_, _ = w.Write([]byte(`{"status":200,"value":3}`))
		case req.Operation == "removeMessages(java.lang.String)":
			destructiveCalled = true
			_, _ = w.Write([]byte(`{"status":200,"value":3}`))
		default:
			_, _ = w.Write([]byte(`{"status":200,"value":0}`))
		}
	}))
	defer srv.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{JolokiaURL: srv.URL})
	client.setBrokerName("b1")

	err := client.RemoveMessage("Q1", "dup-outside-window")
	if !errors.Is(err, errAmbiguousMessageID) {
		t.Fatalf("expected errAmbiguousMessageID from countMessages pre-check, got %v", err)
	}
	if destructiveCalled {
		t.Fatalf("removeMessages must NOT execute when countMessages pre-check reports >1 matches")
	}
}

func TestArtemisEnsureSingleFilterMatch_FailClosedOnCountError(t *testing.T) {
	destructiveCalled := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues"):
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{"Name":"Q1"}}}`))
		case req.Operation == "browse(int,int,java.lang.String)":
			_, _ = w.Write([]byte(`{"status":200,"value":[]}`))
		case req.Operation == "countMessages(java.lang.String)":
			_, _ = w.Write([]byte(`{"status":500,"error":"broker error"}`))
		case req.Operation == "removeMessages(java.lang.String)":
			destructiveCalled = true
			_, _ = w.Write([]byte(`{"status":200,"value":1}`))
		default:
			_, _ = w.Write([]byte(`{"status":200,"value":0}`))
		}
	}))
	defer srv.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{JolokiaURL: srv.URL})
	client.setBrokerName("b1")

	err := client.RemoveMessage("Q1", "ID:unverifiable")
	if err == nil || !strings.Contains(err.Error(), "cannot verify single-message match") {
		t.Fatalf("expected fail-closed countMessages error, got %v", err)
	}
	if destructiveCalled {
		t.Fatalf("removeMessages must NOT execute when countMessages pre-check fails")
	}
}

func TestArtemisMoveRetryPriority_AmbiguousIDBlocked(t *testing.T) {
	destructiveCalled := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case req.Type == "read" && strings.Contains(req.Mbean, "subcomponent=queues"):
			_, _ = w.Write([]byte(`{"status":200,"value":{"org.apache.activemq.artemis:broker=\"b1\",component=addresses,address=\"Q1\",subcomponent=queues,routing-type=\"anycast\",queue=\"Q1\"":{"Name":"Q1"}}}`))
		case req.Operation == "browse(int,int,java.lang.String)":
			_, _ = w.Write([]byte(`{"status":200,"value":[{"messageID":11,"userID":"dup-id"},{"messageID":12,"userID":"dup-id"}]}`))
		default:
			destructiveCalled = true
			_, _ = w.Write([]byte(`{"status":200,"value":2}`))
		}
	}))
	defer srv.Close()

	client := NewArtemisJolokiaClient(config.ActiveMQConfig{JolokiaURL: srv.URL})
	client.setBrokerName("b1")

	if err := client.MoveMessage("Q1", "dup-id", "Q2"); !errors.Is(err, errAmbiguousMessageID) {
		t.Errorf("MoveMessage expected errAmbiguousMessageID, got %v", err)
	}
	if err := client.RetryMessage("Q1", "dup-id"); !errors.Is(err, errAmbiguousMessageID) {
		t.Errorf("RetryMessage expected errAmbiguousMessageID, got %v", err)
	}
	if err := client.ChangeMessagePriority("Q1", "ANYCAST", "dup-id", 7); !errors.Is(err, errAmbiguousMessageID) {
		t.Errorf("ChangeMessagePriority expected errAmbiguousMessageID, got %v", err)
	}
	if destructiveCalled {
		t.Fatalf("no destructive operation should execute on ambiguous message ID")
	}
}

func TestClassicObjectNameQuoting_MockJolokiaRoundTrip(t *testing.T) {
	specialQueue := "ns:orders,prio=high*?"
	expectedQuoted := classicJMXValue(specialQueue)
	var seenPurgeMBean string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JolokiaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if req.Type == "exec" && req.Operation == "purge" {
			seenPurgeMBean = req.Mbean
			_, _ = w.Write([]byte(`{"status":200,"value":null}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":200,"value":{}}`))
	}))
	defer srv.Close()

	client := NewJolokiaClient(config.ActiveMQConfig{JolokiaURL: srv.URL})
	client.setBrokerName("localhost")

	if err := client.PurgeQueue(specialQueue); err != nil {
		t.Fatalf("PurgeQueue failed: %v", err)
	}
	if !strings.Contains(seenPurgeMBean, "destinationName="+expectedQuoted) {
		t.Fatalf("expected quoted destinationName=%s in MBean, got %q", expectedQuoted, seenPurgeMBean)
	}
	if roundTripped := extractMBeanProperty(seenPurgeMBean, "destinationName"); roundTripped != specialQueue {
		t.Fatalf("round-trip mismatch: got %q, want %q", roundTripped, specialQueue)
	}
}
