//go:build live

package live

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-stomp/stomp/v3"

	"github.com/xvlet/amqcli/adapter/outbound/activemq"
	"github.com/xvlet/amqcli/domain"
)

func runL19ColdStartConcreteExec(t *testing.T, e *liveEnv) {
	t.Helper()
	// Each call uses a brand-new cold ArtemisJolokiaClient (brokerName == "") to verify
	// ensureConcreteServerControlMBean() prevents wildcard broker=* exec 400 errors.
	cold := func() *activemq.ArtemisJolokiaClient {
		return activemq.NewArtemisJolokiaClient(e.cfg)
	}

	addr := e.name("COLD.ADDR")
	q1 := e.name("COLD.Q1")
	q2 := e.name("COLD.Q2")
	topic := e.name("COLD.TOPIC")

	if err := cold().CreateAddress(addr, "ANYCAST"); err != nil {
		t.Fatalf("cold CreateAddress: %v", err)
	}
	if err := cold().CreateQueue(q1); err != nil {
		t.Fatalf("cold CreateQueue: %v", err)
	}
	if err := cold().CreateQueueWithOptions(domain.CreateQueueOptions{
		Address: addr, Name: q2, RoutingType: "ANYCAST", Durable: true, MaxConsumers: 3,
	}); err != nil {
		t.Fatalf("cold CreateQueueWithOptions: %v", err)
	}
	if err := cold().CreateTopic(topic); err != nil {
		t.Fatalf("cold CreateTopic: %v", err)
	}
	if _, err := cold().GetSessionsByConnection("nonexistent-conn-id"); err != nil {
		t.Errorf("cold GetSessionsByConnection returned unexpected error: %v", err)
	}
	if err := cold().DeleteTopic(topic); err != nil {
		t.Errorf("cold DeleteTopic: %v", err)
	}
	if err := cold().DeleteQueue(q2); err != nil {
		t.Errorf("cold DeleteQueue(q2): %v", err)
	}
	if err := cold().DeleteQueue(q1); err != nil {
		t.Errorf("cold DeleteQueue(q1): %v", err)
	}
	if err := cold().DeleteAddress(addr, true); err != nil {
		t.Errorf("cold DeleteAddress: %v", err)
	}

	// Verify cold CloseSession / CloseConsumer / CloseConnection do not fail with wildcard MBean 400.
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"CloseConnection", func() error { return cold().CloseConnection("AMQCLI.NONEXISTENT.CONN") }},
		{"CloseSession", func() error { return cold().CloseSession("AMQCLI.NONEXISTENT.CONN", "AMQCLI.NONEXISTENT.SESS") }},
		{"CloseConsumer", func() error { return cold().CloseConsumer("99999999") }},
	} {
		err := tc.fn()
		if err == nil {
			t.Errorf("cold %s(nonexistent) succeeded silently, want explicit error", tc.name)
		} else if strings.Contains(err.Error(), "broker=*") || strings.Contains(err.Error(), "Pattern") {
			t.Errorf("cold %s failed due to wildcard broker=*: %v", tc.name, err)
		}
	}
}

func runL20ObjectNameQuotingAndSpecialChars(t *testing.T, e *liveEnv) {
	t.Helper()
	// Comma and UTF-8 (Korean) characters test JMX ObjectName.quote() escaping and quote-aware MBean parsing.
	specialNames := []string{
		e.name("Q.COMMA,PART"),
		e.name("Q.한글큐"),
	}
	for _, qName := range specialNames {
		if err := e.uc.CreateQueue(qName); err != nil {
			t.Fatalf("CreateQueue(%q): %v", qName, err)
		}
		eventually(t, 5*time.Second, "special queue "+qName+" visible", func() (bool, string) {
			qs, err := e.queue.GetQueues()
			if err != nil {
				return false, err.Error()
			}
			_, ok := findQueue(qs, qName)
			return ok, "not listed"
		})
		if err := e.jol.SendMessageViaJolokia(qName, "ANYCAST", "special-body-"+qName, nil); err != nil {
			t.Errorf("SendMessageViaJolokia(%q): %v", qName, err)
		}
		eventually(t, 5*time.Second, "special queue "+qName+" has 1 msg", func() (bool, string) {
			n := queueSize(e, qName)
			return n == 1, fmt.Sprintf("size=%d", n)
		})
		msgs, err := e.jol.BrowseQueueViaJolokia(qName, 10, "")
		if err != nil || len(msgs) != 1 {
			t.Errorf("BrowseQueueViaJolokia(%q) = (%d, %v), want (1, nil)", qName, len(msgs), err)
		}
		if err := e.uc.DeleteQueue(qName); err != nil {
			t.Errorf("DeleteQueue(%q): %v", qName, err)
		}
	}
}

func runL21BrokerCPUBytesMessageFilterAndClients(t *testing.T, e *liveEnv) {
	t.Helper()

	// 1. Broker CPUUsage via Jolokia POST array attribute (must not fail or be negative).
	stats, err := e.queue.GetBrokerStats()
	if err != nil {
		t.Fatalf("GetBrokerStats: %v", err)
	}
	t.Logf("live broker CPUUsage=%.4f%%", stats.CPUUsage)
	if stats.CPUUsage < 0 || stats.CPUUsage > 100 {
		t.Errorf("unexpected CPUUsage=%f", stats.CPUUsage)
	}

	// 2. BytesMessage (via STOMP) + typed properties browse decoding + ChangeMessagePriority error on nonexistent ID.
	qBytes := e.name("Q.BYTES")
	if err := e.uc.CreateQueue(qBytes); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qBytes, err)
	}
	if err := e.msg.SendMessageWithHeaders(qBytes, "bytes-corr-1", 0, map[string]string{
		"customTag": "live-v1",
	}, "hello-bytes-payload"); err != nil {
		t.Fatalf("STOMP SendMessageWithHeaders: %v", err)
	}
	eventually(t, 5*time.Second, "bytes message visible", func() (bool, string) {
		return queueSize(e, qBytes) == 1, "waiting"
	})
	bMsgs, err := e.jol.BrowseQueueViaJolokia(qBytes, 10, "")
	if err != nil || len(bMsgs) != 1 {
		t.Fatalf("BrowseQueueViaJolokia(%s) = (%d, %v)", qBytes, len(bMsgs), err)
	}
	if bMsgs[0].Body != "hello-bytes-payload" {
		t.Errorf("BytesMessage decoded body = %q, want hello-bytes-payload", bMsgs[0].Body)
	}
	if bMsgs[0].Properties["customTag"] != "live-v1" {
		t.Errorf("expected customTag=live-v1 in Properties, got %v", bMsgs[0].Properties)
	}
	// Non-existent AMQUserID filter in ChangeMessagePriority must return an error (no silent success).
	if err := e.uc.ChangeMessagePriority(qBytes, "ANYCAST", "ID:nonexistent-amq-user-id", 7); err == nil {
		t.Errorf("ChangeMessagePriority(nonexistent ID) succeeded silently, want error")
	}

	// 3. GetTopics & GetTopicDetail: MULTICAST topic with 0 subscribers must appear (deduplicated).
	topicZero := e.name("T.ZERO.SUB")
	if err := e.uc.CreateTopic(topicZero); err != nil {
		t.Fatalf("CreateTopic(%s): %v", topicZero, err)
	}
	eventually(t, 5*time.Second, "0-subscriber topic visible in GetTopics", func() (bool, string) {
		topics, err := e.queue.GetTopics()
		if err != nil {
			return false, err.Error()
		}
		count := 0
		for _, tp := range topics {
			if tp.Name == topicZero {
				count++
			}
		}
		return count == 1, fmt.Sprintf("count=%d", count)
	})
	td, err := e.queue.GetTopicDetail(topicZero)
	if err != nil || td == nil || td.Name != topicZero {
		t.Errorf("GetTopicDetail(%s) = (%+v, %v)", topicZero, td, err)
	}

	// 4. Artemis 2.x Diverts discovery via GetTopologyResources (configured in temp broker.xml).
	topo, err := e.uc.GetTopologyResources()
	if err != nil {
		t.Fatalf("GetTopologyResources: %v", err)
	}
	foundDivert := false
	for _, r := range topo {
		if r.Kind == "Divert" && r.Name == "amqcli-live-divert" {
			foundDivert = true
		}
	}
	if !foundDivert {
		t.Logf("topology resources: %+v", topo)
		t.Errorf("expected live Divert 'amqcli-live-divert' in GetTopologyResources")
	}

	// 5. Active STOMP consumer -> verify Session.CreationTime > 0 & Consumer.Uptime parsed from Date.toString().
	qClient := e.name("Q.CLIENT.TIME")
	if err := e.uc.CreateQueue(qClient); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qClient, err)
	}
	conn, err := stomp.Dial("tcp", e.cfg.StompURL,
		stomp.ConnOpt.Login(e.cfg.Username, e.cfg.Password), stomp.ConnOpt.AcceptVersion(stomp.V12))
	if err != nil {
		t.Fatalf("stomp.Dial: %v", err)
	}
	defer func() { _ = conn.Disconnect() }()
	if _, err := conn.Subscribe(qClient, stomp.AckAuto, stomp.SubscribeOpt.Header("subscription-type", "ANYCAST")); err != nil {
		t.Fatalf("Subscribe(%s): %v", qClient, err)
	}
	eventually(t, 8*time.Second, "active consumer with parsed creationTime/Uptime", func() (bool, string) {
		cons, err := e.queue.GetAllConsumers()
		if err != nil {
			return false, err.Error()
		}
		for _, c := range cons {
			if c.DestinationName == qClient || c.Address == qClient {
				t.Logf("live consumer id=%s addr=%s queue=%s creationTime=%d uptime=%q",
					c.ConsumerID, c.Address, c.DestinationName, c.CreationTime, c.Uptime)
				if c.CreationTime <= 0 {
					return false, fmt.Sprintf("consumer %s has CreationTime=%d", c.ConsumerID, c.CreationTime)
				}
				return true, ""
			}
		}
		return false, "consumer not yet visible"
	})
	sessions, err := e.queue.GetSessions()
	if err != nil || len(sessions) == 0 {
		t.Fatalf("GetSessions = (%d, %v)", len(sessions), err)
	}
	hasCreation := false
	for _, s := range sessions {
		if s.CreationTime > 0 {
			hasCreation = true
			break
		}
	}
	if !hasCreation {
		t.Errorf("expected at least one active Session with parsed CreationTime > 0, got %+v", sessions)
	}
}
