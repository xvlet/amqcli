//go:build live

package live

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/xvlet/amqcli/adapter/outbound/activemq"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"
)

func runL16AMQP10ArtemisParity(t *testing.T, e *liveEnv) {
	t.Helper()
	amqpUC := usecase.NewActiveMQUseCase(e.queue, e.amqp, "utf-8", e.cfg.Messaging.TempQueuePrefix)

	// 1. ANYCAST queue send via AMQP 1.0 -> verify body, correlation ID, and Durable=true persistence.
	qAny := e.name("Q.AMQP.ANY")
	if err := amqpUC.CreateQueue(qAny); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qAny, err)
	}
	if err := amqpUC.SendToQueueWithHeaders(qAny, "", 0, map[string]string{
		"JMSCorrelationID": "amqp-corr-1",
		"env":              "live",
	}, "amqp-anycast-body"); err != nil {
		t.Fatalf("AMQP SendToQueueWithHeaders: %v", err)
	}
	eventually(t, 5*time.Second, "AMQP anycast message visible", func() (bool, string) {
		n := queueSize(e, qAny)
		return n == 1, fmt.Sprintf("size=%d", n)
	})
	jolMsgs, err := e.jol.BrowseQueueViaJolokia(qAny, 10, "")
	if err != nil || len(jolMsgs) != 1 {
		t.Fatalf("BrowseQueueViaJolokia(%s) = (%d, %v)", qAny, len(jolMsgs), err)
	}
	if !strings.Contains(jolMsgs[0].Body, "amqp-anycast-body") {
		t.Errorf("AMQP ANYCAST body = %q, want amqp-anycast-body", jolMsgs[0].Body)
	}
	if jolMsgs[0].CorrelationID != "amqp-corr-1" {
		t.Errorf("AMQP ANYCAST correlationID = %q, want amqp-corr-1 (props=%v headers=%v)", jolMsgs[0].CorrelationID, jolMsgs[0].Properties, jolMsgs[0].Headers)
	}
	qd, err := e.queue.GetQueueDetail(qAny)
	if err != nil || qd == nil {
		t.Fatalf("GetQueueDetail(%s): %v", qAny, err)
	}
	if qd.Durable && qd.StoreMessageSize <= 0 {
		t.Errorf("expected Durable=true AMQP send to record StoreMessageSize > 0, got %d", qd.StoreMessageSize)
	}

	// 2. MULTICAST topic/address send via AMQP 1.0 (bare address + TargetCapabilities, NO "topic://" prefix).
	addrMulti := e.name("T.AMQP.MULTI")
	subQ := e.name("Q.AMQP.SUB")
	if err := amqpUC.CreateAddress(addrMulti, "MULTICAST"); err != nil {
		t.Fatalf("CreateAddress(%s): %v", addrMulti, err)
	}
	if err := amqpUC.CreateQueueWithOptions(domain.CreateQueueOptions{
		Address: addrMulti, Name: subQ, RoutingType: "MULTICAST", Durable: true, MaxConsumers: -1,
	}); err != nil {
		t.Fatalf("CreateQueueWithOptions(%s): %v", subQ, err)
	}
	if err := amqpUC.SendToAddress(addrMulti, "MULTICAST", "amqp-multicast-body", map[string]string{
		"JMSCorrelationID": "amqp-multi-corr",
	}); err != nil {
		t.Fatalf("AMQP SendToAddress(MULTICAST): %v", err)
	}
	eventually(t, 5*time.Second, "AMQP multicast message routed to subscriber queue", func() (bool, string) {
		n := queueSize(e, subQ)
		return n == 1, fmt.Sprintf("subQ size=%d", n)
	})
	subMsgs, err := e.jol.BrowseQueueViaJolokia(subQ, 10, "")
	if err != nil || len(subMsgs) != 1 {
		t.Fatalf("BrowseQueueViaJolokia(%s) = (%d, %v)", subQ, len(subMsgs), err)
	}
	if !strings.Contains(subMsgs[0].Body, "amqp-multicast-body") {
		t.Errorf("AMQP MULTICAST body = %q, want amqp-multicast-body", subMsgs[0].Body)
	}
	// Verify no bogus "topic://<addrMulti>" address was created.
	if addrs, err := e.queue.GetAddresses(); err == nil {
		if _, bogus := findAddress(addrs, "topic://"+addrMulti); bogus {
			t.Errorf("AMQP MULTICAST send created bogus literal address %q", "topic://"+addrMulti)
		}
	}

	// 3. Core/JMS TextMessage sent via Jolokia -> AMQP Browse decodes msg.Value cleanly.
	qVal := e.name("Q.AMQP.VALUE")
	if err := amqpUC.CreateQueue(qVal); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qVal, err)
	}
	if err := e.jol.SendMessageViaJolokia(qVal, "ANYCAST", "core-text-value-payload", map[string]string{
		"JMSCorrelationID": "val-corr-1",
	}); err != nil {
		t.Fatalf("SendMessageViaJolokia: %v", err)
	}
	eventually(t, 5*time.Second, "Jolokia TextMessage ready", func() (bool, string) {
		return queueSize(e, qVal) == 1, "waiting"
	})
	amqpBrowsed, err := e.amqp.BrowseQueueWithPagination(qVal, 10, "")
	if err != nil {
		t.Fatalf("AMQP BrowseQueueWithPagination(%s): %v", qVal, err)
	}
	if len(amqpBrowsed) != 1 {
		t.Fatalf("AMQP browse returned %d messages, want 1", len(amqpBrowsed))
	}
	if amqpBrowsed[0].Body != "core-text-value-payload" {
		t.Errorf("AMQP decoded msg.Value body = %q, want %q", amqpBrowsed[0].Body, "core-text-value-payload")
	}

	// 4. Optional anonymous SASL AMQP 1.0 broker connectivity (empty username/password).
	anonAMQP := strings.TrimSpace(os.Getenv("AMQCLI_LIVE_ANON_AMQP_URL"))
	anonJolokia := strings.TrimSpace(os.Getenv("AMQCLI_LIVE_ANON_JOLOKIA_URL"))
	if anonAMQP != "" && anonJolokia != "" {
		// Jolokia HTTP management still requires a management user (guest/guest on the anon test broker),
		// while the AMQP 1.0 messaging client connects with empty credentials (anonymous SASL).
		anonJolCfg := config.ActiveMQConfig{
			BrokerType: "artemis",
			Protocol:   "jolokia",
			JolokiaURL: anonJolokia,
			Username:   "guest",
			Password:   "guest",
		}
		anonMsgCfg := config.ActiveMQConfig{
			BrokerType: "artemis",
			Protocol:   "amqp",
			AmqpURL:    anonAMQP,
		}
		anonJol := activemq.NewArtemisJolokiaClient(anonJolCfg)
		anonClient := activemq.NewAmqpClient(anonMsgCfg)
		anonClient.SetBrokerType("artemis")
		qAnon := e.name("Q.AMQP.ANON")
		if err := anonJol.CreateQueue(qAnon); err != nil {
			t.Fatalf("anon CreateQueue(%s): %v", qAnon, err)
		}
		t.Cleanup(func() { _ = anonJol.DeleteQueue(qAnon) })
		if err := anonClient.SendMessage(qAnon, "anon-corr", 0, "anon-body"); err != nil {
			t.Fatalf("anonymous AMQP SendMessage failed: %v", err)
		}
		msgs, err := anonClient.BrowseQueueWithPagination(qAnon, 10, "")
		if err != nil {
			t.Fatalf("anonymous AMQP Browse failed: %v", err)
		}
		if len(msgs) != 1 || msgs[0].Body != "anon-body" {
			t.Errorf("anonymous AMQP browse = %+v, want 1 msg with anon-body", msgs)
		}
	}
}

func runL17JolokiaOnlyAndStompBrowseBypass(t *testing.T, e *liveEnv) {
	t.Helper()

	// 1. protocol: jolokia standalone mode (messageRepo == nil).
	jolOnlyUC := usecase.NewActiveMQUseCase(e.queue, nil, "utf-8", e.cfg.Messaging.TempQueuePrefix)
	qJol := e.name("Q.JOL.ONLY")
	if err := jolOnlyUC.CreateQueue(qJol); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qJol, err)
	}
	if err := jolOnlyUC.SendToQueue(qJol, "jol-corr-1", 0, "jol-only-msg-1"); err != nil {
		t.Fatalf("Jolokia-only SendToQueue #1: %v", err)
	}
	if err := jolOnlyUC.SendToQueue(qJol, "jol-corr-2", 0, "jol-only-msg-2"); err != nil {
		t.Fatalf("Jolokia-only SendToQueue #2: %v", err)
	}
	eventually(t, 5*time.Second, "2 Jolokia-only messages visible", func() (bool, string) {
		n := queueSize(e, qJol)
		return n == 2, fmt.Sprintf("size=%d", n)
	})
	browsed, err := jolOnlyUC.BrowseQueue(qJol)
	if err != nil || len(browsed) != 2 {
		t.Fatalf("Jolokia-only BrowseQueue = (%d, %v), want (2, nil)", len(browsed), err)
	}
	oldMsgs, err := jolOnlyUC.BrowseOldMessages(qJol, "jol-corr-1")
	if err != nil || len(oldMsgs) != 1 {
		t.Fatalf("Jolokia-only BrowseOldMessages(jol-corr-1) = (%d, %v), want (1, nil)", len(oldMsgs), err)
	}
	if err := jolOnlyUC.DeleteOldMessages(qJol, "jol-corr-1"); err != nil {
		t.Fatalf("Jolokia-only DeleteOldMessages: %v", err)
	}
	eventually(t, 5*time.Second, "1 message left after DeleteOldMessages", func() (bool, string) {
		n := queueSize(e, qJol)
		return n == 1, fmt.Sprintf("size=%d", n)
	})
	// Fresh message must survive "1m" cutoff, then be removed by "0.001m" (60ms) AMQTimestamp cutoff.
	if err := jolOnlyUC.DeleteMessagesByTime(qJol, "1m"); err != nil {
		t.Fatalf("Jolokia-only DeleteMessagesByTime(1m): %v", err)
	}
	if sz := queueSize(e, qJol); sz != 1 {
		t.Errorf("fresh message unexpectedly deleted by 1m cutoff (size=%d)", sz)
	}
	time.Sleep(150 * time.Millisecond)
	if err := jolOnlyUC.DeleteMessagesByTime(qJol, "0.001m"); err != nil {
		t.Fatalf("Jolokia-only DeleteMessagesByTime(0.001m): %v", err)
	}
	eventually(t, 5*time.Second, "0 messages left after DeleteMessagesByTime", func() (bool, string) {
		n := queueSize(e, qJol)
		return n == 0, fmt.Sprintf("size=%d", n)
	})

	// 2. protocol: stomp with Artemis broker type bypasses STOMP destructive pull and uses Jolokia.
	qStomp := e.name("Q.STOMP.BYPASS")
	if err := e.uc.CreateQueue(qStomp); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qStomp, err)
	}
	if err := e.uc.SendToQueue(qStomp, "stomp-bypass-corr", 0, "stomp-bypass-body"); err != nil {
		t.Fatalf("STOMP SendToQueue: %v", err)
	}
	eventually(t, 5*time.Second, "STOMP message visible", func() (bool, string) {
		return queueSize(e, qStomp) == 1, "waiting"
	})
	if _, directErr := e.msg.BrowseQueueWithPagination(qStomp, 10, ""); directErr == nil {
		t.Errorf("Artemis-mode StompClient.BrowseQueueWithPagination should return ErrUnsupported")
	}
	stompBrowsed, err := e.uc.BrowseQueue(qStomp)
	if err != nil || len(stompBrowsed) != 1 {
		t.Fatalf("UseCase.BrowseQueue (STOMP->Jolokia bypass) = (%d, %v), want (1, nil)", len(stompBrowsed), err)
	}
	if !strings.Contains(stompBrowsed[0].Body, "stomp-bypass-body") {
		t.Errorf("STOMP bypass browsed body = %q, want stomp-bypass-body", stompBrowsed[0].Body)
	}
	if sz := queueSize(e, qStomp); sz != 1 {
		t.Errorf("queue size after STOMP bypass browse = %d, want 1 (must be non-destructive)", sz)
	}
}

func runL18GetFullMessageBodyLive(t *testing.T, e *liveEnv) {
	t.Helper()
	qFull := e.name("Q.FULLBODY")
	if err := e.uc.CreateQueue(qFull); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qFull, err)
	}
	payload := "full-body-" + strings.Repeat("ArtemisPayload1234567890", 20)
	if err := e.jol.SendMessageViaJolokia(qFull, "ANYCAST", payload, map[string]string{
		"JMSCorrelationID": "full-corr-1",
	}); err != nil {
		t.Fatalf("SendMessageViaJolokia: %v", err)
	}
	eventually(t, 5*time.Second, "full-body message ready", func() (bool, string) {
		return queueSize(e, qFull) == 1, "waiting"
	})
	msgs, err := e.jol.BrowseQueueViaJolokia(qFull, 10, "")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("BrowseQueueViaJolokia(%s) = (%d, %v)", qFull, len(msgs), err)
	}
	msgID := msgs[0].MessageID

	// 1. Via AMQP UseCase (temp queue create -> CopyMessage -> AMQP ConsumeMessageDestructive -> DeleteQueue).
	amqpUC := usecase.NewActiveMQUseCase(e.queue, e.amqp, "utf-8", "AMQCLI.TEST.TMP.")
	bodyAMQP, err := amqpUC.GetFullMessageBody(qFull, msgID)
	if err != nil {
		t.Fatalf("AMQP GetFullMessageBody(%s, %s): %v", qFull, msgID, err)
	}
	if bodyAMQP != payload {
		t.Errorf("AMQP GetFullMessageBody len=%d mismatch (want len=%d)", len(bodyAMQP), len(payload))
	}

	// 2. Via Jolokia-only UseCase (direct Jolokia fallback; Artemis browse() truncates text at management-message-attribute-size-limit default 256B).
	jolOnlyUC := usecase.NewActiveMQUseCase(e.queue, nil, "utf-8", "AMQCLI.TEST.TMP.")
	bodyJol, err := jolOnlyUC.GetFullMessageBody(qFull, msgID)
	if err != nil {
		t.Fatalf("Jolokia-only GetFullMessageBody(%s, %s): %v", qFull, msgID, err)
	}
	if !strings.HasPrefix(bodyJol, payload[:200]) {
		t.Errorf("Jolokia-only GetFullMessageBody = %q, want prefix %q", bodyJol, payload[:200])
	}

	// 3. Original message must still remain untouched and no temporary queues left behind.
	if sz := queueSize(e, qFull); sz != 1 {
		t.Errorf("source queue size after GetFullMessageBody = %d, want 1", sz)
	}
	if qs, err := e.queue.GetQueues(); err == nil {
		for _, q := range qs {
			if strings.HasPrefix(q.Name, "AMQCLI.TEST.TMP.") {
				t.Errorf("temporary queue %q was not cleaned up after GetFullMessageBody", q.Name)
			}
		}
	}
}
