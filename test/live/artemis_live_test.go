//go:build live

// Package live contains smoke tests that run against a REAL Apache ActiveMQ Artemis broker.
//
// Run (loads MQ_USER/MQ_PASS from .env into the environment first):
//
//	set -a; . ./.env; set +a
//	AMQCLI_LIVE=1 go test -tags live -count=1 -v ./test/live/...
//
// All broker resources created here are named "AMQCLI.TEST.*" and are removed afterwards.
// Credentials are read from the environment only and are never logged.
package live

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/go-stomp/stomp/v3"

	"github.com/xvlet/amqcli/adapter/inbound/ui"
	"github.com/xvlet/amqcli/adapter/outbound/activemq"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"
)

const testPrefix = "AMQCLI.TEST."

type liveEnv struct {
	cfg   config.ActiveMQConfig
	queue domain.QueueRepository
	jol   *activemq.ArtemisJolokiaClient
	msg   *activemq.StompClient
	amqp  *activemq.AmqpClient
	uc    usecase.UseCase
	seq   int64
}

func (e *liveEnv) name(kind string) string {
	e.seq++
	return fmt.Sprintf("%s%s.%d.%d", testPrefix, kind, time.Now().UnixNano()%1_000_000_000, e.seq)
}

func newLiveEnv(t *testing.T) *liveEnv {
	t.Helper()
	if os.Getenv("AMQCLI_LIVE") != "1" {
		t.Skip("AMQCLI_LIVE!=1; skipping live Artemis smoke tests")
	}
	if os.Getenv("MQ_USER") == "" || os.Getenv("MQ_PASS") == "" {
		t.Skip("MQ_USER/MQ_PASS not set (load .env first)")
	}
	cfg, err := config.LoadConfigForEnv("../../config.yml", true, "dev")
	if err != nil {
		t.Fatalf("LoadConfigForEnv: %v", err)
	}
	mq, ok := cfg.Environments["dev"]
	if !ok {
		t.Fatalf("environment 'dev' not found in config.yml")
	}
	if mq.Username == "" || mq.Password == "" {
		t.Fatalf("environment 'dev' credentials not populated by LoadConfigForEnv")
	}
	if v := strings.TrimSpace(os.Getenv("AMQCLI_LIVE_WEB_PORT")); v != "" {
		mq.Ports.Web = v
		mq.WebPort = v
		mq.JolokiaURL = fmt.Sprintf("http://%s:%s/console/jolokia", mq.Host, v)
		mq.Paths.JolokiaURL = mq.JolokiaURL
	}
	if v := strings.TrimSpace(os.Getenv("AMQCLI_LIVE_JOLOKIA_URL")); v != "" {
		mq.JolokiaURL = v
		mq.Paths.JolokiaURL = v
	}
	if v := strings.TrimSpace(os.Getenv("AMQCLI_LIVE_STOMP_PORT")); v != "" {
		mq.Ports.Stomp = v
		mq.StompURL = fmt.Sprintf("%s:%s", mq.Host, v)
		mq.Paths.StompURL = mq.StompURL
	}
	if v := strings.TrimSpace(os.Getenv("AMQCLI_LIVE_AMQP_PORT")); v != "" {
		mq.Ports.Amqp = v
		mq.AmqpURL = fmt.Sprintf("amqp://%s:%s", mq.Host, v)
		mq.Paths.AmqpURL = mq.AmqpURL
	}
	t.Logf("target host=%s stomp=%s amqp=%s web=%s broker_type=%s", mq.Host, mq.StompURL, mq.AmqpURL, mq.Ports.Web, mq.BrokerType)

	jol := activemq.NewArtemisJolokiaClient(mq)
	msg := activemq.NewStompClient(mq)
	msg.SetBrokerType("artemis")
	amqpClient := activemq.NewAmqpClient(mq)
	amqpClient.SetBrokerType("artemis")
	qr, err := activemq.NewQueueRepository(mq)
	if err != nil {
		t.Fatalf("NewQueueRepository: %v", err)
	}
	return &liveEnv{
		cfg: mq, queue: qr, jol: jol, msg: msg, amqp: amqpClient,
		uc: usecase.NewActiveMQUseCase(qr, msg, "utf-8", mq.Messaging.TempQueuePrefix),
	}
}

func eventually(t *testing.T, d time.Duration, what string, cond func() (bool, string)) bool {
	t.Helper()
	deadline := time.Now().Add(d)
	var last string
	for {
		ok, info := cond()
		last = info
		if ok {
			return true
		}
		if time.Now().After(deadline) {
			t.Errorf("timeout waiting for %s: %s", what, last)
			return false
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func findQueue(qs []domain.Queue, name string) (domain.Queue, bool) {
	for _, q := range qs {
		if q.Name == name {
			return q, true
		}
	}
	return domain.Queue{}, false
}

func findAddress(as []domain.Address, name string) (domain.Address, bool) {
	for _, a := range as {
		if a.Name == name {
			return a, true
		}
	}
	return domain.Address{}, false
}

func queueSize(e *liveEnv, name string) int64 {
	qd, err := e.queue.GetQueueDetail(name)
	if err != nil || qd == nil {
		return -1
	}
	return qd.QueueSize
}

func (e *liveEnv) sweep(t *testing.T) {
	if qs, err := e.queue.GetQueues(); err == nil {
		for _, q := range qs {
			if strings.HasPrefix(q.Name, testPrefix) {
				if err := e.queue.DeleteQueue(q.Name); err != nil {
					t.Logf("cleanup: DeleteQueue(%s): %v", q.Name, err)
				}
			}
		}
	}
	if as, err := e.queue.GetAddresses(); err == nil {
		for _, a := range as {
			if strings.HasPrefix(a.Name, testPrefix) {
				if err := e.uc.DeleteAddress(a.Name, true); err != nil {
					t.Logf("cleanup: DeleteAddress(%s): %v", a.Name, err)
				}
			}
		}
	}
}

func TestArtemisLiveSmoke(t *testing.T) {
	e := newLiveEnv(t)

	// Snapshot pre-existing resources so we can prove we did not touch them.
	preQueues := map[string]bool{}
	if qs, err := e.queue.GetQueues(); err == nil {
		for _, q := range qs {
			if !strings.HasPrefix(q.Name, testPrefix) {
				preQueues[q.Name] = true
			}
		}
	}
	e.sweep(t) // clean leftovers from a previously aborted run
	t.Cleanup(func() { e.sweep(t) })

	t.Run("L00_Environment", func(t *testing.T) {
		if got := e.queue.BrokerType(); !strings.EqualFold(got, "artemis") {
			t.Errorf("BrokerType=%q, want artemis", got)
		}
		info, err := e.queue.GetBrokerInfo()
		if err != nil || info == "" {
			t.Errorf("GetBrokerInfo=(%q,%v)", info, err)
		}
		st, err := e.queue.GetBrokerStatus()
		if err != nil {
			t.Errorf("GetBrokerStatus: %v", err)
		}
		t.Logf("broker version=%q started=%v HA=%q", st.Version, st.Started, st.HAPolicy)
		if !strings.HasPrefix(st.Version, "2.") {
			t.Errorf("unexpected version %q", st.Version)
		}
		accs, err := e.queue.GetAcceptors()
		if err != nil {
			t.Errorf("GetAcceptors: %v", err)
		}
		expectedStompPort := e.cfg.Ports.Stomp
		if expectedStompPort == "" {
			expectedStompPort = "6161"
		}
		found := false
		for _, a := range accs {
			t.Logf("acceptor name=%s scheme=%s port=%s started=%v", a.Name, a.Scheme, a.Port, a.Started)
			if a.Port == expectedStompPort {
				found = true
			}
		}
		if !found {
			t.Errorf("STOMP acceptor on %s not reported", expectedStompPort)
		}
	})

	addrAny, addrMulti, addrBoth := e.name("ADDR.ANY"), e.name("ADDR.MULTI"), e.name("ADDR.BOTH")
	t.Run("L02_AddressCRUD", func(t *testing.T) {
		for addr, rt := range map[string]string{addrAny: "ANYCAST", addrMulti: "MULTICAST", addrBoth: "ANYCAST,MULTICAST"} {
			if err := e.uc.CreateAddress(addr, rt); err != nil {
				t.Errorf("CreateAddress(%s,%s): %v", addr, rt, err)
			}
		}
		eventually(t, 5*time.Second, "addresses visible", func() (bool, string) {
			as, err := e.queue.GetAddresses()
			if err != nil {
				return false, err.Error()
			}
			for _, a := range []string{addrAny, addrMulti, addrBoth} {
				if _, ok := findAddress(as, a); !ok {
					return false, "missing " + a
				}
			}
			return true, ""
		})
		as, _ := e.queue.GetAddresses()
		if a, ok := findAddress(as, addrBoth); ok {
			t.Logf("address %s routing types=%v", a.Name, a.RoutingTypes)
			if len(a.RoutingTypes) < 2 {
				t.Errorf("expected 2 routing types for %s, got %v", a.Name, a.RoutingTypes)
			}
		}
		if err := e.uc.DeleteAddress(addrBoth, true); err != nil {
			t.Errorf("DeleteAddress(%s): %v", addrBoth, err)
		}
		eventually(t, 5*time.Second, "address removed", func() (bool, string) {
			as, _ := e.queue.GetAddresses()
			_, ok := findAddress(as, addrBoth)
			return !ok, "still present"
		})
	})

	qOpts, qMulti := e.name("Q.OPTS"), e.name("Q.MULTI")
	t.Run("L03_CreateQueueWithOptions", func(t *testing.T) {
		err := e.uc.CreateQueueWithOptions(domain.CreateQueueOptions{
			Address: addrAny, Name: qOpts, RoutingType: "ANYCAST", Filter: "color='red'",
			Durable: true, MaxConsumers: 5, PurgeOnNoConsumers: false,
		})
		if err != nil {
			t.Fatalf("CreateQueueWithOptions: %v", err)
		}
		if err := e.uc.CreateQueueWithOptions(domain.CreateQueueOptions{
			Address: addrMulti, Name: qMulti, RoutingType: "MULTICAST", Durable: false, MaxConsumers: -1,
		}); err != nil {
			t.Errorf("CreateQueueWithOptions multicast: %v", err)
		}
		eventually(t, 5*time.Second, "queue options visible", func() (bool, string) {
			qs, err := e.queue.GetQueues()
			if err != nil {
				return false, err.Error()
			}
			q, ok := findQueue(qs, qOpts)
			if !ok {
				return false, "queue missing"
			}
			t.Logf("queue %s addr=%s rt=%s durable=%v maxCons=%d filter=%q", q.Name, q.Address, q.RoutingType, q.Durable, q.MaxConsumers, q.Filter)
			if q.Address != addrAny || !q.Durable || q.MaxConsumers != 5 || !strings.Contains(q.Filter, "color") {
				return false, fmt.Sprintf("mismatch: %+v", q)
			}
			return true, ""
		})
	})

	qMsg := e.name("Q.MSG")
	t.Run("L04_StompAndJolokiaMessaging", func(t *testing.T) {
		if err := e.uc.CreateQueue(qMsg); err != nil {
			t.Fatalf("CreateQueue: %v", err)
		}
		for i := 1; i <= 3; i++ {
			if err := e.msg.SendMessage(qMsg, fmt.Sprintf("corr-%d", i), 0, fmt.Sprintf("stomp-body-%d", i)); err != nil {
				t.Fatalf("STOMP SendMessage #%d: %v", i, err)
			}
		}
		eventually(t, 5*time.Second, "3 msgs via Jolokia browse", func() (bool, string) {
			msgs, err := e.jol.BrowseQueueViaJolokia(qMsg, 100, "")
			if err != nil {
				return false, err.Error()
			}
			return len(msgs) == 3, fmt.Sprintf("got %d", len(msgs))
		})
		msgs, _ := e.jol.BrowseQueueViaJolokia(qMsg, 100, "")
		for _, m := range msgs {
			t.Logf("jolokia msg id=%s corr=%q prio=%d body=%q", m.MessageID, m.CorrelationID, m.Priority, m.Body)
			// Messages were sent by amqcli's own STOMP client (corr-N / stomp-body-N).
			if !strings.HasPrefix(m.Body, "stomp-body-") {
				t.Errorf("FINDING F1: Jolokia browse lost message body (got %q); real Artemis returns BytesMessage 'BodyPreview' (byte array) for go-stomp sends", m.Body)
			}
			if !strings.HasPrefix(m.CorrelationID, "corr-") {
				t.Errorf("FINDING F2: Jolokia browse lost correlation ID (got %q); real Artemis puts it in StringProperties[JMSCorrelationID]", m.CorrelationID)
			}
		}

		// Is STOMP browse non-destructive on Artemis?
		browsed, err := e.uc.BrowseQueue(qMsg)
		if err != nil {
			t.Errorf("UseCase.BrowseQueue (STOMP): %v", err)
		}
		t.Logf("STOMP browse returned %d messages", len(browsed))
		if n := queueSize(e, qMsg); n != 3 {
			t.Errorf("FINDING: queue size after STOMP browse = %d, want 3 (browse may be destructive on Artemis)", n)
		}

		if err := e.jol.SendMessageViaJolokia(qMsg, "ANYCAST", "jolokia-body", map[string]string{"k": "v"}); err != nil {
			t.Errorf("SendMessageViaJolokia: %v", err)
		}
		eventually(t, 5*time.Second, "4 msgs", func() (bool, string) {
			n := queueSize(e, qMsg)
			return n == 4, fmt.Sprintf("size=%d", n)
		})
	})

	t.Run("L05_StompDownFallsBackToJolokia", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to allocate ephemeral port: %v", err)
		}
		closedAddr := ln.Addr().String()
		_ = ln.Close()

		bad := e.cfg
		bad.StompURL = closedAddr
		bad.Paths.StompURL = closedAddr
		before := queueSize(e, qMsg)
		uc := usecase.NewActiveMQUseCase(e.queue, activemq.NewStompClient(bad), "utf-8")
		if err := uc.SendToQueue(qMsg, "corr-fb", 0, "fallback-body"); err != nil {
			t.Fatalf("SendToQueue with STOMP down should fall back to Jolokia, got: %v", err)
		}
		eventually(t, 5*time.Second, "exactly one extra message", func() (bool, string) {
			n := queueSize(e, qMsg)
			return n == before+1, fmt.Sprintf("before=%d now=%d", before, n)
		})
	})

	qExp := e.name("Q.EXP")
	t.Run("L06_ExpirePriorityCounters", func(t *testing.T) {
		if err := e.uc.CreateQueue(qExp); err != nil {
			t.Fatalf("CreateQueue: %v", err)
		}
		for i := 0; i < 2; i++ {
			_ = e.msg.SendMessageWithHeaders(qExp, "", 0, map[string]string{"color": "red"}, fmt.Sprintf("red-%d", i))
			_ = e.msg.SendMessageWithHeaders(qExp, "", 0, map[string]string{"color": "blue"}, fmt.Sprintf("blue-%d", i))
		}
		eventually(t, 5*time.Second, "4 msgs", func() (bool, string) {
			n := queueSize(e, qExp)
			return n == 4, fmt.Sprintf("size=%d", n)
		})
		n, err := e.uc.ExpireMessages(qExp, "ANYCAST", "color='red'")
		t.Logf("ExpireMessages(color='red') => %d, err=%v", n, err)
		if err != nil || n != 2 {
			t.Errorf("ExpireMessages=(%d,%v), want (2,nil)", n, err)
		}
		eventually(t, 5*time.Second, "2 left", func() (bool, string) {
			sz := queueSize(e, qExp)
			return sz == 2, fmt.Sprintf("size=%d", sz)
		})
		msgs, err := e.jol.BrowseQueueViaJolokia(qExp, 10, "")
		if err != nil || len(msgs) == 0 {
			t.Fatalf("browse: (%d,%v)", len(msgs), err)
		}
		if err := e.uc.ChangeMessagePriority(qExp, "ANYCAST", msgs[0].MessageID, 9); err != nil {
			t.Errorf("ChangeMessagePriority: %v", err)
		}
		msgs2, _ := e.jol.BrowseQueueViaJolokia(qExp, 10, "")
		okPrio := false
		for _, m := range msgs2 {
			if m.MessageID == msgs[0].MessageID && m.Priority == 9 {
				okPrio = true
			}
		}
		if !okPrio {
			t.Errorf("priority 9 not reflected: %+v", msgs2)
		}
		qd, err := e.queue.GetQueueDetail(qExp)
		if err != nil || qd == nil {
			t.Fatalf("GetQueueDetail: %v", err)
		}
		t.Logf("detail: added=%d acked=%d expired=%d killed=%d delivering=%d scheduled=%d",
			qd.MessagesAdded, qd.MessagesAcknowledged, qd.MessagesExpired, qd.MessagesKilled, qd.DeliveringCount, qd.ScheduledCount)
		if qd.MessagesAdded < 4 {
			t.Errorf("MessagesAdded=%d, want >=4", qd.MessagesAdded)
		}
	})

	t.Run("L07_ListsAndPagination", func(t *testing.T) {
		conns, err := e.queue.GetConnections()
		t.Logf("connections=%d err=%v", len(conns), err)
		if err != nil {
			t.Errorf("GetConnections: %v", err)
		}
		sess, err := e.queue.GetSessions()
		t.Logf("sessions=%d err=%v", len(sess), err)
		if err != nil {
			t.Errorf("GetSessions: %v", err)
		}
		cons, err := e.queue.GetAllConsumers()
		t.Logf("consumers=%d err=%v", len(cons), err)
		if err != nil {
			t.Errorf("GetAllConsumers: %v", err)
		}
		prods, err := e.queue.GetAllProducers()
		t.Logf("producers=%d err=%v", len(prods), err)
		if err != nil {
			t.Errorf("GetAllProducers: %v", err)
		}
	})

	t.Run("L08_L09_SessionCloseAndMeta", func(t *testing.T) {
		before := map[string]bool{}
		if ss, err := e.queue.GetSessions(); err == nil {
			for _, s := range ss {
				before[s.ID] = true
			}
		}
		// Use a dedicated queue: an auto-ack STOMP consumer would drain (and mask) other test queues.
		qSess := e.name("Q.SESS")
		if err := e.uc.CreateQueue(qSess); err != nil {
			t.Fatalf("CreateQueue qSess: %v", err)
		}
		conn, err := stomp.Dial("tcp", e.cfg.StompURL,
			stomp.ConnOpt.Login(e.cfg.Username, e.cfg.Password), stomp.ConnOpt.AcceptVersion(stomp.V12))
		if err != nil {
			t.Fatalf("stomp.Dial: %v", err)
		}
		defer func() { _ = conn.Disconnect() }()
		if _, err := conn.Subscribe(qSess, stomp.AckAuto, stomp.SubscribeOpt.Header("subscription-type", "ANYCAST")); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}

		var target domain.Session
		eventually(t, 8*time.Second, "new session visible", func() (bool, string) {
			ss, err := e.queue.GetSessions()
			if err != nil {
				return false, err.Error()
			}
			for _, s := range ss {
				if !before[s.ID] && s.ConsumerCount >= 1 {
					target = s
					return true, ""
				}
			}
			return false, fmt.Sprintf("%d sessions, none new with consumer", len(ss))
		})
		if target.ID == "" {
			return
		}
		// While the test STOMP consumer is active, verify field mapping on Connections/Sessions/Consumers lists.
		if conns, err := e.queue.GetConnections(); err != nil || len(conns) == 0 {
			t.Errorf("active GetConnections = (%d, %v), want >=1", len(conns), err)
		} else {
			matched := false
			for _, c := range conns {
				if c.Name == target.ConnectionID {
					matched = true
					t.Logf("active connection id=%s proto=%s remote=%s sessions=%d", c.Name, c.Protocol, c.RemoteAddress, c.SessionCount)
					if c.Protocol == "" || c.RemoteAddress == "" {
						t.Errorf("active connection missing protocol/remoteAddress: %+v", c)
					}
				}
			}
			if !matched {
				t.Errorf("active connection %q not found in GetConnections", target.ConnectionID)
			}
		}
		if cons, err := e.queue.GetAllConsumers(); err != nil || len(cons) == 0 {
			t.Errorf("active GetAllConsumers = (%d, %v), want >=1", len(cons), err)
		} else {
			foundCons := false
			for _, c := range cons {
				if c.DestinationName == qSess {
					foundCons = true
					t.Logf("active consumer id=%s queue=%s session=%s", c.ConsumerID, c.DestinationName, c.SessionID)
				}
			}
			if !foundCons {
				t.Errorf("expected consumer for %s in GetAllConsumers", qSess)
			}
		}

		t.Logf("closing session id=%s conn=%s consumers=%d", target.ID, target.ConnectionID, target.ConsumerCount)
		if err := e.uc.CloseSession(target.ConnectionID, target.ID); err != nil {
			t.Errorf("CloseSession: %v", err)
		}
		eventually(t, 8*time.Second, "session gone", func() (bool, string) {
			ss, _ := e.queue.GetSessions()
			for _, s := range ss {
				if s.ID == target.ID {
					return false, "still present"
				}
			}
			return true, ""
		})

		total, trunc, warn, known := e.uc.GetConnectionsMeta()
		t.Logf("connections meta total=%d truncated=%v warn=%q known=%v", total, trunc, warn, known)
		if !known {
			t.Errorf("expected GetConnectionsMeta known=true after GetConnections")
		}
		if trunc {
			t.Errorf("unexpected truncation on a tiny broker: %q", warn)
		}
	})

	t.Run("L10_Topology", func(t *testing.T) {
		res, err := e.uc.GetTopologyResources()
		t.Logf("topology resources=%d err=%v", len(res), err)
		if err != nil {
			t.Errorf("GetTopologyResources: %v", err)
		}
		for _, r := range res {
			startedStr := "<nil>"
			if r.Started != nil {
				startedStr = fmt.Sprintf("%t", *r.Started)
			}
			t.Logf("topology kind=%s name=%s started=%s addr=%s fwd=%s", r.Kind, r.Name, startedStr, r.Address, r.ForwardingAddress)
			if r.Kind == "Divert" && r.Started != nil {
				t.Errorf("Divert %q should have Started == nil (stateless), got %v", r.Name, *r.Started)
			}
		}
	})

	t.Run("L11_WriteJMXAttribute", func(t *testing.T) {
		// QueueControl attributes (e.g. MaxConsumers) are READ-ONLY on Artemis 2.55; the error must be surfaced.
		if err := e.uc.WriteJMXAttribute("queue", qMsg, "ANYCAST", "MaxConsumers", int64(7)); err == nil {
			t.Errorf("writing queue MaxConsumers unexpectedly succeeded")
		} else if !strings.Contains(err.Error(), "Read-only") {
			t.Errorf("expected read-only error, got: %v", err)
		} else {
			t.Logf("queue attribute write correctly rejected: %v", err)
		}
		// Broker-level writable attribute: read current value first and write it back (non-destructive no-op).
		before, err := e.queue.GetBrokerStats()
		if err != nil {
			t.Fatalf("GetBrokerStats before write: %v", err)
		}
		if before.MessageCounterSamplePeriod == nil {
			t.Fatalf("GetBrokerStats().MessageCounterSamplePeriod == nil before write")
		}
		origPeriod := *before.MessageCounterSamplePeriod
		if err := e.uc.WriteJMXAttribute("broker", "", "", "MessageCounterSamplePeriod", origPeriod); err != nil {
			t.Errorf("FINDING F3: broker WriteJMXAttribute(MessageCounterSamplePeriod=%d) failed: %v", origPeriod, err)
		}
		after, err := e.queue.GetBrokerStats()
		if err != nil {
			t.Fatalf("GetBrokerStats after write: %v", err)
		}
		if after.MessageCounterSamplePeriod == nil {
			t.Fatalf("GetBrokerStats().MessageCounterSamplePeriod == nil after write")
		}
		if *after.MessageCounterSamplePeriod != origPeriod {
			t.Errorf("MessageCounterSamplePeriod after write = %d, want %d", *after.MessageCounterSamplePeriod, origPeriod)
		}
	})

	t.Run("L12_RegressionOps", func(t *testing.T) {
		if err := e.uc.PauseQueue(qMsg, "ANYCAST"); err != nil {
			t.Errorf("PauseQueue: %v", err)
		}
		eventually(t, 5*time.Second, "paused", func() (bool, string) {
			qs, _ := e.queue.GetQueues()
			q, _ := findQueue(qs, qMsg)
			return q.Paused, "not paused"
		})
		if err := e.uc.ResumeQueue(qMsg, "ANYCAST"); err != nil {
			t.Errorf("ResumeQueue: %v", err)
		}
		if err := e.uc.ResetQueueMessageCounter(qMsg, "ANYCAST"); err != nil {
			t.Errorf("ResetQueueMessageCounter: %v", err)
		}
		msgs, err := e.jol.BrowseQueueViaJolokia(qMsg, 10, "")
		if err != nil || len(msgs) < 3 {
			t.Fatalf("need >=3 msgs, got (%d,%v)", len(msgs), err)
		}
		dest := e.name("Q.DEST")
		if err := e.uc.CreateQueue(dest); err != nil {
			t.Fatalf("CreateQueue dest: %v", err)
		}
		if err := e.uc.MoveMessage(qMsg, msgs[0].MessageID, dest); err != nil {
			t.Errorf("MoveMessage: %v", err)
		}
		if err := e.uc.CopyMessage(qMsg, msgs[1].MessageID, dest); err != nil {
			t.Errorf("CopyMessage: %v", err)
		}
		if err := e.uc.DeleteMessage(qMsg, msgs[2].MessageID); err != nil {
			t.Errorf("RemoveMessage: %v", err)
		}
		eventually(t, 5*time.Second, "dest has 2", func() (bool, string) {
			n := queueSize(e, dest)
			return n == 2, fmt.Sprintf("dest size=%d", n)
		})
		if err := e.uc.PurgeQueue(dest); err != nil {
			t.Errorf("PurgeQueue: %v", err)
		}
		eventually(t, 5*time.Second, "dest purged", func() (bool, string) {
			n := queueSize(e, dest)
			return n == 0, fmt.Sprintf("dest size=%d", n)
		})

		// MoveAllMessages + RetryAllMessages smoke
		qBatch := e.name("Q.BATCH")
		if err := e.uc.CreateQueue(qBatch); err != nil {
			t.Fatalf("CreateQueue batch: %v", err)
		}
		_ = e.jol.SendMessageViaJolokia(qBatch, "ANYCAST", "batch-1", nil)
		_ = e.jol.SendMessageViaJolokia(qBatch, "ANYCAST", "batch-2", nil)
		eventually(t, 5*time.Second, "batch has 2", func() (bool, string) {
			n := queueSize(e, qBatch)
			return n == 2, fmt.Sprintf("size=%d", n)
		})
		moved, err := e.uc.MoveAllMessages(qBatch, dest)
		if err != nil || moved != 2 {
			t.Errorf("MoveAllMessages = (%d, %v), want (2, nil)", moved, err)
		}
		if _, err := e.uc.RetryAllMessages(dest); err != nil {
			t.Errorf("RetryAllMessages: %v", err)
		}
	})

	t.Run("L13_ZeroFakeRealBrokerAssertions", func(t *testing.T) {
		// 1. GetBrokerStats() real broker fields (no fabricated defaults or producer counts)
		stats, err := e.queue.GetBrokerStats()
		if err != nil {
			t.Fatalf("GetBrokerStats: %v", err)
		}
		t.Logf("broker stats active=%v name=%q nodeID=%q conns=%d msgs=%d hasProdCount=%v",
			stats.Active, stats.BrokerName, stats.NodeID, stats.TotalConnectionCount, stats.TotalMessageCount, stats.HasTotalProducerCount)
		if !stats.Active {
			t.Errorf("GetBrokerStats().Active = false on live running broker, want true")
		}
		if stats.BrokerName == "" {
			t.Errorf("GetBrokerStats().BrokerName is empty")
		}
		if stats.NodeID == "" {
			t.Errorf("GetBrokerStats().NodeID is empty")
		}
		if stats.FailoverOnServerShutdown == nil {
			t.Errorf("GetBrokerStats().FailoverOnServerShutdown == nil, want non-nil pointer")
		}
		if stats.MessageCounterMaxDayCount == nil {
			t.Errorf("GetBrokerStats().MessageCounterMaxDayCount == nil, want non-nil pointer")
		}
		if stats.MessageCounterSamplePeriod == nil {
			t.Errorf("GetBrokerStats().MessageCounterSamplePeriod == nil, want non-nil pointer")
		}
		if stats.TotalConnectionCount < 0 {
			t.Errorf("GetBrokerStats().TotalConnectionCount = %d, want >= 0", stats.TotalConnectionCount)
		}
		if stats.TotalMessageCount < 0 {
			t.Errorf("GetBrokerStats().TotalMessageCount = %d, want >= 0", stats.TotalMessageCount)
		}
		if stats.HasTotalProducerCount {
			t.Errorf("GetBrokerStats().HasTotalProducerCount = true, want false (must not fabricate producer count from connection count)")
		}

		// 2. GetJVMStats() real Runtime/OS/Memory/Threading fields
		jvm, err := e.queue.GetJVMStats()
		if err != nil {
			t.Fatalf("GetJVMStats: %v", err)
		}
		t.Logf("jvm stats startTime=%d uptimeMs=%d arch=%q heapUsed=%d threads=%d",
			jvm.StartTime, jvm.UptimeMillis, jvm.Arch, jvm.HeapMemoryUsed, jvm.ThreadCount)
		if jvm.StartTime <= 0 {
			t.Errorf("GetJVMStats().StartTime = %d, want > 0", jvm.StartTime)
		}
		if jvm.UptimeMillis <= 0 {
			t.Errorf("GetJVMStats().UptimeMillis = %d, want > 0", jvm.UptimeMillis)
		}
		if jvm.Arch == "" {
			t.Errorf("GetJVMStats().Arch is empty")
		}
		if jvm.HeapMemoryUsed <= 0 {
			t.Errorf("GetJVMStats().HeapMemoryUsed = %d, want > 0", jvm.HeapMemoryUsed)
		}
		if jvm.ThreadCount <= 0 {
			t.Errorf("GetJVMStats().ThreadCount = %d, want > 0", jvm.ThreadCount)
		}

		// 3. Error propagation on real broker: invalid Jolokia path (HTTP 404) must return non-nil error
		parsedURL, err := url.Parse(e.jol.GetURL())
		if err != nil {
			t.Fatalf("url.Parse jolokia URL: %v", err)
		}
		badCfg := e.cfg
		badCfg.JolokiaURL = fmt.Sprintf("%s://%s/amqcli-nonexistent-jolokia-zerofake", parsedURL.Scheme, parsedURL.Host)
		badClient := activemq.NewArtemisJolokiaClient(badCfg)
		if qs, err := badClient.GetQueues(); err == nil {
			t.Errorf("GetQueues on invalid Jolokia path (HTTP 404) returned nil error (queues=%d); want non-nil error", len(qs))
		}
		if conns, err := badClient.GetConnections(); err == nil {
			t.Errorf("GetConnections on invalid Jolokia path (HTTP 404) returned nil error (conns=%d); want non-nil error", len(conns))
		}

		// 4. Non-existent queue detail must return a non-nil not-found error
		if qd, err := e.queue.GetQueueDetail("AMQCLI.NONEXISTENT.QUEUE.ZEROFAKE"); err == nil {
			t.Errorf("GetQueueDetail(AMQCLI.NONEXISTENT.QUEUE.ZEROFAKE) returned nil error (qd=%+v); want non-nil not-found error", qd)
		}

		// 5. BrowseQueueViaJolokia with non-matching or invalid filter must NOT fall back to unfiltered browse()
		qFilter := e.name("Q.FILTER")
		if err := e.uc.CreateQueue(qFilter); err != nil {
			t.Fatalf("CreateQueue %s: %v", qFilter, err)
		}
		for i := 1; i <= 2; i++ {
			if err := e.jol.SendMessageViaJolokia(qFilter, "ANYCAST", fmt.Sprintf("filter-msg-%d", i), map[string]string{"color": "green"}); err != nil {
				t.Fatalf("SendMessageViaJolokia #%d: %v", i, err)
			}
		}
		eventually(t, 5*time.Second, "filter queue has 2 messages", func() (bool, string) {
			n := queueSize(e, qFilter)
			return n == 2, fmt.Sprintf("size=%d", n)
		})

		noMatchMsgs, err := e.jol.BrowseQueueViaJolokia(qFilter, 10, "color = 'nonexistent_zerofake_value'")
		if err != nil {
			t.Errorf("BrowseQueueViaJolokia non-matching filter unexpected error: %v", err)
		} else if len(noMatchMsgs) != 0 {
			t.Errorf("BrowseQueueViaJolokia non-matching filter returned %d messages (want 0; must not fall back to unfiltered browse)", len(noMatchMsgs))
		}

		invalidMsgs, err := e.jol.BrowseQueueViaJolokia(qFilter, 10, "INVALID === FILTER SYNTAX ((((")
		if err == nil {
			t.Errorf("BrowseQueueViaJolokia invalid filter returned nil error with %d messages; want non-nil error (must not fall back to unfiltered browse)", len(invalidMsgs))
		}
	})

	t.Run("L14_LiveBrokerJMXEditUIE2E", func(t *testing.T) {
		runL14LiveBrokerJMXEditUIE2E(t, e)
	})

	t.Run("L15_AcceptorAddressBrokerJMXParity", func(t *testing.T) {
		runL15AcceptorAddressBrokerJMXParity(t, e)
	})

	t.Run("L16_AMQP10ArtemisParity", func(t *testing.T) {
		runL16AMQP10ArtemisParity(t, e)
	})

	t.Run("L17_JolokiaOnlyAndStompBrowseBypass", func(t *testing.T) {
		runL17JolokiaOnlyAndStompBrowseBypass(t, e)
	})

	t.Run("L18_GetFullMessageBodyLive", func(t *testing.T) {
		runL18GetFullMessageBodyLive(t, e)
	})

	t.Run("L19_ColdStartConcreteExec", func(t *testing.T) {
		runL19ColdStartConcreteExec(t, e)
	})

	t.Run("L20_ObjectNameQuotingAndSpecialChars", func(t *testing.T) {
		runL20ObjectNameQuotingAndSpecialChars(t, e)
	})

	t.Run("L21_BrokerCPUBytesMessageFilterAndClients", func(t *testing.T) {
		runL21BrokerCPUBytesMessageFilterAndClients(t, e)
	})

	t.Run("L22_ArtemisTUIMainViewsAndJMXLive", func(t *testing.T) {
		runL22ArtemisTUIMainViewsAndJMXLive(t, e)
	})

	t.Run("L23_MessageListInfiniteScrollFilterAndTimeDelete", func(t *testing.T) {
		runL23MessageListInfiniteScrollFilterAndTimeDelete(t, e)
	})

	t.Run("L24_LiveSnapshotsAndReadOnlyEnforcement", func(t *testing.T) {
		runL24LiveSnapshotsAndReadOnlyEnforcement(t, e)
	})

	t.Run("L99_PreexistingResourcesUntouched", func(t *testing.T) {
		e.sweep(t)
		qs, err := e.queue.GetQueues()
		if err != nil {
			t.Fatalf("GetQueues: %v", err)
		}
		now := map[string]bool{}
		for _, q := range qs {
			now[q.Name] = true
		}
		for name := range preQueues {
			if !now[name] {
				t.Errorf("pre-existing queue %q disappeared", name)
			}
		}
		for name := range now {
			if strings.HasPrefix(name, testPrefix) {
				t.Errorf("test queue %q was not cleaned up", name)
			}
		}
		_ = qMulti
		_ = qOpts
	})
}

var liveANSIRe = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)

func stripLiveANSI(s string) string {
	return liveANSIRe.ReplaceAllString(s, "")
}

func runLiveTeaCmds(t *testing.T, model tea.Model, cmd tea.Cmd, maxDepth int) tea.Model {
	t.Helper()
	if cmd == nil || maxDepth <= 0 {
		return model
	}
	msg := cmd()
	if msg == nil {
		return model
	}
	if batch, ok := msg.(tea.BatchMsg); ok {
		for _, sub := range batch {
			model = runLiveTeaCmds(t, model, sub, maxDepth-1)
		}
		return model
	}
	if _, isQuit := msg.(tea.QuitMsg); isQuit {
		return model
	}
	var next tea.Cmd
	model, next = model.Update(msg)
	return runLiveTeaCmds(t, model, next, maxDepth-1)
}

func findBrokerJMXAttrRowIndex(plainView, attrName string) (int, bool) {
	lines := strings.Split(plainView, "\n")
	inTable := false
	rowIdx := 0
	for i := 0; i < len(lines); i++ {
		fields := strings.Fields(lines[i])
		if !inTable {
			if len(fields) >= 2 && fields[0] == "Attribute" && fields[1] == "Value" {
				// Skip the divider line immediately below the column header.
				inTable = true
				i++
			}
			continue
		}
		if len(fields) == 0 || strings.Trim(fields[0], "─-=") == "" {
			break
		}
		if fields[0] == attrName {
			return rowIdx, true
		}
		rowIdx++
	}
	return -1, false
}

func runL14LiveBrokerJMXEditUIE2E(t *testing.T, e *liveEnv) {
	t.Helper()
	before, err := e.queue.GetBrokerStats()
	if err != nil {
		t.Fatalf("GetBrokerStats before UI edit: %v", err)
	}
	if before.MessageCounterSamplePeriod == nil {
		t.Fatalf("GetBrokerStats().MessageCounterSamplePeriod == nil before UI edit")
	}
	origPeriod := *before.MessageCounterSamplePeriod
	origPeriodStr := strconv.FormatInt(origPeriod, 10)

	var model tea.Model = ui.NewArtemisAppModel(e.uc, time.Second, e.cfg.Host, "dev", false, 30*time.Second, false, 1000)
	model, _ = model.Update(tea.WindowSizeMsg{Width: 160, Height: 45})

	// Switch to [3] JMX tab and drain live broker stats + full broker JMX attributes fetch commands.
	var cmd tea.Cmd
	model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'3'}})
	model = runLiveTeaCmds(t, model, cmd, 8)

	// Use inline '/' filter to select MessageCounterSamplePeriod out of the full ~90 broker attributes.
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'/'}})
	for _, r := range "MessageCounterSamplePeriod" {
		model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
	}
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})

	jmxView := stripLiveANSI(model.View())
	rowIdx, found := findBrokerJMXAttrRowIndex(jmxView, "MessageCounterSamplePeriod")
	if !found {
		t.Fatalf("MessageCounterSamplePeriod row not found in filtered [3] JMX view:\n%s", jmxView)
	}
	if !strings.Contains(jmxView, origPeriodStr) {
		t.Fatalf("expected [3] JMX view to display live MessageCounterSamplePeriod=%s:\n%s", origPeriodStr, jmxView)
	}

	// Move cursor to MessageCounterSamplePeriod and open the inline edit form ('e').
	for i := 0; i < rowIdx; i++ {
		model, _ = model.Update(tea.KeyMsg{Type: tea.KeyDown})
	}
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'e'}})

	editView := stripLiveANSI(model.View())
	if !strings.Contains(editView, "Edit Broker JMX Attribute: MessageCounterSamplePeriod") {
		t.Fatalf("expected edit form for MessageCounterSamplePeriod, got:\n%s", editView)
	}

	// Replace pre-filled value with origPeriodStr and submit (Enter -> OK button, Enter -> Confirm step).
	for i := 0; i < len(origPeriodStr)+2; i++ {
		model, _ = model.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	}
	for _, r := range origPeriodStr {
		model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
	}
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})

	confirmView := stripLiveANSI(model.View())
	if !strings.Contains(confirmView, "Confirm JMX Attribute Write: MessageCounterSamplePeriod") {
		t.Fatalf("expected confirmation prompt for MessageCounterSamplePeriod, got:\n%s", confirmView)
	}
	if !strings.Contains(confirmView, origPeriodStr) || !strings.Contains(confirmView, "(type: int64)") {
		t.Fatalf("expected confirmation prompt to show %s (type: int64), got:\n%s", origPeriodStr, confirmView)
	}

	// Confirm with 'y' (calls live WriteJMXAttribute) and drain returned broker stats refresh command.
	model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'y'}})
	model = runLiveTeaCmds(t, model, cmd, 8)

	finalView := stripLiveANSI(model.View())
	wantNotice := fmt.Sprintf("JMX attribute 'MessageCounterSamplePeriod' updated to '%s'", origPeriodStr)
	if !strings.Contains(finalView, wantNotice) {
		t.Errorf("expected success notice %q in final View():\n%s", wantNotice, finalView)
	}
	for _, bad := range []string{"⚠", "Error:", "failed", "Read-only", "read-only"} {
		if strings.Contains(finalView, bad) {
			t.Errorf("unexpected error text %q in final View():\n%s", bad, finalView)
		}
	}

	foundVal := false
	for _, ln := range strings.Split(finalView, "\n") {
		fields := strings.Fields(ln)
		if len(fields) >= 2 && fields[0] == "MessageCounterSamplePeriod" && fields[1] == origPeriodStr {
			foundVal = true
			break
		}
	}
	if !foundVal {
		t.Errorf("expected MessageCounterSamplePeriod row to display %s in final View():\n%s", origPeriodStr, finalView)
	}

	after, err := e.queue.GetBrokerStats()
	if err != nil {
		t.Fatalf("GetBrokerStats after UI edit: %v", err)
	}
	if after.MessageCounterSamplePeriod == nil {
		t.Fatalf("GetBrokerStats().MessageCounterSamplePeriod == nil after UI edit")
	}
	if *after.MessageCounterSamplePeriod != origPeriod {
		t.Errorf("MessageCounterSamplePeriod after UI edit = %d, want %d", *after.MessageCounterSamplePeriod, origPeriod)
	}
}

func runL15AcceptorAddressBrokerJMXParity(t *testing.T, e *liveEnv) {
	t.Helper()

	// 1. Full broker JMX attributes (~90 real attributes)
	brokerAttrs, err := e.uc.GetJMXAttributes("broker", "", "")
	if err != nil {
		t.Fatalf("GetJMXAttributes(broker): %v", err)
	}
	t.Logf("live broker JMX attribute count: %d", len(brokerAttrs))
	if len(brokerAttrs) < 60 {
		t.Errorf("expected >= 60 real broker attributes, got %d", len(brokerAttrs))
	}
	brokerAttrMap := map[string]domain.JMXAttribute{}
	for _, a := range brokerAttrs {
		brokerAttrMap[a.Name] = a
	}
	for _, want := range []string{"GlobalMaxSize", "JournalType", "SecurityEnabled", "MessageCounterSamplePeriod"} {
		if _, ok := brokerAttrMap[want]; !ok {
			t.Errorf("broker JMX attributes missing %q", want)
		}
	}
	if !brokerAttrMap["MessageCounterSamplePeriod"].Writable {
		t.Errorf("expected MessageCounterSamplePeriod.Writable == true")
	}

	// 2. Address JMX attributes + operations on a temporary address
	addrName := e.name("ADDR.JMX")
	if err := e.uc.CreateAddress(addrName, "ANYCAST"); err != nil {
		t.Fatalf("CreateAddress(%s): %v", addrName, err)
	}
	addrAttrs, err := e.uc.GetJMXAttributes("address", addrName, "")
	if err != nil {
		t.Fatalf("GetJMXAttributes(address, %s): %v", addrName, err)
	}
	if len(addrAttrs) < 15 {
		t.Errorf("expected >= 15 real address attributes, got %d", len(addrAttrs))
	}
	addrOps, err := e.uc.ListJMXOperations("address", addrName, "")
	if err != nil {
		t.Fatalf("ListJMXOperations(address, %s): %v", addrName, err)
	}
	addrOpNames := map[string]bool{}
	for _, op := range addrOps {
		addrOpNames[op.Name] = true
	}
	for _, want := range []string{"block", "unblock", "pause", "resume", "purge", "sendMessage"} {
		if !addrOpNames[want] {
			t.Errorf("address JMX operations missing %q", want)
		}
	}

	// 3. Acceptor JMX attributes + operations + idempotent start() on mqtt acceptor
	acceptors, err := e.queue.GetAcceptors()
	if err != nil || len(acceptors) == 0 {
		t.Fatalf("GetAcceptors: (%d, %v)", len(acceptors), err)
	}
	targetAcc := acceptors[0].Name
	for _, acc := range acceptors {
		if acc.Name == "mqtt" && acc.Started {
			targetAcc = "mqtt"
			break
		}
	}
	accAttrs, err := e.uc.GetJMXAttributes("acceptor", targetAcc, "")
	if err != nil {
		t.Fatalf("GetJMXAttributes(acceptor, %s): %v", targetAcc, err)
	}
	if len(accAttrs) < 3 {
		t.Errorf("expected >= 3 real acceptor attributes, got %d", len(accAttrs))
	}
	accOps, err := e.uc.ListJMXOperations("acceptor", targetAcc, "")
	if err != nil {
		t.Fatalf("ListJMXOperations(acceptor, %s): %v", targetAcc, err)
	}
	accOpNames := map[string]bool{}
	for _, op := range accOps {
		accOpNames[op.Name] = true
	}
	for _, want := range []string{"reload", "start", "stop"} {
		if !accOpNames[want] {
			t.Errorf("acceptor JMX operations missing %q", want)
		}
	}
	// Non-destructive idempotent start() on an already-started acceptor verifies exec path end-to-end.
	if _, err := e.uc.ExecuteJMXOperation("acceptor", targetAcc, "", "start()", nil); err != nil {
		t.Errorf("ExecuteJMXOperation(acceptor, %s, start()): %v", targetAcc, err)
	}
}
