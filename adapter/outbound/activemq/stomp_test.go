package activemq

import (
	"errors"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-stomp/stomp/v3/frame"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

func TestStompClient_NewAndDefaults(t *testing.T) {
	// Test empty config uses defaults
	cfg := config.ActiveMQConfig{
		StompURL: "127.0.0.1:61613",
		Username: "admin",
		Password: "password",
	}

	client := NewStompClient(cfg)
	if client.receiveTimeout != 2*time.Second {
		t.Errorf("Expected receiveTimeout 2s, got %v", client.receiveTimeout)
	}
	if client.deleteTimeout != 1*time.Second {
		t.Errorf("Expected deleteTimeout 1s, got %v", client.deleteTimeout)
	}
	if client.prefetchSize != 10000 {
		t.Errorf("Expected prefetchSize 10000, got %d", client.prefetchSize)
	}
	if client.browseLimit != 1000 {
		t.Errorf("Expected browseLimit 1000, got %d", client.browseLimit)
	}

	// Test customized timeouts and limits
	customCfg := config.ActiveMQConfig{
		StompURL: "127.0.0.1:61613",
		Username: "admin",
		Password: "password",
		Timeouts: config.TimeoutsConfig{
			StompReceive: 5 * time.Second,
			StompDelete:  3 * time.Second,
		},
		Messaging: config.MessagingConfig{
			StompPrefetch: 500,
			BrowseLimit:   200,
		},
	}

	customClient := NewStompClient(customCfg)
	if customClient.receiveTimeout != 5*time.Second {
		t.Errorf("Expected receiveTimeout 5s, got %v", customClient.receiveTimeout)
	}
	if customClient.deleteTimeout != 3*time.Second {
		t.Errorf("Expected deleteTimeout 3s, got %v", customClient.deleteTimeout)
	}
	if customClient.prefetchSize != 500 {
		t.Errorf("Expected prefetchSize 500, got %d", customClient.prefetchSize)
	}
	if customClient.browseLimit != 200 {
		t.Errorf("Expected browseLimit 200, got %d", customClient.browseLimit)
	}
}

func TestBuildSendOpts_TTLZero(t *testing.T) {
	f := frame.New(frame.SEND)
	opts := buildSendOpts("corr-123", 0)
	for _, opt := range opts {
		if err := opt(f); err != nil {
			t.Fatalf("unexpected error applying option: %v", err)
		}
	}

	if val, ok := f.Header.Contains("expires"); ok {
		t.Errorf("Expected no 'expires' header when ttl == 0, got %q", val)
	}
	if got := f.Header.Get("JMSCorrelationID"); got != "corr-123" {
		t.Errorf("Expected JMSCorrelationID 'corr-123', got %q", got)
	}
	if got := f.Header.Get("correlation-id"); got != "corr-123" {
		t.Errorf("Expected correlation-id 'corr-123', got %q", got)
	}
	if val, ok := f.Header.Contains("message-id"); ok {
		t.Errorf("Expected NO fake 'message-id' header to be injected, got %q", val)
	}
	if got := f.Header.Get("persistent"); got != "true" {
		t.Errorf("Expected persistent 'true', got %q", got)
	}
}

func TestBuildSendOpts_TTLNegative(t *testing.T) {
	f := frame.New(frame.SEND)
	opts := buildSendOpts("corr-neg", -5*time.Second)
	for _, opt := range opts {
		if err := opt(f); err != nil {
			t.Fatalf("unexpected error applying option: %v", err)
		}
	}

	if val, ok := f.Header.Contains("expires"); ok {
		t.Errorf("Expected no 'expires' header when ttl < 0, got %q", val)
	}
	if val, ok := f.Header.Contains("message-id"); ok {
		t.Errorf("Expected NO fake 'message-id' header, got %q", val)
	}
}

func TestBuildSendOpts_TTLPositive(t *testing.T) {
	f := frame.New(frame.SEND)
	ttl := 10 * time.Second
	before := time.Now().Add(ttl).UnixMilli()
	opts := buildSendOpts("corr-pos", ttl)
	for _, opt := range opts {
		if err := opt(f); err != nil {
			t.Fatalf("unexpected error applying option: %v", err)
		}
	}
	after := time.Now().Add(ttl).UnixMilli()

	expiresStr, ok := f.Header.Contains("expires")
	if !ok {
		t.Fatal("Expected 'expires' header when ttl > 0, but it was missing")
	}

	expiresVal, err := strconv.ParseInt(expiresStr, 10, 64)
	if err != nil {
		t.Fatalf("Failed to parse expires header as int64: %v", err)
	}

	if expiresVal < before || expiresVal > after {
		t.Errorf("expires timestamp %d out of expected range [%d, %d]", expiresVal, before, after)
	}
}

func startFakeStompServer(t *testing.T, receivedFrames chan<- *frame.Frame) (string, func()) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on loopback: %v", err)
	}

	done := make(chan struct{})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				select {
				case <-done:
					return
				default:
					return
				}
			}

			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				reader := frame.NewReader(c)
				writer := frame.NewWriter(c)

				for {
					f, err := reader.Read()
					if err != nil {
						return
					}

					switch f.Command {
					case frame.CONNECT, frame.STOMP:
						resp := frame.New(frame.CONNECTED,
							frame.Version, "1.2",
							frame.Session, "fake-session",
							frame.Server, "fake-stomp/1.0",
						)
						if err := writer.Write(resp); err != nil {
							return
						}
					case frame.SEND:
						receivedFrames <- f
					case frame.DISCONNECT:
						return
					}
				}
			}(conn)
		}
	}()

	addr := ln.Addr().String()
	cleanup := func() {
		close(done)
		_ = ln.Close()
	}

	return addr, cleanup
}

func TestStompClient_SendMessage_TTLZero_NoExpiresHeader(t *testing.T) {
	framesChan := make(chan *frame.Frame, 10)
	addr, cleanup := startFakeStompServer(t, framesChan)
	defer cleanup()

	cfg := config.ActiveMQConfig{
		StompURL: addr,
		Username: "admin",
		Password: "password",
	}

	client := NewStompClient(cfg)
	err := client.SendMessage("TEST.QUEUE", "corr-zero", 0, "hello zero ttl")
	if err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}

	select {
	case f := <-framesChan:
		if f.Command != frame.SEND {
			t.Errorf("Expected SEND frame, got %s", f.Command)
		}
		if got := f.Header.Get("destination"); got != "/queue/TEST.QUEUE" {
			t.Errorf("Expected destination /queue/TEST.QUEUE, got %s", got)
		}
		if val, ok := f.Header.Contains("expires"); ok {
			t.Errorf("Expected NO expires header on SEND frame when ttl == 0, got %s", val)
		}
		if got := f.Header.Get("JMSCorrelationID"); got != "corr-zero" {
			t.Errorf("Expected JMSCorrelationID corr-zero, got %s", got)
		}
		if string(f.Body) != "hello zero ttl" {
			t.Errorf("Expected body 'hello zero ttl', got %s", string(f.Body))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Timeout waiting for SEND frame")
	}
}

func TestStompClient_SendMessage_TTLPositive_HasExpiresHeader(t *testing.T) {
	framesChan := make(chan *frame.Frame, 10)
	addr, cleanup := startFakeStompServer(t, framesChan)
	defer cleanup()

	cfg := config.ActiveMQConfig{
		StompURL: addr,
		Username: "admin",
		Password: "password",
	}

	client := NewStompClient(cfg)
	ttl := 5 * time.Second
	before := time.Now().Add(ttl).UnixMilli()
	err := client.SendMessage("TEST.QUEUE.EXP", "corr-pos", ttl, "hello positive ttl")
	if err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}
	after := time.Now().Add(ttl).UnixMilli()

	select {
	case f := <-framesChan:
		if f.Command != frame.SEND {
			t.Errorf("Expected SEND frame, got %s", f.Command)
		}
		val, ok := f.Header.Contains("expires")
		if !ok {
			t.Fatal("Expected expires header on SEND frame when ttl > 0, but it was missing")
		}
		expiresVal, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			t.Fatalf("Failed to parse expires header as int64: %v", err)
		}
		if expiresVal < before || expiresVal > after {
			t.Errorf("expires timestamp %d out of expected range [%d, %d]", expiresVal, before, after)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Timeout waiting for SEND frame")
	}
}

func TestStompClient_ConnectionFailure(t *testing.T) {
	cfg := config.ActiveMQConfig{
		StompURL: "127.0.0.1:59998",
		Username: "bad",
		Password: "bad",
	}
	client := NewStompClient(cfg)

	err := client.SendMessage("TEST.QUEUE", "corr", 0, "fail")
	if err == nil {
		t.Errorf("Expected error on invalid STOMP broker address, got nil")
	}

	_, err = client.BrowseQueue("TEST.QUEUE")
	if err == nil {
		t.Errorf("Expected error on BrowseQueue, got nil")
	}

	_, err = client.ConsumeMessageDestructive("TEST.QUEUE")
	if err == nil {
		t.Errorf("Expected error on ConsumeMessageDestructive, got nil")
	}
}

func TestBuildSendOpts_CustomPersistentHeaderHonored(t *testing.T) {
	f := frame.New(frame.SEND)
	opts := buildSendOpts("corr-custom", 0, map[string]string{
		"persistent": "false",
		"x-custom":   "val1",
	})
	for _, opt := range opts {
		if err := opt(f); err != nil {
			t.Fatalf("unexpected error applying option: %v", err)
		}
	}

	if got := f.Header.Get("persistent"); got != "false" {
		t.Errorf("expected persistent 'false', got %q", got)
	}
	if got := f.Header.Get("x-custom"); got != "val1" {
		t.Errorf("expected x-custom 'val1', got %q", got)
	}
	if val, ok := f.Header.Contains("message-id"); ok {
		t.Errorf("Zero-Fake violation: expected NO fake message-id header, got %q", val)
	}
}

func startCustomStompServer(t *testing.T, onSubscribe func(writer *frame.Writer, subFrame *frame.Frame) bool) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on loopback: %v", err)
	}
	done := make(chan struct{})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				select {
				case <-done:
					return
				default:
					return
				}
			}

			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				reader := frame.NewReader(c)
				writer := frame.NewWriter(c)

				for {
					f, err := reader.Read()
					if err != nil {
						return
					}
					switch f.Command {
					case frame.CONNECT, frame.STOMP:
						resp := frame.New(frame.CONNECTED,
							frame.Version, "1.2",
							frame.Session, "custom-session",
							frame.Server, "fake-stomp/1.0",
						)
						if err := writer.Write(resp); err != nil {
							return
						}
					case frame.SUBSCRIBE:
						if onSubscribe != nil && onSubscribe(writer, f) {
							return
						}
					case frame.UNSUBSCRIBE:
						if receipt := f.Header.Get(frame.Receipt); receipt != "" {
							_ = writer.Write(frame.New(frame.RECEIPT, frame.ReceiptId, receipt))
						}
					case frame.DISCONNECT:
						if receipt := f.Header.Get(frame.Receipt); receipt != "" {
							_ = writer.Write(frame.New(frame.RECEIPT, frame.ReceiptId, receipt))
						}
						return
					}
				}
			}(conn)
		}
	}()

	return ln.Addr().String(), func() {
		close(done)
		_ = ln.Close()
	}
}

func TestStompClient_BrowseQueue_ShortMessageIDPreserved(t *testing.T) {
	addr, cleanup := startCustomStompServer(t, func(writer *frame.Writer, subFrame *frame.Frame) bool {
		subID := subFrame.Header.Get(frame.Id)
		msg1 := frame.New(frame.MESSAGE,
			frame.Destination, "/queue/SHORT.ID.Q",
			frame.Subscription, subID,
			frame.MessageId, "1",
			"correlation-id", "c-1",
		)
		msg1.Body = []byte("payload-1")
		_ = writer.Write(msg1)

		msg2 := frame.New(frame.MESSAGE,
			frame.Destination, "/queue/SHORT.ID.Q",
			frame.Subscription, subID,
			frame.MessageId, "abc",
		)
		msg2.Body = []byte("payload-2")
		_ = writer.Write(msg2)

		endSentinel := frame.New(frame.MESSAGE,
			frame.Destination, "/queue/SHORT.ID.Q",
			frame.Subscription, subID,
			frame.MessageId, "end-sentinel",
			"browser", "end",
		)
		_ = writer.Write(endSentinel)
		return false
	})
	defer cleanup()

	client := NewStompClient(config.ActiveMQConfig{
		StompURL: addr,
		Username: "admin",
		Password: "password",
		Timeouts: config.TimeoutsConfig{
			StompReceive: 500 * time.Millisecond,
		},
	})

	msgs, err := client.BrowseQueue("SHORT.ID.Q")
	if err != nil {
		t.Fatalf("BrowseQueue failed: %v", err)
	}
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages before browser:end sentinel, got %d", len(msgs))
	}
	if msgs[0].MessageID != "1" {
		t.Errorf("expected short MessageID '1' to be preserved verbatim, got %q", msgs[0].MessageID)
	}
	if msgs[1].MessageID != "abc" {
		t.Errorf("expected short MessageID 'abc' to be preserved verbatim, got %q", msgs[1].MessageID)
	}
}

func TestStompClient_BrowseAndDelete_PropagateMsgErr(t *testing.T) {
	addr, cleanup := startCustomStompServer(t, func(writer *frame.Writer, subFrame *frame.Frame) bool {
		errFrame := frame.New(frame.ERROR,
			frame.Message, "invalid selector syntax",
		)
		errFrame.Body = []byte("selector parse failure")
		_ = writer.Write(errFrame)
		return true
	})
	defer cleanup()

	client := NewStompClient(config.ActiveMQConfig{
		StompURL: addr,
		Username: "admin",
		Password: "password",
		Timeouts: config.TimeoutsConfig{
			StompReceive: 500 * time.Millisecond,
			StompDelete:  500 * time.Millisecond,
		},
	})

	if _, err := client.BrowseQueueWithPagination("ERR.Q", 10, "BAD ==="); err == nil {
		t.Errorf("Zero-Fake violation: expected BrowseQueueWithPagination to propagate STOMP ERROR frame, got nil")
	}

	if err := client.DeleteMessagesBySelector("ERR.Q", "BAD ==="); err == nil {
		t.Errorf("Zero-Fake violation: expected DeleteMessagesBySelector to propagate STOMP ERROR frame, got nil")
	}
}

func TestStompClient_BoundedDialTimeoutOnSilentServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	// Accept connection and hold it open without sending CONNECTED
	go func() {
		c, aErr := ln.Accept()
		if aErr != nil {
			return
		}
		defer func() { _ = c.Close() }()
		buf := make([]byte, 256)
		_, _ = c.Read(buf)
		time.Sleep(2 * time.Second)
	}()

	client := NewStompClient(config.ActiveMQConfig{
		StompURL: ln.Addr().String(),
	})
	client.dialTimeout = 150 * time.Millisecond

	start := time.Now()
	err = client.SendMessage("TIMEOUT.Q", "", 0, "hello")
	elapsed := time.Since(start)

	if err == nil {
		t.Fatalf("expected timeout error from silent STOMP server")
	}
	if !errors.Is(err, domain.ErrProtocolConnect) {
		t.Errorf("expected ErrProtocolConnect, got: %v", err)
	}
	if elapsed > 1*time.Second {
		t.Errorf("expected bounded dial/handshake timeout (<1s), took %v", elapsed)
	}
}

func TestStompClient_AnonymousLoginOmitsCredentials(t *testing.T) {
	connectChan := make(chan *frame.Frame, 2)
	sendChan := make(chan *frame.Frame, 2)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	go func() {
		conn, aErr := ln.Accept()
		if aErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		reader := frame.NewReader(conn)
		writer := frame.NewWriter(conn)
		for {
			f, rErr := reader.Read()
			if rErr != nil {
				return
			}
			switch f.Command {
			case frame.CONNECT, frame.STOMP:
				connectChan <- f
				_ = writer.Write(frame.New(frame.CONNECTED, frame.Version, "1.2", frame.Session, "anon"))
			case frame.SEND:
				sendChan <- f
			case frame.DISCONNECT:
				return
			}
		}
	}()

	client := NewStompClient(config.ActiveMQConfig{
		StompURL: ln.Addr().String(),
		// Username and Password intentionally empty
	})

	if err := client.SendMessage("/queue/DUP.GUARD.Q", "c1", 0, "anon-body"); err != nil {
		t.Fatalf("anonymous SendMessage failed: %v", err)
	}

	select {
	case cf := <-connectChan:
		if _, hasLogin := cf.Header.Contains("login"); hasLogin {
			t.Errorf("expected anonymous CONNECT frame to omit login header")
		}
		if _, hasPass := cf.Header.Contains("passcode"); hasPass {
			t.Errorf("expected anonymous CONNECT frame to omit passcode header")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for CONNECT frame")
	}

	select {
	case sf := <-sendChan:
		if got := sf.Header.Get("destination"); got != "/queue/DUP.GUARD.Q" {
			t.Errorf("duplicate /queue/ prefix guard failed: got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for SEND frame")
	}
}

func TestStompClient_ArtemisModeBehavior(t *testing.T) {
	t.Run("browse methods fail fast with ErrUnsupported without connecting", func(t *testing.T) {
		var connCount atomic.Int32
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to listen: %v", err)
		}
		defer func() { _ = ln.Close() }()
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				connCount.Add(1)
				_ = c.Close()
			}
		}()

		client := NewStompClient(config.ActiveMQConfig{
			StompURL:   ln.Addr().String(),
			BrokerType: "auto",
		})
		client.SetBrokerType("artemis")

		if _, err := client.BrowseQueue("Q1"); !errors.Is(err, domain.ErrUnsupported) {
			t.Errorf("BrowseQueue expected ErrUnsupported, got: %v", err)
		}
		if _, err := client.BrowseQueueWithPagination("Q1", 10, ""); !errors.Is(err, domain.ErrUnsupported) {
			t.Errorf("BrowseQueueWithPagination expected ErrUnsupported, got: %v", err)
		}
		if _, err := client.BrowseMessagesByCorrelationID("Q1", "c'1"); !errors.Is(err, domain.ErrUnsupported) {
			t.Errorf("BrowseMessagesByCorrelationID expected ErrUnsupported, got: %v", err)
		}
		if connCount.Load() != 0 {
			t.Errorf("expected 0 TCP connections for Artemis STOMP browse, got %d", connCount.Load())
		}
	})

	t.Run("send queue and topic use bare names and destination-type headers", func(t *testing.T) {
		framesChan := make(chan *frame.Frame, 10)
		addr, cleanup := startFakeStompServer(t, framesChan)
		defer cleanup()

		client := NewStompClient(config.ActiveMQConfig{
			StompURL:   addr,
			BrokerType: "artemis",
		})

		if err := client.SendMessage("ART.QUEUE", "c-q", 0, "q-payload"); err != nil {
			t.Fatalf("Artemis SendMessage failed: %v", err)
		}
		f := <-framesChan
		if got := f.Header.Get("destination"); got != "ART.QUEUE" {
			t.Errorf("expected bare destination ART.QUEUE, got %q", got)
		}
		if got := f.Header.Get("destination-type"); got != "ANYCAST" {
			t.Errorf("expected destination-type ANYCAST, got %q", got)
		}

		if err := client.SendTopicMessage("ART.TOPIC", "c-t", 0, "t-payload"); err != nil {
			t.Fatalf("Artemis SendTopicMessage failed: %v", err)
		}
		f = <-framesChan
		if got := f.Header.Get("destination"); got != "ART.TOPIC" {
			t.Errorf("expected bare destination ART.TOPIC, got %q", got)
		}
		if got := f.Header.Get("destination-type"); got != "MULTICAST" {
			t.Errorf("expected destination-type MULTICAST, got %q", got)
		}

		// Explicit destination-type override is respected
		if err := client.SendMessageWithHeaders("ART.CUSTOM", "", 0, map[string]string{"destination-type": "MULTICAST"}, "custom"); err != nil {
			t.Fatalf("Artemis custom SendMessageWithHeaders failed: %v", err)
		}
		f = <-framesChan
		if got := f.Header.Get("destination-type"); got != "MULTICAST" {
			t.Errorf("expected custom destination-type MULTICAST, got %q", got)
		}
	})

	t.Run("delete and consume use bare queue name, escaped selector, and no prefetchSize", func(t *testing.T) {
		subFrames := make(chan *frame.Frame, 4)
		addr, cleanup := startCustomStompServer(t, func(writer *frame.Writer, subFrame *frame.Frame) bool {
			subFrames <- subFrame
			subID := subFrame.Header.Get(frame.Id)
			msg := frame.New(frame.MESSAGE,
				frame.Destination, subFrame.Header.Get(frame.Destination),
				frame.Subscription, subID,
				frame.MessageId, "m-1",
				frame.Ack, "ack-1",
			)
			msg.Body = []byte("artemis-consumed-body")
			_ = writer.Write(msg)
			return false
		})
		defer cleanup()

		client := NewStompClient(config.ActiveMQConfig{
			StompURL:   addr,
			BrokerType: "artemis",
			Timeouts: config.TimeoutsConfig{
				StompReceive: 300 * time.Millisecond,
				StompDelete:  150 * time.Millisecond,
			},
		})

		if err := client.DeleteMessagesByCorrelationID("ART.DEL.Q", "corr'quote"); err != nil {
			t.Fatalf("DeleteMessagesByCorrelationID failed: %v", err)
		}
		sf := <-subFrames
		if got := sf.Header.Get("destination"); got != "ART.DEL.Q" {
			t.Errorf("expected bare destination ART.DEL.Q, got %q", got)
		}
		if got := sf.Header.Get("selector"); got != "JMSCorrelationID='corr''quote'" {
			t.Errorf("expected escaped selector, got %q", got)
		}
		if _, hasPrefetch := sf.Header.Contains("activemq.prefetchSize"); hasPrefetch {
			t.Errorf("expected no Classic activemq.prefetchSize header on Artemis delete")
		}

		body, err := client.ConsumeMessageDestructive("ART.CONSUME.Q")
		if err != nil {
			t.Fatalf("ConsumeMessageDestructive failed: %v", err)
		}
		if body != "artemis-consumed-body" {
			t.Errorf("expected artemis-consumed-body, got %q", body)
		}
		sf = <-subFrames
		if got := sf.Header.Get("destination"); got != "ART.CONSUME.Q" {
			t.Errorf("expected bare destination ART.CONSUME.Q, got %q", got)
		}
		if _, hasPrefetch := sf.Header.Contains("activemq.prefetchSize"); hasPrefetch {
			t.Errorf("expected no Classic activemq.prefetchSize header on Artemis consume")
		}
	})
}

func TestStompClient_ClassicSelectorEscaping(t *testing.T) {
	subFrames := make(chan *frame.Frame, 2)
	addr, cleanup := startCustomStompServer(t, func(writer *frame.Writer, subFrame *frame.Frame) bool {
		subFrames <- subFrame
		subID := subFrame.Header.Get(frame.Id)
		endSentinel := frame.New(frame.MESSAGE,
			frame.Destination, subFrame.Header.Get(frame.Destination),
			frame.Subscription, subID,
			frame.MessageId, "end",
			"browser", "end",
		)
		_ = writer.Write(endSentinel)
		return false
	})
	defer cleanup()

	client := NewStompClient(config.ActiveMQConfig{
		StompURL:   addr,
		BrokerType: "classic",
		Timeouts: config.TimeoutsConfig{
			StompReceive: 300 * time.Millisecond,
		},
	})

	if _, err := client.BrowseMessagesByCorrelationID("CLS.Q", "id'1"); err != nil {
		t.Fatalf("BrowseMessagesByCorrelationID failed: %v", err)
	}
	sf := <-subFrames
	if got := sf.Header.Get("destination"); got != "/queue/CLS.Q" {
		t.Errorf("expected /queue/CLS.Q, got %q", got)
	}
	if got := sf.Header.Get("browser"); got != "true" {
		t.Errorf("expected browser:true in Classic mode, got %q", got)
	}
	if got := sf.Header.Get("selector"); got != "JMSCorrelationID = 'id''1'" {
		t.Errorf("expected escaped Classic selector, got %q", got)
	}
}
