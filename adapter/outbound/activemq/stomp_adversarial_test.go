package activemq

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/go-stomp/stomp/v3/frame"
	"github.com/xvlet/amqcli/config"
)

// TestAdversarial_STOMP_TTL_EdgeCases thoroughly stress-tests STOMP TTL expiration
// across edge cases: zero, negative durations, fractional millisecond durations,
// very large durations (>24 hours, years), and potential int64 overflow.
func TestAdversarial_STOMP_TTL_EdgeCases(t *testing.T) {
	testCases := []struct {
		name              string
		ttl               time.Duration
		expectExpires     bool
		verifyTimestamp   bool
		minExpectedOffset time.Duration
		maxExpectedOffset time.Duration
	}{
		// 1. Zero TTL
		{
			name:          "Zero TTL",
			ttl:           0,
			expectExpires: false,
		},
		// 2. Negative TTLs
		{
			name:          "Negative 1 nanosecond",
			ttl:           -1 * time.Nanosecond,
			expectExpires: false,
		},
		{
			name:          "Negative 500 microseconds",
			ttl:           -500 * time.Microsecond,
			expectExpires: false,
		},
		{
			name:          "Negative 1 millisecond",
			ttl:           -1 * time.Millisecond,
			expectExpires: false,
		},
		{
			name:          "Negative 10 seconds",
			ttl:           -10 * time.Second,
			expectExpires: false,
		},
		{
			name:          "Negative 24 hours",
			ttl:           -24 * time.Hour,
			expectExpires: false,
		},
		{
			name:          "Extreme negative (MinInt64 / 2)",
			ttl:           time.Duration(math.MinInt64 / 2),
			expectExpires: false,
		},
		// 3. Fractional Millisecond TTLs (Sub-millisecond positive values)
		{
			name:              "Sub-ms 1 nanosecond",
			ttl:               1 * time.Nanosecond,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 0,
			maxExpectedOffset: 50 * time.Millisecond,
		},
		{
			name:              "Sub-ms 500 microseconds",
			ttl:               500 * time.Microsecond,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 0,
			maxExpectedOffset: 50 * time.Millisecond,
		},
		{
			name:              "Sub-ms 999 microseconds",
			ttl:               999 * time.Microsecond,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 0,
			maxExpectedOffset: 50 * time.Millisecond,
		},
		// 4. Millisecond and second TTLs
		{
			name:              "1 millisecond",
			ttl:               1 * time.Millisecond,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 1 * time.Millisecond,
			maxExpectedOffset: 50 * time.Millisecond,
		},
		{
			name:              "500 milliseconds",
			ttl:               500 * time.Millisecond,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 500 * time.Millisecond,
			maxExpectedOffset: 550 * time.Millisecond,
		},
		{
			name:              "60 seconds",
			ttl:               60 * time.Second,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 60 * time.Second,
			maxExpectedOffset: 61 * time.Second,
		},
		// 5. Large TTLs (> 24 hours)
		{
			name:              "24 hours",
			ttl:               24 * time.Hour,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 24 * time.Hour,
			maxExpectedOffset: 24*time.Hour + 2*time.Second,
		},
		{
			name:              "7 days (168 hours)",
			ttl:               7 * 24 * time.Hour,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 7 * 24 * time.Hour,
			maxExpectedOffset: 7*24*time.Hour + 2*time.Second,
		},
		{
			name:              "30 days",
			ttl:               30 * 24 * time.Hour,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 30 * 24 * time.Hour,
			maxExpectedOffset: 30*24*time.Hour + 2*time.Second,
		},
		{
			name:              "1 year (365 days)",
			ttl:               365 * 24 * time.Hour,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 365 * 24 * time.Hour,
			maxExpectedOffset: 365*24*time.Hour + 2*time.Second,
		},
		{
			name:              "10 years (3650 days)",
			ttl:               10 * 365 * 24 * time.Hour,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 10 * 365 * 24 * time.Hour,
			maxExpectedOffset: 10*365*24*time.Hour + 2*time.Second,
		},
		{
			name:              "100 years",
			ttl:               100 * 365 * 24 * time.Hour,
			expectExpires:     true,
			verifyTimestamp:   true,
			minExpectedOffset: 100 * 365 * 24 * time.Hour,
			maxExpectedOffset: 100*365*24*time.Hour + 2*time.Second,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			f := frame.New(frame.SEND)
			before := time.Now()
			opts := buildSendOpts("corr-stress", tc.ttl)
			for _, opt := range opts {
				if err := opt(f); err != nil {
					t.Fatalf("unexpected error applying send option: %v", err)
				}
			}
			after := time.Now()

			// Check core headers
			if got := f.Header.Get("JMSCorrelationID"); got != "corr-stress" {
				t.Errorf("Expected JMSCorrelationID 'corr-stress', got %q", got)
			}
			if got := f.Header.Get("correlation-id"); got != "corr-stress" {
				t.Errorf("Expected correlation-id 'corr-stress', got %q", got)
			}
			if val, ok := f.Header.Contains("message-id"); ok {
				t.Errorf("Expected NO fake message-id header, got %q", val)
			}
			if got := f.Header.Get("persistent"); got != "true" {
				t.Errorf("Expected persistent 'true', got %q", got)
			}

			// Check expires header presence
			val, hasExpires := f.Header.Contains("expires")
			if tc.expectExpires && !hasExpires {
				t.Fatalf("Expected expires header for ttl=%v, but it was missing", tc.ttl)
			}
			if !tc.expectExpires && hasExpires {
				t.Fatalf("Expected NO expires header for ttl=%v, but found expires=%q", tc.ttl, val)
			}

			// Verify expires header content when present
			if tc.expectExpires && tc.verifyTimestamp {
				expiresMilli, err := strconv.ParseInt(val, 10, 64)
				if err != nil {
					t.Fatalf("expires header %q is not a valid int64: %v", val, err)
				}

				minMilli := before.Add(tc.minExpectedOffset).UnixMilli()
				maxMilli := after.Add(tc.maxExpectedOffset).UnixMilli()

				if expiresMilli < minMilli || expiresMilli > maxMilli {
					t.Errorf("expires timestamp %d out of expected range [%d, %d] (offset [%v, %v])",
						expiresMilli, minMilli, maxMilli, tc.minExpectedOffset, tc.maxExpectedOffset)
				}
			}
		})
	}
}

// TestAdversarial_STOMP_SendMessage_EndToEndFrames verifies frame headers sent across
// wire using a mock STOMP server for negative, sub-ms, zero, and multi-day TTLs.
func TestAdversarial_STOMP_SendMessage_EndToEndFrames(t *testing.T) {
	framesChan := make(chan *frame.Frame, 20)
	addr, cleanup := startFakeStompServer(t, framesChan)
	defer cleanup()

	cfg := config.ActiveMQConfig{
		StompURL: addr,
		Username: "testuser",
		Password: "testpassword",
	}
	client := NewStompClient(cfg)

	type sendCase struct {
		name          string
		queue         string
		corrID        string
		ttl           time.Duration
		body          string
		expectExpires bool
	}

	cases := []sendCase{
		{
			name:          "Zero TTL Wire Test",
			queue:         "QUEUE.ZERO",
			corrID:        "corr-zero-wire",
			ttl:           0,
			body:          "payload zero",
			expectExpires: false,
		},
		{
			name:          "Negative TTL Wire Test",
			queue:         "QUEUE.NEG",
			corrID:        "corr-neg-wire",
			ttl:           -10 * time.Minute,
			body:          "payload neg",
			expectExpires: false,
		},
		{
			name:          "Sub-millisecond TTL Wire Test (500us)",
			queue:         "QUEUE.SUBMS",
			corrID:        "corr-subms-wire",
			ttl:           500 * time.Microsecond,
			body:          "payload subms",
			expectExpires: true,
		},
		{
			name:          "Multi-Day TTL Wire Test (72h)",
			queue:         "QUEUE.MULTIDAY",
			corrID:        "corr-72h-wire",
			ttl:           72 * time.Hour,
			body:          "payload multiday",
			expectExpires: true,
		},
	}

	for _, sc := range cases {
		t.Run(sc.name, func(t *testing.T) {
			err := client.SendMessage(sc.queue, sc.corrID, sc.ttl, sc.body)
			if err != nil {
				t.Fatalf("SendMessage failed: %v", err)
			}

			select {
			case f := <-framesChan:
				if f.Command != frame.SEND {
					t.Fatalf("Expected SEND frame, got %s", f.Command)
				}
				expectedDest := "/queue/" + sc.queue
				if got := f.Header.Get("destination"); got != expectedDest {
					t.Errorf("Expected destination %s, got %s", expectedDest, got)
				}
				if got := f.Header.Get("JMSCorrelationID"); got != sc.corrID {
					t.Errorf("Expected JMSCorrelationID %s, got %s", sc.corrID, got)
				}
				if got := f.Header.Get("correlation-id"); got != sc.corrID {
					t.Errorf("Expected correlation-id %s, got %s", sc.corrID, got)
				}
				if val, ok := f.Header.Contains("message-id"); ok {
					t.Errorf("Expected NO fake client-injected message-id header, got %q", val)
				}
				if got := f.Header.Get("persistent"); got != "true" {
					t.Errorf("Expected persistent header 'true', got %s", got)
				}
				if string(f.Body) != sc.body {
					t.Errorf("Expected body %q, got %q", sc.body, string(f.Body))
				}

				val, hasExp := f.Header.Contains("expires")
				if sc.expectExpires && !hasExp {
					t.Errorf("Expected expires header on frame, but missing")
				}
				if !sc.expectExpires && hasExp {
					t.Errorf("Expected NO expires header on frame, but got %s", val)
				}
				if sc.expectExpires && hasExp {
					expVal, err := strconv.ParseInt(val, 10, 64)
					if err != nil {
						t.Errorf("Cannot parse expires header %q as int64: %v", val, err)
					}
					if expVal < time.Now().UnixMilli() {
						t.Errorf("Expires timestamp %d is in the past", expVal)
					}
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Timeout waiting for SEND frame from mock STOMP server")
			}
		})
	}
}
