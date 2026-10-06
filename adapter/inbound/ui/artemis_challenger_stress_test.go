package ui

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/domain"
)

// TestStress_ArtemisJMXAttributes_ExtremeValues verifies numeric boundaries (MaxInt64, MinInt64, 0).
func TestStress_ArtemisJMXAttributes_ExtremeValues(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.selectedQueue = "EXTREME.Q"
	m.queues = []domain.Queue{{Name: "EXTREME.Q"}}
	m.selectedQueueDetail = &domain.QueueDetail{
		Name:            "EXTREME.Q",
		DeliveringCount: math.MaxInt64,
		MessagesExpired: math.MinInt64,
		MessagesKilled:  math.MaxInt64,
		QueueSize:       math.MaxInt64,
		EnqueueCount:    math.MaxInt64,
		DequeueCount:    math.MinInt64,
		ID:              "9223372036854775807",
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("PANIC on extreme values: %v", r)
		}
	}()

	rendered := m.renderArtemisJMXAttributes(120)
	if !strings.Contains(rendered, "9223372036854775807") {
		t.Errorf("Expected MaxInt64 string in rendered view, got:\n%s", rendered)
	}
	if !strings.Contains(rendered, "-9223372036854775808") {
		t.Errorf("Expected MinInt64 string in rendered view, got:\n%s", rendered)
	}
}

// TestStress_ArtemisJMXAttributes_UnicodeAndEmojis tests multi-byte characters and truncation.
func TestStress_ArtemisJMXAttributes_UnicodeAndEmojis(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.selectedQueue = "UNICODE.Q"
	m.queues = []domain.Queue{{Name: "UNICODE.Q"}}
	m.selectedQueueDetail = &domain.QueueDetail{
		Name:      "UNICODE.Q",
		Filter:    "한국어필터 = '대기중' AND 🚀 = true AND 🌟 > 0",
		User:      "홍길동 (Admin-권한자)",
		ID:        "아이디-999-🔥🔥🔥",
		Temporary: true,
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("PANIC on unicode and emoji strings: %v", r)
		}
	}()

	// Test across multiple terminal widths
	for w := 20; w <= 150; w += 5 {
		rendered := m.renderArtemisJMXAttributes(w)
		if rendered == "" {
			t.Errorf("Empty render at width %d", w)
		}
	}
}

// TestStress_ArtemisJMXAttributes_NarrowWidthDemonstratesPanic reproduces the negative repeat count panic
// when contentW < 4 is passed directly to renderArtemisJMXAttributes.
func TestStress_ArtemisJMXAttributes_NarrowWidthDemonstratesPanic(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.selectedQueue = "NARROW.Q"
	m.queues = []domain.Queue{{Name: "NARROW.Q"}}
	m.selectedQueueDetail = &domain.QueueDetail{Name: "NARROW.Q"}

	widths := []int{-10, -1, 0, 1, 2, 3}
	for _, w := range widths {
		panicked := false
		var panicVal interface{}
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
					panicVal = r
				}
			}()
			_ = m.renderArtemisJMXAttributes(w)
		}()
		if !panicked {
			t.Errorf("Expected panic on contentW=%d in renderArtemisJMXAttributes", w)
		} else {
			if !strings.Contains(fmt.Sprint(panicVal), "strings: negative Repeat count") {
				t.Errorf("Unexpected panic message for contentW=%d: %v", w, panicVal)
			}
		}
	}
}

// TestStress_JMXDiagnostics_NarrowWidthDemonstratesPanic reproduces negative repeat count panic
// when contentW < 4 is passed directly to renderJMXDiagnosticsAttributes.
func TestStress_JMXDiagnostics_NarrowWidthDemonstratesPanic(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.brokerStats = domain.BrokerStats{
		NodeID:     "node-1",
		BrokerName: "broker-1",
		Active:     true,
	}

	widths := []int{-5, 0, 1, 2, 3}
	for _, w := range widths {
		panicked := false
		var panicVal interface{}
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
					panicVal = r
				}
			}()
			_ = m.renderJMXDiagnosticsAttributes(w)
		}()
		if !panicked {
			t.Errorf("Expected panic on contentW=%d in renderJMXDiagnosticsAttributes", w)
		} else {
			if !strings.Contains(fmt.Sprint(panicVal), "strings: negative Repeat count") {
				t.Errorf("Unexpected panic message for contentW=%d: %v", w, panicVal)
			}
		}
	}
}

// TestStress_ArtemisJMXAttributes_HugeStrings tests resilience against very large inputs (100KB string).
func TestStress_ArtemisJMXAttributes_HugeStrings(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.selectedQueue = "HUGE.Q"
	m.queues = []domain.Queue{{Name: "HUGE.Q"}}
	hugeFilter := strings.Repeat("A", 100000)
	m.selectedQueueDetail = &domain.QueueDetail{
		Name:   "HUGE.Q",
		Filter: hugeFilter,
		User:   strings.Repeat("U", 50000),
		ID:     strings.Repeat("9", 50000),
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("PANIC on huge strings: %v", r)
		}
	}()

	rendered := m.renderArtemisJMXAttributes(120)
	if !strings.Contains(rendered, "...") {
		t.Errorf("Expected huge string to be truncated with '...'")
	}
}

// TestStress_ArtemisJMXAttributes_NilPointerCombinations tests all nil pointer variants.
func TestStress_ArtemisJMXAttributes_NilPointerCombinations(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	tests := []struct {
		name          string
		selectedQueue string
		queues        []domain.Queue
		detail        *domain.QueueDetail
	}{
		{"all nil/empty", "", nil, nil},
		{"selectedQueue set but empty queues", "MISSING.Q", []domain.Queue{}, nil},
		{"selectedQueue set, nil detail, queues has item", "Q1", []domain.Queue{{Name: "Q1"}}, nil},
		{"selectedQueue empty, queues has items", "", []domain.Queue{{Name: "Q1"}, {Name: "Q2"}}, nil},
		{"detail non-nil but queues nil", "Q1", nil, &domain.QueueDetail{Name: "Q1"}},
		{"detail name empty", "Q1", []domain.Queue{{Name: "Q1"}}, &domain.QueueDetail{Name: ""}},
		{"detail name mismatch", "Q1", []domain.Queue{{Name: "Q1"}}, &domain.QueueDetail{Name: "Q2"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("PANIC on scenario %s: %v", tc.name, r)
				}
			}()
			m.selectedQueue = tc.selectedQueue
			m.queues = tc.queues
			m.selectedQueueDetail = tc.detail
			_ = m.renderArtemisJMXAttributes(120)
		})
	}
}

// TestStress_ArtemisJMXAttributes_EmptyNameDetailBleed tests whether an unassociated
// QueueDetail with an empty Name field bleeds its attributes into the selected queue.
func TestStress_ArtemisJMXAttributes_EmptyNameDetailBleed(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.selectedQueue = "TARGET.QUEUE"
	m.queues = []domain.Queue{
		{
			Name:          "TARGET.QUEUE",
			InFlightCount: 777,
		},
	}
	// QueueDetail with empty Name
	m.selectedQueueDetail = &domain.QueueDetail{
		Name:            "",
		DeliveringCount: 888,
		ID:              "UNLINKED-ID-99",
	}

	rendered := m.renderArtemisJMXAttributes(120)

	// Since qd.Name is "", line 1018 "if qd != nil && qd.Name != "" && qd.Name != qName { qd = nil }"
	// evaluates to false, so qd is NOT nil-guarded.
	// As a result, UNLINKED-ID-99 is rendered.
	if !strings.Contains(rendered, "UNLINKED-ID-99") {
		t.Errorf("Expected UNLINKED-ID-99 to bleed through when qd.Name is empty")
	}
}

// TestStress_LegacyView_NilAndSpecialChars tests view_artemis.go functions against edge inputs.
func TestStress_LegacyView_NilAndSpecialChars(t *testing.T) {
	renderer := &ArtemisRenderer{}

	tests := []struct {
		name  string
		model *AppModel
	}{
		{
			name: "Nil queueDetail, empty brokerStats",
			model: &AppModel{
				selectedQueue:       "LEGACY.1",
				queues:              []domain.Queue{{Name: "LEGACY.1"}},
				selectedQueueDetail: nil,
				brokerStats:         domain.BrokerStats{},
			},
		},
		{
			name: "BrokerName with quotes and special chars",
			model: &AppModel{
				selectedQueue:       "LEGACY.2",
				queues:              []domain.Queue{{Name: "LEGACY.2"}},
				selectedQueueDetail: &domain.QueueDetail{Name: "LEGACY.2", ID: "id-special-%s-%d", MessagesKilled: 99},
				brokerStats:         domain.BrokerStats{BrokerName: `artemis-"quoted"-node`},
			},
		},
		{
			name: "Empty queue with empty broker name",
			model: &AppModel{
				selectedQueue:       "",
				queues:              nil,
				selectedQueueDetail: nil,
				brokerStats:         domain.BrokerStats{BrokerName: ""},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("PANIC in legacy view on scenario %s: %v", tc.name, r)
				}
			}()
			out1 := renderer.renderArtemisJMXAttributes(tc.model, 120, lipgloss.NormalBorder())
			out2 := renderer.renderJMXAttributes(tc.model, 120, lipgloss.NormalBorder())
			if tc.model.brokerStats.BrokerName == "" {
				if !strings.Contains(out2, `broker="default"`) {
					t.Errorf("Expected fallback to 'default' in legacy diagnostics, got:\n%s", out2)
				}
			}
			_ = out1
		})
	}
}
