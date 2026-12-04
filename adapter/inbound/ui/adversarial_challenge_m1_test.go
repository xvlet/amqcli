package ui

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
	"golang.org/x/text/encoding/korean"
	"golang.org/x/text/transform"
)

// mockStressUseCase provides controlled returns and error injection for adversarial stress testing.
type mockStressUseCase struct {
	mockAdaptiveE2EUseCase
	fullBodyFunc func(queue, id string) (string, error)
	calls        []string
}

func (m *mockStressUseCase) GetFullMessageBody(queue, id string) (string, error) {
	m.calls = append(m.calls, queue+":"+id)
	if m.fullBodyFunc != nil {
		return m.fullBodyFunc(queue, id)
	}
	return "default-body-" + id, nil
}

// 1.1 Stress test Enter key with empty messages slice
func TestAdversarial_EnterKey_EmptyMessages(t *testing.T) {
	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "EMPTY.Q", Pending: 0}},
			messages:   []domain.Message{},
		},
	}

	// Classic Model
	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "EMPTY.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Verify table has 0 rows and messages slice is empty
	if len(classicModel.messages) != 0 {
		t.Fatalf("Expected 0 messages in Classic, got %d", len(classicModel.messages))
	}

	// Press Enter
	m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if cmd != nil {
		t.Errorf("Expected nil cmd on empty enter, got %v", cmd)
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("Classic currentState should remain classicStateMessageList, got %v", classicModel.currentState)
	}
	if classicModel.selectedMessage != nil {
		t.Errorf("Classic selectedMessage should be nil, got %v", classicModel.selectedMessage)
	}
	// View() rendering must not panic
	viewClassic := classicModel.View()
	if !strings.Contains(viewClassic, "EMPTY.Q") {
		t.Errorf("Classic View should render queue name even when empty")
	}

	// Artemis Model
	artemisUC := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "EMPTY.Q", Address: "EMPTY.Q", Pending: 0}},
			messages:   []domain.Message{},
		},
	}
	artemis := NewArtemisAppModel(artemisUC, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(artemisUC.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "EMPTY.Q"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(artemisUC.messages)
	artemisModel = m.(*ArtemisAppModel)

	// Press Enter
	m, cmd = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		t.Errorf("Expected nil cmd on empty enter in Artemis, got %v", cmd)
	}
	if artemisModel.currentState != artemisStateMessageList {
		t.Errorf("Artemis currentState should remain artemisStateMessageList, got %v", artemisModel.currentState)
	}
	if artemisModel.selectedMessage != nil {
		t.Errorf("Artemis selectedMessage should be nil, got %v", artemisModel.selectedMessage)
	}
	viewArtemis := artemisModel.View()
	if !strings.Contains(viewArtemis, "EMPTY.Q") {
		t.Errorf("Artemis View should render queue name even when empty")
	}
}

// 1.2 Stress test Enter key with out-of-bounds cursor (negative and out of range)
func TestAdversarial_EnterKey_OutOfBoundsCursor(t *testing.T) {
	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "TEST.Q", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "ID:1", Body: "Msg 1"},
				{MessageID: "ID:2", Body: "Msg 2"},
			},
		},
	}

	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "TEST.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Test case: table cursor exceeds messages length (desynchronization scenario)
	// Table has 3 rows, cursor is at index 2, but messages slice only has 1 element.
	classicModel.msgTable.SetRows([]table.Row{
		{"ID:1", "QUEUE", "msg 1", "0"},
		{"ID:2", "QUEUE", "msg 2", "0"},
		{"ID:3", "QUEUE", "msg 3", "0"},
	})
	classicModel.msgTable.SetCursor(2)
	classicModel.messages = []domain.Message{
		{MessageID: "ID:1", Body: "Msg 1"},
	}

	m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if cmd != nil {
		t.Errorf("Expected nil cmd on out-of-bounds enter, got %v", cmd)
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("Expected classicStateMessageList when cursor >= len(messages), got %v", classicModel.currentState)
	}

	// Same for Artemis: table has 3 rows, cursor at index 2, messages has 1 element
	artemis := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "TEST.Q"
	artemisModel.currentState = artemisStateMessageList

	artemisModel.msgTable.SetRows([]table.Row{
		{"ID:1", "QUEUE", "msg 1", "0"},
		{"ID:2", "QUEUE", "msg 2", "0"},
		{"ID:3", "QUEUE", "msg 3", "0"},
	})
	artemisModel.msgTable.SetCursor(2)
	artemisModel.messages = []domain.Message{
		{MessageID: "ID:1", Body: "Msg 1"},
	}

	m, cmd = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		t.Errorf("Artemis: Expected nil cmd on out-of-bounds enter, got %v", cmd)
	}
	if artemisModel.currentState != artemisStateMessageList {
		t.Errorf("Artemis: Expected artemisStateMessageList when cursor >= len, got %v", artemisModel.currentState)
	}
}

// 1.3 Stress test Enter key with nil row selection
func TestAdversarial_EnterKey_NilRowSelection(t *testing.T) {
	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "TEST.Q", Pending: 1}},
			messages: []domain.Message{
				{MessageID: "ID:1", Body: "Msg 1"},
			},
		},
	}

	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "TEST.Q"
	classicModel.currentState = classicStateMessageList
	classicModel.messages = uc.messages
	// Intentionally empty table rows so SelectedRow() returns nil
	classicModel.msgTable.SetRows([]table.Row{})

	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("Classic: Expected state to remain classicStateMessageList when SelectedRow() is nil")
	}

	// Artemis
	artemis := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "TEST.Q"
	artemisModel.currentState = artemisStateMessageList
	artemisModel.messages = uc.messages
	artemisModel.msgTable.SetRows([]table.Row{})

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageList {
		t.Errorf("Artemis: Expected state to remain artemisStateMessageList when SelectedRow() is nil")
	}
}

// 1.4 Stress test GetFullMessageBody returning error (verifies preview fallback without crash)
func TestAdversarial_EnterKey_GetFullMessageBodyError(t *testing.T) {
	simulatedErr := errors.New("simulated Jolokia JMX timeout / Stomp broker disconnect")
	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "ORDERS.IN", Pending: 1}},
			messages: []domain.Message{
				{MessageID: "ID:PREVIEW-FALLBACK-1", Body: "ORIGINAL_PREVIEW_BODY_FALLBACK"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return "", simulatedErr
		},
	}

	// Classic
	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if classicModel.currentState != classicStateMessageDetail {
		t.Fatalf("Classic: Expected transition to detail view even on error, got %v", classicModel.currentState)
	}
	if classicModel.selectedMessage == nil {
		t.Fatalf("Classic: selectedMessage should not be nil")
	}
	if classicModel.selectedMessage.Body != "ORIGINAL_PREVIEW_BODY_FALLBACK" {
		t.Errorf("Classic: Expected preview fallback, got %q", classicModel.selectedMessage.Body)
	}
	view := classicModel.View()
	if !strings.Contains(view, "ORIGINAL_PREVIEW_BODY_FALLBACK") {
		t.Errorf("Classic View() missing fallback body:\n%s", view)
	}

	// Artemis
	artemisUC := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.IN", Address: "ORDERS.IN", Pending: 1}},
			messages: []domain.Message{
				{MessageID: "ID:ARTEMIS-FALLBACK-1", Body: "ARTEMIS_PREVIEW_BODY_FALLBACK"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return "", simulatedErr
		},
	}
	artemis := NewArtemisAppModel(artemisUC, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(artemisUC.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "ORDERS.IN"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(artemisUC.messages)
	artemisModel = m.(*ArtemisAppModel)

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateMessageDetail {
		t.Fatalf("Artemis: Expected transition to detail view on error, got %v", artemisModel.currentState)
	}
	if artemisModel.selectedMessage == nil {
		t.Fatalf("Artemis: selectedMessage should not be nil")
	}
	if artemisModel.selectedMessage.Body != "ARTEMIS_PREVIEW_BODY_FALLBACK" {
		t.Errorf("Artemis: Expected preview fallback, got %q", artemisModel.selectedMessage.Body)
	}
	viewArt := artemisModel.View()
	if !strings.Contains(viewArt, "ARTEMIS_PREVIEW_BODY_FALLBACK") {
		t.Errorf("Artemis View() missing fallback body:\n%s", viewArt)
	}
}

// 1.5 Stress test GetFullMessageBody returning 100KB payload
func TestAdversarial_EnterKey_100KBMessage(t *testing.T) {
	// Generate exactly 100 KB payload (102,400 bytes)
	var sb strings.Builder
	line := "{\"id\": 12345, \"event\": \"TRANSACTION_PROCESSED\", \"data\": \"arbitrary-payload-chunk-0123456789abcdef\"}\n"
	for sb.Len() < 100*1024 {
		sb.WriteString(line)
	}
	payload100KB := sb.String()[:100*1024]
	if len(payload100KB) != 100*1024 {
		t.Fatalf("Payload length mismatch: %d", len(payload100KB))
	}

	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "LARGE.Q", Pending: 1}},
			messages: []domain.Message{
				{MessageID: "ID:LARGE-1", Body: "preview-short"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return payload100KB, nil
		},
	}

	// Classic
	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "LARGE.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Enter detail view
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if classicModel.currentState != classicStateMessageDetail {
		t.Fatalf("Classic: expected classicStateMessageDetail, got %v", classicModel.currentState)
	}
	if classicModel.selectedMessage == nil || len(classicModel.selectedMessage.Body) != 100*1024 {
		t.Fatalf("Classic: expected 100KB body, got %d bytes", len(classicModel.selectedMessage.Body))
	}

	// View rendering of 100KB payload must execute smoothly without hanging or panic
	start := time.Now()
	view := classicModel.View()
	elapsed := time.Since(start)
	if elapsed > 1*time.Second {
		t.Errorf("View() render of 100KB message took excessively long: %v", elapsed)
	}
	if !strings.Contains(view, "TRANSACTION_PROCESSED") {
		t.Errorf("View missing content from 100KB payload")
	}

	// Test clipboard copy of 100KB message (stubbed for headless CI environments without xclip/xsel)
	origClip := clipboardWriteAll
	var copiedPayload string
	clipboardWriteAll = func(text string) error {
		copiedPayload = text
		return nil
	}
	t.Cleanup(func() { clipboardWriteAll = origClip })

	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.err != nil || !strings.Contains(classicModel.statusNotice, "copied") {
		t.Errorf("Expected copy notification in statusNotice with err==nil for 100KB message, got err=%v notice=%q", classicModel.err, classicModel.statusNotice)
	}
	if !strings.Contains(copiedPayload, "TRANSACTION_PROCESSED") {
		t.Errorf("Expected 100KB payload passed to clipboard")
	}

	// Artemis Model 100KB test
	artemisUC := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "LARGE.Q", Address: "LARGE.Q", Pending: 1}},
			messages: []domain.Message{
				{MessageID: "ID:ARTEMIS-LARGE-1", Body: "preview-short"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return payload100KB, nil
		},
	}
	artemis := NewArtemisAppModel(artemisUC, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(artemisUC.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "LARGE.Q"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(artemisUC.messages)
	artemisModel = m.(*ArtemisAppModel)

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateMessageDetail {
		t.Fatalf("Artemis: expected artemisStateMessageDetail, got %v", artemisModel.currentState)
	}
	if artemisModel.selectedMessage == nil || len(artemisModel.selectedMessage.Body) != 100*1024 {
		t.Fatalf("Artemis: expected 100KB body, got %d bytes", len(artemisModel.selectedMessage.Body))
	}
	viewArt := artemisModel.View()
	if !strings.Contains(viewArt, "TRANSACTION_PROCESSED") {
		t.Errorf("Artemis View missing content from 100KB payload")
	}
}

// 1.6 Stress test Enter key with Multibyte UTF-8 and EUC-KR payloads
func TestAdversarial_EnterKey_MultibyteUTF8AndEUCKR(t *testing.T) {
	utf8Payload := "【ActiveMQ 클러스터 테스트】안녕하세요! 한글 메시지 본문입니다. 🚀🔥✨\n" +
		"日本語: ActiveMQ メッセージ 本文 (Shift_JIS / UTF-8)\n" +
		"中文: 消息测试 简体与繁体\n" +
		"Symbols: © ® ™ € £ ¥ 𝄞 ≠ ≤ ≥\n" +
		"Multi-line JSON: {\"status\": \"성공\", \"code\": 200, \"description\": \"정상 처리 완료\"}"

	// Generate real EUC-KR encoded bytes for "ActiveMQ 한글 EUC-KR 메시지 본문"
	koreanText := "ActiveMQ 한글 EUC-KR 메시지 본문"
	encoder := korean.EUCKR.NewEncoder()
	euckrBytes, _, err := transform.Bytes(encoder, []byte(koreanText))
	if err != nil {
		t.Fatalf("Failed to create test EUC-KR bytes: %v", err)
	}

	// Verify decoding back to UTF-8
	decoder := korean.EUCKR.NewDecoder()
	decodedBytes, _, err := transform.Bytes(decoder, euckrBytes)
	if err != nil {
		t.Fatalf("Failed to decode EUC-KR bytes: %v", err)
	}
	decodedEUCKR := string(decodedBytes)
	if decodedEUCKR != koreanText {
		t.Fatalf("EUC-KR transform mismatch: expected %q, got %q", koreanText, decodedEUCKR)
	}

	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "MULTIBYTE.Q", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "ID:UTF8-1", Body: "preview-utf8"},
				{MessageID: "ID:EUCKR-1", Body: "preview-euckr"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			if id == "ID:UTF8-1" {
				return utf8Payload, nil
			}
			return decodedEUCKR, nil
		},
	}

	// Classic Model verification
	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "MULTIBYTE.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Select first message (UTF-8)
	classicModel.msgTable.SetCursor(0)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if !utf8.ValidString(classicModel.selectedMessage.Body) {
		t.Errorf("Classic: body is not valid UTF-8")
	}
	if !strings.Contains(classicModel.selectedMessage.Body, "안녕하세요") {
		t.Errorf("Classic: body does not contain expected Korean UTF-8 text")
	}
	viewClassic := classicModel.View()
	if !strings.Contains(viewClassic, "안녕하세요") || !strings.Contains(viewClassic, "🚀🔥✨") {
		t.Errorf("Classic View() does not render UTF-8 multibyte characters accurately")
	}

	// Go back to list and select second message (EUC-KR decoded)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)
	classicModel.msgTable.SetCursor(1)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if classicModel.selectedMessage.Body != koreanText {
		t.Errorf("Classic: expected decoded EUC-KR body %q, got %q", koreanText, classicModel.selectedMessage.Body)
	}
	viewEUCKR := classicModel.View()
	if !strings.Contains(viewEUCKR, "한글 EUC-KR 메시지") {
		t.Errorf("Classic View() missing EUC-KR decoded text")
	}

	// Artemis Model verification with UTF-8 and EUC-KR
	artemisUC := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "MULTIBYTE.Q", Address: "MULTIBYTE.Q", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "ID:ART-UTF8-1", Body: "preview-utf8"},
				{MessageID: "ID:ART-EUCKR-1", Body: "preview-euckr"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			if id == "ID:ART-UTF8-1" {
				return utf8Payload, nil
			}
			return decodedEUCKR, nil
		},
	}
	artemis := NewArtemisAppModel(artemisUC, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(artemisUC.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "MULTIBYTE.Q"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(artemisUC.messages)
	artemisModel = m.(*ArtemisAppModel)

	artemisModel.msgTable.SetCursor(0)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if !strings.Contains(artemisModel.selectedMessage.Body, "안녕하세요") {
		t.Errorf("Artemis: body does not contain UTF-8 text")
	}
	viewArtUTF8 := artemisModel.View()
	if !strings.Contains(viewArtUTF8, "안녕하세요") {
		t.Errorf("Artemis View() does not render UTF-8 text")
	}
}

// 2.1 Viewport bounds and dynamic resizing stress testing
func TestAdversarial_ViewportBounds_Resizing(t *testing.T) {
	// Create a message with 80 lines of text
	var lines []string
	for i := 1; i <= 80; i++ {
		lines = append(lines, fmt.Sprintf("Line %03d: payload content for viewport testing with long line that should wrap properly across bounds", i))
	}
	body := strings.Join(lines, "\n")

	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "VIEWPORT.Q", Pending: 1}},
			messages:   []domain.Message{{MessageID: "ID:VIEW-1", Body: "preview"}},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return body, nil
		},
	}

	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "VIEWPORT.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Enter detail view
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	// Test a series of extreme window resizes while in detail view
	extremeSizes := []tea.WindowSizeMsg{
		{Width: 40, Height: 15},  // Narrow
		{Width: 20, Height: 10},  // Very narrow
		{Width: 8, Height: 5},    // Degenerate (clamps to min contentW 10)
		{Width: 240, Height: 80}, // Huge display
		{Width: 100, Height: 30}, // Normal
	}

	for _, sz := range extremeSizes {
		m, _ = classicModel.Update(sz)
		classicModel = m.(*ClassicAppModel)

		// Render view at each size
		view := classicModel.View()
		if len(view) == 0 {
			t.Errorf("View() returned empty string for size %+v", sz)
		}

		// Send scroll keystrokes at this size
		for _, key := range []tea.KeyMsg{
			{Type: tea.KeyDown},
			{Type: tea.KeyPgDown},
			{Type: tea.KeyUp},
			{Type: tea.KeyPgUp},
		} {
			m, _ = classicModel.Update(key)
			classicModel = m.(*ClassicAppModel)
		}
	}

	// Repeat for Artemis
	artemisUC := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "VIEWPORT.Q", Address: "VIEWPORT.Q", Pending: 1}},
			messages:   []domain.Message{{MessageID: "ID:VIEW-1", Body: "preview"}},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return body, nil
		},
	}
	artemis := NewArtemisAppModel(artemisUC, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(artemisUC.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "VIEWPORT.Q"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(artemisUC.messages)
	artemisModel = m.(*ArtemisAppModel)

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	for _, sz := range extremeSizes {
		m, _ = artemisModel.Update(sz)
		artemisModel = m.(*ArtemisAppModel)
		view := artemisModel.View()
		if len(view) == 0 {
			t.Errorf("Artemis View() empty for size %+v", sz)
		}
		for _, key := range []tea.KeyMsg{
			{Type: tea.KeyDown},
			{Type: tea.KeyPgDown},
			{Type: tea.KeyUp},
			{Type: tea.KeyPgUp},
		} {
			m, _ = artemisModel.Update(key)
			artemisModel = m.(*ArtemisAppModel)
		}
	}
}

// 2.2 Scroll state and GotoTop reset verification
func TestAdversarial_ScrollState_GotoTopReset(t *testing.T) {
	// Create two messages with 60 lines each
	var lines []string
	for i := 1; i <= 60; i++ {
		lines = append(lines, fmt.Sprintf("Item line %d", i))
	}
	longBody := strings.Join(lines, "\n")

	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "SCROLL.Q", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "ID:SCROLL-1", Body: "preview-1"},
				{MessageID: "ID:SCROLL-2", Body: "preview-2"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return longBody + " for " + id, nil
		},
	}

	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 100, Height: 25})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "SCROLL.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Enter message 1
	classicModel.msgTable.SetCursor(0)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	// Scroll down 20 times
	for i := 0; i < 20; i++ {
		m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyDown})
		classicModel = m.(*ClassicAppModel)
	}

	if classicModel.viewport.YOffset <= 0 {
		t.Fatalf("Expected viewport.YOffset > 0 after scrolling down, got %d", classicModel.viewport.YOffset)
	}
	scrolledY := classicModel.viewport.YOffset

	// Press Esc to exit back to message list
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("Expected return to classicStateMessageList, got %v", classicModel.currentState)
	}

	// Move cursor to message 2 and press Enter
	classicModel.msgTable.SetCursor(1)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	// Verify GotoTop() was executed and YOffset was reset to 0!
	if classicModel.viewport.YOffset != 0 {
		t.Errorf("CRITICAL BUG: viewport.YOffset was not reset to 0 on new message entry! Got %d (previous was %d)",
			classicModel.viewport.YOffset, scrolledY)
	}

	// Verify the same in ArtemisModel
	artemisUC := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "SCROLL.Q", Address: "SCROLL.Q", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "ID:ART-1", Body: "preview-1"},
				{MessageID: "ID:ART-2", Body: "preview-2"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return longBody + " for " + id, nil
		},
	}
	artemis := NewArtemisAppModel(artemisUC, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 100, Height: 25})
	m, _ = m.Update(artemisUC.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "SCROLL.Q"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(artemisUC.messages)
	artemisModel = m.(*ArtemisAppModel)

	// Enter message 1
	artemisModel.msgTable.SetCursor(0)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	for i := 0; i < 20; i++ {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyDown})
		artemisModel = m.(*ArtemisAppModel)
	}
	if artemisModel.viewport.YOffset <= 0 {
		t.Fatalf("Artemis: Expected viewport.YOffset > 0, got %d", artemisModel.viewport.YOffset)
	}

	// Esc to list
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)

	// Enter message 2
	artemisModel.msgTable.SetCursor(1)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	if artemisModel.viewport.YOffset != 0 {
		t.Errorf("CRITICAL BUG: Artemis viewport.YOffset was not reset to 0 on new message entry! Got %d",
			artemisModel.viewport.YOffset)
	}
}

// 2.3 Clipboard integration and rapid keystroke bursting
func TestAdversarial_Clipboard_RapidKeystrokeBurst(t *testing.T) {
	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "BURST.Q", Pending: 1}},
			messages: []domain.Message{
				{MessageID: "ID:BURST-1", Body: "preview-body"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return "BURST_PAYLOAD_FOR_CLIPBOARD_TEST", nil
		},
	}

	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "BURST.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Enter detail view
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	// Stub OS clipboard so headless Linux CI runs deterministically without xclip/xsel
	origClip := clipboardWriteAll
	clipboardWriteAll = func(string) error { return nil }
	t.Cleanup(func() { clipboardWriteAll = origClip })

	// Burst 15 'c' keystrokes rapidly
	for i := 0; i < 15; i++ {
		m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
		classicModel = m.(*ClassicAppModel)
		if cmd != nil {
			t.Errorf("Expected nil cmd on copy key 'c', got %v", cmd)
		}
		if classicModel.err != nil || !strings.Contains(classicModel.statusNotice, "copied") {
			t.Fatalf("Expected 'payload copied to clipboard' statusNotice (err==nil) on iteration %d, got err=%v notice=%q", i, classicModel.err, classicModel.statusNotice)
		}
	}

	// Burst uppercase 'C'
	for i := 0; i < 10; i++ {
		m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("C")})
		classicModel = m.(*ClassicAppModel)
		if classicModel.err != nil || !strings.Contains(classicModel.statusNotice, "copied") {
			t.Fatalf("Expected 'payload copied to clipboard' statusNotice (err==nil) on iteration %d, got err=%v notice=%q", i, classicModel.err, classicModel.statusNotice)
		}
	}

	// Repeat for Artemis
	artemisUC := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "BURST.Q", Address: "BURST.Q", Pending: 1}},
			messages: []domain.Message{
				{MessageID: "ID:ART-BURST-1", Body: "preview-body"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return "ARTEMIS_BURST_PAYLOAD", nil
		},
	}
	artemis := NewArtemisAppModel(artemisUC, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(artemisUC.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "BURST.Q"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(artemisUC.messages)
	artemisModel = m.(*ArtemisAppModel)

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	for i := 0; i < 15; i++ {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.err != nil || !strings.Contains(artemisModel.statusNotice, "copied") {
			t.Fatalf("Artemis: Expected copy statusNotice (err==nil) on iteration %d, got err=%v notice=%q", i, artemisModel.err, artemisModel.statusNotice)
		}
	}
}

// 2.4 Fuzzing: Interleaved rapid navigation, scrolling, copying and background ticks
func TestAdversarial_RapidKeystrokesFuzzing_EnterEscBurst(t *testing.T) {
	uc := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "FUZZ.Q", Pending: 3}},
			messages: []domain.Message{
				{MessageID: "ID:M1", Body: "body1"},
				{MessageID: "ID:M2", Body: "body2"},
				{MessageID: "ID:M3", Body: "body3"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return fmt.Sprintf("FULL_PAYLOAD_FOR_%s_%s", queue, id), nil
		},
	}

	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	classicModel := m.(*ClassicAppModel)
	classicModel.selectedQueue = "FUZZ.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	keys := []tea.KeyMsg{
		{Type: tea.KeyEnter},
		{Type: tea.KeyDown},
		{Type: tea.KeyRunes, Runes: []rune("j")},
		{Type: tea.KeyRunes, Runes: []rune("c")},
		{Type: tea.KeyPgDown},
		{Type: tea.KeyUp},
		{Type: tea.KeyRunes, Runes: []rune("k")},
		{Type: tea.KeyEsc},
		{Type: tea.KeyDown},
		{Type: tea.KeyEnter},
		{Type: tea.KeyEsc},
	}

	for i := 0; i < 200; i++ {
		key := keys[i%len(keys)]
		m, _ = classicModel.Update(key)
		classicModel = m.(*ClassicAppModel)

		// Every 25 iterations, simulate a background tick
		if i%25 == 0 {
			m, _ = classicModel.Update(tickMsg(time.Now()))
			classicModel = m.(*ClassicAppModel)
		}

		// Ensure View() never crashes
		_ = classicModel.View()
	}

	// Repeat for Artemis
	artemisUC := &mockStressUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "FUZZ.Q", Address: "FUZZ.Q", Pending: 3}},
			messages: []domain.Message{
				{MessageID: "ID:M1", Body: "body1"},
				{MessageID: "ID:M2", Body: "body2"},
				{MessageID: "ID:M3", Body: "body3"},
			},
		},
		fullBodyFunc: func(queue, id string) (string, error) {
			return fmt.Sprintf("FULL_ARTEMIS_%s_%s", queue, id), nil
		},
	}
	artemis := NewArtemisAppModel(artemisUC, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ = artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(artemisUC.queues)
	artemisModel := m.(*ArtemisAppModel)
	artemisModel.selectedQueue = "FUZZ.Q"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(artemisUC.messages)
	artemisModel = m.(*ArtemisAppModel)

	for i := 0; i < 200; i++ {
		key := keys[i%len(keys)]
		m, _ = artemisModel.Update(key)
		artemisModel = m.(*ArtemisAppModel)

		if i%25 == 0 {
			m, _ = artemisModel.Update(tickMsg(time.Now()))
			artemisModel = m.(*ArtemisAppModel)
		}

		_ = artemisModel.View()
	}
}
