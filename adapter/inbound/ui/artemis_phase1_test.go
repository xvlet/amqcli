package ui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type mockPhase1UseCase struct {
	mockAdaptiveE2EUseCase
	copyCalls     []copyCall
	retryAllCalls []string
	moveAllCalls  []moveAllCall
	sendWithHdrs  []sendHdrCall
}

type copyCall struct {
	Queue     string
	MessageID string
	DestQueue string
}

type moveAllCall struct {
	Queue     string
	DestQueue string
}

type sendHdrCall struct {
	Destination   string
	CorrelationID string
	TTL           time.Duration
	Headers       map[string]string
	Body          string
}

func (m *mockPhase1UseCase) CopyMessage(q string, id string, dest string) error {
	m.copyCalls = append(m.copyCalls, copyCall{Queue: q, MessageID: id, DestQueue: dest})
	return m.err
}

func (m *mockPhase1UseCase) RetryAllMessages(queueName string) (int, error) {
	m.retryAllCalls = append(m.retryAllCalls, queueName)
	return 42, m.err
}

func (m *mockPhase1UseCase) MoveAllMessages(queueName string, destQueue string) (int, error) {
	m.moveAllCalls = append(m.moveAllCalls, moveAllCall{Queue: queueName, DestQueue: destQueue})
	return 15, m.err
}

func (m *mockPhase1UseCase) SendToQueueWithHeaders(q string, c string, t time.Duration, h map[string]string, b string) error {
	m.sendWithHdrs = append(m.sendWithHdrs, sendHdrCall{Destination: q, CorrelationID: c, TTL: t, Headers: h, Body: b})
	return m.err
}

func (m *mockPhase1UseCase) SendToTopicWithHeaders(topic string, c string, t time.Duration, h map[string]string, b string) error {
	m.sendWithHdrs = append(m.sendWithHdrs, sendHdrCall{Destination: topic, CorrelationID: c, TTL: t, Headers: h, Body: b})
	return m.err
}

func TestExtractHeadersAndBody(t *testing.T) {
	// Case 1: Plain correlation ID, plain body
	c1, h1, b1 := ExtractHeadersAndBody("CID-001", "Plain Body")
	if c1 != "CID-001" || h1 != nil || b1 != "Plain Body" {
		t.Fatalf("Case 1 mismatch: c=%s, h=%v, b=%s", c1, h1, b1)
	}

	// Case 2: Key-value headers in correlation field
	c2, h2, b2 := ExtractHeadersAndBody("cid=CID-002, region=us-west, priority=high", "Body 2")
	if c2 != "CID-002" || len(h2) != 2 || h2["region"] != "us-west" || h2["priority"] != "high" || b2 != "Body 2" {
		t.Fatalf("Case 2 mismatch: c=%s, h=%v, b=%s", c2, h2, b2)
	}

	// Case 3: RFC-822 style headers in message body
	rawBody := "X-Custom-Hdr: ABC\nX-Route: VIP\n\nActual Payload Starts Here"
	c3, h3, b3 := ExtractHeadersAndBody("CID-003", rawBody)
	if c3 != "CID-003" || len(h3) != 2 || h3["X-Custom-Hdr"] != "ABC" || h3["X-Route"] != "VIP" || b3 != "Actual Payload Starts Here" {
		t.Fatalf("Case 3 mismatch: c=%s, h=%v, b=%s", c3, h3, b3)
	}
}

func TestPhase1_CopyMessage_FromMessageDetail(t *testing.T) {
	uc := &mockPhase1UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.DLQ", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "MSG-100", CorrelationID: "CORR-1", Body: "Failure Payload"},
			},
		},
	}

	app := NewArtemisAppModel(uc, time.Hour, "localhost", "dev", false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	model := m.(*ArtemisAppModel)
	model.selectedQueue = "ORDERS.DLQ"
	model.currentState = artemisStateMessageDetail
	model.selectedMessage = &domain.Message{MessageID: "MSG-100", Body: "Failure Payload"}

	// Press 'C' to trigger Copy Message modal
	m, cmd := model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("C")})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateCopyMessage {
		t.Fatalf("expected artemisStateCopyMessage, got %v", model.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	// Type destination queue
	m, _ = typeString(model, "ORDERS.RETRY")
	model = m.(*ArtemisAppModel)
	// Tab to OK and submit
	m, _ = model.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, cmd = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	model = m.(*ArtemisAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	if len(uc.copyCalls) != 1 {
		t.Fatalf("expected 1 copy call, got %d", len(uc.copyCalls))
	}
	call := uc.copyCalls[0]
	if call.Queue != "ORDERS.DLQ" || call.MessageID != "MSG-100" || call.DestQueue != "ORDERS.RETRY" {
		t.Fatalf("unexpected copy call: %+v", call)
	}
	if model.currentState != artemisStateMessageList {
		t.Fatalf("expected return to artemisStateMessageList, got %v", model.currentState)
	}
}

func TestPhase1_RetryAllAndMoveAll(t *testing.T) {
	uc := &mockPhase1UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.DLQ", Pending: 42},
			},
		},
	}

	app := NewArtemisAppModel(uc, time.Hour, "localhost", "dev", false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	model := m.(*ArtemisAppModel)
	model.queueTable.SetCursor(0)

	// 1. Shift+Y: Retry All
	m, cmd := model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("Y")})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateConfirmRetryAll {
		t.Fatalf("expected artemisStateConfirmRetryAll, got %v", model.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	// Confirm with 'y'
	m, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	model = m.(*ArtemisAppModel)
	if len(uc.retryAllCalls) != 1 || uc.retryAllCalls[0] != "ORDERS.DLQ" {
		t.Fatalf("unexpected retryAllCalls: %v", uc.retryAllCalls)
	}
	if model.err != nil || !strings.Contains(model.statusNotice, "42 message(s) retried") {
		t.Fatalf("unexpected retry notice: err=%v notice=%q", model.err, model.statusNotice)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	// 2. Shift+M: Move All
	m, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("M")})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateConfirmMoveAll {
		t.Fatalf("expected artemisStateConfirmMoveAll, got %v", model.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	// Type destination queue
	m, _ = typeString(model, "ORDERS.RESTORE")
	model = m.(*ArtemisAppModel)
	// Tab to OK and submit
	m, _ = model.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, cmd = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	model = m.(*ArtemisAppModel)
	if len(uc.moveAllCalls) != 1 {
		t.Fatalf("expected 1 moveAllCalls, got %d", len(uc.moveAllCalls))
	}
	moveCall := uc.moveAllCalls[0]
	if moveCall.Queue != "ORDERS.DLQ" || moveCall.DestQueue != "ORDERS.RESTORE" {
		t.Fatalf("unexpected moveCall: %+v", moveCall)
	}
	if model.err != nil || !strings.Contains(model.statusNotice, "15 message(s) moved") {
		t.Fatalf("unexpected move notice: err=%v notice=%q", model.err, model.statusNotice)
	}
	if cmd != nil {
		executeTestCmd(m, cmd)
	}
}

func TestPhase1_SendMessageWithHeaders(t *testing.T) {
	uc := &mockPhase1UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 0},
			},
		},
	}

	app := NewArtemisAppModel(uc, time.Hour, "localhost", "dev", false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	model := m.(*ArtemisAppModel)
	model.queueTable.SetCursor(0)

	// Press 'S' to trigger Send modal ('s' lowercase is column sort)
	m, cmd := model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateSendTo {
		t.Fatalf("expected artemisStateSendTo, got %v", model.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	// Field 0: Correlation & Custom Headers
	m, _ = typeString(model, "cid=CID-999, X-Account=VIP, X-Priority=High")
	// Field 1: TTL
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = typeString(m, "10")
	// Field 2: Body
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = typeString(m, "{\"orderId\":999}")
	// Tab to OK and submit
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, cmd = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if cmd != nil {
		executeTestCmd(m, cmd)
	}

	if len(uc.sendWithHdrs) != 1 {
		t.Fatalf("expected 1 sendWithHdrs call, got %d", len(uc.sendWithHdrs))
	}
	call := uc.sendWithHdrs[0]
	if call.Destination != "ORDERS.IN" || call.CorrelationID != "CID-999" || call.TTL != 10*time.Second {
		t.Fatalf("unexpected call header/ttl metadata: %+v", call)
	}
	if call.Headers["X-Account"] != "VIP" || call.Headers["X-Priority"] != "High" {
		t.Fatalf("unexpected headers map: %+v", call.Headers)
	}
	if call.Body != "{\"orderId\":999}" {
		t.Fatalf("unexpected stripped body: %q", call.Body)
	}
}
