package ui

import (
	"errors"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

func TestDedicated_ArtemisModel_Separation(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		brokerInfo: "Apache ActiveMQ Artemis 2.33.0",
		queues: []domain.Queue{
			{Name: "ORDERS.IN", Address: "ORDERS.IN", RoutingType: "ANYCAST", Pending: 100, Consumers: 5, Enqueued: 500, Dequeued: 400},
		},
		addresses: []domain.Address{
			{Name: "ORDERS.IN", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1, Messages: 100},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	artemisModel := m.(*ArtemisAppModel)

	// Send queues data
	m, _ = artemisModel.Update(uc.queues)
	artemisModel = m.(*ArtemisAppModel)

	view := stripANSI(artemisModel.View())

	// 1. Hawtio Top Tabs must be present
	if !strings.Contains(view, "[1] Artemis") || !strings.Contains(view, "[4] Runtime") {
		t.Fatalf("ArtemisModel View missing Hawtio top tabs:\n%s", view)
	}

	// 2. Classic flat commands must NOT be present
	classicCommands := []string{"Command:", "[U] Usage", "[o] Snapshot(Full)"}
	for _, cmd := range classicCommands {
		if strings.Contains(view, cmd) {
			t.Errorf("ArtemisModel View illegally contains Classic command %q", cmd)
		}
	}

	// 3. Tab switching to Tab 4 (Runtime)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("4")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.activeTab != TabRuntime {
		t.Fatalf("Expected activeTab == TabRuntime (3), got %v", artemisModel.activeTab)
	}
	runtimeView := artemisModel.View()
	if !strings.Contains(runtimeView, "Runtime") || !strings.Contains(runtimeView, "System & Broker") {
		t.Errorf("Tab 4 missing Runtime dashboard:\n%s", runtimeView)
	}

	// 4. Tab switching back to Tab 1 (Artemis) via Esc
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.activeTab != TabArtemis {
		t.Fatalf("Expected activeTab == TabArtemis after Esc, got %v", artemisModel.activeTab)
	}
}

func TestDedicated_ClassicModel_Separation(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "classic",
		brokerInfo: "Apache ActiveMQ 5.18.3",
		queues: []domain.Queue{
			{Name: "ORDERS.IN", Pending: 100, Consumers: 5, Enqueued: 500, Dequeued: 400},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	// Send queues data
	m, _ = classicModel.Update(uc.queues)
	classicModel = m.(*ClassicAppModel)

	view := stripANSI(classicModel.View())

	// 1. Classic bottom shortcut bar must be present in aic style
	if !strings.Contains(view, "[C] Create") || !strings.Contains(view, "[o] Snapshot(Full)") || !strings.Contains(view, "[q] Quit") {
		t.Fatalf("ClassicModel View missing Classic shortcut bar:\n%s", view)
	}

	// 2. Artemis Hawtio tabs must NOT be present
	artemisTabs := []string{"[1] Artemis", "[2] Artemis JMX", "[3] JMX", "[4] Runtime"}
	for _, tab := range artemisTabs {
		if strings.Contains(view, tab) {
			t.Errorf("ClassicModel View illegally contains Artemis tab %q", tab)
		}
	}

	// 3. Pressing numeric keys 1..4 should not crash or change to Artemis tabs
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("4")})
	classicModel = m.(*ClassicAppModel)
	postView := classicModel.View()
	if strings.Contains(postView, "System & Broker") {
		t.Errorf("ClassicModel unexpectedly reacted to key 4 as Artemis tab switch")
	}
}

func TestDedicated_ClassicModel_MessageDeletion(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "classic",
		brokerInfo: "Apache ActiveMQ 5.18.3",
		queues: []domain.Queue{
			{Name: "ORDERS.IN", Pending: 2},
		},
		messages: []domain.Message{
			{MessageID: "ID:111", Body: "Hello 1"},
			{MessageID: "ID:222", Body: "Hello 2"},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	// Enter queue to browse messages
	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	if len(classicModel.messages) != 2 {
		t.Fatalf("Expected 2 messages, got %d", len(classicModel.messages))
	}

	// Press 'd' in message list
	m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	classicModel = m.(*ClassicAppModel)
	if cmd == nil {
		t.Fatalf("Expected cmd returned on 'd' in message list")
	}

	// Navigate to message detail
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageDetail {
		t.Fatalf("Expected currentState == classicStateMessageDetail, got %v", classicModel.currentState)
	}

	// Press 'd' in message detail
	m, cmd = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	classicModel = m.(*ClassicAppModel)
	if cmd == nil {
		t.Fatalf("Expected cmd returned on 'd' in message detail")
	}
	// Execute cmd and feed result back through Update
	msg := cmd()
	m, _ = classicModel.Update(msg)
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("Expected return to classicStateMessageList after detail delete, got %v", classicModel.currentState)
	}
	if classicModel.err != nil || !strings.Contains(classicModel.statusNotice, "deleted") {
		t.Errorf("Expected delete notice in statusNotice with err==nil, got err=%v notice=%q", classicModel.err, classicModel.statusNotice)
	}
}

func TestDedicated_UI_LayoutAndNoPinkColors(t *testing.T) {
	ucClassic := &mockAdaptiveE2EUseCase{
		brokerType: "classic",
		brokerInfo: "Apache ActiveMQ 5.18.3",
		queues: []domain.Queue{
			{Name: "ORDERS.IN", Pending: 10},
		},
	}
	classic := NewClassicAppModel(ucClassic, 5*time.Second, "127.0.0.1", "dev", false)
	m1, _ := classic.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m1, _ = m1.Update(ucClassic.queues)
	classicView := m1.(*ClassicAppModel).View()

	ucArtemis := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		brokerInfo: "Apache ActiveMQ Artemis 2.33.0",
		queues: []domain.Queue{
			{Name: "ORDERS.IN", Address: "ORDERS.IN", Pending: 10},
		},
	}
	artemis := NewArtemisAppModel(ucArtemis, 5*time.Second, "127.0.0.1", "dev", false)
	m2, _ := artemis.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m2, _ = m2.Update(ucArtemis.queues)
	artemisView := m2.(*ArtemisAppModel).View()

	// 1. Both must share symmetrical top header layout: [DEV] host Connected and logo
	for _, v := range []string{classicView, artemisView} {
		if !strings.Contains(v, "Connected") {
			t.Errorf("View missing 'Connected' status in top header:\n%s", v)
		}
		if !strings.Contains(v, "A M Q C L I") {
			t.Errorf("View missing AMQCLI logo in top header:\n%s", v)
		}
	}

	// 2. Primary theme color must not be pink (#c6a0f6)
	if string(AppTheme.Primary) == "#c6a0f6" {
		t.Errorf("AppTheme.Primary is still pink (#c6a0f6)")
	}

	// 3. Artemis top navigation must not contain jarring background colors (#2a2b36)
	if strings.Contains(artemisView, "#2a2b36") {
		t.Errorf("Artemis view illegally contains hardcoded background color #2a2b36")
	}
}

func TestDedicated_ArtemisModel_MessageDetail_CopyAndDelete(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		brokerInfo: "Apache ActiveMQ Artemis 2.33.0",
		queues: []domain.Queue{
			{Name: "TEST.Q", Address: "TEST.Q", Pending: 1},
		},
		messages: []domain.Message{
			{MessageID: "ID:123", Body: "payload-content", Timestamp: time.Now()},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)

	artemisModel := m.(*ArtemisAppModel)

	// Enter queue to browse messages
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageList {
		t.Fatalf("expected artemisStateMessageList, got %v", artemisModel.currentState)
	}

	// Feed messages
	m, _ = artemisModel.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)

	// Submenu should advertise [d]elete
	listView := artemisModel.View()
	if !strings.Contains(listView, "elete") {
		t.Errorf("expected delete action in message list submenu, got:\n%s", listView)
	}

	// Enter message detail
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageDetail {
		t.Fatalf("expected artemisStateMessageDetail, got %v", artemisModel.currentState)
	}

	// Submenu should advertise [c]opy and [d]elete
	detailView := artemisModel.View()
	if !strings.Contains(detailView, "opy") || !strings.Contains(detailView, "elete") {
		t.Errorf("expected copy and delete actions in message detail submenu, got:\n%s", detailView)
	}

	// Test copy [c] (stubbed for headless CI without OS clipboard utilities)
	origClip := clipboardWriteAll
	clipboardWriteAll = func(string) error { return nil }
	t.Cleanup(func() { clipboardWriteAll = origClip })

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.err != nil || !strings.Contains(artemisModel.statusNotice, "copied") {
		t.Errorf("expected copied notice in statusNotice with err==nil, got err=%v notice=%q", artemisModel.err, artemisModel.statusNotice)
	}

	// Test delete [d]
	m, cmd := artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	if cmd == nil {
		t.Fatalf("expected non-nil cmd on delete")
	}
	// Execute cmd
	msg := cmd()
	m, _ = m.Update(msg)
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageList {
		t.Errorf("expected transition back to artemisStateMessageList after delete, got %v", artemisModel.currentState)
	}
}

type mockFullBodyUseCase struct {
	mockAdaptiveE2EUseCase
	fullBodyReturns map[string]string
	fullBodyCalls   []string
	fullBodyErr     error
}

func (m *mockFullBodyUseCase) GetFullMessageBody(q string, id string) (string, error) {
	m.fullBodyCalls = append(m.fullBodyCalls, q+":"+id)
	if m.fullBodyErr != nil {
		return "", m.fullBodyErr
	}
	if m.fullBodyReturns != nil {
		if body, ok := m.fullBodyReturns[id]; ok {
			return body, nil
		}
	}
	return "default-full-" + id, nil
}

func TestDedicated_ClassicModel_FullMessageBodyRetrieval(t *testing.T) {
	uc := &mockFullBodyUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			brokerInfo: "Apache ActiveMQ 5.18.3",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:CLASSIC-1", Body: "preview-short"},
			},
		},
		fullBodyReturns: map[string]string{
			"ID:CLASSIC-1": "FULL_DECODED_BODY_EUC_KR",
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Press Enter to view message detail
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if classicModel.currentState != classicStateMessageDetail {
		t.Fatalf("Expected classicStateMessageDetail, got %v", classicModel.currentState)
	}

	if len(uc.fullBodyCalls) != 1 || uc.fullBodyCalls[0] != "ORDERS.IN:ID:CLASSIC-1" {
		t.Errorf("Expected GetFullMessageBody call for ORDERS.IN:ID:CLASSIC-1, got %v", uc.fullBodyCalls)
	}

	if classicModel.selectedMessage == nil || classicModel.selectedMessage.Body != "FULL_DECODED_BODY_EUC_KR" {
		t.Fatalf("Expected selectedMessage.Body to be 'FULL_DECODED_BODY_EUC_KR', got %v", classicModel.selectedMessage)
	}

	view := classicModel.View()
	if !strings.Contains(view, "FULL_DECODED_BODY_EUC_KR") {
		t.Errorf("Expected View() to contain full decoded body, got:\n%s", view)
	}
}

func TestDedicated_ClassicModel_FullMessageBody_FallbackOnError(t *testing.T) {
	uc := &mockFullBodyUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			brokerInfo: "Apache ActiveMQ 5.18.3",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:CLASSIC-2", Body: "preview-fallback"},
			},
		},
		fullBodyErr: errors.New("temporary queue creation failed"),
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Press Enter to view message detail
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if classicModel.currentState != classicStateMessageDetail {
		t.Fatalf("Expected classicStateMessageDetail, got %v", classicModel.currentState)
	}

	if classicModel.selectedMessage == nil || classicModel.selectedMessage.Body != "preview-fallback" {
		t.Fatalf("Expected fallback to 'preview-fallback', got %v", classicModel.selectedMessage)
	}

	view := classicModel.View()
	if !strings.Contains(view, "preview-fallback") {
		t.Errorf("Expected View() to contain fallback preview, got:\n%s", view)
	}
}

func TestDedicated_ArtemisModel_FullMessageBodyRetrieval(t *testing.T) {
	uc := &mockFullBodyUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			brokerInfo: "Apache ActiveMQ Artemis 2.33.0",
			queues: []domain.Queue{
				{Name: "ARTEMIS.Q", Address: "ARTEMIS.Q", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:ARTEMIS-1", Body: "artemis-preview"},
			},
		},
		fullBodyReturns: map[string]string{
			"ID:ARTEMIS-1": "FULL_ARTEMIS_DECODED_BODY",
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// Enter queue
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateMessageList {
		t.Fatalf("Expected artemisStateMessageList, got %v", artemisModel.currentState)
	}

	// Press Enter on message
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateMessageDetail {
		t.Fatalf("Expected artemisStateMessageDetail, got %v", artemisModel.currentState)
	}

	if len(uc.fullBodyCalls) != 1 || uc.fullBodyCalls[0] != "ARTEMIS.Q:ID:ARTEMIS-1" {
		t.Errorf("Expected GetFullMessageBody call for ARTEMIS.Q:ID:ARTEMIS-1, got %v", uc.fullBodyCalls)
	}

	if artemisModel.selectedMessage == nil || artemisModel.selectedMessage.Body != "FULL_ARTEMIS_DECODED_BODY" {
		t.Fatalf("Expected selectedMessage.Body to be 'FULL_ARTEMIS_DECODED_BODY', got %v", artemisModel.selectedMessage)
	}

	view := stripANSI(artemisModel.View())
	if !strings.Contains(view, "FULL_ARTEMIS_DECODED_BODY") {
		t.Errorf("Expected View() to contain full decoded body, got:\n%s", view)
	}
}

func TestDedicated_ArtemisModel_FullMessageBody_FallbackOnError(t *testing.T) {
	uc := &mockFullBodyUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			brokerInfo: "Apache ActiveMQ Artemis 2.33.0",
			queues: []domain.Queue{
				{Name: "ARTEMIS.Q", Address: "ARTEMIS.Q", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:ARTEMIS-2", Body: "artemis-fallback-preview"},
			},
		},
		fullBodyErr: errors.New("read-only broker"),
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// Enter queue
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)

	// Press Enter on message
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateMessageDetail {
		t.Fatalf("Expected artemisStateMessageDetail, got %v", artemisModel.currentState)
	}

	if artemisModel.selectedMessage == nil || artemisModel.selectedMessage.Body != "artemis-fallback-preview" {
		t.Fatalf("Expected fallback to 'artemis-fallback-preview', got %v", artemisModel.selectedMessage)
	}

	view := stripANSI(artemisModel.View())
	if !strings.Contains(view, "artemis-fallback-preview") {
		t.Errorf("Expected View() to contain fallback preview, got:\n%s", view)
	}
}

// -----------------------------------------------------------------------------
// Milestone 2 UI Feature Parity Test Suite
// -----------------------------------------------------------------------------

type sendRecord struct {
	Queue         string
	CorrelationID string
	TTL           time.Duration
	Body          string
}

type deleteMsgRecord struct {
	Queue     string
	MessageID string
}

type moveRecord struct {
	SourceQueue string
	MessageID   string
	DestQueue   string
}

type retryRecord struct {
	Queue     string
	MessageID string
}

type timeDeleteRecord struct {
	Queue     string
	OlderThan string
}

type mockParityUseCase struct {
	mockAdaptiveE2EUseCase

	createQueueCalls   []string
	deleteQueueCalls   []string
	purgeQueueCalls    []string
	sendToQueueCalls   []sendRecord
	deleteMessageCalls []deleteMsgRecord
	moveMessageCalls   []moveRecord
	retryMessageCalls  []retryRecord
	deleteByTimeCalls  []timeDeleteRecord

	createQueueErr   error
	deleteQueueErr   error
	purgeQueueErr    error
	sendToQueueErr   error
	deleteMessageErr error
	moveMessageErr   error
	retryMessageErr  error
	deleteByTimeErr  error
}

func (m *mockParityUseCase) CreateQueue(name string) error {
	m.createQueueCalls = append(m.createQueueCalls, name)
	return m.createQueueErr
}

func (m *mockParityUseCase) CreateQueueWithOptions(opts domain.CreateQueueOptions) error {
	m.createQueueCalls = append(m.createQueueCalls, opts.Name)
	return m.createQueueErr
}

func (m *mockParityUseCase) DeleteQueue(name string) error {
	m.deleteQueueCalls = append(m.deleteQueueCalls, name)
	return m.deleteQueueErr
}

func (m *mockParityUseCase) PurgeQueue(name string) error {
	m.purgeQueueCalls = append(m.purgeQueueCalls, name)
	return m.purgeQueueErr
}

func (m *mockParityUseCase) SendToQueue(q, c string, t time.Duration, b string) error {
	m.sendToQueueCalls = append(m.sendToQueueCalls, sendRecord{
		Queue: q, CorrelationID: c, TTL: t, Body: b,
	})
	return m.sendToQueueErr
}

func (m *mockParityUseCase) DeleteMessage(q, id string) error {
	m.deleteMessageCalls = append(m.deleteMessageCalls, deleteMsgRecord{
		Queue: q, MessageID: id,
	})
	return m.deleteMessageErr
}

func (m *mockParityUseCase) MoveMessage(q, id, dest string) error {
	m.moveMessageCalls = append(m.moveMessageCalls, moveRecord{
		SourceQueue: q, MessageID: id, DestQueue: dest,
	})
	return m.moveMessageErr
}

func (m *mockParityUseCase) RetryMessage(q, id string) error {
	m.retryMessageCalls = append(m.retryMessageCalls, retryRecord{
		Queue: q, MessageID: id,
	})
	return m.retryMessageErr
}

func (m *mockParityUseCase) DeleteMessagesByTime(q, o string) error {
	m.deleteByTimeCalls = append(m.deleteByTimeCalls, timeDeleteRecord{
		Queue: q, OlderThan: o,
	})
	return m.deleteByTimeErr
}

func typeString(m tea.Model, text string) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	for _, r := range text {
		var c tea.Cmd
		m, c = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
		if c != nil {
			cmd = c
		}
	}
	return m, cmd
}

func executeTestCmd(m tea.Model, cmd tea.Cmd) tea.Model {
	if cmd == nil {
		return m
	}
	msg := cmd()
	if msg == nil {
		return m
	}
	if batch, ok := msg.(tea.BatchMsg); ok {
		for _, c := range batch {
			m = executeTestCmd(m, c)
		}
		return m
	}
	updated, _ := m.Update(msg)
	return updated
}

// =============================================================================
// ClassicAppModel Milestone 2 Tests
// =============================================================================

func TestDedicated_ClassicModel_SearchFilter(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 3},
			},
			messages: []domain.Message{
				{MessageID: "ID:MSG-101", CorrelationID: "CORR-AAA", Body: "Alpha"},
				{MessageID: "ID:MSG-102", CorrelationID: "CORR-BBB", Body: "Beta"},
				{MessageID: "ID:MSG-103", CorrelationID: "CORR-AAA", Body: "Gamma"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	if len(classicModel.msgTable.Rows()) != 3 {
		t.Fatalf("expected 3 rows before search, got %d", len(classicModel.msgTable.Rows()))
	}

	// 1. Open with f3
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyF3})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateSearch {
		t.Fatalf("expected classicStateSearch on F3, got %v", classicModel.currentState)
	}
	view := classicModel.View()
	if !strings.Contains(view, "Search Messages") {
		t.Errorf("search view missing title 'Search Messages', got:\n%s", view)
	}

	// Esc cancels search modal
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList || classicModel.isFiltered {
		t.Fatalf("expected return to message list unfiltered on Esc, got state %v, filtered: %v", classicModel.currentState, classicModel.isFiltered)
	}

	// 2. Open with ctrl+f
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyCtrlF})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateSearch {
		t.Fatalf("expected classicStateSearch on Ctrl+F, got %v", classicModel.currentState)
	}
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)

	// 3. Open with '/'
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateSearch {
		t.Fatalf("expected classicStateSearch on '/', got %v", classicModel.currentState)
	}

	// Move focus to keyword field (tab)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	// Type keyword "CORR-AAA"
	m, _ = typeString(m, "CORR-AAA")
	// Press Enter to focus OK, press Enter to submit
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected return to message list after search submit, got %v", classicModel.currentState)
	}
	if !classicModel.isFiltered || classicModel.filterKeyword != "CORR-AAA" {
		t.Fatalf("expected isFiltered==true, filterKeyword=='CORR-AAA', got %v, %q", classicModel.isFiltered, classicModel.filterKeyword)
	}
	if len(classicModel.msgTable.Rows()) != 2 {
		t.Fatalf("expected 2 filtered rows for 'CORR-AAA', got %d", len(classicModel.msgTable.Rows()))
	}

	// 4. Press Esc in message list to clear active filter
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)
	if classicModel.isFiltered || classicModel.filterKeyword != "" {
		t.Fatalf("expected filter cleared on Esc, got filtered=%v, keyword=%q", classicModel.isFiltered, classicModel.filterKeyword)
	}
	if len(classicModel.msgTable.Rows()) != 3 {
		t.Fatalf("expected all 3 rows restored after clearing filter, got %d", len(classicModel.msgTable.Rows()))
	}

	// 5. Search by Message ID
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyF3})
	// Toggle search type to Message ID (Right arrow on radio)
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRight})
	// Tab to keyword
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = typeString(m, "102")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if len(classicModel.msgTable.Rows()) != 1 {
		t.Fatalf("expected 1 row matching Message ID 102, got %d", len(classicModel.msgTable.Rows()))
	}
}

func TestDedicated_ClassicModel_MultiSelect_BulkDelete(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 3},
			},
			messages: []domain.Message{
				{MessageID: "ID:M1", Body: "Msg 1"},
				{MessageID: "ID:M2", Body: "Msg 2"},
				{MessageID: "ID:M3", Body: "Msg 3"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Select row 0 (ID:M1) with spacebar
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	classicModel = m.(*ClassicAppModel)
	if !classicModel.selectedMessages["ID:M1"] {
		t.Fatalf("expected ID:M1 selected after spacebar")
	}

	// Select row 1 (ID:M2) with spacebar
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	classicModel = m.(*ClassicAppModel)
	if !classicModel.selectedMessages["ID:M2"] {
		t.Fatalf("expected ID:M2 selected after spacebar")
	}

	// Press 'd' to open bulk delete confirmation
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateConfirmMultiDelete {
		t.Fatalf("expected classicStateConfirmMultiDelete on 'd' with selections, got %v", classicModel.currentState)
	}

	// Cancel bulk delete with Esc
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected return to message list on Esc, got %v", classicModel.currentState)
	}
	if len(uc.deleteMessageCalls) != 0 {
		t.Fatalf("expected 0 deletes executed after Esc, got %d", len(uc.deleteMessageCalls))
	}

	// Reopen bulk delete confirmation and confirm with 'y'
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	m, cmd := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	classicModel = m.(*ClassicAppModel)

	if cmd != nil {
		m = executeTestCmd(m, cmd)
		classicModel = m.(*ClassicAppModel)
	}

	if len(uc.deleteMessageCalls) != 2 {
		t.Fatalf("expected 2 deletes executed on confirmation, got %d", len(uc.deleteMessageCalls))
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("expected return to message list after bulk delete, got %v", classicModel.currentState)
	}
	if len(classicModel.selectedMessages) != 0 {
		t.Errorf("expected selectedMessages cleared, got %v", classicModel.selectedMessages)
	}
}

func TestDedicated_ClassicModel_TimeBasedDeletePopup(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 5},
			},
			messages: []domain.Message{
				{MessageID: "ID:1", Body: "test"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Open popup via 'p'
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateTimeDeletePopup {
		t.Fatalf("expected classicStateTimeDeletePopup on 'p', got %v", classicModel.currentState)
	}
	if !strings.Contains(classicModel.View(), "Delete By Time") {
		t.Errorf("view missing 'Delete By Time' title")
	}

	// Change unit to hours ('h')
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("h")})
	classicModel = m.(*ClassicAppModel)
	// Tab to OK button
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	classicModel = m.(*ClassicAppModel)
	// Enter on OK
	m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		classicModel = m.(*ClassicAppModel)
	}

	if len(uc.deleteByTimeCalls) != 1 {
		t.Fatalf("expected 1 DeleteMessagesByTime call, got %d", len(uc.deleteByTimeCalls))
	}
	if uc.deleteByTimeCalls[0].Queue != "ORDERS.IN" || uc.deleteByTimeCalls[0].OlderThan != "3h" {
		t.Errorf("unexpected time delete args: %+v", uc.deleteByTimeCalls[0])
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("expected return to message list, got %v", classicModel.currentState)
	}

	// Test error propagation to m.err and View()
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	classicModel = m.(*ClassicAppModel)
	uc.deleteByTimeErr = errors.New("JMX selector delete failure")
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyTab}) // focus OK
	classicModel = m.(*ClassicAppModel)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter}) // submit
	classicModel = m.(*ClassicAppModel)

	if classicModel.err == nil || !strings.Contains(classicModel.err.Error(), "JMX selector delete failure") {
		t.Fatalf("expected error captured in m.err, got %v", classicModel.err)
	}
	if !strings.Contains(classicModel.View(), "JMX selector delete failure") {
		t.Errorf("error not surfaced in View():\n%s", classicModel.View())
	}
}

func TestDedicated_ClassicModel_QueuePurgeFromMessageList(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 10},
			},
			messages: []domain.Message{
				{MessageID: "ID:1", Body: "test"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Press 'D' (capital D) in message list
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("D")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateConfirmPurge {
		t.Fatalf("expected classicStateConfirmPurge on 'D', got %v", classicModel.currentState)
	}

	// Cancel with Esc
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected return to message list on Esc, got %v", classicModel.currentState)
	}
	if len(uc.purgeQueueCalls) != 0 {
		t.Fatalf("expected 0 purges after Esc, got %d", len(uc.purgeQueueCalls))
	}

	// Reopen 'D', confirm with queue name and Enter
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("D")})
	m, _ = typeString(m, "ORDERS.IN")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if cmd != nil {
		m = executeTestCmd(m, cmd)
		classicModel = m.(*ClassicAppModel)
	}

	if len(uc.purgeQueueCalls) != 1 || uc.purgeQueueCalls[0] != "ORDERS.IN" {
		t.Fatalf("expected purge call on 'ORDERS.IN', got %v", uc.purgeQueueCalls)
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("expected return to message list, got %v", classicModel.currentState)
	}
}

func TestDedicated_ClassicModel_MoveMessage(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:MOVE-1", Body: "payload"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	// Enter detail
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if classicModel.currentState != classicStateMessageDetail {
		t.Fatalf("expected classicStateMessageDetail, got %v", classicModel.currentState)
	}

	// Press 'm' to open move popup
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("m")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMoveMessage {
		t.Fatalf("expected classicStateMoveMessage on 'm', got %v", classicModel.currentState)
	}

	// Type target queue "ORDERS.DLQ" and submit
	m, _ = typeString(m, "ORDERS.DLQ")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if cmd != nil {
		m = executeTestCmd(m, cmd)
		classicModel = m.(*ClassicAppModel)
	}

	if len(uc.moveMessageCalls) != 1 {
		t.Fatalf("expected 1 MoveMessage call, got %d", len(uc.moveMessageCalls))
	}
	call := uc.moveMessageCalls[0]
	if call.SourceQueue != "ORDERS.IN" || call.MessageID != "ID:MOVE-1" || call.DestQueue != "ORDERS.DLQ" {
		t.Errorf("unexpected move args: %+v", call)
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("expected return to message list, got %v", classicModel.currentState)
	}
}

func TestDedicated_ClassicModel_RetryMessage(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "ORDERS.DLQ", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:RETRY-1", Body: "retry payload"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.DLQ"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	// Enter detail
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	// Press 'r' to retry
	m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("r")})
	classicModel = m.(*ClassicAppModel)

	if cmd != nil {
		m = executeTestCmd(m, cmd)
		classicModel = m.(*ClassicAppModel)
	}

	if len(uc.retryMessageCalls) != 1 {
		t.Fatalf("expected 1 RetryMessage call, got %d", len(uc.retryMessageCalls))
	}
	if uc.retryMessageCalls[0].Queue != "ORDERS.DLQ" || uc.retryMessageCalls[0].MessageID != "ID:RETRY-1" {
		t.Errorf("unexpected retry args: %+v", uc.retryMessageCalls[0])
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("expected return to message list after retry, got %v", classicModel.currentState)
	}
}

func TestDedicated_ClassicModel_ReadOnlyGuards(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "ORDERS.IN", Pending: 1}},
			messages:   []domain.Message{{MessageID: "ID:RO-1", Body: "ro"}},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", true /* readOnly */)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "ORDERS.IN"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// In message list: 'd', 'p', 'D' must be rejected
	for _, key := range []string{"d", "p", "P", "D"} {
		classicModel.err = nil
		m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
		classicModel = m.(*ClassicAppModel)
		if classicModel.err == nil || !strings.Contains(classicModel.err.Error(), "read-only") {
			t.Errorf("key %q was not blocked by read-only guard in message list", key)
		}
	}

	// In message detail: 'd', 'm', 'r' must be rejected
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	for _, key := range []string{"d", "m", "r"} {
		classicModel.err = nil
		m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
		classicModel = m.(*ClassicAppModel)
		if classicModel.err == nil || !strings.Contains(classicModel.err.Error(), "read-only") {
			t.Errorf("key %q was not blocked by read-only guard in message detail", key)
		}
	}

	if len(uc.deleteMessageCalls)+len(uc.purgeQueueCalls)+len(uc.moveMessageCalls)+len(uc.retryMessageCalls)+len(uc.deleteByTimeCalls) != 0 {
		t.Errorf("mutations were illegally invoked in read-only mode")
	}
}

// =============================================================================
// ArtemisAppModel Milestone 2 Tests
// =============================================================================

func TestDedicated_ArtemisModel_ModalKeyGuarding(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			brokerInfo: "Apache ActiveMQ Artemis 2.33.0",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Address: "ORDERS.IN", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:A1", Body: "msg body"},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	keysToGuard := []string{"1", "2", "3", "4", "q", "r", "o"}

	// 1. Guard in Create Queue modal
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateCreateQueue {
		t.Fatalf("expected artemisStateCreateQueue, got %v", artemisModel.currentState)
	}
	for _, k := range keysToGuard {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.currentState != artemisStateCreateQueue {
			t.Errorf("key %q leaked from artemisStateCreateQueue to %v", k, artemisModel.currentState)
		}
		if artemisModel.activeTab != TabArtemis {
			t.Errorf("key %q switched activeTab to %v in create modal", k, artemisModel.activeTab)
		}
	}
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)

	// 2. Guard in Confirm Delete Queue modal
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateConfirmDelete {
		t.Fatalf("expected artemisStateConfirmDelete, got %v", artemisModel.currentState)
	}
	for _, k := range keysToGuard {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.currentState != artemisStateConfirmDelete {
			t.Errorf("key %q leaked from artemisStateConfirmDelete to %v", k, artemisModel.currentState)
		}
	}
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)

	// 3. Guard in Confirm Purge Queue modal
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateConfirmPurge {
		t.Fatalf("expected artemisStateConfirmPurge, got %v", artemisModel.currentState)
	}
	for _, k := range keysToGuard {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.currentState != artemisStateConfirmPurge {
			t.Errorf("key %q leaked from artemisStateConfirmPurge to %v", k, artemisModel.currentState)
		}
	}
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)

	// 4. Guard in Send To modal ('S' uppercase; 's' lowercase is column sort)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateSendTo {
		t.Fatalf("expected artemisStateSendTo, got %v", artemisModel.currentState)
	}
	for _, k := range keysToGuard {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.currentState != artemisStateSendTo {
			t.Errorf("key %q leaked from artemisStateSendTo to %v", k, artemisModel.currentState)
		}
	}
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)

	// 5. Navigate to message list and guard Search modal
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyF3})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateSearch {
		t.Fatalf("expected artemisStateSearch, got %v", artemisModel.currentState)
	}
	for _, k := range keysToGuard {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.currentState != artemisStateSearch {
			t.Errorf("key %q leaked from artemisStateSearch to %v", k, artemisModel.currentState)
		}
	}
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)

	// 6. Enter detail and guard Move modal
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("m")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMoveMessage {
		t.Fatalf("expected artemisStateMoveMessage, got %v", artemisModel.currentState)
	}
	for _, k := range keysToGuard {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.currentState != artemisStateMoveMessage {
			t.Errorf("key %q leaked from artemisStateMoveMessage to %v", k, artemisModel.currentState)
		}
	}
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)

	// 7. Verify global tab switching works normally once back in top view
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc}) // back to msg list
	artemisModel = m.(*ArtemisAppModel)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc}) // back to queue list
	artemisModel = m.(*ArtemisAppModel)

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("4")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.activeTab != TabRuntime {
		t.Errorf("expected tab 4 switch to TabRuntime, got %v", artemisModel.activeTab)
	}
}

func TestDedicated_ArtemisModel_QueueList_Popups(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Address: "ORDERS.IN", Pending: 10},
			},
			queueDetail: &domain.QueueDetail{
				Name:          "ORDERS.IN",
				ConsumerCount: 1,
				Consumers: []domain.Consumer{
					{ConsumerID: "c1", RemoteAddress: "10.0.0.1:5000", ClientID: "worker-1", PID: "12345", Uptime: "1h"},
				},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// 1. Create Queue ('c')
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateCreateQueue {
		t.Fatalf("expected artemisStateCreateQueue, got %v", artemisModel.currentState)
	}
	m, _ = typeString(m, "NEW.ART.QUEUE")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		artemisModel = m.(*ArtemisAppModel)
	}
	if len(uc.createQueueCalls) != 1 || uc.createQueueCalls[0] != "NEW.ART.QUEUE" {
		t.Fatalf("expected CreateQueue call for 'NEW.ART.QUEUE', got %v", uc.createQueueCalls)
	}
	if artemisModel.currentState != artemisStateList {
		t.Errorf("expected return to artemisStateList, got %v", artemisModel.currentState)
	}

	// 2. Delete Queue ('d')
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateConfirmDelete {
		t.Fatalf("expected artemisStateConfirmDelete, got %v", artemisModel.currentState)
	}
	m, _ = typeString(m, "ORDERS.IN")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, cmd = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		artemisModel = m.(*ArtemisAppModel)
	}
	if len(uc.deleteQueueCalls) != 1 || uc.deleteQueueCalls[0] != "ORDERS.IN" {
		t.Fatalf("expected DeleteQueue call for 'ORDERS.IN', got %v", uc.deleteQueueCalls)
	}

	// 3. Purge Queue ('p')
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateConfirmPurge {
		t.Fatalf("expected artemisStateConfirmPurge, got %v", artemisModel.currentState)
	}
	m, _ = typeString(m, "ORDERS.IN")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, cmd = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		artemisModel = m.(*ArtemisAppModel)
	}
	if len(uc.purgeQueueCalls) != 1 || uc.purgeQueueCalls[0] != "ORDERS.IN" {
		t.Fatalf("expected PurgeQueue call for 'ORDERS.IN', got %v", uc.purgeQueueCalls)
	}

	// 4. Send Message ('S' uppercase; 's' lowercase is column sort)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateSendTo {
		t.Fatalf("expected artemisStateSendTo, got %v", artemisModel.currentState)
	}
	m, _ = typeString(m, "CID-ART-1")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = typeString(m, "25")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = typeString(m, "Hello Artemis Body")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, cmd = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		artemisModel = m.(*ArtemisAppModel)
	}
	if len(uc.sendToQueueCalls) != 1 {
		t.Fatalf("expected 1 sendToQueue call, got %d", len(uc.sendToQueueCalls))
	}
	sc := uc.sendToQueueCalls[0]
	if sc.Queue != "ORDERS.IN" || sc.CorrelationID != "CID-ART-1" || sc.TTL != 25*time.Second || sc.Body != "Hello Artemis Body" {
		t.Errorf("unexpected sendToQueue call args: %+v", sc)
	}

	// 5. Queue Info ('i')
	m, cmd = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("i")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateQueueInfo {
		t.Fatalf("expected artemisStateQueueInfo, got %v", artemisModel.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		artemisModel = m.(*ArtemisAppModel)
	}
	infoView := artemisModel.View()
	if !strings.Contains(infoView, "ORDERS.IN") {
		t.Errorf("expected queue info view to contain 'ORDERS.IN', got:\n%s", infoView)
	}
	// Esc exits queue info
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateList {
		t.Errorf("expected return to artemisStateList after Esc from queue info, got %v", artemisModel.currentState)
	}
}

func TestDedicated_ArtemisModel_MessageList_SearchAndMultiDelete(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Address: "ORDERS.IN", Pending: 3},
			},
			messages: []domain.Message{
				{MessageID: "ID:A-1", CorrelationID: "CORR-1", Body: "msg 1"},
				{MessageID: "ID:A-2", CorrelationID: "CORR-2", Body: "msg 2"},
				{MessageID: "ID:A-3", CorrelationID: "CORR-1", Body: "msg 3"},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	// Enter queue
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artemisModel := m.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateMessageList {
		t.Fatalf("expected artemisStateMessageList, got %v", artemisModel.currentState)
	}

	// 1. Search filter with F3
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyF3})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateSearch {
		t.Fatalf("expected artemisStateSearch on F3, got %v", artemisModel.currentState)
	}

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = typeString(m, "CORR-1")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	if !artemisModel.isFiltered || artemisModel.filterKeyword != "CORR-1" {
		t.Fatalf("expected filter active for 'CORR-1'")
	}
	if len(artemisModel.msgTable.Rows()) != 2 {
		t.Fatalf("expected 2 filtered rows for 'CORR-1', got %d", len(artemisModel.msgTable.Rows()))
	}

	// Esc clears filter
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.isFiltered {
		t.Fatalf("expected filter cleared on Esc")
	}
	if len(artemisModel.msgTable.Rows()) != 3 {
		t.Fatalf("expected 3 rows restored, got %d", len(artemisModel.msgTable.Rows()))
	}

	// 2. Spacebar selection & bulk delete
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	artemisModel = m.(*ArtemisAppModel)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	artemisModel = m.(*ArtemisAppModel)

	if !artemisModel.selectedMessages["ID:A-1"] || !artemisModel.selectedMessages["ID:A-2"] {
		t.Fatalf("expected ID:A-1 and ID:A-2 selected")
	}

	// Press 'd' opens bulk delete confirmation
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateConfirmMultiDelete {
		t.Fatalf("expected artemisStateConfirmMultiDelete on 'd', got %v", artemisModel.currentState)
	}

	// Confirm bulk delete with 'y'
	m, cmd := artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		artemisModel = m.(*ArtemisAppModel)
	}

	if len(uc.deleteMessageCalls) != 2 {
		t.Fatalf("expected 2 deleteMessage calls, got %d", len(uc.deleteMessageCalls))
	}
	if artemisModel.currentState != artemisStateMessageList {
		t.Errorf("expected return to artemisStateMessageList, got %v", artemisModel.currentState)
	}
	if len(artemisModel.selectedMessages) != 0 {
		t.Errorf("expected selectedMessages cleared, got %v", artemisModel.selectedMessages)
	}
}

func TestDedicated_ArtemisModel_MessageDetail_MoveAndRetry(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.DLQ", Address: "ORDERS.DLQ", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:ART-DLQ-1", Body: "bad payload"},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel := m.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateMessageDetail {
		t.Fatalf("expected artemisStateMessageDetail, got %v", artemisModel.currentState)
	}

	// 1. Move Message ('m')
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("m")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMoveMessage {
		t.Fatalf("expected artemisStateMoveMessage on 'm', got %v", artemisModel.currentState)
	}
	m, _ = typeString(m, "ORDERS.RETRY")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		artemisModel = m.(*ArtemisAppModel)
	}
	if len(uc.moveMessageCalls) != 1 {
		t.Fatalf("expected 1 MoveMessage call, got %d", len(uc.moveMessageCalls))
	}
	mc := uc.moveMessageCalls[0]
	if mc.SourceQueue != "ORDERS.DLQ" || mc.MessageID != "ID:ART-DLQ-1" || mc.DestQueue != "ORDERS.RETRY" {
		t.Errorf("unexpected move args: %+v", mc)
	}
	if artemisModel.currentState != artemisStateMessageList {
		t.Errorf("expected return to message list after move, got %v", artemisModel.currentState)
	}

	// Re-enter detail for retry test
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	// 2. Retry Message ('r')
	m, cmd = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("r")})
	artemisModel = m.(*ArtemisAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		artemisModel = m.(*ArtemisAppModel)
	}
	if len(uc.retryMessageCalls) != 1 {
		t.Fatalf("expected 1 RetryMessage call, got %d", len(uc.retryMessageCalls))
	}
	rc := uc.retryMessageCalls[0]
	if rc.Queue != "ORDERS.DLQ" || rc.MessageID != "ID:ART-DLQ-1" {
		t.Errorf("unexpected retry args: %+v", rc)
	}
	if artemisModel.currentState != artemisStateMessageList {
		t.Errorf("expected return to message list after retry, got %v", artemisModel.currentState)
	}
}

func TestDedicated_ArtemisModel_ReadOnlyGuards(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Address: "ORDERS.IN", Pending: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:ART-RO-1", Body: "payload"},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", true /* readOnly */)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// In queue list: 'c', 'd', 'p', 'S' must be rejected ('s' lowercase is column sort)
	for _, key := range []string{"c", "d", "p", "S"} {
		artemisModel.err = nil
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.err == nil || !strings.Contains(artemisModel.err.Error(), "read-only") {
			t.Errorf("key %q was not blocked by read-only guard in queue list", key)
		}
	}

	// In message list: 'd' must be rejected
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)
	artemisModel.err = nil
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.err == nil || !strings.Contains(artemisModel.err.Error(), "read-only") {
		t.Errorf("key 'd' was not blocked by read-only guard in message list")
	}

	// In message detail: 'd', 'm', 'r' must be rejected
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	for _, key := range []string{"d", "m", "r"} {
		artemisModel.err = nil
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.err == nil || !strings.Contains(artemisModel.err.Error(), "read-only") {
			t.Errorf("key %q was not blocked by read-only guard in message detail", key)
		}
	}

	if len(uc.createQueueCalls)+len(uc.deleteQueueCalls)+len(uc.purgeQueueCalls)+len(uc.sendToQueueCalls)+
		len(uc.deleteMessageCalls)+len(uc.moveMessageCalls)+len(uc.retryMessageCalls) != 0 {
		t.Errorf("mutations were illegally invoked in read-only mode")
	}
}
