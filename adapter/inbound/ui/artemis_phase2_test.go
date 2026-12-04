package ui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type mockPhase2UseCase struct {
	mockAdaptiveE2EUseCase
	getAllProducersCalls int
	getSessionsCalls     int
	sessionsByConnCalls  []string
}

func (m *mockPhase2UseCase) GetAllProducers() ([]domain.Producer, error) {
	m.getAllProducersCalls++
	return []domain.Producer{
		{
			ProducerID:      "PROD-001",
			DestinationName: "ORDERS.IN",
			RemoteAddress:   "192.168.1.100:54321",
			SentCount:       1234,
			User:            "order-svc",
			ConnectionID:    "CONN-100",
		},
	}, m.err
}

func (m *mockPhase2UseCase) GetSessions() ([]domain.Session, error) {
	m.getSessionsCalls++
	return []domain.Session{
		{
			ID:            "SESS-ALL-1",
			ConnectionID:  "CONN-100",
			User:          "order-svc",
			ConsumerCount: 2,
			ProducerCount: 1,
			CreationTime:  time.Now().UnixMilli(),
		},
	}, m.err
}

func (m *mockPhase2UseCase) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	m.sessionsByConnCalls = append(m.sessionsByConnCalls, connectionID)
	return []domain.Session{
		{
			ID:            "SESS-CONN-1",
			ConnectionID:  connectionID,
			User:          "order-svc",
			ConsumerCount: 3,
			ProducerCount: 2,
			CreationTime:  time.Now().UnixMilli(),
		},
	}, m.err
}

func TestPhase2_GlobalProducersNavigation(t *testing.T) {
	uc := &mockPhase2UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 10},
			},
		},
	}

	app := NewArtemisAppModel(uc, time.Hour, "localhost", "dev", false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	model := m.(*ArtemisAppModel)

	// Press 'O' to enter Producers view
	m, cmd := model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("O")})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateProducers {
		t.Fatalf("expected artemisStateProducers, got %v", model.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	if uc.getAllProducersCalls != 1 {
		t.Fatalf("expected 1 GetAllProducers call, got %d", uc.getAllProducersCalls)
	}
	rows := model.allProducersTable.Rows()
	if len(rows) != 1 || rows[0][0] != "PROD-001" || rows[0][1] != "ORDERS.IN" {
		t.Fatalf("unexpected producer rows: %v", rows)
	}

	// Press 'Esc' to return to Queue list
	m, cmd = model.Update(tea.KeyMsg{Type: tea.KeyEsc})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateList {
		t.Fatalf("expected artemisStateList after Esc, got %v", model.currentState)
	}
	if cmd != nil {
		executeTestCmd(m, cmd)
	}
}

func TestPhase2_SessionsDrilldownFromConnections(t *testing.T) {
	uc := &mockPhase2UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			connections: []domain.Connection{
				{Name: "CONN-100", RemoteAddress: "192.168.1.100", SessionCount: 1},
			},
		},
	}

	app := NewArtemisAppModel(uc, time.Hour, "localhost", "dev", false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	model := m.(*ArtemisAppModel)

	// 1. Enter Connections view with 'n'
	m, cmd := model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateConnections {
		t.Fatalf("expected artemisStateConnections, got %v", model.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}
	m, _ = model.Update(uc.connections)
	model = m.(*ArtemisAppModel)
	model.connectionsTable.SetCursor(0)

	// 2. Press 'Enter' on selected connection to drill down to Sessions
	m, cmd = model.Update(tea.KeyMsg{Type: tea.KeyEnter})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateSessions {
		t.Fatalf("expected artemisStateSessions, got %v", model.currentState)
	}
	if model.selectedConnectionID != "CONN-100" {
		t.Fatalf("expected selectedConnectionID to be CONN-100, got %s", model.selectedConnectionID)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	if len(uc.sessionsByConnCalls) != 1 || uc.sessionsByConnCalls[0] != "CONN-100" {
		t.Fatalf("unexpected sessionsByConnCalls: %v", uc.sessionsByConnCalls)
	}
	sessRows := model.sessionsTable.Rows()
	if len(sessRows) != 1 || sessRows[0][0] != "SESS-CONN-1" {
		t.Fatalf("unexpected session rows: %v", sessRows)
	}

	// 3. Press 'Esc' to return back to Connections view
	m, cmd = model.Update(tea.KeyMsg{Type: tea.KeyEsc})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateConnections {
		t.Fatalf("expected return to artemisStateConnections, got %v", model.currentState)
	}
	if cmd != nil {
		executeTestCmd(m, cmd)
	}

	// 4. Test global Sessions directly with 'e' from list
	model.currentState = artemisStateList
	m, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateSessions {
		t.Fatalf("expected artemisStateSessions from 'e', got %v", model.currentState)
	}
	if cmd != nil {
		executeTestCmd(m, cmd)
	}
	if uc.getSessionsCalls != 1 {
		t.Fatalf("expected 1 GetSessions call, got %d", uc.getSessionsCalls)
	}
}

func TestPhase2_PagingBadgeAndQueueInfo(t *testing.T) {
	uc := &mockPhase2UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{
					Name:            "HEAVY.Q",
					Pending:         50000,
					Paging:          true,
					ScheduledCount:  120,
					DeliveringCount: 45,
				},
			},
			queueDetail: &domain.QueueDetail{
				Name:            "HEAVY.Q",
				QueueSize:       50000,
				Paging:          true,
				ScheduledCount:  120,
				DeliveringCount: 45,
				MessagesKilled:  3,
			},
		},
	}

	app := NewArtemisAppModel(uc, time.Hour, "localhost", "dev", false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	model := m.(*ArtemisAppModel)

	// Check table rows contain [PAGING] badge
	rows := model.queueTable.Rows()
	if len(rows) != 1 || !strings.Contains(rows[0][0], "[PAGING]") {
		t.Fatalf("expected [PAGING] in queue row, got: %v", rows)
	}

	// Clean name helper verification
	if clean := cleanQueueDisplayName(rows[0][0]); clean != "HEAVY.Q" {
		t.Fatalf("expected clean name HEAVY.Q, got %s", clean)
	}

	// Open Queue Info ('i')
	m, cmd := model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("i")})
	model = m.(*ArtemisAppModel)
	if model.currentState != artemisStateQueueInfo {
		t.Fatalf("expected artemisStateQueueInfo, got %v", model.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		model = m.(*ArtemisAppModel)
	}

	view := model.renderQueueInfo(120)
	if !strings.Contains(view, "ACTIVE (PAGING)") {
		t.Fatalf("expected ACTIVE (PAGING) in Queue Info, got:\n%s", view)
	}
	if !strings.Contains(view, "Scheduled Count") || !strings.Contains(view, "120") {
		t.Fatalf("expected Scheduled Count 120 in Queue Info, got:\n%s", view)
	}
	if !strings.Contains(view, "Delivering Count") || !strings.Contains(view, "45") {
		t.Fatalf("expected Delivering Count 45 in Queue Info, got:\n%s", view)
	}
}
