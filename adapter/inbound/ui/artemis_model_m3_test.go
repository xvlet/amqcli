package ui

import (
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type mockM3UseCase struct {
	mockAdaptiveE2EUseCase
	closedConnections []string
	closedConsumers   []string
	closeConnErr      error
	closeConsumerErr  error
}

func newMockM3UseCase() *mockM3UseCase {
	return &mockM3UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			connections: []domain.Connection{
				{Name: "conn-101", RemoteAddress: "/192.168.1.10:55432", Active: true, ClientID: "client-a", SessionCount: 2},
				{Name: "conn-102", RemoteAddress: "/192.168.1.11:55433", Active: true, ClientID: "client-b", SessionCount: 1},
			},
			consumers: []domain.Consumer{
				{ConsumerID: "cons-201", DestinationName: "ORDER.Q", ClientID: "sess-1", Uptime: "1h 10m", Filter: "priority > 5", RemoteAddress: "/192.168.1.10:55432"},
				{ConsumerID: "cons-202", DestinationName: "INVOICE.Q", ClientID: "sess-2", Uptime: "30m", Filter: "", RemoteAddress: "/192.168.1.11:55433"},
			},
		},
	}
}

func (m *mockM3UseCase) CloseConnection(id string) error {
	m.closedConnections = append(m.closedConnections, id)
	return m.closeConnErr
}

func (m *mockM3UseCase) CloseConsumer(id string) error {
	m.closedConsumers = append(m.closedConsumers, id)
	return m.closeConsumerErr
}

func TestArtemisModel_M3_ConnectionsNavigationAndTeardown(t *testing.T) {
	uc := newMockM3UseCase()
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app := m.(*ArtemisAppModel)

	// 1. Navigate to Connections view via 'n'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConnections {
		t.Fatalf("expected artemisStateConnections, got %v", app.currentState)
	}

	// Deliver connections
	m, _ = app.Update(uc.connections)
	app = m.(*ArtemisAppModel)
	if len(app.connectionsTable.Rows()) != 2 {
		t.Fatalf("expected 2 connection rows, got %d", len(app.connectionsTable.Rows()))
	}

	// 2. Trigger disconnect modal with 'x'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConfirmDisconnect {
		t.Fatalf("expected artemisStateConfirmDisconnect, got %v", app.currentState)
	}
	if app.disconnectTargetID != "conn-101" {
		t.Fatalf("expected disconnectTargetID 'conn-101', got %s", app.disconnectTargetID)
	}

	// 3. Confirm with 'y'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConnections {
		t.Fatalf("expected transition back to artemisStateConnections, got %v", app.currentState)
	}
	if len(uc.closedConnections) != 1 || uc.closedConnections[0] != "conn-101" {
		t.Fatalf("expected uc.CloseConnection('conn-101'), got %+v", uc.closedConnections)
	}

	// 4. Return to queue list with 'esc'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateList {
		t.Fatalf("expected artemisStateList on Esc, got %v", app.currentState)
	}
}

func TestArtemisModel_M3_ConsumersNavigationAndTeardown(t *testing.T) {
	uc := newMockM3UseCase()
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app := m.(*ArtemisAppModel)

	// 1. Navigate to Consumers view via 'k'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("k")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConsumers {
		t.Fatalf("expected artemisStateConsumers, got %v", app.currentState)
	}

	// Deliver consumers
	m, _ = app.Update(uc.consumers)
	app = m.(*ArtemisAppModel)
	if len(app.allConsumersTable.Rows()) != 2 {
		t.Fatalf("expected 2 consumer rows, got %d", len(app.allConsumersTable.Rows()))
	}

	// 2. Trigger close consumer modal with 'd'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConfirmDisconnect {
		t.Fatalf("expected artemisStateConfirmDisconnect, got %v", app.currentState)
	}
	if app.disconnectTargetID != "cons-201" {
		t.Fatalf("expected disconnectTargetID 'cons-201', got %s", app.disconnectTargetID)
	}

	// 3. Cancel with 'n'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConsumers {
		t.Fatalf("expected return to artemisStateConsumers, got %v", app.currentState)
	}
	if len(uc.closedConsumers) != 0 {
		t.Fatalf("expected no consumers closed on cancel, got %+v", uc.closedConsumers)
	}

	// 4. Trigger and confirm close consumer with 'y'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	resApp := m.(*ArtemisAppModel)
	if resApp.currentState != artemisStateConsumers {
		t.Fatalf("expected artemisStateConsumers, got %v", resApp.currentState)
	}
	if len(uc.closedConsumers) != 1 || uc.closedConsumers[0] != "cons-201" {
		t.Fatalf("expected CloseConsumer('cons-201'), got %+v", uc.closedConsumers)
	}
}

func TestArtemisModel_M3_ReadOnlyGuard(t *testing.T) {
	uc := newMockM3UseCase()
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "prod", true) // readOnly = true
	m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app := m.(*ArtemisAppModel)

	// Go to connections and attempt disconnect
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.connections)
	app = m.(*ArtemisAppModel)

	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	app = m.(*ArtemisAppModel)
	if app.currentState == artemisStateConfirmDisconnect {
		t.Fatalf("read-only mode should prevent entering artemisStateConfirmDisconnect")
	}
	if app.err == nil || app.err.Error() != "read-only mode is active" {
		t.Fatalf("expected read-only error banner, got %v", app.err)
	}
}

func TestArtemisModel_M3_SubHeaderAndBodyRender(t *testing.T) {
	uc := newMockM3UseCase()
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app := m.(*ArtemisAppModel)

	// Connections view rendering
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.connections)
	app = m.(*ArtemisAppModel)

	view := app.View()
	if len(view) == 0 {
		t.Fatalf("expected non-empty view in Connections state")
	}

	// Consumers view rendering
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("k")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.consumers)
	app = m.(*ArtemisAppModel)

	view = app.View()
	if len(view) == 0 {
		t.Fatalf("expected non-empty view in Consumers state")
	}
}
