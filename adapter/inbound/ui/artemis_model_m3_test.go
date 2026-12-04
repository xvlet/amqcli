package ui

import (
	"fmt"
	"strings"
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

	// 1. Navigate to Consumers view via 'u'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("u")})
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
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("u")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.consumers)
	app = m.(*ArtemisAppModel)

	view = app.View()
	if len(view) == 0 {
		t.Fatalf("expected non-empty view in Consumers state")
	}
}

func TestArtemisModel_M3_AttributeBindingAndNeutralDefaults(t *testing.T) {
	uc := newMockM3UseCase()
	// Provide connection and consumer with missing/blank fields to verify neutral '-' defaults
	uc.connections = []domain.Connection{
		{
			Name:          "conn-sparse",
			RemoteAddress: "/10.0.0.1:44000",
			Active:        true,
			CreationTime:  1690000000000,
			Protocol:      "",
			ClientID:      "",
			SessionCount:  0,
		},
	}
	uc.consumers = []domain.Consumer{
		{
			ConsumerID:      "cons-sparse",
			DestinationName: "MY.QUEUE",
			ClientID:        "",
			Uptime:          "",
			Filter:          "",
			RemoteAddress:   "/10.0.0.1:44000",
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app := m.(*ArtemisAppModel)

	// Check connection row building
	connRows := app.buildConnectionRows(uc.connections)
	if len(connRows) != 1 {
		t.Fatalf("expected 1 connection row, got %d", len(connRows))
	}
	// Columns: Client ID | Users | Protocol | Session Count | Remote Address | Local Address | Session ID | Creation Time
	if connRows[0][0] != "conn-sparse" {
		t.Errorf("expected conn-sparse fallback for empty ClientID, got %s", connRows[0][0])
	}
	if connRows[0][1] != "-" {
		t.Errorf("expected neutral '-' for empty Users, got %s", connRows[0][1])
	}
	if connRows[0][2] != "-" {
		t.Errorf("expected neutral '-' for empty Protocol, got %s", connRows[0][2])
	}
	if connRows[0][3] != "0" {
		t.Errorf("expected '0' for SessionCount, got %s", connRows[0][3])
	}
	if connRows[0][4] != "10.0.0.1:44000" {
		t.Errorf("expected stripped remote address 10.0.0.1:44000, got %s", connRows[0][4])
	}
	if connRows[0][5] != "-" {
		t.Errorf("expected neutral '-' for empty LocalAddress, got %s", connRows[0][5])
	}
	if connRows[0][6] != "-" {
		t.Errorf("expected neutral '-' for empty SessionID, got %s", connRows[0][6])
	}

	// Check consumer row building
	consRows := app.buildGlobalConsumerRows(uc.consumers)
	if len(consRows) != 1 {
		t.Fatalf("expected 1 consumer row, got %d", len(consRows))
	}
	// Columns: Consumer ID | Queue Name | Session ID | Creation Time (Uptime) | Filter | Remote Address
	if consRows[0][0] != "cons-sparse" {
		t.Errorf("expected cons-sparse, got %s", consRows[0][0])
	}
	if consRows[0][1] != "MY.QUEUE" {
		t.Errorf("expected MY.QUEUE, got %s", consRows[0][1])
	}
	if consRows[0][2] != "-" {
		t.Errorf("expected neutral '-' for empty SessionID, got %s", consRows[0][2])
	}
	if consRows[0][3] != "-" {
		t.Errorf("expected neutral '-' for empty Uptime, got %s", consRows[0][3])
	}
	if consRows[0][4] != "-" {
		t.Errorf("expected neutral '-' for empty Filter, got %s", consRows[0][4])
	}
}

func TestArtemisModel_M3_EmptyTableActionGuard(t *testing.T) {
	uc := newMockM3UseCase()
	uc.connections = []domain.Connection{}
	uc.consumers = []domain.Consumer{}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app := m.(*ArtemisAppModel)

	// Go to empty connections view and press 'd'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.connections)
	app = m.(*ArtemisAppModel)

	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	app = m.(*ArtemisAppModel)
	if app.currentState == artemisStateConfirmDisconnect {
		t.Errorf("should not enter confirm disconnect modal on empty connection table")
	}

	// Go to empty consumers view and press 'x'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("u")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.consumers)
	app = m.(*ArtemisAppModel)

	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	app = m.(*ArtemisAppModel)
	if app.currentState == artemisStateConfirmDisconnect {
		t.Errorf("should not enter confirm disconnect modal on empty consumer table")
	}
}

func TestArtemisModel_M3_ErrorPropagationOnFailure(t *testing.T) {
	uc := newMockM3UseCase()
	uc.closeConnErr = fmt.Errorf("connection 'conn-101' not found on broker")
	uc.closeConsumerErr = fmt.Errorf("consumer 'cons-201' already closed")

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app := m.(*ArtemisAppModel)

	// 1. Connection close failure propagation
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.connections)
	app = m.(*ArtemisAppModel)

	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	app = m.(*ArtemisAppModel)

	if app.err == nil || !strings.Contains(app.err.Error(), "not found on broker") {
		t.Fatalf("expected error banner with 'not found on broker', got %v", app.err)
	}

	// 2. Consumer close failure propagation
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("u")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.consumers)
	app = m.(*ArtemisAppModel)

	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	app = m.(*ArtemisAppModel)

	if app.err == nil || !strings.Contains(app.err.Error(), "already closed") {
		t.Fatalf("expected error banner with 'already closed', got %v", app.err)
	}
}
