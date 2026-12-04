package ui

import (
	"errors"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type mockTimeDeleteUseCase struct {
	mockAdaptiveE2EUseCase
	deleteTimeQueue string
	deleteTimeArg   string
	deleteTimeErr   error
	deleteTimeCalls int
}

func (m *mockTimeDeleteUseCase) DeleteMessagesByTime(q string, o string) error {
	m.deleteTimeCalls++
	m.deleteTimeQueue = q
	m.deleteTimeArg = o
	return m.deleteTimeErr
}

func TestTimeDeletePopup_ErrorFeedback(t *testing.T) {
	expectedErr := errors.New("JMX selector error: broker timeout")
	uc := &mockTimeDeleteUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 5},
			},
			messages: []domain.Message{
				{MessageID: "ID:1", Timestamp: time.Now()},
			},
		},
		deleteTimeErr: expectedErr,
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	appModel := m.(*ClassicAppModel)

	// Enter message list
	appModel.selectedQueue = "ORDERS.IN"
	appModel.currentState = classicStateMessageList
	m, _ = appModel.Update(uc.messages)
	appModel = m.(*ClassicAppModel)

	// Trigger time delete popup (p)
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	appModel = m.(*ClassicAppModel)

	if appModel.currentState != classicStateTimeDeletePopup {
		t.Fatalf("Expected currentState == classicStateTimeDeletePopup, got %v", appModel.currentState)
	}

	// Move focus to OK button (tab from 0 to 1)
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteFocus != 1 {
		t.Fatalf("Expected timeDeleteFocus == 1 (OK button), got %d", appModel.timeDeleteFocus)
	}

	// Press Enter to confirm deletion
	m, cmd := appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	appModel = m.(*ClassicAppModel)

	// Verify state returned to classicStateMessageList
	if appModel.currentState != classicStateMessageList {
		t.Errorf("Expected currentState == classicStateMessageList, got %v", appModel.currentState)
	}

	// Verify error was assigned to m.err
	if appModel.err == nil {
		t.Fatalf("Expected appModel.err to be non-nil, got nil")
	}
	if appModel.err.Error() != expectedErr.Error() {
		t.Errorf("Expected error %q, got %q", expectedErr.Error(), appModel.err.Error())
	}

	// When error occurs, cmd should be nil (not calling fetchMessages)
	if cmd != nil {
		t.Errorf("Expected cmd to be nil on error, got %v", cmd)
	}

	// Verify that View() renders the error warning
	view := appModel.View()
	if !strings.Contains(view, "⚠") || !strings.Contains(view, expectedErr.Error()) {
		t.Errorf("Expected View() to render warning symbol and error message, got:\n%s", view)
	}
}

func TestTimeDeletePopup_Success(t *testing.T) {
	uc := &mockTimeDeleteUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Pending: 5},
			},
			messages: []domain.Message{
				{MessageID: "ID:1", Timestamp: time.Now()},
			},
		},
		deleteTimeErr: nil,
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	appModel := m.(*ClassicAppModel)

	// Set prior error to verify it gets cleared
	appModel.err = errors.New("stale error")
	appModel.selectedQueue = "ORDERS.IN"
	appModel.currentState = classicStateTimeDeletePopup
	appModel.timeDeleteVal = "7"
	appModel.timeDeleteUnit = "d"
	appModel.timeDeleteFocus = 1 // OK button

	// Press Enter to confirm deletion
	m, cmd := appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	appModel = m.(*ClassicAppModel)

	// State must be classicStateMessageList
	if appModel.currentState != classicStateMessageList {
		t.Errorf("Expected currentState == classicStateMessageList, got %v", appModel.currentState)
	}

	// Prior error must be cleared
	if appModel.err != nil {
		t.Errorf("Expected appModel.err to be cleared to nil, got %v", appModel.err)
	}

	// cmd must be scheduled for fetchMessages
	if cmd == nil {
		t.Fatalf("Expected cmd to be scheduled on successful delete, got nil")
	}

	// Usecase method must have been invoked with correct queue and time argument
	if uc.deleteTimeCalls != 1 {
		t.Errorf("Expected 1 call to DeleteMessagesByTime, got %d", uc.deleteTimeCalls)
	}
	if uc.deleteTimeQueue != "ORDERS.IN" {
		t.Errorf("Expected queue ORDERS.IN, got %s", uc.deleteTimeQueue)
	}
	if uc.deleteTimeArg != "7d" {
		t.Errorf("Expected time arg '7d', got %s", uc.deleteTimeArg)
	}
}

func TestTimeDeletePopup_CancelAndEsc(t *testing.T) {
	uc := &mockTimeDeleteUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "TEST.Q", Pending: 2},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	appModel := m.(*ClassicAppModel)

	appModel.selectedQueue = "TEST.Q"
	appModel.currentState = classicStateTimeDeletePopup

	// Test Esc key
	m, cmd := appModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	appModel = m.(*ClassicAppModel)
	if appModel.currentState != classicStateMessageList {
		t.Errorf("Expected currentState == classicStateMessageList after Esc, got %v", appModel.currentState)
	}
	if cmd != nil {
		t.Errorf("Expected nil cmd on Esc, got %v", cmd)
	}
	if uc.deleteTimeCalls != 0 {
		t.Errorf("DeleteMessagesByTime should not be called on Esc, got %d calls", uc.deleteTimeCalls)
	}

	// Re-enter popup and test Cancel button (focus 2)
	appModel.currentState = classicStateTimeDeletePopup
	appModel.timeDeleteFocus = 2 // Cancel button
	m, cmd = appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	appModel = m.(*ClassicAppModel)
	if appModel.currentState != classicStateMessageList {
		t.Errorf("Expected currentState == classicStateMessageList after Cancel, got %v", appModel.currentState)
	}
	if cmd != nil {
		t.Errorf("Expected nil cmd on Cancel, got %v", cmd)
	}
	if uc.deleteTimeCalls != 0 {
		t.Errorf("DeleteMessagesByTime should not be called on Cancel, got %d calls", uc.deleteTimeCalls)
	}
}

func TestTimeDeletePopup_InputEditing(t *testing.T) {
	uc := &mockTimeDeleteUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues: []domain.Queue{
				{Name: "TEST.Q", Pending: 2},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	appModel := m.(*ClassicAppModel)

	appModel.selectedQueue = "TEST.Q"
	appModel.currentState = classicStateTimeDeletePopup
	appModel.timeDeleteFocus = 0
	appModel.timeDeleteVal = "1"
	appModel.timeDeleteUnit = "d"

	// Type digit 5
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("5")})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteVal != "15" {
		t.Errorf("Expected timeDeleteVal '15', got %q", appModel.timeDeleteVal)
	}

	// Switch unit to hours (h)
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("h")})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteUnit != "h" {
		t.Errorf("Expected timeDeleteUnit 'h', got %q", appModel.timeDeleteUnit)
	}

	// Switch unit to minutes (m)
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("m")})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteUnit != "m" {
		t.Errorf("Expected timeDeleteUnit 'm', got %q", appModel.timeDeleteUnit)
	}

	// Switch unit back to days (d)
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteUnit != "d" {
		t.Errorf("Expected timeDeleteUnit 'd', got %q", appModel.timeDeleteUnit)
	}

	// Backspace
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteVal != "1" {
		t.Errorf("Expected timeDeleteVal '1' after backspace, got %q", appModel.timeDeleteVal)
	}

	// Tab cycling: 0 -> 1 -> 2 -> 0
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteFocus != 1 {
		t.Errorf("Expected focus 1 after tab, got %d", appModel.timeDeleteFocus)
	}

	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteFocus != 2 {
		t.Errorf("Expected focus 2 after tab, got %d", appModel.timeDeleteFocus)
	}

	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteFocus != 0 {
		t.Errorf("Expected focus 0 after tab wrap, got %d", appModel.timeDeleteFocus)
	}

	// Shift+Tab cycling: 0 -> 2 -> 1 -> 0
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyShiftTab})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteFocus != 2 {
		t.Errorf("Expected focus 2 after shift+tab, got %d", appModel.timeDeleteFocus)
	}

	// Up/down arrow keys
	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyUp})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteFocus != 0 {
		t.Errorf("Expected focus 0 after Up key, got %d", appModel.timeDeleteFocus)
	}

	m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyDown})
	appModel = m.(*ClassicAppModel)
	if appModel.timeDeleteFocus != 1 {
		t.Errorf("Expected focus 1 after Down key from 0, got %d", appModel.timeDeleteFocus)
	}

	// Check rendering of popup view
	popupView := appModel.viewTimeDeletePopup()
	if !strings.Contains(popupView, "Delete By Time") {
		t.Errorf("Expected popup view to contain title 'Delete By Time', got:\n%s", popupView)
	}
	if !strings.Contains(popupView, "OK") || !strings.Contains(popupView, "Cancel") {
		t.Errorf("Expected popup view to contain OK and Cancel buttons, got:\n%s", popupView)
	}
}
