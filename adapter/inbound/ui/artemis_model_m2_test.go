package ui

import (
	"fmt"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type mockM2UseCase struct {
	mockAdaptiveE2EUseCase
	pausedQueues   map[string]bool
	resumedQueues  map[string]bool
	resetCounters  map[string]bool
	pauseQueueErr  error
	resumeQueueErr error
	resetCountErr  error
}

func newMockM2UseCase() *mockM2UseCase {
	return &mockM2UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"},
		pausedQueues:           make(map[string]bool),
		resumedQueues:          make(map[string]bool),
		resetCounters:          make(map[string]bool),
	}
}

func (m *mockM2UseCase) PauseQueue(queueName, routingType string) error {
	m.pausedQueues[queueName] = true
	return m.pauseQueueErr
}

func (m *mockM2UseCase) ResumeQueue(queueName, routingType string) error {
	m.resumedQueues[queueName] = true
	return m.resumeQueueErr
}

func (m *mockM2UseCase) ResetQueueMessageCounter(queueName, routingType string) error {
	m.resetCounters[queueName] = true
	return m.resetCountErr
}

func TestArtemisModel_QueueTable_PausedVisualTag(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	queues := []domain.Queue{
		{Name: "ACTIVE.QUEUE", Paused: false, Address: "ACTIVE.QUEUE"},
		{Name: "PAUSED.QUEUE", Paused: true, Address: "PAUSED.QUEUE"},
	}

	rows := m.buildQueueRows(queues)
	if len(rows) != 2 {
		t.Fatalf("Expected 2 rows, got %d", len(rows))
	}

	// Active queue must not have [PAUSED]
	if rows[0][0] != "ACTIVE.QUEUE" {
		t.Errorf("Expected 'ACTIVE.QUEUE', got %q", rows[0][0])
	}

	// Paused queue must have [PAUSED] prefix
	if rows[1][0] != "[PAUSED] PAUSED.QUEUE" {
		t.Errorf("Expected '[PAUSED] PAUSED.QUEUE', got %q", rows[1][0])
	}
}

func TestArtemisModel_KeyP_PauseModal_WhenQueueUnpaused(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	m.queues = []domain.Queue{
		{Name: "ORDER.QUEUE", Paused: false, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Press Shift+P
	updated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	artemisModel := updated.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateConfirmPauseResume {
		t.Fatalf("Expected state artemisStateConfirmPauseResume, got %v", artemisModel.currentState)
	}

	expectedPrompt := "Pause queue ORDER.QUEUE?"
	if artemisModel.popupForm.Title != expectedPrompt {
		t.Errorf("Expected modal title %q, got %q", expectedPrompt, artemisModel.popupForm.Title)
	}

	// Confirm by pressing Enter
	confirmed, _ := artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	confirmedModel := confirmed.(*ArtemisAppModel)

	if confirmedModel.currentState != artemisStateList {
		t.Errorf("Expected state artemisStateList after confirm, got %v", confirmedModel.currentState)
	}

	if !uc.pausedQueues["ORDER.QUEUE"] {
		t.Errorf("Expected PauseQueue to be invoked for 'ORDER.QUEUE'")
	}
}

func TestArtemisModel_KeyP_ResumeModal_WhenQueuePaused(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	m.queues = []domain.Queue{
		{Name: "PAUSED.QUEUE", Paused: true, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Press Shift+P
	updated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	artemisModel := updated.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateConfirmPauseResume {
		t.Fatalf("Expected state artemisStateConfirmPauseResume, got %v", artemisModel.currentState)
	}

	expectedPrompt := "Resume queue PAUSED.QUEUE?"
	if artemisModel.popupForm.Title != expectedPrompt {
		t.Errorf("Expected modal title %q, got %q", expectedPrompt, artemisModel.popupForm.Title)
	}

	// Confirm by pressing Enter
	confirmed, _ := artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	confirmedModel := confirmed.(*ArtemisAppModel)

	if confirmedModel.currentState != artemisStateList {
		t.Errorf("Expected state artemisStateList after confirm, got %v", confirmedModel.currentState)
	}

	if !uc.resumedQueues["PAUSED.QUEUE"] {
		t.Errorf("Expected ResumeQueue to be invoked for 'PAUSED.QUEUE'")
	}
}

func TestArtemisModel_KeyP_CancelModal_DoesNotTriggerAction(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.queues = []domain.Queue{{Name: "CANCEL.QUEUE", Paused: false}}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Press 'P'
	updated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	artemisModel := updated.(*ArtemisAppModel)

	// Press Esc to cancel
	canceled, _ := artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	canceledModel := canceled.(*ArtemisAppModel)

	if canceledModel.currentState != artemisStateList {
		t.Errorf("Expected return to artemisStateList on Esc, got %v", canceledModel.currentState)
	}

	if uc.pausedQueues["CANCEL.QUEUE"] || uc.resumedQueues["CANCEL.QUEUE"] {
		t.Errorf("Pause/Resume should not have been called on Esc")
	}
}

func TestArtemisModel_KeyR_ResetCounterModal(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.queues = []domain.Queue{
		{Name: "STATS.QUEUE", Paused: false, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Press Shift+R
	updated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'R'}})
	artemisModel := updated.(*ArtemisAppModel)

	if artemisModel.currentState != artemisStateConfirmResetCounter {
		t.Fatalf("Expected state artemisStateConfirmResetCounter, got %v", artemisModel.currentState)
	}

	expectedPrompt := "Reset message counter for queue STATS.QUEUE?"
	if artemisModel.popupForm.Title != expectedPrompt {
		t.Errorf("Expected modal title %q, got %q", expectedPrompt, artemisModel.popupForm.Title)
	}

	// Confirm by pressing Enter
	confirmed, _ := artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	confirmedModel := confirmed.(*ArtemisAppModel)

	if confirmedModel.currentState != artemisStateList {
		t.Errorf("Expected state artemisStateList after confirm, got %v", confirmedModel.currentState)
	}

	if !uc.resetCounters["STATS.QUEUE"] {
		t.Errorf("Expected ResetQueueMessageCounter to be invoked for 'STATS.QUEUE'")
	}
}

func TestArtemisModel_ReadOnlyMode_BlocksPAndR(t *testing.T) {
	uc := newMockM2UseCase()
	// Create with readOnly = true
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", true)
	m.queues = []domain.Queue{{Name: "LOCKED.QUEUE", Paused: false}}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Test Key P blocked
	updatedP, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	modelP := updatedP.(*ArtemisAppModel)
	if modelP.currentState != artemisStateList {
		t.Errorf("P should not change state in read-only mode, got %v", modelP.currentState)
	}
	if modelP.err == nil || !strings.Contains(modelP.err.Error(), "read-only") {
		t.Errorf("Expected read-only warning on P, got %v", modelP.err)
	}

	// Clear error and test Key R blocked
	modelP.err = nil
	updatedR, _ := modelP.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'R'}})
	modelR := updatedR.(*ArtemisAppModel)
	if modelR.currentState != artemisStateList {
		t.Errorf("R should not change state in read-only mode, got %v", modelR.currentState)
	}
	if modelR.err == nil || !strings.Contains(modelR.err.Error(), "read-only") {
		t.Errorf("Expected read-only warning on R, got %v", modelR.err)
	}
}

func TestArtemisModel_RowSelection_UnprefixesPausedQueueName(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.queues = []domain.Queue{
		{Name: "TARGET.QUEUE", Paused: true, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Verify table row displays with [PAUSED]
	row := m.queueTable.SelectedRow()
	if row[0] != "[PAUSED] TARGET.QUEUE" {
		t.Fatalf("Expected table row to have [PAUSED] prefix, got %q", row[0])
	}

	// Test Send 's' strips prefix
	modSend, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'s'}})
	mSend := modSend.(*ArtemisAppModel)
	if mSend.selectedQueue != "TARGET.QUEUE" {
		t.Errorf("Expected selectedQueue 'TARGET.QUEUE' on 's', got %q", mSend.selectedQueue)
	}

	// Reset state
	m.currentState = artemisStateList

	// Test Delete 'd' strips prefix
	modDel, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'d'}})
	mDel := modDel.(*ArtemisAppModel)
	if mDel.confirmTarget != "TARGET.QUEUE" {
		t.Errorf("Expected confirmTarget 'TARGET.QUEUE' on 'd', got %q", mDel.confirmTarget)
	}

	// Reset state
	m.currentState = artemisStateList

	// Test Info 'i' strips prefix
	modInfo, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'i'}})
	mInfo := modInfo.(*ArtemisAppModel)
	if mInfo.selectedQueue != "TARGET.QUEUE" {
		t.Errorf("Expected selectedQueue 'TARGET.QUEUE' on 'i', got %q", mInfo.selectedQueue)
	}
}

func TestArtemisModel_Modal_ErrorPropagation(t *testing.T) {
	uc := newMockM2UseCase()
	uc.pauseQueueErr = fmt.Errorf("JMX error: broker paused timeout")
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.queues = []domain.Queue{{Name: "ERR.QUEUE", Paused: false}}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Trigger P
	updated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	artemisModel := updated.(*ArtemisAppModel)

	// Confirm
	confirmed, _ := artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	confirmedModel := confirmed.(*ArtemisAppModel)

	if confirmedModel.err == nil || !strings.Contains(confirmedModel.err.Error(), "broker paused timeout") {
		t.Errorf("Expected propagated error in m.err, got %v", confirmedModel.err)
	}
}
