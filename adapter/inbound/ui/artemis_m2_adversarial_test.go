package ui

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

// mockChallengerUseCase records all invocations and parameters for verification.
type mockChallengerUseCase struct {
	mockAdaptiveE2EUseCase
	pausedCalls    []struct{ Queue, RoutingType string }
	resumedCalls   []struct{ Queue, RoutingType string }
	resetCalls     []struct{ Queue, RoutingType string }
	pauseQueueErr  error
	resumeQueueErr error
	resetCountErr  error
}

func newMockChallengerUseCase() *mockChallengerUseCase {
	return &mockChallengerUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"},
	}
}

func (m *mockChallengerUseCase) PauseQueue(queueName, routingType string) error {
	m.pausedCalls = append(m.pausedCalls, struct{ Queue, RoutingType string }{queueName, routingType})
	return m.pauseQueueErr
}

func (m *mockChallengerUseCase) ResumeQueue(queueName, routingType string) error {
	m.resumedCalls = append(m.resumedCalls, struct{ Queue, RoutingType string }{queueName, routingType})
	return m.resumeQueueErr
}

func (m *mockChallengerUseCase) ResetQueueMessageCounter(queueName, routingType string) error {
	m.resetCalls = append(m.resetCalls, struct{ Queue, RoutingType string }{queueName, routingType})
	return m.resetCountErr
}

// TestAdversarial_RowUnprefixing_ComprehensiveActions verifies that row un-prefixing
// works properly across ALL possible table actions and does NOT corrupt queue names.
func TestAdversarial_RowUnprefixing_ComprehensiveActions(t *testing.T) {
	uc := newMockChallengerUseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	m.queues = []domain.Queue{
		{Name: "ORDERS.QUEUE", Paused: true, RoutingType: "ANYCAST", Address: "ORDERS.QUEUE"},
		{Name: "INVOICES.QUEUE", Paused: false, RoutingType: "ANYCAST", Address: "INVOICES.QUEUE"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))

	// Cursor is on row 0: ORDERS.QUEUE (Paused = true)
	m.queueTable.SetCursor(0)
	row := m.queueTable.SelectedRow()
	if row[0] != "[PAUSED] ORDERS.QUEUE" {
		t.Fatalf("Expected table row to be '[PAUSED] ORDERS.QUEUE', got %q", row[0])
	}

	// 1. Action Shift+P on paused queue -> Must prompt to Resume, and target ORDERS.QUEUE
	mod, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	mP := mod.(*ArtemisAppModel)
	if mP.currentState != artemisStateConfirmPauseResume {
		t.Fatalf("Expected artemisStateConfirmPauseResume on 'P', got %v", mP.currentState)
	}
	expectedPrompt := "Resume queue ORDERS.QUEUE?"
	if mP.popupForm.Title != expectedPrompt {
		t.Errorf("Expected modal title %q, got %q", expectedPrompt, mP.popupForm.Title)
	}
	// Confirm by Enter
	modConfirmed, _ := mP.Update(tea.KeyMsg{Type: tea.KeyEnter})
	_ = modConfirmed.(*ArtemisAppModel)
	if len(uc.resumedCalls) != 1 || uc.resumedCalls[0].Queue != "ORDERS.QUEUE" {
		t.Errorf("Expected ResumeQueue('ORDERS.QUEUE'), got: %+v", uc.resumedCalls)
	}
	if len(uc.pausedCalls) != 0 {
		t.Errorf("Expected 0 PauseQueue calls on paused queue, got: %+v", uc.pausedCalls)
	}

	// Reset state
	m.currentState = artemisStateList
	m.selectedQueue = ""

	// 2. Action Shift+R on paused queue -> Must prompt to Reset counter for ORDERS.QUEUE
	mod, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'R'}})
	mR := mod.(*ArtemisAppModel)
	if mR.currentState != artemisStateConfirmResetCounter {
		t.Fatalf("Expected artemisStateConfirmResetCounter on 'R', got %v", mR.currentState)
	}
	expectedPromptR := "Reset message counter for queue ORDERS.QUEUE?"
	if mR.popupForm.Title != expectedPromptR {
		t.Errorf("Expected modal title %q, got %q", expectedPromptR, mR.popupForm.Title)
	}
	// Confirm by Enter
	modConfirmedR, _ := mR.Update(tea.KeyMsg{Type: tea.KeyEnter})
	_ = modConfirmedR.(*ArtemisAppModel)
	if len(uc.resetCalls) != 1 || uc.resetCalls[0].Queue != "ORDERS.QUEUE" {
		t.Errorf("Expected ResetQueueMessageCounter('ORDERS.QUEUE'), got: %+v", uc.resetCalls)
	}

	// Reset state
	m.currentState = artemisStateList
	m.selectedQueue = ""

	// 3. Action 'S' (Send message) on paused queue ('s' lowercase is column sort)
	mod, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'S'}})
	mS := mod.(*ArtemisAppModel)
	if mS.selectedQueue != "ORDERS.QUEUE" {
		t.Errorf("Expected selectedQueue 'ORDERS.QUEUE' on 's', got %q", mS.selectedQueue)
	}
	if !strings.Contains(mS.popupForm.Title, "ORDERS.QUEUE") || strings.Contains(mS.popupForm.Title, "[PAUSED]") {
		t.Errorf("Modal title contains [PAUSED] or missing target: %q", mS.popupForm.Title)
	}

	// Reset state
	m.currentState = artemisStateList
	m.selectedQueue = ""

	// 4. Action 'p' (Purge queue) on paused queue
	mod, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'p'}})
	mPurge := mod.(*ArtemisAppModel)
	if mPurge.selectedQueue != "ORDERS.QUEUE" {
		t.Errorf("Expected selectedQueue 'ORDERS.QUEUE' on 'p', got %q", mPurge.selectedQueue)
	}
	if strings.Contains(mPurge.popupForm.Title, "[PAUSED]") {
		t.Errorf("Purge modal title corrupted with [PAUSED]: %q", mPurge.popupForm.Title)
	}

	// Reset state
	m.currentState = artemisStateList
	m.selectedQueue = ""

	// 5. Action 'd' (Delete queue) on paused queue
	mod, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'d'}})
	mDel := mod.(*ArtemisAppModel)
	if mDel.confirmTarget != "ORDERS.QUEUE" {
		t.Errorf("Expected confirmTarget 'ORDERS.QUEUE' on 'd', got %q", mDel.confirmTarget)
	}
	if strings.Contains(mDel.popupForm.Title, "[PAUSED]") {
		t.Errorf("Delete modal title corrupted with [PAUSED]: %q", mDel.popupForm.Title)
	}

	// Reset state
	m.currentState = artemisStateList
	m.selectedQueue = ""

	// 6. Action 'i' (Queue detail) on paused queue
	mod, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'i'}})
	mInfo := mod.(*ArtemisAppModel)
	if mInfo.selectedQueue != "ORDERS.QUEUE" {
		t.Errorf("Expected selectedQueue 'ORDERS.QUEUE' on 'i', got %q", mInfo.selectedQueue)
	}

	// Reset state
	m.currentState = artemisStateList
	m.selectedQueue = ""

	// 7. Action 'enter' (Browse messages) on paused queue
	mod, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	mEnter := mod.(*ArtemisAppModel)
	if mEnter.selectedQueue != "ORDERS.QUEUE" {
		t.Errorf("Expected selectedQueue 'ORDERS.QUEUE' on 'enter', got %q", mEnter.selectedQueue)
	}
}

// TestAdversarial_TabArtemisJMX_PausedQueueInspection verifies that switching to Tab 2
// with a paused queue selected displays the canonical queue name in the title and attributes.
func TestAdversarial_TabArtemisJMX_PausedQueueInspection(t *testing.T) {
	uc := newMockChallengerUseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	m.queues = []domain.Queue{
		{
			Name:        "PAUSED.WORKER.Q",
			Paused:      true,
			RoutingType: "ANYCAST",
			Address:     "PAUSED.WORKER.Q",
		},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Switch to Tab 2 (TabArtemisJMX)
	mod, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'2'}})
	mTab2 := mod.(*ArtemisAppModel)

	if mTab2.activeTab != TabArtemisJMX {
		t.Fatalf("Expected activeTab TabArtemisJMX, got %v", mTab2.activeTab)
	}
	if mTab2.selectedQueue != "PAUSED.WORKER.Q" {
		t.Errorf("Expected selectedQueue 'PAUSED.WORKER.Q', got %q", mTab2.selectedQueue)
	}

	// Render view
	view := mTab2.renderArtemisJMXAttributes(120)
	if strings.Contains(view, "[PAUSED] PAUSED.WORKER.Q") {
		t.Errorf("Attribute table title or name corrupted with [PAUSED] prefix in view:\n%s", view)
	}
	if !strings.Contains(view, "PAUSED.WORKER.Q") {
		t.Errorf("Expected canonical queue name in view:\n%s", view)
	}
}

// TestAdversarial_ReadOnlyMode_ExhaustiveMutationBlocking verifies that all mutating
// hotkeys ('P', 'R', 'c', 's', 'p', 'd') are strictly rejected in read-only mode,
// setting m.err and never entering confirmation or form states.
func TestAdversarial_ReadOnlyMode_ExhaustiveMutationBlocking(t *testing.T) {
	uc := newMockChallengerUseCase()
	// readOnly = true
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "prod", true)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	m.queues = []domain.Queue{
		{Name: "SECURE.QUEUE", Paused: false, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	mutatingKeys := []string{"P", "R", "c", "C", "S", "p", "d", "D", "E"}

	for _, key := range mutatingKeys {
		t.Run("Key_"+key, func(t *testing.T) {
			m.err = nil
			m.currentState = artemisStateList

			runes := []rune(key)
			var keyMsg tea.KeyMsg
			if len(runes) == 1 {
				keyMsg = tea.KeyMsg{Type: tea.KeyRunes, Runes: runes}
			}

			mod, _ := m.Update(keyMsg)
			updatedModel := mod.(*ArtemisAppModel)

			// 1. State must remain artemisStateList
			if updatedModel.currentState != artemisStateList {
				t.Errorf("Key %q transitioned state to %v in read-only mode!", key, updatedModel.currentState)
			}

			// 2. Error must report read-only mode
			if updatedModel.err == nil || !strings.Contains(updatedModel.err.Error(), "read-only") {
				t.Errorf("Key %q did not set read-only error: %v", key, updatedModel.err)
			}

			// 3. No usecase mutations recorded
			if len(uc.pausedCalls) > 0 || len(uc.resumedCalls) > 0 || len(uc.resetCalls) > 0 {
				t.Errorf("Key %q triggered usecase call in read-only mode!", key)
			}
		})
	}
}

// TestAdversarial_EmptyQueueTable_KeySafety verifies that pressing 'P', 'R', 's', 'p',
// 'd', 'i', or Enter when the queue table is empty does not panic or crash.
func TestAdversarial_EmptyQueueTable_KeySafety(t *testing.T) {
	uc := newMockChallengerUseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	// Empty queues
	m.queues = []domain.Queue{}
	m.queueTable.SetRows([]table.Row{})

	keys := []string{"P", "R", "s", "p", "d", "i", "enter"}

	for _, k := range keys {
		t.Run("Key_"+k, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("PANIC on key %q with empty queue list: %v", k, r)
				}
			}()

			var keyMsg tea.KeyMsg
			if k == "enter" {
				keyMsg = tea.KeyMsg{Type: tea.KeyEnter}
			} else {
				keyMsg = tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)}
			}

			mod, _ := m.Update(keyMsg)
			updatedModel := mod.(*ArtemisAppModel)

			// State should remain list since nothing was selected
			if updatedModel.currentState != artemisStateList {
				t.Errorf("Key %q changed state to %v with empty queue table", k, updatedModel.currentState)
			}
		})
	}
}

// TestAdversarial_ModalCancel_EscSafety verifies that pressing Esc in Pause/Resume
// or Reset Message Counter modals cancels safely without triggering any operations.
func TestAdversarial_ModalCancel_EscSafety(t *testing.T) {
	uc := newMockChallengerUseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	m.queues = []domain.Queue{
		{Name: "CANCEL.QUEUE", Paused: true, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// 1. Open P modal and Esc
	modP, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	modelP := modP.(*ArtemisAppModel)
	if modelP.currentState != artemisStateConfirmPauseResume {
		t.Fatalf("Expected artemisStateConfirmPauseResume, got %v", modelP.currentState)
	}
	modEscP, _ := modelP.Update(tea.KeyMsg{Type: tea.KeyEsc})
	modelEscP := modEscP.(*ArtemisAppModel)
	if modelEscP.currentState != artemisStateList {
		t.Errorf("Expected return to artemisStateList on Esc, got %v", modelEscP.currentState)
	}

	// 2. Open R modal and Esc
	modR, _ := modelEscP.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'R'}})
	modelR := modR.(*ArtemisAppModel)
	if modelR.currentState != artemisStateConfirmResetCounter {
		t.Fatalf("Expected artemisStateConfirmResetCounter, got %v", modelR.currentState)
	}
	modEscR, _ := modelR.Update(tea.KeyMsg{Type: tea.KeyEsc})
	modelEscR := modEscR.(*ArtemisAppModel)
	if modelEscR.currentState != artemisStateList {
		t.Errorf("Expected return to artemisStateList on Esc, got %v", modelEscR.currentState)
	}

	// Verify no calls were made to uc
	if len(uc.pausedCalls) > 0 || len(uc.resumedCalls) > 0 || len(uc.resetCalls) > 0 {
		t.Errorf("Usecase operations were invoked despite Esc cancellation!")
	}
}

// TestAdversarial_BrokerErrorHandling_InModalConfirm verifies that broker errors during
// Pause, Resume, or Reset are captured in m.err and displayed to the operator.
func TestAdversarial_BrokerErrorHandling_InModalConfirm(t *testing.T) {
	uc := newMockChallengerUseCase()
	uc.resumeQueueErr = fmt.Errorf("artemis jolokia error (status 404): Queue MBean not found")
	uc.resetCountErr = fmt.Errorf("artemis jolokia error (status 500): JMException broker disk full")

	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	m.queues = []domain.Queue{
		{Name: "ERR.QUEUE", Paused: true, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// 1. Trigger Resume on paused queue -> should fail with 404
	modP, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	modPConfirm, _ := modP.(*ArtemisAppModel).Update(tea.KeyMsg{Type: tea.KeyEnter})
	modelPFailed := modPConfirm.(*ArtemisAppModel)

	if modelPFailed.err == nil || !strings.Contains(modelPFailed.err.Error(), "404") {
		t.Errorf("Expected 404 error propagated to m.err, got: %v", modelPFailed.err)
	}
	if modelPFailed.currentState != artemisStateList {
		t.Errorf("Expected state to return to artemisStateList after error, got %v", modelPFailed.currentState)
	}

	// 2. Trigger Reset counter -> should fail with 500
	modelPFailed.err = nil
	modR, _ := modelPFailed.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'R'}})
	modRConfirm, _ := modR.(*ArtemisAppModel).Update(tea.KeyMsg{Type: tea.KeyEnter})
	modelRFailed := modRConfirm.(*ArtemisAppModel)

	if modelRFailed.err == nil || !strings.Contains(modelRFailed.err.Error(), "500") {
		t.Errorf("Expected 500 error propagated to m.err, got: %v", modelRFailed.err)
	}
}
