package ui

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

// =============================================================================
// 1. Spacebar Multi-Select Stress & Edge Cases
// =============================================================================

func TestAdversarialChallenge_MultiSelect_Classic_ToggleDeselectDelete(t *testing.T) {
	// Setup 10 messages
	var msgs []domain.Message
	for i := 0; i < 10; i++ {
		msgs = append(msgs, domain.Message{
			MessageID:     fmt.Sprintf("ID:MSG-%02d", i),
			CorrelationID: fmt.Sprintf("CORR-%02d", i%3),
			Body:          fmt.Sprintf("Payload for message %d", i),
			Timestamp:     time.Now().Add(-time.Duration(i) * time.Hour),
		})
	}

	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "STRESS.Q", Pending: int64(len(msgs))}},
			messages:   msgs,
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "STRESS.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	if len(classicModel.messages) != 10 {
		t.Fatalf("expected 10 messages loaded, got %d", len(classicModel.messages))
	}

	// 1. Select all 10 messages sequentially with Space
	for i := 0; i < 10; i++ {
		m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
		classicModel = m.(*ClassicAppModel)
	}

	// Verify all 10 selected
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("ID:MSG-%02d", i)
		if !classicModel.selectedMessages[id] {
			t.Errorf("expected %s to be selected after 10 spacebars", id)
		}
	}

	// 2. Deselect odd rows (1, 3, 5, 7, 9)
	// Cursor is currently at 9 (clamped). Move up and toggle odd rows.
	for i := 9; i >= 0; i-- {
		classicModel.msgTable.SetCursor(i)
		if i%2 == 1 {
			// Toggle space to deselect
			m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
			classicModel = m.(*ClassicAppModel)
		}
	}

	// Verify odd are false, even are true
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("ID:MSG-%02d", i)
		expected := (i%2 == 0)
		if classicModel.selectedMessages[id] != expected {
			t.Fatalf("row %d (%s) selection mismatch: got %v, want %v", i, id, classicModel.selectedMessages[id], expected)
		}
	}

	// Verify checkmarks ("v ") rendered for selected rows, and no checkmark for deselected rows
	view := classicModel.View()
	if !strings.Contains(view, "v 1") || !strings.Contains(view, "v 3") || !strings.Contains(view, "v 5") {
		t.Errorf("view missing checkmark 'v' for selected rows:\n%s", view)
	}
	if strings.Contains(view, "v 2") || strings.Contains(view, "v 4") {
		t.Errorf("view unexpectedly contains checkmark 'v' for deselected rows:\n%s", view)
	}

	// 3. Press 'd' -> enters classicStateConfirmMultiDelete with Cancel default
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateConfirmMultiDelete {
		t.Fatalf("expected classicStateConfirmMultiDelete, got %v", classicModel.currentState)
	}
	if classicModel.confirmFocus != 1 {
		t.Errorf("expected default focus on Cancel (1), got %d", classicModel.confirmFocus)
	}

	// 4. Press Enter while focused on Cancel -> cancels, deletes nothing, preserves selection
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected return to message list on Cancel Enter, got %v", classicModel.currentState)
	}
	if len(uc.deleteMessageCalls) != 0 {
		t.Fatalf("expected 0 deletions on Cancel, got %d", len(uc.deleteMessageCalls))
	}
	// Selections preserved
	if !classicModel.selectedMessages["ID:MSG-00"] || classicModel.selectedMessages["ID:MSG-01"] {
		t.Fatalf("selections were corrupted after cancel")
	}

	// 5. Re-open 'd' and confirm with 'y'
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	classicModel = m.(*ClassicAppModel)
	m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	classicModel = m.(*ClassicAppModel)
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		classicModel = m.(*ClassicAppModel)
	}

	// 6. Verify EXACTLY 5 deletions were dispatched to useCase, with exact IDs
	if len(uc.deleteMessageCalls) != 5 {
		t.Fatalf("expected exactly 5 delete calls, got %d", len(uc.deleteMessageCalls))
	}
	deletedSet := make(map[string]bool)
	for _, call := range uc.deleteMessageCalls {
		if call.Queue != "STRESS.Q" {
			t.Errorf("unexpected queue in delete call: %s", call.Queue)
		}
		deletedSet[call.MessageID] = true
	}
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("ID:MSG-%02d", i)
		if i%2 == 0 {
			if !deletedSet[id] {
				t.Errorf("selected message %s was NOT deleted", id)
			}
		} else {
			if deletedSet[id] {
				t.Errorf("deselected message %s was ILLEGALLY deleted", id)
			}
		}
	}

	// 7. Verify selectedMessages map is cleared
	if len(classicModel.selectedMessages) != 0 {
		t.Errorf("selectedMessages was not cleared after bulk delete: %v", classicModel.selectedMessages)
	}
}

func TestAdversarialChallenge_MultiSelect_Artemis_ToggleDeselectDelete(t *testing.T) {
	var msgs []domain.Message
	for i := 0; i < 6; i++ {
		msgs = append(msgs, domain.Message{
			MessageID: fmt.Sprintf("ID:ART-STRESS-%d", i),
			Body:      fmt.Sprintf("Artemis body %d", i),
		})
	}

	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ART.Q", Address: "ART.Q", Pending: 6}},
			messages:   msgs,
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	artemisModel := m.(*ArtemisAppModel)

	artemisModel.selectedQueue = "ART.Q"
	artemisModel.currentState = artemisStateMessageList
	m, _ = artemisModel.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)

	// Select rows 0, 1, 2
	artemisModel.msgTable.SetCursor(0)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	artemisModel = m.(*ArtemisAppModel)

	// Deselect row 1
	artemisModel.msgTable.SetCursor(1)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	artemisModel = m.(*ArtemisAppModel)

	if !artemisModel.selectedMessages["ID:ART-STRESS-0"] ||
		artemisModel.selectedMessages["ID:ART-STRESS-1"] ||
		!artemisModel.selectedMessages["ID:ART-STRESS-2"] {
		t.Fatalf("unexpected selection state: %+v", artemisModel.selectedMessages)
	}

	// Press 'd' -> artemisStateConfirmMultiDelete
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateConfirmMultiDelete {
		t.Fatalf("expected artemisStateConfirmMultiDelete, got %v", artemisModel.currentState)
	}

	// Confirm with 'y'
	m, cmd := artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	if cmd != nil {
		m = executeTestCmd(m, cmd)
	}
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageList {
		t.Errorf("expected return to artemisStateMessageList, got %v", artemisModel.currentState)
	}
	if len(artemisModel.selectedMessages) != 0 {
		t.Errorf("expected selectedMessages cleared, got %v", artemisModel.selectedMessages)
	}

	if len(uc.deleteMessageCalls) != 2 {
		t.Fatalf("expected 2 delete calls, got %d", len(uc.deleteMessageCalls))
	}
	delIDs := map[string]bool{
		uc.deleteMessageCalls[0].MessageID: true,
		uc.deleteMessageCalls[1].MessageID: true,
	}
	if !delIDs["ID:ART-STRESS-0"] || !delIDs["ID:ART-STRESS-2"] {
		t.Errorf("wrong IDs deleted: %v", delIDs)
	}
}

func TestAdversarialChallenge_MultiSelect_DeselectAll_FallbackToSingle(t *testing.T) {
	msgs := []domain.Message{
		{MessageID: "ID:M1", Body: "Msg 1"},
		{MessageID: "ID:M2", Body: "Msg 2"},
	}

	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "TEST.Q", Pending: 2}},
			messages:   msgs,
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "TEST.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Select M1 (cursor 0 -> 1)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	// Move back up to M1 (cursor 1 -> 0)
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyUp})
	// Deselect M1 (cursor 0 -> 1)
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	// Move back up to M1 (cursor 1 -> 0)
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyUp})
	classicModel = m.(*ClassicAppModel)

	if classicModel.selectedMessages["ID:M1"] {
		t.Fatalf("ID:M1 should be deselected (false)")
	}

	// Press 'd' -> Since selectedCount == 0, it must fallback to single-message delete of cursor item (M1)
	m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	classicModel = m.(*ClassicAppModel)

	if classicModel.currentState == classicStateConfirmMultiDelete {
		t.Fatalf("should NOT enter multi-delete confirmation when all selected items were deselected")
	}
	if cmd == nil {
		t.Fatalf("expected single delete command returned")
	}
	_ = executeTestCmd(m, cmd)

	if len(uc.deleteMessageCalls) != 1 || uc.deleteMessageCalls[0].MessageID != "ID:M1" {
		t.Fatalf("expected single delete for ID:M1, got %+v", uc.deleteMessageCalls)
	}
}

func TestAdversarialChallenge_MultiSelect_SearchFilterIntegration(t *testing.T) {
	msgs := []domain.Message{
		{MessageID: "ID:ALPHA-1", CorrelationID: "ALPHA", Body: "Alpha body"},
		{MessageID: "ID:BETA-1", CorrelationID: "BETA", Body: "Beta body"},
		{MessageID: "ID:ALPHA-2", CorrelationID: "ALPHA", Body: "Alpha body 2"},
		{MessageID: "ID:GAMMA-1", CorrelationID: "GAMMA", Body: "Gamma body"},
	}

	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "SEARCH.Q", Pending: 4}},
			messages:   msgs,
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "SEARCH.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Filter by "ALPHA"
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyF3})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab}) // focus keyword
	m, _ = typeString(m, "ALPHA")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if len(classicModel.msgTable.Rows()) != 2 {
		t.Fatalf("expected 2 filtered rows for ALPHA, got %d", len(classicModel.msgTable.Rows()))
	}

	// Select both filtered rows with spacebar
	classicModel.msgTable.SetCursor(0)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	classicModel = m.(*ClassicAppModel)

	if !classicModel.selectedMessages["ID:ALPHA-1"] || !classicModel.selectedMessages["ID:ALPHA-2"] {
		t.Fatalf("expected both ALPHA messages selected: %+v", classicModel.selectedMessages)
	}

	// Clear filter with Esc
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)
	if classicModel.isFiltered {
		t.Fatalf("filter should be cleared on Esc")
	}
	if len(classicModel.msgTable.Rows()) != 4 {
		t.Fatalf("expected 4 total rows after filter clear, got %d", len(classicModel.msgTable.Rows()))
	}

	// Verify ALPHA selections persist in unfiltered table
	if !classicModel.selectedMessages["ID:ALPHA-1"] || !classicModel.selectedMessages["ID:ALPHA-2"] {
		t.Fatalf("ALPHA selections were lost after clearing filter")
	}

	// Delete selected
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	m, cmd := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	if cmd != nil {
		m = executeTestCmd(m, cmd)
	}
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("expected return to classicStateMessageList, got %v", classicModel.currentState)
	}

	if len(uc.deleteMessageCalls) != 2 {
		t.Fatalf("expected 2 delete calls, got %d", len(uc.deleteMessageCalls))
	}
	delIDs := map[string]bool{
		uc.deleteMessageCalls[0].MessageID: true,
		uc.deleteMessageCalls[1].MessageID: true,
	}
	if !delIDs["ID:ALPHA-1"] || !delIDs["ID:ALPHA-2"] {
		t.Errorf("wrong messages deleted: %v", delIDs)
	}
}

func TestAdversarialChallenge_MultiSelect_PartialFailureReporting(t *testing.T) {
	msgs := []domain.Message{
		{MessageID: "ID:FAIL-1", Body: "msg 1"},
		{MessageID: "ID:FAIL-2", Body: "msg 2"},
	}

	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "FAIL.Q", Pending: 2}},
			messages:   msgs,
		},
		deleteMessageErr: errors.New("ActiveMQ IO connection timeout"),
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "FAIL.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// Select both messages
	classicModel.msgTable.SetCursor(0)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	classicModel = m.(*ClassicAppModel)

	// Trigger bulk delete
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	m, cmd := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})

	if cmd == nil {
		t.Fatalf("expected cmd returned from bulk delete")
	}
	m = executeTestCmd(m, cmd)
	classicModel = m.(*ClassicAppModel)

	// Verify error is surfaced in m.err
	if classicModel.err == nil {
		t.Fatalf("expected error captured in m.err, got nil")
	}
	if !strings.Contains(classicModel.err.Error(), "failed to delete") || !strings.Contains(classicModel.err.Error(), "ActiveMQ IO connection timeout") {
		t.Errorf("error message missing failure details: %v", classicModel.err)
	}
}

// =============================================================================
// 2. Queue Purge From Message List
// =============================================================================

func TestAdversarialChallenge_QueuePurge_Classic_MessageList_Workflow(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "PURGE.ME", Pending: 50}},
			messages: []domain.Message{
				{MessageID: "ID:P1", Body: "to be purged"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "PURGE.ME"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// 1. Press 'D' in message list -> classicStateConfirmPurge
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("D")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateConfirmPurge {
		t.Fatalf("expected classicStateConfirmPurge on 'D', got %v", classicModel.currentState)
	}
	if classicModel.previousState != classicStateMessageList {
		t.Fatalf("expected previousState == classicStateMessageList, got %v", classicModel.previousState)
	}

	// 2. Cancel with Esc -> returns to message list without purging
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected return to message list on Esc, got %v", classicModel.currentState)
	}
	if len(uc.purgeQueueCalls) != 0 {
		t.Fatalf("expected 0 purges after Esc, got %d", len(uc.purgeQueueCalls))
	}

	// 3. Re-open 'D' and type mismatched queue name -> does NOT purge
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("D")})
	m, _ = typeString(m, "WRONG.QUEUE.NAME")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if len(uc.purgeQueueCalls) != 0 {
		t.Fatalf("purge was called despite mismatched queue name!")
	}
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected return to message list after mismatched submit, got %v", classicModel.currentState)
	}

	// 4. Re-open 'D' and confirm with exact queue name "PURGE.ME"
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("D")})
	m, _ = typeString(m, "PURGE.ME")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if len(uc.purgeQueueCalls) != 1 || uc.purgeQueueCalls[0] != "PURGE.ME" {
		t.Fatalf("expected PurgeQueue call for 'PURGE.ME', got %v", uc.purgeQueueCalls)
	}
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected state to remain message list, got %v", classicModel.currentState)
	}

	// Execute returned command (which re-fetches messages)
	// Update mock messages to empty (simulating purged queue)
	uc.messages = []domain.Message{}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		classicModel = m.(*ClassicAppModel)
	}
	if len(classicModel.messages) != 0 {
		t.Errorf("expected 0 messages after purge and reload, got %d", len(classicModel.messages))
	}
}

func TestAdversarialChallenge_QueuePurge_Classic_ErrorSurfacing(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "PURGE.FAIL", Pending: 10}},
			messages:   []domain.Message{{MessageID: "ID:1"}},
		},
		purgeQueueErr: errors.New("ActiveMQ JMX Purge SecurityException: permission denied"),
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "PURGE.FAIL"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)

	// Open 'D', type name, submit
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("D")})
	m, _ = typeString(m, "PURGE.FAIL")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	// Verify error surfaced in m.err and View()
	if classicModel.err == nil {
		t.Fatalf("expected error from failed purge, got nil")
	}
	if !strings.Contains(classicModel.err.Error(), "SecurityException") {
		t.Errorf("unexpected error text: %v", classicModel.err)
	}
	if !strings.Contains(classicModel.View(), "SecurityException") {
		t.Errorf("error not visible in View():\n%s", classicModel.View())
	}
}

func TestAdversarialChallenge_QueuePurge_Artemis_MessageList_Behavior(t *testing.T) {
	// Empirical verification of Artemis message list key handling:
	// Verify that in Artemis message list, 'D' deletes a single message (or triggers multi-delete),
	// whereas Queue Purge is handled in the Queue List (artemisStateList) via 'p'/'P'.
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ART.PURGE.Q", Address: "ART.PURGE.Q", Pending: 1}},
			messages:   []domain.Message{{MessageID: "ID:ART-1", Body: "payload"}},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// 1. In Queue List: 'p' triggers Queue Purge popup
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateConfirmPurge {
		t.Fatalf("expected artemisStateConfirmPurge in queue list on 'p', got %v", artemisModel.currentState)
	}
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc}) // cancel
	artemisModel = m.(*ArtemisAppModel)

	// 2. In Message List:
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter}) // browse messages
	m, _ = m.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageList {
		t.Fatalf("expected artemisStateMessageList, got %v", artemisModel.currentState)
	}

	// Pressing 'D' in Artemis message list triggers single message deletion (case "d", "D")
	m, cmd := artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("D")})

	if cmd == nil {
		t.Fatalf("expected cmd for message deletion on 'D' in Artemis message list")
	}
	_ = executeTestCmd(m, cmd)

	if len(uc.purgeQueueCalls) != 0 {
		t.Errorf("expected 0 purge calls in Artemis message list, got %d", len(uc.purgeQueueCalls))
	}
	if len(uc.deleteMessageCalls) != 1 || uc.deleteMessageCalls[0].MessageID != "ID:ART-1" {
		t.Fatalf("expected 'D' in Artemis message list to delete message ID:ART-1, got %+v", uc.deleteMessageCalls)
	}
}

// =============================================================================
// 3. Read-Only Mode Complete Mutation Matrix
// =============================================================================

func TestAdversarialChallenge_ReadOnly_Classic_CompleteMatrix(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "RO.QUEUE", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "ID:RO-1", Body: "ro msg 1"},
				{MessageID: "ID:RO-2", Body: "ro msg 2"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", true /* readOnly */)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)
	m, _ = classicModel.Update(uc.queues)
	classicModel = m.(*ClassicAppModel)

	// -------------------------------------------------------------------------
	// A. Queue List (classicStateList): 'c', 'C', 'alt+c', 's', 'S', 'alt+s',
	// 'p', 'P', 'alt+p', 'd', 'D', 'alt+d'
	// -------------------------------------------------------------------------
	queueListMutationKeys := []string{
		"c", "C", "alt+c",
		"s", "S", "alt+s",
		"p", "P", "alt+p",
		"d", "D", "alt+d",
	}

	for _, k := range queueListMutationKeys {
		classicModel.err = nil
		m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		classicModel = m.(*ClassicAppModel)

		if classicModel.err == nil || !strings.Contains(classicModel.err.Error(), "read-only") {
			t.Errorf("Queue list key %q was NOT guarded by read-only mode, err: %v", k, classicModel.err)
		}
		if cmd != nil {
			t.Errorf("Queue list key %q returned non-nil cmd in read-only mode", k)
		}
		if classicModel.currentState != classicStateList {
			t.Errorf("Queue list key %q changed state to %v in read-only mode", k, classicModel.currentState)
		}
	}

	// -------------------------------------------------------------------------
	// B. Message List (classicStateMessageList): 'd', 'p', 'P', 'alt+p', 'D', 'alt+d'
	// -------------------------------------------------------------------------
	// Navigate to message list
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected classicStateMessageList, got %v", classicModel.currentState)
	}

	msgListMutationKeys := []string{
		"d",
		"p", "P", "alt+p",
		"D", "alt+d",
	}

	for _, k := range msgListMutationKeys {
		classicModel.err = nil
		m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		classicModel = m.(*ClassicAppModel)

		if classicModel.err == nil || !strings.Contains(classicModel.err.Error(), "read-only") {
			t.Errorf("Message list key %q was NOT guarded by read-only mode, err: %v", k, classicModel.err)
		}
		if cmd != nil {
			t.Errorf("Message list key %q returned non-nil cmd in read-only mode", k)
		}
		if classicModel.currentState != classicStateMessageList {
			t.Errorf("Message list key %q changed state to %v in read-only mode", k, classicModel.currentState)
		}
	}

	// Spacebar select rows, then attempt bulk delete with 'd'
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	classicModel = m.(*ClassicAppModel)

	classicModel.err = nil
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.err == nil || !strings.Contains(classicModel.err.Error(), "read-only") {
		t.Errorf("Multi-select bulk delete 'd' was NOT guarded by read-only mode")
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("Multi-select 'd' entered confirm state in read-only mode: %v", classicModel.currentState)
	}

	// -------------------------------------------------------------------------
	// C. Message Detail (classicStateMessageDetail): 'd', 'D', 'm', 'M', 'alt+m',
	// 'r', 'R', 'alt+r'
	// -------------------------------------------------------------------------
	// Navigate to message detail
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageDetail {
		t.Fatalf("expected classicStateMessageDetail, got %v", classicModel.currentState)
	}

	detailMutationKeys := []string{
		"d", "D",
		"m", "M", "alt+m",
		"r", "R", "alt+r",
	}

	for _, k := range detailMutationKeys {
		classicModel.err = nil
		m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		classicModel = m.(*ClassicAppModel)

		if classicModel.err == nil || !strings.Contains(classicModel.err.Error(), "read-only") {
			t.Errorf("Message detail key %q was NOT guarded by read-only mode, err: %v", k, classicModel.err)
		}
		if cmd != nil {
			t.Errorf("Message detail key %q returned non-nil cmd in read-only mode", k)
		}
		if classicModel.currentState != classicStateMessageDetail {
			t.Errorf("Message detail key %q changed state to %v in read-only mode", k, classicModel.currentState)
		}
	}

	// Total verification: ZERO mutations dispatched
	totalMutations := len(uc.createQueueCalls) + len(uc.deleteQueueCalls) +
		len(uc.purgeQueueCalls) + len(uc.sendToQueueCalls) +
		len(uc.deleteMessageCalls) + len(uc.moveMessageCalls) +
		len(uc.retryMessageCalls) + len(uc.deleteByTimeCalls)
	if totalMutations != 0 {
		t.Fatalf("CRITICAL: %d mutations were illegally executed in Classic read-only mode!", totalMutations)
	}
}

func TestAdversarialChallenge_ReadOnly_Artemis_CompleteMatrix(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ART.RO.QUEUE", Address: "ART.RO.QUEUE", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "ID:ART-RO-1", Body: "art ro 1"},
				{MessageID: "ID:ART-RO-2", Body: "art ro 2"},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", true /* readOnly */)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	artemisModel := m.(*ArtemisAppModel)
	m, _ = artemisModel.Update(uc.queues)
	artemisModel = m.(*ArtemisAppModel)

	// -------------------------------------------------------------------------
	// A. Queue List (artemisStateList): 'c', 'C', 'S', 'p', 'P', 'd', 'D', 'E' ('s' is column sort)
	// -------------------------------------------------------------------------
	queueKeys := []string{"c", "C", "S", "p", "P", "d", "D", "E"}
	for _, k := range queueKeys {
		artemisModel.err = nil
		m, cmd := artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)

		if artemisModel.err == nil || !strings.Contains(artemisModel.err.Error(), "read-only") {
			t.Errorf("Artemis queue list key %q was NOT guarded by read-only mode, err: %v", k, artemisModel.err)
		}
		if cmd != nil {
			t.Errorf("Artemis queue list key %q returned non-nil cmd in read-only mode", k)
		}
		if artemisModel.currentState != artemisStateList {
			t.Errorf("Artemis queue list key %q changed state to %v in read-only mode", k, artemisModel.currentState)
		}
	}

	// -------------------------------------------------------------------------
	// B. Message List (artemisStateMessageList): 'd', 'D', space+d, space+D
	// -------------------------------------------------------------------------
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageList {
		t.Fatalf("expected artemisStateMessageList, got %v", artemisModel.currentState)
	}

	for _, k := range []string{"d", "D"} {
		artemisModel.err = nil
		m, cmd := artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)

		if artemisModel.err == nil || !strings.Contains(artemisModel.err.Error(), "read-only") {
			t.Errorf("Artemis message list key %q was NOT guarded by read-only mode, err: %v", k, artemisModel.err)
		}
		if cmd != nil {
			t.Errorf("Artemis message list key %q returned non-nil cmd in read-only mode", k)
		}
		if artemisModel.currentState != artemisStateMessageList {
			t.Errorf("Artemis message list key %q changed state in read-only mode", k)
		}
	}

	// Spacebar select rows, then test bulk delete guard
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(" ")})
	artemisModel = m.(*ArtemisAppModel)

	for _, k := range []string{"d", "D"} {
		artemisModel.err = nil
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.err == nil || !strings.Contains(artemisModel.err.Error(), "read-only") {
			t.Errorf("Artemis multi-select bulk delete %q was NOT guarded by read-only mode", k)
		}
		if artemisModel.currentState != artemisStateMessageList {
			t.Errorf("Artemis multi-select %q entered confirm state in read-only mode", k)
		}
	}

	// -------------------------------------------------------------------------
	// C. Message Detail (artemisStateMessageDetail): 'd', 'D', 'm', 'M', 'r', 'R'
	// -------------------------------------------------------------------------
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageDetail {
		t.Fatalf("expected artemisStateMessageDetail, got %v", artemisModel.currentState)
	}

	for _, k := range []string{"d", "D", "m", "M", "r", "R"} {
		artemisModel.err = nil
		m, cmd := artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)

		if artemisModel.err == nil || !strings.Contains(artemisModel.err.Error(), "read-only") {
			t.Errorf("Artemis detail key %q was NOT guarded by read-only mode, err: %v", k, artemisModel.err)
		}
		if cmd != nil {
			t.Errorf("Artemis detail key %q returned non-nil cmd in read-only mode", k)
		}
		if artemisModel.currentState != artemisStateMessageDetail {
			t.Errorf("Artemis detail key %q changed state in read-only mode", k)
		}
	}

	// Total verification: ZERO mutations dispatched
	totalMutations := len(uc.createQueueCalls) + len(uc.deleteQueueCalls) +
		len(uc.purgeQueueCalls) + len(uc.sendToQueueCalls) +
		len(uc.deleteMessageCalls) + len(uc.moveMessageCalls) +
		len(uc.retryMessageCalls) + len(uc.deleteByTimeCalls)
	if totalMutations != 0 {
		t.Fatalf("CRITICAL: %d mutations were illegally executed in Artemis read-only mode!", totalMutations)
	}
}

// =============================================================================
// 4. Time Delete Popup Stress & Edge Cases
// =============================================================================

func TestAdversarialChallenge_TimeDelete_StressAndEdgeCases(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "classic",
			queues:     []domain.Queue{{Name: "TIME.Q", Pending: 100}},
			messages:   []domain.Message{{MessageID: "ID:1"}},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	classicModel := m.(*ClassicAppModel)

	classicModel.selectedQueue = "TIME.Q"
	classicModel.currentState = classicStateMessageList
	m, _ = classicModel.Update(uc.messages)
	classicModel = m.(*ClassicAppModel)

	// 1. Open popup via 'p'
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateTimeDeletePopup {
		t.Fatalf("expected classicStateTimeDeletePopup, got %v", classicModel.currentState)
	}
	// Initial values: "3", "d", focus 0
	if classicModel.timeDeleteVal != "3" || classicModel.timeDeleteUnit != "d" || classicModel.timeDeleteFocus != 0 {
		t.Errorf("unexpected initial time delete state: val=%s unit=%s focus=%d",
			classicModel.timeDeleteVal, classicModel.timeDeleteUnit, classicModel.timeDeleteFocus)
	}

	// 2. Stress test input editing in Focus 0:
	// Backspace to erase "3"
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	classicModel = m.(*ClassicAppModel)
	if classicModel.timeDeleteVal != "" {
		t.Errorf("expected empty value after backspace, got %s", classicModel.timeDeleteVal)
	}

	// Type "120"
	m, _ = typeString(m, "120")
	classicModel = m.(*ClassicAppModel)
	if classicModel.timeDeleteVal != "120" {
		t.Errorf("expected '120', got %s", classicModel.timeDeleteVal)
	}

	// Switch unit: 'h' for hours
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("h")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.timeDeleteUnit != "h" {
		t.Errorf("expected unit 'h', got %s", classicModel.timeDeleteUnit)
	}

	// Switch unit: 'm' for minutes
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("m")})
	classicModel = m.(*ClassicAppModel)
	if classicModel.timeDeleteUnit != "m" {
		t.Errorf("expected unit 'm', got %s", classicModel.timeDeleteUnit)
	}

	// 3. Tab navigation cycle: Focus 0 (input) -> Focus 1 (OK) -> Focus 2 (Cancel) -> Focus 0
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	classicModel = m.(*ClassicAppModel)
	if classicModel.timeDeleteFocus != 1 {
		t.Errorf("expected focus 1 (OK), got %d", classicModel.timeDeleteFocus)
	}

	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	classicModel = m.(*ClassicAppModel)
	if classicModel.timeDeleteFocus != 2 {
		t.Errorf("expected focus 2 (Cancel), got %d", classicModel.timeDeleteFocus)
	}

	// Press Enter on Cancel -> aborts, no delete call
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)
	if classicModel.currentState != classicStateMessageList {
		t.Fatalf("expected return to message list on Cancel, got %v", classicModel.currentState)
	}
	if len(uc.deleteByTimeCalls) != 0 {
		t.Fatalf("expected 0 deleteByTime calls after Cancel, got %d", len(uc.deleteByTimeCalls))
	}

	// 4. Re-open 'p', cycle back with Shift+Tab, submit OK
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	classicModel = m.(*ClassicAppModel)
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyShiftTab}) // 0 -> 2 (Cancel)
	classicModel = m.(*ClassicAppModel)
	if classicModel.timeDeleteFocus != 2 {
		t.Errorf("expected focus 2 on Shift+Tab from 0, got %d", classicModel.timeDeleteFocus)
	}
	m, _ = classicModel.Update(tea.KeyMsg{Type: tea.KeyShiftTab}) // 2 -> 1 (OK)
	classicModel = m.(*ClassicAppModel)
	if classicModel.timeDeleteFocus != 1 {
		t.Errorf("expected focus 1 on Shift+Tab from 2, got %d", classicModel.timeDeleteFocus)
	}

	// Enter on OK
	m, cmd := classicModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	classicModel = m.(*ClassicAppModel)

	if len(uc.deleteByTimeCalls) != 1 {
		t.Fatalf("expected 1 DeleteMessagesByTime call, got %d", len(uc.deleteByTimeCalls))
	}
	if uc.deleteByTimeCalls[0].Queue != "TIME.Q" || uc.deleteByTimeCalls[0].OlderThan != "3d" {
		t.Errorf("unexpected time delete args: %+v", uc.deleteByTimeCalls[0])
	}
	if classicModel.currentState != classicStateMessageList {
		t.Errorf("expected return to message list, got %v", classicModel.currentState)
	}

	// Command should reload messages
	if cmd != nil {
		_ = executeTestCmd(m, cmd)
	}
}
