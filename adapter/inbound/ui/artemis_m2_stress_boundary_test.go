package ui

import (
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

// TestStressBoundary_M2_ModalKeyIsolation tests that while confirmation modals are active,
// global navigation keys (1, 2, 3, 4, q, r) are strictly isolated and do not trigger side effects.
func TestStressBoundary_M2_ModalKeyIsolation(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.recalculateTableWidths()

	m.queues = []domain.Queue{
		{Name: "ISOLATION.QUEUE", Paused: false, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Enter Pause modal with 'P'
	up1, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	m1 := up1.(*ArtemisAppModel)
	if m1.currentState != artemisStateConfirmPauseResume {
		t.Fatalf("Expected artemisStateConfirmPauseResume, got %v", m1.currentState)
	}

	// Pressing '2', '3', '4' must NOT change activeTab
	for _, key := range []rune{'2', '3', '4', '1'} {
		upKey, _ := m1.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{key}})
		mKey := upKey.(*ArtemisAppModel)
		if mKey.currentState != artemisStateConfirmPauseResume {
			t.Errorf("Pressing %c broke out of modal into state %v", key, mKey.currentState)
		}
		if mKey.activeTab != TabArtemis {
			t.Errorf("Pressing %c changed activeTab to %v while modal active", key, mKey.activeTab)
		}
	}

	// Pressing 'q' must NOT quit while in modal
	upQ, cmdQ := m1.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'q'}})
	mQ := upQ.(*ArtemisAppModel)
	if mQ.currentState != artemisStateConfirmPauseResume {
		t.Errorf("Pressing 'q' broke out of modal into state %v", mQ.currentState)
	}
	_ = cmdQ

	// Pressing 'r' or 'R' must NOT trigger refresh or reset while in modal
	upR, _ := m1.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'r'}})
	mR := upR.(*ArtemisAppModel)
	if mR.currentState != artemisStateConfirmPauseResume {
		t.Errorf("Pressing 'r' broke out of modal into state %v", mR.currentState)
	}

	// Verify nothing was invoked during these keystrokes
	if uc.pausedQueues["ISOLATION.QUEUE"] || uc.resumedQueues["ISOLATION.QUEUE"] || uc.resetCounters["ISOLATION.QUEUE"] {
		t.Errorf("UseCase was unexpectedly invoked during isolated modal keystrokes")
	}

	// Cancel via Esc
	upEsc, _ := m1.Update(tea.KeyMsg{Type: tea.KeyEsc})
	mEsc := upEsc.(*ArtemisAppModel)
	if mEsc.currentState != artemisStateList {
		t.Errorf("Expected artemisStateList after Esc, got %v", mEsc.currentState)
	}
}

// TestStressBoundary_M2_ModalButtonNavigationCancel tests navigating between OK and Cancel
// using Tab, Shift+Tab, Left, Right in both M2 confirmation modals.
func TestStressBoundary_M2_ModalButtonNavigationCancel(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.width = 120
	m.height = 40
	m.queues = []domain.Queue{
		{Name: "NAV.QUEUE", Paused: false, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// 1. Pause modal: Press P -> Tab (focuses Cancel) -> Enter
	upP, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	mP := upP.(*ArtemisAppModel)

	// Tab to Cancel
	upTab, _ := mP.Update(tea.KeyMsg{Type: tea.KeyTab})
	mTab := upTab.(*ArtemisAppModel)

	// Enter on Cancel
	upCancel, _ := mTab.Update(tea.KeyMsg{Type: tea.KeyEnter})
	mCancel := upCancel.(*ArtemisAppModel)

	if mCancel.currentState != artemisStateList {
		t.Errorf("Expected return to artemisStateList after Cancel, got %v", mCancel.currentState)
	}
	if uc.pausedQueues["NAV.QUEUE"] {
		t.Errorf("PauseQueue was invoked despite pressing Cancel")
	}

	// 2. Reset Counter modal: Press R -> Right (focuses Cancel) -> Enter
	upR, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'R'}})
	mR := upR.(*ArtemisAppModel)
	if mR.currentState != artemisStateConfirmResetCounter {
		t.Fatalf("Expected artemisStateConfirmResetCounter, got %v", mR.currentState)
	}

	// Right arrow to Cancel
	upRight, _ := mR.Update(tea.KeyMsg{Type: tea.KeyRight})
	mRight := upRight.(*ArtemisAppModel)

	// Enter on Cancel
	upRCancel, _ := mRight.Update(tea.KeyMsg{Type: tea.KeyEnter})
	mRCancel := upRCancel.(*ArtemisAppModel)

	if mRCancel.currentState != artemisStateList {
		t.Errorf("Expected return to artemisStateList after Cancel, got %v", mRCancel.currentState)
	}
	if uc.resetCounters["NAV.QUEUE"] {
		t.Errorf("ResetQueueMessageCounter was invoked despite pressing Cancel")
	}
}

// TestStressBoundary_M2_EmptyQueuesAndOutOfBounds tests safety when queues are empty or cursor is invalid.
func TestStressBoundary_M2_EmptyQueuesAndOutOfBounds(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.queues = []domain.Queue{}
	m.queueTable.SetRows([]table.Row{})

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("PANIC on empty queues: %v", r)
		}
	}()

	// Press 'P' with empty queues
	upP, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	mP := upP.(*ArtemisAppModel)
	if mP.currentState != artemisStateList {
		t.Errorf("Should remain in artemisStateList on P with empty queues, got %v", mP.currentState)
	}

	// Press 'R' with empty queues
	upR, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'R'}})
	mR := upR.(*ArtemisAppModel)
	if mR.currentState != artemisStateList {
		t.Errorf("Should remain in artemisStateList on R with empty queues, got %v", mR.currentState)
	}
}

// TestStressBoundary_M2_AsyncMessagesWhileInModal tests that incoming background ticks
// (e.g. queue list updates, window resizing) do not corrupt modal state.
func TestStressBoundary_M2_AsyncMessagesWhileInModal(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.queues = []domain.Queue{
		{Name: "TICK.QUEUE", Paused: false, RoutingType: "ANYCAST"},
	}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	// Enter Pause modal
	upP, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	mP := upP.(*ArtemisAppModel)
	if mP.currentState != artemisStateConfirmPauseResume {
		t.Fatalf("Expected artemisStateConfirmPauseResume, got %v", mP.currentState)
	}

	// Async queue message arrives
	asyncQueues := []domain.Queue{
		{Name: "TICK.QUEUE", Paused: true, RoutingType: "ANYCAST"},
		{Name: "NEW.QUEUE", Paused: false, RoutingType: "ANYCAST"},
	}
	upAsync, _ := mP.Update(asyncQueues)
	mAsync := upAsync.(*ArtemisAppModel)

	if mAsync.currentState != artemisStateConfirmPauseResume {
		t.Errorf("Async queue update disrupted modal state, got %v", mAsync.currentState)
	}

	// Async WindowSizeMsg arrives with narrow width
	upResize, _ := mAsync.Update(tea.WindowSizeMsg{Width: 40, Height: 20})
	mResize := upResize.(*ArtemisAppModel)

	if mResize.currentState != artemisStateConfirmPauseResume {
		t.Errorf("WindowSizeMsg disrupted modal state, got %v", mResize.currentState)
	}

	// Verify View() renders without panic
	rendered := mResize.View()
	if !strings.Contains(rendered, "Pause queue TICK.QUEUE?") {
		t.Errorf("Expected modal prompt in rendered view, got:\n%s", rendered)
	}
}

// TestStressBoundary_M2_PrefixCollisionAdversarial tests queue naming boundary
// when a queue name itself starts with "[PAUSED] ".
func TestStressBoundary_M2_PrefixCollisionAdversarial(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	// Queue literally named "[PAUSED] test"
	adversarialQueue := domain.Queue{
		Name:        "[PAUSED] test",
		Paused:      false,
		RoutingType: "ANYCAST",
	}
	m.queues = []domain.Queue{adversarialQueue}
	rows := m.buildQueueRows(m.queues)
	m.queueTable.SetRows(rows)
	m.queueTable.SetCursor(0)

	// When selected in table:
	row := m.queueTable.SelectedRow()
	// row[0] is "[PAUSED] test"
	// strings.TrimPrefix(row[0], "[PAUSED] ") yields "test"
	trimmed := strings.TrimPrefix(row[0], "[PAUSED] ")
	if trimmed != "test" {
		t.Errorf("Expected trimmed name 'test', got %q", trimmed)
	}

	// Document edge case: When an UNPAUSED queue has literal name "[PAUSED] <foo>",
	// the row display is indistinguishable from a paused queue named "<foo>",
	// and row selection TrimPrefix strips the literal prefix.
	t.Logf("ADVERSARIAL BOUNDARY FINDING: Queue with literal name %q when unpaused trims to %q on selection.", adversarialQueue.Name, trimmed)
}

// TestStressBoundary_M2_ModalRendering_ExtremeWidths tests modal rendering across extreme widths.
func TestStressBoundary_M2_ModalRendering_ExtremeWidths(t *testing.T) {
	uc := newMockM2UseCase()
	m := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m.queues = []domain.Queue{{Name: "DISPLAY.QUEUE", Paused: false}}
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.queueTable.SetCursor(0)

	upP, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
	mP := upP.(*ArtemisAppModel)

	widths := []int{0, 5, 10, 20, 80, 160, 300}
	for _, w := range widths {
		mP.width = w
		mP.height = 30
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("PANIC on modal rendering at width %d: %v", w, r)
				}
			}()
			_ = mP.View()
		}()
	}
}
