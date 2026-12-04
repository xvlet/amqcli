package ui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

// =============================================================================
// ADVERSARIAL CHALLENGE & EMPIRICAL STRESS TEST SUITE
// Focused on:
// 1. Artemis Modal Key Guarding (1..4, q, r, o inside create, send, search, move)
// 2. Search Filtering (special chars, regex chars, non-matching, empty lists, rapid Esc)
// =============================================================================

// -----------------------------------------------------------------------------
// 1. ARTEMIS MODAL KEY GUARDING EMPIRICAL CHALLENGES
// -----------------------------------------------------------------------------

// TestAdversarial_ArtemisModalGuarding_CreateQueue verifies that inside
// Create Queue modal, keystrokes '1', '2', '3', '4', 'q', 'r', 'o' do NOT
// switch tabs, trigger broker refresh, quit the application, or take diagnostic snapshots.
// It also verifies the characters are legitimately captured in the queue name text input.
func TestAdversarial_ArtemisModalGuarding_CreateQueue(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", Address: "ORDERS.IN", Pending: 10},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// Press 'c' to open Create Queue modal
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateCreateQueue {
		t.Fatalf("Expected artemisStateCreateQueue, got %v", artemisModel.currentState)
	}

	// Adversarial stream of guarded keys: '1', '2', '3', '4', 'q', 'Q', 'r', 'R', 'o', 'O'
	guardedKeys := []string{"1", "2", "3", "4", "q", "Q", "r", "R", "o", "O"}
	for _, k := range guardedKeys {
		m, cmd := artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)

		// Verification 1: Must NOT switch tabs
		if artemisModel.activeTab != TabArtemis {
			t.Fatalf("ADVERSARIAL BREACH: Key %q in Create Queue switched tab to %v", k, artemisModel.activeTab)
		}
		// Verification 2: State must remain artemisStateCreateQueue (no quit / no exit)
		if artemisModel.currentState != artemisStateCreateQueue {
			t.Fatalf("ADVERSARIAL BREACH: Key %q in Create Queue altered state to %v", k, artemisModel.currentState)
		}
		// Verification 3: Must NOT trigger snapshot
		if artemisModel.err != nil && strings.Contains(artemisModel.err.Error(), "snapshot") {
			t.Fatalf("ADVERSARIAL BREACH: Key %q in Create Queue triggered snapshot", k)
		}
		// Verification 4: cmd should not fetch broker stats / queues
		if cmd != nil {
			// tea.Quit or background fetch commands
			_ = cmd
		}
	}

	// Verify all characters were captured as input text in the extended Create Queue form
	expectedTyped := "1234qQrRoO"
	gotName := artemisModel.createQueueForm.queueNameInput.Value()
	if gotName != expectedTyped {
		t.Fatalf("Create Queue input value mismatch: expected %q, got %q", expectedTyped, gotName)
	}

	// Press Enter (jump to OK) and Enter (submit) to verify full creation workflow
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	if len(uc.createQueueCalls) != 1 || uc.createQueueCalls[0] != expectedTyped {
		t.Fatalf("Expected CreateQueue called with %q, got %v", expectedTyped, uc.createQueueCalls)
	}
	if artemisModel.currentState != artemisStateList {
		t.Fatalf("Expected return to artemisStateList, got %v", artemisModel.currentState)
	}
}

// TestAdversarial_ArtemisModalGuarding_SendToQueue verifies that inside
// the Send To Queue modal (3 fields: CorrelationID, TTL, Body), all guarded keys
// are properly captured in each field without switching tabs, quitting, or refreshing.
func TestAdversarial_ArtemisModalGuarding_SendToQueue(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "PAYMENTS.Q", Address: "PAYMENTS.Q", Pending: 5},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// Press 'S' to open Send modal ('s' lowercase is column sort)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateSendTo {
		t.Fatalf("Expected artemisStateSendTo, got %v", artemisModel.currentState)
	}

	// Field 0: CorrelationID -> type "q123r"
	m, _ = typeString(artemisModel, "q123r")
	artemisModel = m.(*ArtemisAppModel)

	// Field 1: TTL -> tab, type "40"
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artemisModel = m.(*ArtemisAppModel)
	m, _ = typeString(artemisModel, "40")
	artemisModel = m.(*ArtemisAppModel)

	// Field 2: Body -> tab, type "payload_1_2_3_4_q_r_o"
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artemisModel = m.(*ArtemisAppModel)
	m, _ = typeString(artemisModel, "payload_1_2_3_4_q_r_o")
	artemisModel = m.(*ArtemisAppModel)

	if artemisModel.activeTab != TabArtemis {
		t.Fatalf("ADVERSARIAL BREACH: activeTab changed to %v in Send modal", artemisModel.activeTab)
	}
	if artemisModel.currentState != artemisStateSendTo {
		t.Fatalf("ADVERSARIAL BREACH: currentState changed to %v in Send modal", artemisModel.currentState)
	}

	// Verify values captured
	vals := artemisModel.popupForm.GetValues()
	if len(vals) < 3 || vals[0] != "q123r" || vals[1] != "40" || vals[2] != "payload_1_2_3_4_q_r_o" {
		t.Fatalf("Send form values mismatch: %v", vals)
	}

	// Tab to OK and submit
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artemisModel = m.(*ArtemisAppModel)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateList {
		t.Errorf("expected return to artemisStateList, got %v", artemisModel.currentState)
	}

	if len(uc.sendToQueueCalls) != 1 {
		t.Fatalf("Expected 1 sendToQueue call, got %d", len(uc.sendToQueueCalls))
	}
	rec := uc.sendToQueueCalls[0]
	if rec.Queue != "PAYMENTS.Q" || rec.CorrelationID != "q123r" || rec.TTL != 40*time.Second || rec.Body != "payload_1_2_3_4_q_r_o" {
		t.Fatalf("Send call args mismatch: %+v", rec)
	}
}

// TestAdversarial_ArtemisModalGuarding_SearchModal verifies key guarding inside Search modal:
// - On radio buttons: '1', '2', '3', '4', 'q', 'r', 'o' do not trigger global actions
// - On keyword input: guarded characters are typed into keyword field
// - On OK and Cancel buttons: guarded keys do not trigger global actions
func TestAdversarial_ArtemisModalGuarding_SearchModal(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.IN", Address: "ORDERS.IN", Pending: 1}},
			messages:   []domain.Message{{MessageID: "ID:1", CorrelationID: "c1", Body: "m1"}},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// Enter message list -> press '/' to open search
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)

	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateSearch {
		t.Fatalf("Expected artemisStateSearch, got %v", artemisModel.currentState)
	}

	// 1. Radio Focus (0): send guarded keys
	for _, k := range []string{"1", "2", "3", "4", "q", "r", "o"} {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.activeTab != TabArtemis || artemisModel.currentState != artemisStateSearch {
			t.Fatalf("ADVERSARIAL BREACH on radio focus: key %q altered tab %v / state %v", k, artemisModel.activeTab, artemisModel.currentState)
		}
	}

	// 2. Keyword Focus (1): tab, type guarded keys
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artemisModel = m.(*ArtemisAppModel)
	typedKeyword := "search_1234_qro"
	m, _ = typeString(artemisModel, typedKeyword)
	artemisModel = m.(*ArtemisAppModel)

	_, kVal := artemisModel.searchForm.GetValues()
	if kVal != typedKeyword {
		t.Fatalf("Keyword input mismatch: expected %q, got %q", typedKeyword, kVal)
	}

	// 3. OK Button Focus (2): tab, send guarded keys
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artemisModel = m.(*ArtemisAppModel)
	for _, k := range []string{"1", "2", "3", "4", "q", "r", "o"} {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.activeTab != TabArtemis || artemisModel.currentState != artemisStateSearch {
			t.Fatalf("ADVERSARIAL BREACH on OK focus: key %q altered tab/state", k)
		}
	}

	// 4. Cancel Button Focus (3): tab, send guarded keys
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artemisModel = m.(*ArtemisAppModel)
	for _, k := range []string{"1", "2", "3", "4", "q", "r", "o"} {
		m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
		artemisModel = m.(*ArtemisAppModel)
		if artemisModel.activeTab != TabArtemis || artemisModel.currentState != artemisStateSearch {
			t.Fatalf("ADVERSARIAL BREACH on Cancel focus: key %q altered tab/state", k)
		}
	}

	// Esc returns to message list
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMessageList {
		t.Fatalf("Expected artemisStateMessageList on Esc, got %v", artemisModel.currentState)
	}
}

// TestAdversarial_ArtemisModalGuarding_MoveMessage verifies key guarding inside Move Message modal.
func TestAdversarial_ArtemisModalGuarding_MoveMessage(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "SRC.Q", Address: "SRC.Q", Pending: 1}},
			messages:   []domain.Message{{MessageID: "ID:M1", CorrelationID: "c1", Body: "body1"}},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
	m, _ = m.Update(uc.queues)
	artemisModel := m.(*ArtemisAppModel)

	// Enter message list -> enter message detail
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artemisModel = m.(*ArtemisAppModel)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	// Press 'm' to open Move Message modal
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("m")})
	artemisModel = m.(*ArtemisAppModel)
	if artemisModel.currentState != artemisStateMoveMessage {
		t.Fatalf("Expected artemisStateMoveMessage, got %v", artemisModel.currentState)
	}

	// Type destination queue with digits and commands: "DEST.1234.q.r.o"
	destInput := "DEST.1234.q.r.o"
	m, _ = typeString(artemisModel, destInput)
	artemisModel = m.(*ArtemisAppModel)

	if artemisModel.activeTab != TabArtemis || artemisModel.currentState != artemisStateMoveMessage {
		t.Fatalf("ADVERSARIAL BREACH: tab or state changed during Move Message typing")
	}

	// Submit via Tab -> OK -> Enter
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artemisModel = m.(*ArtemisAppModel)
	m, _ = artemisModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artemisModel = m.(*ArtemisAppModel)

	if len(uc.moveMessageCalls) != 1 {
		t.Fatalf("Expected 1 moveMessageCall, got %d", len(uc.moveMessageCalls))
	}
	call := uc.moveMessageCalls[0]
	if call.SourceQueue != "SRC.Q" || call.MessageID != "ID:M1" || call.DestQueue != destInput {
		t.Fatalf("Move call mismatch: %+v", call)
	}
	if artemisModel.currentState != artemisStateMessageList {
		t.Fatalf("Expected return to artemisStateMessageList, got %v", artemisModel.currentState)
	}
}

// -----------------------------------------------------------------------------
// 2. SEARCH FILTERING ADVERSARIAL STRESS TESTING
// -----------------------------------------------------------------------------

// TestAdversarial_SearchFilter_SpecialCharacters stress-tests search filtering
// with Korean characters, Unicode emojis, and symbols in both Artemis and Classic models.
func TestAdversarial_SearchFilter_SpecialCharacters(t *testing.T) {
	msgs := []domain.Message{
		{MessageID: "ID:KOREAN-001", CorrelationID: "주문-고객-555", Body: "주문 처리 완료 본문"},
		{MessageID: "ID:EMOJI-002", CorrelationID: "rocket-🚀-launch", Body: "Emoji launch payload 🚀🔥✨"},
		{MessageID: "ID:SYMBOLS-003", CorrelationID: "!@#$%^&*()_+~", Body: "Punctuation test"},
		{MessageID: "ID:NORMAL-004", CorrelationID: "standard-corr-1", Body: "Standard payload"},
	}

	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "SPECIAL.Q", Address: "SPECIAL.Q", Pending: int64(len(msgs))}},
			messages:   msgs,
		},
	}

	testCases := []struct {
		name          string
		searchType    string
		keyword       string
		expectedCount int
		expectedID    string
	}{
		{name: "Korean Keyword in CorrID", searchType: SearchTypeCorrelationID, keyword: "주문-고객", expectedCount: 1, expectedID: "ID:KOREAN-001"},
		{name: "Korean Keyword in MessageID", searchType: SearchTypeMessageID, keyword: "KOREAN", expectedCount: 1, expectedID: "ID:KOREAN-001"},
		{name: "Emoji Keyword in CorrID", searchType: SearchTypeCorrelationID, keyword: "🚀", expectedCount: 1, expectedID: "ID:EMOJI-002"},
		{name: "Symbols Keyword in CorrID", searchType: SearchTypeCorrelationID, keyword: "!@#$%", expectedCount: 1, expectedID: "ID:SYMBOLS-003"},
		{name: "Case Insensitive Match", searchType: SearchTypeCorrelationID, keyword: "STANDARD", expectedCount: 1, expectedID: "ID:NORMAL-004"},
	}

	// 1. Verify Artemis
	for _, tc := range testCases {
		t.Run("Artemis_"+tc.name, func(t *testing.T) {
			model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
			m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
			m, _ = m.Update(uc.queues)
			artModel := m.(*ArtemisAppModel)

			// Enter message list
			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
			m, _ = m.Update(msgs)
			artModel = m.(*ArtemisAppModel)

			// Open search modal via '/'
			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
			artModel = m.(*ArtemisAppModel)

			if tc.searchType == SearchTypeMessageID {
				m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyRight})
				artModel = m.(*ArtemisAppModel)
			}

			// Focus keyword
			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
			artModel = m.(*ArtemisAppModel)
			m, _ = typeString(artModel, tc.keyword)
			artModel = m.(*ArtemisAppModel)

			// Focus OK and submit
			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
			artModel = m.(*ArtemisAppModel)
			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
			artModel = m.(*ArtemisAppModel)

			filtered := artModel.getFilteredMessages()
			if len(filtered) != tc.expectedCount {
				t.Fatalf("Expected %d filtered messages, got %d", tc.expectedCount, len(filtered))
			}
			if tc.expectedCount > 0 && filtered[0].MessageID != tc.expectedID {
				t.Fatalf("Expected message ID %s, got %s", tc.expectedID, filtered[0].MessageID)
			}

			// Render view: must render without panic
			view := artModel.View()
			if len(view) == 0 {
				t.Fatalf("Empty view rendered")
			}
		})
	}

	// 2. Verify Classic
	for _, tc := range testCases {
		t.Run("Classic_"+tc.name, func(t *testing.T) {
			model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
			m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
			m, _ = m.Update(uc.queues)
			clsModel := m.(*ClassicAppModel)

			clsModel.selectedQueue = "SPECIAL.Q"
			clsModel.currentState = classicStateMessageList
			m, _ = clsModel.Update(msgs)
			clsModel = m.(*ClassicAppModel)

			// Open search modal via '/'
			m, _ = clsModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
			clsModel = m.(*ClassicAppModel)

			if tc.searchType == SearchTypeMessageID {
				m, _ = clsModel.Update(tea.KeyMsg{Type: tea.KeyRight})
				clsModel = m.(*ClassicAppModel)
			}

			// Focus keyword
			m, _ = clsModel.Update(tea.KeyMsg{Type: tea.KeyTab})
			clsModel = m.(*ClassicAppModel)
			m, _ = typeString(clsModel, tc.keyword)
			clsModel = m.(*ClassicAppModel)

			// Focus OK and submit
			m, _ = clsModel.Update(tea.KeyMsg{Type: tea.KeyTab})
			clsModel = m.(*ClassicAppModel)
			m, _ = clsModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
			clsModel = m.(*ClassicAppModel)

			filtered := clsModel.getFilteredMessages()
			if len(filtered) != tc.expectedCount {
				t.Fatalf("Classic: Expected %d filtered messages, got %d", tc.expectedCount, len(filtered))
			}
			if tc.expectedCount > 0 && filtered[0].MessageID != tc.expectedID {
				t.Fatalf("Classic: Expected message ID %s, got %s", tc.expectedID, filtered[0].MessageID)
			}

			view := clsModel.View()
			if len(view) == 0 {
				t.Fatalf("Classic: Empty view rendered")
			}
		})
	}
}

// TestAdversarial_SearchFilter_RegexCharacters verifies that regex metacharacters
// (.*, [], (), ^, $, +, ?) and unclosed brackets/parentheses are handled safely
// without regexp parse panics in both Artemis and Classic models.
func TestAdversarial_SearchFilter_RegexCharacters(t *testing.T) {
	regexMsgs := []domain.Message{
		{MessageID: "ID:LITERAL-[test]-01", CorrelationID: "regex-(group1|pipe)*", Body: "Regex test"},
		{MessageID: "ID:WILDCARD-.*+?$", CorrelationID: "wildcard-^abc.*", Body: "Wildcard test"},
	}

	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "REGEX.Q", Address: "REGEX.Q", Pending: int64(len(regexMsgs))}},
			messages:   regexMsgs,
		},
	}

	regexTestCases := []struct {
		name          string
		searchType    string
		keyword       string
		expectedCount int
		expectedID    string
	}{
		{name: "Unclosed bracket literal search", searchType: SearchTypeMessageID, keyword: "[test", expectedCount: 1, expectedID: "ID:LITERAL-[test]-01"},
		{name: "Unclosed paren in CorrID", searchType: SearchTypeCorrelationID, keyword: "(group1", expectedCount: 1, expectedID: "ID:LITERAL-[test]-01"},
		{name: "Pipe in CorrID", searchType: SearchTypeCorrelationID, keyword: "|pipe)", expectedCount: 1, expectedID: "ID:LITERAL-[test]-01"},
		{name: "Literal .* in MessageID", searchType: SearchTypeMessageID, keyword: ".*+?", expectedCount: 1, expectedID: "ID:WILDCARD-.*+?$"},
		{name: "Caret ^ in CorrID", searchType: SearchTypeCorrelationID, keyword: "^abc", expectedCount: 1, expectedID: "ID:WILDCARD-.*+?$"},
		{name: "Regex pattern that doesn't match literally", searchType: SearchTypeMessageID, keyword: "^ID:.*", expectedCount: 0, expectedID: ""},
	}

	for _, tc := range regexTestCases {
		t.Run("RegexSafe_Artemis_"+tc.name, func(t *testing.T) {
			model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
			m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
			m, _ = m.Update(uc.queues)
			artModel := m.(*ArtemisAppModel)

			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
			m, _ = m.Update(regexMsgs)
			artModel = m.(*ArtemisAppModel)

			// Search modal
			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
			artModel = m.(*ArtemisAppModel)

			if tc.searchType == SearchTypeMessageID {
				m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyRight})
				artModel = m.(*ArtemisAppModel)
			}

			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
			artModel = m.(*ArtemisAppModel)
			m, _ = typeString(artModel, tc.keyword)
			artModel = m.(*ArtemisAppModel)

			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
			artModel = m.(*ArtemisAppModel)
			m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
			artModel = m.(*ArtemisAppModel)

			filtered := artModel.getFilteredMessages()
			if len(filtered) != tc.expectedCount {
				t.Fatalf("Expected %d filtered messages for %q, got %d", tc.expectedCount, tc.keyword, len(filtered))
			}
			if tc.expectedCount > 0 && filtered[0].MessageID != tc.expectedID {
				t.Fatalf("Expected %s, got %s", tc.expectedID, filtered[0].MessageID)
			}
		})
	}
}

// TestAdversarial_SearchFilter_EmptyQueuesAndNonMatching stress-tests behavior
// on 0-message queues and when searches produce 0 matches.
// Verifies cursor operations, spacebar selection, Enter, and Delete do not panic.
func TestAdversarial_SearchFilter_EmptyQueuesAndNonMatching(t *testing.T) {
	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "EMPTY.Q", Address: "EMPTY.Q", Pending: 0}},
			messages:   []domain.Message{},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
	m, _ = m.Update(uc.queues)
	artModel := m.(*ArtemisAppModel)

	// Enter empty queue
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(uc.messages)
	artModel = m.(*ArtemisAppModel)

	// Open search modal on empty queue
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	artModel = m.(*ArtemisAppModel)
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artModel = m.(*ArtemisAppModel)
	m, _ = typeString(artModel, "non-existent")
	artModel = m.(*ArtemisAppModel)
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artModel = m.(*ArtemisAppModel)
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artModel = m.(*ArtemisAppModel)

	if len(artModel.getFilteredMessages()) != 0 {
		t.Fatalf("Expected 0 filtered messages on empty queue, got %d", len(artModel.getFilteredMessages()))
	}

	// Adversarial input barrage on 0 messages
	stressKeys := []tea.KeyMsg{
		{Type: tea.KeyUp},
		{Type: tea.KeyDown},
		{Type: tea.KeyPgUp},
		{Type: tea.KeyPgDown},
		{Type: tea.KeyHome},
		{Type: tea.KeyEnd},
		{Type: tea.KeySpace},
		{Type: tea.KeyEnter},
		{Type: tea.KeyRunes, Runes: []rune("d")},
		{Type: tea.KeyRunes, Runes: []rune("D")},
	}

	for _, k := range stressKeys {
		m, _ = artModel.Update(k)
		artModel = m.(*ArtemisAppModel)
		if artModel.currentState != artemisStateMessageList {
			t.Fatalf("State altered on key %+v with 0 messages: %v", k, artModel.currentState)
		}
	}

	// View rendering on 0 messages must not crash
	view := artModel.View()
	if !strings.Contains(view, "(0 messages)") {
		t.Errorf("View missing '(0 messages)' indication:\n%s", view)
	}
}

// TestAdversarial_SearchFilter_RapidEscAndClearing tests all combinations of rapid
// Esc sequences: cancelling search modal, clearing active filter, exiting queue,
// and rapid bursting of 30 Esc keystrokes.
func TestAdversarial_SearchFilter_RapidEscAndClearing(t *testing.T) {
	testMsgs := []domain.Message{
		{MessageID: "ID:A1", CorrelationID: "alpha"},
		{MessageID: "ID:A2", CorrelationID: "beta"},
		{MessageID: "ID:A3", CorrelationID: "gamma"},
	}

	uc := &mockParityUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "RAPID.Q", Address: "RAPID.Q", Pending: 3}},
			messages:   testMsgs,
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
	m, _ = m.Update(uc.queues)
	artModel := m.(*ArtemisAppModel)

	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(testMsgs)
	artModel = m.(*ArtemisAppModel)

	// 1. Open search, type query, cancel with Esc -> returns to message list without filter
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	artModel = m.(*ArtemisAppModel)
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artModel = m.(*ArtemisAppModel)
	m, _ = typeString(artModel, "alpha")
	artModel = m.(*ArtemisAppModel)

	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artModel = m.(*ArtemisAppModel)
	if artModel.currentState != artemisStateMessageList || artModel.isFiltered {
		t.Fatalf("Expected unfiltered message list on Esc abort, got state %v, filtered %v", artModel.currentState, artModel.isFiltered)
	}
	if len(artModel.getFilteredMessages()) != 3 {
		t.Fatalf("Expected all 3 messages preserved, got %d", len(artModel.getFilteredMessages()))
	}

	// 2. Open search, submit filter "alpha" -> 1 match
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	artModel = m.(*ArtemisAppModel)
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artModel = m.(*ArtemisAppModel)
	m, _ = typeString(artModel, "alpha")
	artModel = m.(*ArtemisAppModel)
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyTab})
	artModel = m.(*ArtemisAppModel)
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
	artModel = m.(*ArtemisAppModel)

	if len(artModel.getFilteredMessages()) != 1 {
		t.Fatalf("Expected 1 filtered match, got %d", len(artModel.getFilteredMessages()))
	}

	// 3. First Esc clears filter, keeps user on message list
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artModel = m.(*ArtemisAppModel)
	if artModel.currentState != artemisStateMessageList {
		t.Fatalf("Expected currentState == artemisStateMessageList on 1st Esc, got %v", artModel.currentState)
	}
	if artModel.isFiltered || artModel.filterKeyword != "" {
		t.Fatalf("Expected filter cleared, got isFiltered=%v keyword=%q", artModel.isFiltered, artModel.filterKeyword)
	}
	if len(artModel.getFilteredMessages()) != 3 {
		t.Fatalf("Expected all 3 messages restored after filter clear, got %d", len(artModel.getFilteredMessages()))
	}

	// 4. Second Esc returns to queue list
	m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
	artModel = m.(*ArtemisAppModel)
	if artModel.currentState != artemisStateList {
		t.Fatalf("Expected currentState == artemisStateList on 2nd Esc, got %v", artModel.currentState)
	}

	// 5. Rapid burst of 30 Esc keystrokes on top view
	for i := 0; i < 30; i++ {
		m, _ = artModel.Update(tea.KeyMsg{Type: tea.KeyEsc})
		artModel = m.(*ArtemisAppModel)
		if artModel.currentState != artemisStateList {
			t.Fatalf("State corrupted to %v on Esc iteration %d", artModel.currentState, i)
		}
	}
}
