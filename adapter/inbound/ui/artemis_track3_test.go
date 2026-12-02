package ui

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type mockTrack3UseCase struct {
	mockAdaptiveE2EUseCase
	mu sync.Mutex

	browseSelectors []string
	browseLimits    []int
	browseFn        func(name string, limit int, selector string) ([]domain.Message, error)

	deleteErrByID map[string]error
	deletedIDs    []string
	retriedIDs    []string
	retryErr      error

	timeDeleteCalls []struct{ queue, olderThan string }
	timeDeleteErr   error

	sentQueueCalls []struct {
		queue string
		ttl   time.Duration
		body  string
	}
	sentTopicCalls []struct {
		topic string
		ttl   time.Duration
		body  string
	}

	// Snapshot live data & injected errors
	liveJVM       domain.JVMStats
	liveJVMErr    error
	liveStats     domain.BrokerStats
	liveStatsErr  error
	liveStatus    domain.BrokerStatus
	liveStatusErr error
	liveAcceptors []domain.Acceptor
	liveAccErr    error
	liveSessions  []domain.Session
	liveSessErr   error
	liveConsumers []domain.Consumer
	liveConsErr   error
	liveProducers []domain.Producer
	liveProdErr   error
	liveTopo      []domain.TopologyResource
	liveTopoErr   error
	liveQD        *domain.QueueDetail
	liveQDErr     error
}

func (m *mockTrack3UseCase) BrowseQueueWithPagination(name string, limit int, selector string) ([]domain.Message, error) {
	m.mu.Lock()
	m.browseLimits = append(m.browseLimits, limit)
	m.browseSelectors = append(m.browseSelectors, selector)
	fn := m.browseFn
	msgs := append([]domain.Message(nil), m.messages...)
	m.mu.Unlock()
	if fn != nil {
		return fn(name, limit, selector)
	}
	if limit > 0 && len(msgs) > limit {
		return msgs[:limit], nil
	}
	return msgs, nil
}

func (m *mockTrack3UseCase) DeleteMessage(queueName, messageID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err, ok := m.deleteErrByID[messageID]; ok && err != nil {
		return err
	}
	m.deletedIDs = append(m.deletedIDs, messageID)
	remaining := m.messages[:0]
	for _, msg := range m.messages {
		if msg.MessageID != messageID {
			remaining = append(remaining, msg)
		}
	}
	m.messages = remaining
	return nil
}

func (m *mockTrack3UseCase) RetryMessage(queueName, messageID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.retryErr != nil {
		return m.retryErr
	}
	m.retriedIDs = append(m.retriedIDs, messageID)
	return nil
}

func (m *mockTrack3UseCase) DeleteMessagesByTime(queueName string, olderThanStr string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.timeDeleteCalls = append(m.timeDeleteCalls, struct{ queue, olderThan string }{queueName, olderThanStr})
	return m.timeDeleteErr
}

func (m *mockTrack3UseCase) SendToQueue(queueName, corrID string, ttl time.Duration, body string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sentQueueCalls = append(m.sentQueueCalls, struct {
		queue string
		ttl   time.Duration
		body  string
	}{queueName, ttl, body})
	return nil
}

func (m *mockTrack3UseCase) SendToTopic(topicName, corrID string, ttl time.Duration, body string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sentTopicCalls = append(m.sentTopicCalls, struct {
		topic string
		ttl   time.Duration
		body  string
	}{topicName, ttl, body})
	return nil
}

func (m *mockTrack3UseCase) GetJVMStats() (domain.JVMStats, error) {
	return m.liveJVM, m.liveJVMErr
}

func (m *mockTrack3UseCase) GetBrokerStats() (domain.BrokerStats, error) {
	return m.liveStats, m.liveStatsErr
}

func (m *mockTrack3UseCase) GetBrokerStatus() (domain.BrokerStatus, error) {
	return m.liveStatus, m.liveStatusErr
}

func (m *mockTrack3UseCase) GetAcceptors() ([]domain.Acceptor, error) {
	return m.liveAcceptors, m.liveAccErr
}

func (m *mockTrack3UseCase) GetSessions() ([]domain.Session, error) {
	return m.liveSessions, m.liveSessErr
}

func (m *mockTrack3UseCase) GetSessionsByConnection(connID string) ([]domain.Session, error) {
	return m.liveSessions, m.liveSessErr
}

func (m *mockTrack3UseCase) GetAllConsumers() ([]domain.Consumer, error) {
	return m.liveConsumers, m.liveConsErr
}

func (m *mockTrack3UseCase) GetAllProducers() ([]domain.Producer, error) {
	return m.liveProducers, m.liveProdErr
}

func (m *mockTrack3UseCase) GetTopologyResources() ([]domain.TopologyResource, error) {
	if m.liveTopoErr != nil {
		return nil, m.liveTopoErr
	}
	return m.liveTopo, nil
}

func (m *mockTrack3UseCase) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	if m.liveQDErr != nil {
		return nil, m.liveQDErr
	}
	if m.liveQD != nil {
		return m.liveQD, nil
	}
	return &domain.QueueDetail{Name: name}, nil
}

func TestTrack3_AsyncClosuresRaceFree(t *testing.T) {
	uc := &mockTrack3UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "Q1", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "M1", Body: "body-1"},
				{MessageID: "M2", Body: "body-2"},
			},
		},
		liveSessions: []domain.Session{{ID: "s-1", ConnectionID: "c-1"}},
	}

	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	app.selectedQueue = "Q1"
	app.selectedConnectionID = "c-1"
	app.currentState = artemisStateMessageDetail
	msgCopy := uc.messages[0]
	app.selectedMessage = &msgCopy

	// Trigger delete and retry from detail view -> MUST NOT mutate model state inside cmd goroutine!
	_, delCmd := app.handleMessageDetailKey(tea.KeyMsg{}, "d")
	_, retryCmd := app.handleMessageDetailKey(tea.KeyMsg{}, "r")
	fetchMsgCmd := app.fetchMessages()
	fetchSessCmd := app.fetchSessions()

	app.selectedMessages = map[string]bool{"M1": true, "M2": true}
	app.confirmFocus = 0
	_, multiDelCmd := app.updateConfirmMultiDelete(tea.KeyMsg{Type: tea.KeyEnter})

	// Run all closures concurrently while mutating model fields on main goroutine (verified by -race).
	var wg sync.WaitGroup
	results := make(chan tea.Msg, 5)
	for _, cmd := range []tea.Cmd{delCmd, retryCmd, fetchMsgCmd, fetchSessCmd, multiDelCmd} {
		cmd := cmd
		wg.Add(1)
		go func() {
			defer wg.Done()
			if cmd != nil {
				results <- cmd()
			}
		}()
	}

	// Mutate model fields concurrently to catch any unsnapshotted m.* access under -race.
	app.selectedQueue = "Q2"
	app.selectedConnectionID = "c-2"
	app.currentState = artemisStateMessageDetail
	app.selectedMessage = &msgCopy

	wg.Wait()
	close(results)

	// Verify model was NOT mutated by delCmd/retryCmd before Update() runs.
	if app.currentState != artemisStateMessageDetail || app.selectedMessage == nil {
		t.Fatalf("cmd goroutine illegally mutated model state directly: state=%v selectedMsg=%v", app.currentState, app.selectedMessage)
	}

	// Now apply an artemisMsgActionDoneMsg synchronously in Update().
	app.selectedQueue = "Q1"
	m, _ := app.Update(artemisMsgActionDoneMsg{
		queue:        "Q1",
		returnToList: true,
		notice:       "message 'M1' deleted",
		msgs:         []domain.Message{{MessageID: "M2"}},
		hasMsgs:      true,
	})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateMessageList || app.selectedMessage != nil {
		t.Errorf("expected synchronous transition to MessageList & nil selectedMessage, got state=%v msg=%v", app.currentState, app.selectedMessage)
	}
}

func TestTrack3_MessageListManualRefresh(t *testing.T) {
	uc := &mockTrack3UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.Q", Pending: 1}},
			messages:   []domain.Message{{MessageID: "ID:REFRESH-1", Body: "hello"}},
		},
	}
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	app.selectedQueue = "ORDERS.Q"
	app.currentState = artemisStateMessageList

	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("r")})
	if cmd == nil {
		t.Fatalf("expected non-nil refresh cmd on 'r' in artemisStateMessageList")
	}
	m = executeTestCmd(m, cmd)
	app = m.(*ArtemisAppModel)
	if len(app.messages) != 1 || app.messages[0].MessageID != "ID:REFRESH-1" {
		t.Errorf("expected refreshed message ID:REFRESH-1, got %+v", app.messages)
	}
}

func TestTrack3_PopupReturnStatesAndPartialMultiDelete(t *testing.T) {
	uc := &mockTrack3UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.Q", Pending: 2}},
			messages: []domain.Message{
				{MessageID: "M1", Body: "b1"},
				{MessageID: "M2", Body: "b2"},
			},
		},
		deleteErrByID: map[string]error{"M2": errors.New("message locked by consumer")},
	}
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	app.hasConnected = true
	app.selectedQueue = "ORDERS.Q"
	app.currentState = artemisStateMessageList
	app.messages = append([]domain.Message(nil), uc.messages...)
	app.updateMessageTableRows()
	app.msgTable.SetCursor(0)

	// 1. Move from MessageList -> Esc cancels back to MessageList (not MessageDetail!)
	m, _ := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("m")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateMoveMessage {
		t.Fatalf("expected artemisStateMoveMessage, got %v", app.currentState)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateMessageList {
		t.Errorf("expected Cancel from Move(opened from List) to return to MessageList, got %v", app.currentState)
	}

	// 2. MoveAll & RetryAll from MessageList -> Cancel returns to MessageList
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("M")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateMessageList {
		t.Errorf("expected Cancel from MoveAll(List) to return to MessageList, got %v", app.currentState)
	}

	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("Y")})
	app = m.(*ArtemisAppModel)
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateMessageList {
		t.Errorf("expected Submit from RetryAll(List) to return to MessageList, got %v", app.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(m, cmd)
		app = m.(*ArtemisAppModel)
	}

	// 3. Partial multi-delete failure: refreshes list (M1 gone, M2 stays) AND stays Connected!
	app.selectedMessages = map[string]bool{"M1": true, "M2": true}
	app.confirmFocus = 0
	app.currentState = artemisStateConfirmMultiDelete
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if cmd == nil {
		t.Fatalf("expected multi-delete cmd")
	}
	m = executeTestCmd(m, cmd)
	app = m.(*ArtemisAppModel)
	if app.err == nil || !strings.Contains(app.err.Error(), "failed to delete 1 of 2") {
		t.Errorf("expected partial delete error, got %v", app.err)
	}
	if app.isDisconnected() {
		t.Errorf("partial multi-delete action error must NOT mark broker Disconnected")
	}
	if len(app.messages) != 1 || app.messages[0].MessageID != "M2" {
		t.Errorf("expected refreshed list containing only M2, got %+v", app.messages)
	}
}

func TestTrack3_TopicDetailTickDoesNotStall(t *testing.T) {
	uc := &mockTrack3UseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	app.currentState = artemisStateTopicDetail
	app.selectedTopicDetail = nil
	app.isFetching = false

	m, _ := app.Update(tickMsg(time.Now()))
	app = m.(*ArtemisAppModel)
	if app.isFetching {
		t.Fatalf("expected isFetching=false when TopicDetail is nil on tickMsg so polling never stalls")
	}
}

func TestTrack3_ActionErrVsFetchErrDisconnectStatus(t *testing.T) {
	uc := &mockTrack3UseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app = m.(*ArtemisAppModel)
	app.markConnected()

	// Arbitrary user action failure must NOT show Disconnected
	m, _ = app.Update(artemisActionErrMsg{err: errors.New("AMQ229017: Queue already exists")})
	app = m.(*ArtemisAppModel)
	view := stripANSI(app.View())
	if strings.Contains(view, "Disconnected") {
		t.Errorf("action error must NOT render Disconnected banner:\n%s", view)
	}
	if !strings.Contains(view, "AMQ229017: Queue already exists") {
		t.Errorf("expected action error in footer:\n%s", view)
	}

	// Real fetch connection failure MUST show Disconnected
	m, _ = app.Update(artemisFetchErrMsg{err: errors.New("dial tcp 127.0.0.1:8161: connection refused")})
	app = m.(*ArtemisAppModel)
	view = stripANSI(app.View())
	if !strings.Contains(view, "Disconnected") {
		t.Errorf("fetch connection error should render Disconnected banner:\n%s", view)
	}
}

func TestTrack3_StaleResponseGuards(t *testing.T) {
	uc := &mockTrack3UseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	// Stale messages
	app.selectedQueue = "NEW.Q"
	app.messages = []domain.Message{{MessageID: "NEW-1"}}
	m, _ := app.Update(artemisMessagesMsg{queue: "OLD.Q", msgs: []domain.Message{{MessageID: "OLD-1"}}})
	app = m.(*ArtemisAppModel)
	if len(app.messages) != 1 || app.messages[0].MessageID != "NEW-1" {
		t.Errorf("stale artemisMessagesMsg overwrote messages: %+v", app.messages)
	}

	// Stale queue detail
	app.selectedQueueDetail = &domain.QueueDetail{Name: "NEW.Q", QueueSize: 9}
	m, _ = app.Update(artemisQueueDetailMsg{queue: "OLD.Q", detail: &domain.QueueDetail{Name: "OLD.Q", QueueSize: 99}})
	app = m.(*ArtemisAppModel)
	if app.selectedQueueDetail.Name != "NEW.Q" {
		t.Errorf("stale artemisQueueDetailMsg overwrote queue detail: %+v", app.selectedQueueDetail)
	}

	// Stale topic detail
	app.selectedTopic = "NEW.T"
	app.selectedTopicDetail = &domain.TopicDetail{Name: "NEW.T"}
	m, _ = app.Update(artemisTopicDetailMsg{topic: "OLD.T", detail: &domain.TopicDetail{Name: "OLD.T"}})
	app = m.(*ArtemisAppModel)
	if app.selectedTopicDetail.Name != "NEW.T" {
		t.Errorf("stale artemisTopicDetailMsg overwrote topic detail: %+v", app.selectedTopicDetail)
	}

	// Stale sessions
	app.currentState = artemisStateSessions
	app.selectedConnectionID = "conn-new"
	app.sessions = []domain.Session{{ID: "s-new", ConnectionID: "conn-new"}}
	m, _ = app.Update(artemisSessionsMsg{connectionID: "conn-old", sessions: []domain.Session{{ID: "s-old", ConnectionID: "conn-old"}}})
	app = m.(*ArtemisAppModel)
	if len(app.sessions) != 1 || app.sessions[0].ID != "s-new" {
		t.Errorf("stale artemisSessionsMsg overwrote sessions: %+v", app.sessions)
	}
}

func TestTrack3_DeterministicProps_SendTopicGuard_StrictTTL(t *testing.T) {
	uc := &mockTrack3UseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app = m.(*ArtemisAppModel)

	// 1. Deterministic property sort in MessageDetail
	app.selectedQueue = "Q1"
	app.currentState = artemisStateMessageDetail
	app.selectedMessage = &domain.Message{
		MessageID: "M1",
		Properties: map[string]string{
			"zeta":  "3",
			"alpha": "1",
			"mid":   "2",
		},
		Body: "payload",
	}
	first := stripANSI(app.View())
	idxA := strings.Index(first, "alpha: 1")
	idxM := strings.Index(first, "mid: 2")
	idxZ := strings.Index(first, "zeta: 3")
	if idxA < 0 || idxM < 0 || idxZ < 0 || idxA >= idxM || idxM >= idxZ {
		t.Errorf("properties not sorted deterministically (alpha=%d mid=%d zeta=%d):\n%s", idxA, idxM, idxZ, first)
	}
	for i := 0; i < 10; i++ {
		if stripANSI(app.View()) != first {
			t.Fatalf("non-deterministic render detected on iteration %d", i)
		}
	}

	// 2. Send Topic guard when topics empty
	app.currentState = artemisStateTopics
	app.topics = nil
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopics || app.err == nil {
		t.Errorf("expected empty topics guard to keep artemisStateTopics with error, got state=%v err=%v", app.currentState, app.err)
	}

	// 3. Send Topic snapshots target even if topics list changes before submit
	app.topics = []domain.Topic{{Name: "TOPIC.ALPHA"}, {Name: "TOPIC.BETA"}}
	app.refreshFilteredSortedTable(artemisStateTopics)
	app.topicTable.SetCursor(0)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateSendToTopic || app.sendTopicTarget != "TOPIC.ALPHA" {
		t.Fatalf("expected snapshotted sendTopicTarget=TOPIC.ALPHA, got state=%v target=%q", app.currentState, app.sendTopicTarget)
	}
	// Background refresh reverses topics order
	app.topics = []domain.Topic{{Name: "TOPIC.BETA"}, {Name: "TOPIC.ALPHA"}}
	app.refreshFilteredSortedTable(artemisStateTopics)

	// Invalid negative TTL rejected while keeping popup open
	m, _ = app.handleTopicPopupSubmit([]string{"corr-1", "-5", "hello"})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateSendToTopic || app.err == nil || !strings.Contains(app.err.Error(), "invalid TTL") {
		t.Errorf("expected negative TTL rejected in SendToTopic, got state=%v err=%v", app.currentState, app.err)
	}
	// Valid TTL submits to snapshotted TOPIC.ALPHA
	m, _ = app.handleTopicPopupSubmit([]string{"corr-1", "15", "hello"})
	app = m.(*ArtemisAppModel)
	if len(uc.sentTopicCalls) != 1 || uc.sentTopicCalls[0].topic != "TOPIC.ALPHA" || uc.sentTopicCalls[0].ttl != 15*time.Second {
		t.Errorf("unexpected sentTopicCalls: %+v", uc.sentTopicCalls)
	}

	// 4. Send Queue strict TTL validation
	app.selectedQueue = "Q1"
	app.currentState = artemisStateSendTo
	m, _ = app.handleQueuePopupSubmit([]string{"corr-q", "not-a-number", "payload"})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateSendTo || app.err == nil || !strings.Contains(app.err.Error(), "invalid TTL") {
		t.Errorf("expected unparseable TTL rejected in SendToQueue, got state=%v err=%v", app.currentState, app.err)
	}
}

func TestTrack3_MessageListInfiniteScrollAndServerSelector(t *testing.T) {
	allMsgs := make([]domain.Message, 25)
	for i := range allMsgs {
		allMsgs[i] = domain.Message{
			MessageID:     fmt.Sprintf("ID:M-%02d", i+1),
			CorrelationID: fmt.Sprintf("CORR-%02d", i+1),
			Body:          fmt.Sprintf("body-%d", i+1),
		}
	}
	uc := &mockTrack3UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.Q", Pending: 25}},
			messages:   allMsgs,
		},
	}

	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false, 10)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 140, Height: 30})
	m, _ = m.Update(uc.queues)
	app = m.(*ArtemisAppModel)

	// Enter queue -> fetches initial 10 messages
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m = executeTestCmd(m, cmd)
	app = m.(*ArtemisAppModel)
	if len(app.messages) != 10 {
		t.Fatalf("expected 10 initial messages, got %d", len(app.messages))
	}
	view := stripANSI(app.View())
	if !strings.Contains(view, "(10 / 25 pending)") {
		t.Errorf("expected pending total '(10 / 25 pending)' in header:\n%s", view)
	}

	// Scroll near bottom -> triggers fetchMoreMessages (limit=20)
	app.msgTable.SetCursor(8)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyDown})
	if cmd == nil {
		t.Fatalf("expected fetchMoreMessages cmd near bottom of table")
	}
	m = executeTestCmd(m, cmd)
	app = m.(*ArtemisAppModel)
	if len(app.messages) != 20 {
		t.Errorf("expected 20 messages after infinite scroll load, got %d", len(app.messages))
	}

	// Server-side selector builder escaping & Search submission
	sel := buildArtemisBrowseSelector(true, SearchTypeCorrelationID, "O'Brien")
	if sel != "JMSCorrelationID LIKE '%O''Brien%'" {
		t.Errorf("unexpected CorrelationID selector: %q", sel)
	}
	selID := buildArtemisBrowseSelector(true, SearchTypeMessageID, "ID:M-05")
	if selID != "JMSMessageID LIKE '%ID:M-05%'" {
		t.Errorf("unexpected MessageID selector: %q", selID)
	}
	app.isFiltered = true
	app.filterType = SearchTypeMessageID
	app.filterKeyword = "ID:M-05"
	_ = app.fetchMessages()()
	if got := uc.browseSelectors[len(uc.browseSelectors)-1]; got != "JMSMessageID LIKE '%ID:M-05%'" {
		t.Errorf("expected BrowseQueueWithPagination to receive server selector, got %q", got)
	}
}

func TestTrack3_TimeDeletePopup(t *testing.T) {
	uc := &mockTrack3UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.Q", Pending: 3}},
		},
	}

	// Read-only guard
	ro := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "prod", true)
	ro.selectedQueue = "ORDERS.Q"
	ro.currentState = artemisStateMessageList
	m, _ := ro.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("P")})
	ro = m.(*ArtemisAppModel)
	if ro.currentState != artemisStateMessageList || ro.err == nil {
		t.Errorf("read-only mode must block TimeDelete popup")
	}

	// Writable mode: open, type 12h, confirm
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	app.selectedQueue = "ORDERS.Q"
	app.currentState = artemisStateMessageList
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("P")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTimeDeletePopup {
		t.Fatalf("expected artemisStateTimeDeletePopup on 'P', got %v", app.currentState)
	}
	if !strings.Contains(stripANSI(app.View()), "Delete By Time") {
		t.Errorf("expected Delete By Time modal in view")
	}
	// Clear "30" and type "12", unit "h", Enter to focus OK, Enter to submit
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("1")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("h")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter}) // move focus to OK
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter}) // submit
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateMessageList {
		t.Errorf("expected return to artemisStateMessageList, got %v", app.currentState)
	}
	if len(uc.timeDeleteCalls) != 1 || uc.timeDeleteCalls[0].queue != "ORDERS.Q" || uc.timeDeleteCalls[0].olderThan != "12h" {
		t.Errorf("unexpected DeleteMessagesByTime calls: %+v", uc.timeDeleteCalls)
	}
}

func TestTrack3_LiveArtemisSnapshots_FullQueueAndTab2Target(t *testing.T) {
	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	started := true
	uc := &mockTrack3UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS/IN", Address: "ORDERS/IN", RoutingType: "ANYCAST", Pending: 5}},
			addresses:  []domain.Address{{Name: "ORDERS.ADDR", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1}},
			topics:     []domain.Topic{{Name: "NEWS.TOPIC", ConsumerCount: 2}},
			connections: []domain.Connection{
				{Name: "conn-1", ClientID: "cli-1", Protocol: "CORE", SessionCount: 1},
			},
			messages: []domain.Message{
				{MessageID: "ID:SNAP-1", CorrelationID: "CORR-1", Priority: 4},
			},
		},
		liveJVM:       domain.JVMStats{HeapMemoryUsed: 100 << 20, HeapMemoryMax: 512 << 20, ThreadCount: 42, Arch: "amd64", AvailableProcessors: 8},
		liveStats:     domain.BrokerStats{BrokerName: "artemis-01", NodeID: "node-1", Active: true, Uptime: "2 days", TotalMessageCount: 50},
		liveStatus:    domain.BrokerStatus{Version: "2.39.0", Started: true, HAPolicy: "LIVE_ONLY", AddressMemoryUsagePercent: 12},
		liveAcceptors: []domain.Acceptor{{Name: "artemis", Started: true, FactoryClassName: "NettyAcceptorFactory"}},
		liveSessions:  []domain.Session{{ID: "sess-1", ConnectionID: "conn-1", User: "admin"}},
		liveConsumers: []domain.Consumer{{ConsumerID: "cons-1", DestinationName: "ORDERS/IN", SessionID: "sess-1"}},
		liveProducers: []domain.Producer{{ProducerID: "prod-1", DestinationName: "ORDERS/IN", SentCount: 10}},
		liveTopo:      []domain.TopologyResource{{Kind: "Divert", Name: "div-1", Started: &started, Address: "A", ForwardingAddress: "B"}},
		liveTopoErr:   errors.New("topology access denied"),
		liveQD: &domain.QueueDetail{
			Name:        "ORDERS/IN",
			Address:     "ORDERS/IN",
			RoutingType: "ANYCAST",
			QueueSize:   5,
			Consumers:   []domain.Consumer{{ConsumerID: "c-live", ClientID: "client-live"}},
			Producers:   []domain.Producer{{ProducerID: "p-live", ClientID: "prod-client"}},
		},
	}

	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:8161", "DEV", false)
	app.queues = uc.queues
	app.addresses = uc.addresses
	app.hasConnected = true

	// 1. Full snapshot via 'W' from [1] Artemis Queues view
	_, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("W")})
	if cmd == nil {
		t.Fatalf("expected snapshot cmd on 'W'")
	}
	res, ok := cmd().(snapshotSavedMsg)
	if !ok || res.err != nil {
		t.Fatalf("full snapshot failed: ok=%v res=%+v", ok, res)
	}
	data, err := os.ReadFile(filepath.Join(tmpDir, res.filename))
	if err != nil {
		t.Fatalf("read full snapshot: %v", err)
	}
	body := string(data)
	for _, want := range []string{
		"[ 1. JVM Health ]",
		"[ 2. Broker Status & Global Metrics ]",
		"[ 3. Acceptors (1 total) ]",
		"[ 4. Queues (1 total) ]",
		"[ 5. Addresses (1 total) ]",
		"[ 6. Topics (1 total) ]",
		"[ 7. Connections (1 total) ]",
		"[ 8. Sessions (1 total) ]",
		"[ 9. Consumers (1 total) ]",
		"[ 10. Producers (1 total) ]",
		"[ 11. Topology Resources (0 total) ]",
		"(unavailable: topology access denied)",
		"artemis-01",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("full snapshot missing %q", want)
		}
	}

	// 2. Queue snapshot via 'o' inside artemisStateQueueInfo (sanitized filename + live queue detail + top 20 preview)
	app.selectedQueue = "ORDERS/IN"
	app.currentState = artemisStateQueueInfo
	_, qCmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("o")})
	qRes, ok := qCmd().(snapshotSavedMsg)
	if !ok || qRes.err != nil {
		t.Fatalf("queue snapshot failed: ok=%v res=%+v", ok, qRes)
	}
	if !strings.HasPrefix(qRes.filename, "artemis_snapshot_ORDERS_IN_") {
		t.Errorf("expected sanitized queue snapshot filename, got %q", qRes.filename)
	}
	qBytes, err := os.ReadFile(filepath.Join(tmpDir, qRes.filename))
	if err != nil {
		t.Fatalf("read queue snapshot: %v", err)
	}
	qBody := string(qBytes)
	for _, want := range []string{
		"[ 1. JVM Health ]",
		"[ 2. Target Queue Metrics ]",
		"[ 3. Connected Consumers (1 total) ]",
		"[ 4. Active Producers (1 total) ]",
		"[ 5. Messages Preview (Top 20) ]",
		"c-live",
		"p-live",
		"ID:SNAP-1",
	} {
		if !strings.Contains(qBody, want) {
			t.Errorf("queue snapshot missing %q", want)
		}
	}

	// 3. Tab 2 (TabArtemisJMX) when target is "address" -> MUST take Full snapshot, NOT Queue snapshot!
	app.activeTab = TabArtemisJMX
	app.currentState = artemisStateList
	app.artemisJMXTargetType = "address"
	app.artemisJMXAddress = "ORDERS.ADDR"
	addrSnapRes, ok := app.takeSnapshot()().(snapshotSavedMsg)
	if !ok || addrSnapRes.err != nil {
		t.Fatalf("Tab2 address snapshot failed: ok=%v res=%+v", ok, addrSnapRes)
	}
	if strings.Contains(addrSnapRes.filename, "ORDERS_IN") {
		t.Errorf("Tab2 with address target must take Full snapshot, not Queue snapshot: %q", addrSnapRes.filename)
	}
}

func TestTrack3_TopicsFilterSort_FooterHeader_ResizeMouse(t *testing.T) {
	uc := &mockTrack3UseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "Q1", RoutingType: "ANYCAST"}},
			addresses:  []domain.Address{{Name: "ADDR.1"}},
			topics: []domain.Topic{
				{Name: "Z.TOPIC", ConsumerCount: 1},
				{Name: "A.TOPIC", ConsumerCount: 5},
			},
		},
		liveAcceptors: []domain.Acceptor{{Name: "artemis"}},
	}

	// 1. Topics inline filter ('/') and sort ('s')
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", true)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	app = m.(*ArtemisAppModel)
	app.queues = uc.queues
	app.addresses = uc.addresses
	app.acceptors = uc.liveAcceptors
	app.topics = uc.topics
	app.currentState = artemisStateTopics
	app.refreshFilteredSortedTable(artemisStateTopics)

	if !isFilterableArtemisTableState(artemisStateTopics) {
		t.Fatalf("artemisStateTopics must be filterable/sortable")
	}
	// Sort ascending by Name
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("s")})
	app = m.(*ArtemisAppModel)
	if rows := app.topicTable.Rows(); len(rows) != 2 || rows[0][0] != "A.TOPIC" {
		t.Errorf("expected sorted Topics with A.TOPIC first, got %+v", rows)
	}
	// Filter with '/'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("Z.")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if rows := app.topicTable.Rows(); len(rows) != 1 || rows[0][0] != "Z.TOPIC" {
		t.Errorf("expected filtered Topics with Z.TOPIC only, got %+v", rows)
	}

	// 2. [READ-ONLY] badge in header
	if !strings.Contains(stripANSI(app.View()), "[READ-ONLY]") {
		t.Errorf("expected [READ-ONLY] badge when readOnly=true")
	}

	// 3. TopicDetail footer contains [Tab] Switch Sub/Prod
	app.currentState = artemisStateTopicDetail
	app.selectedTopic = "A.TOPIC"
	if !strings.Contains(stripANSI(app.View()), "[Tab] Switch Sub/Prod") {
		t.Errorf("expected [Tab] Switch Sub/Prod in TopicDetail footer")
	}

	// 4. TabArtemisJMX header reflects Address & Acceptor target types
	app.activeTab = TabArtemisJMX
	app.currentState = artemisStateList
	app.artemisJMXTargetType = "address"
	app.artemisJMXAddress = "ADDR.1"
	if !strings.Contains(stripANSI(app.View()), "Address Inspection: ADDR.1") {
		t.Errorf("expected Address Inspection header, got:\n%s", stripANSI(app.View()))
	}
	app.artemisJMXTargetType = "acceptor"
	app.artemisJMXAcceptor = "artemis"
	if !strings.Contains(stripANSI(app.View()), "Acceptor Inspection: artemis") {
		t.Errorf("expected Acceptor Inspection header, got:\n%s", stripANSI(app.View()))
	}

	// 5. JMX confirm modal footer shows [y] Confirm [n/Esc] Cancel (no Enter/Tab)
	app.currentState = artemisStateJMXOpExec
	app.jmxOpConfirmPending = true
	app.jmxOpSelected = &domain.JMXOperation{Name: "stop"}
	jmxFooter := stripANSI(app.View())
	if !strings.Contains(jmxFooter, "[y] Confirm") || !strings.Contains(jmxFooter, "[n/Esc] Cancel") || strings.Contains(jmxFooter, "[Enter] Execute") {
		t.Errorf("unexpected JMX confirmation footer:\n%s", jmxFooter)
	}
	app.currentState = artemisStateList
	app.jmxOpConfirmPending = false

	// 6. Tiny terminal viewport clamping & table resizing
	m, _ = app.Update(tea.WindowSizeMsg{Width: 10, Height: 6})
	app = m.(*ArtemisAppModel)
	if app.viewport.Width < 20 || app.viewport.Height < 6 {
		t.Errorf("viewport not clamped for tiny terminal: %dx%d", app.viewport.Width, app.viewport.Height)
	}
	_ = app.View() // must not panic

	m, _ = app.Update(tea.WindowSizeMsg{Width: 180, Height: 50})
	app = m.(*ArtemisAppModel)
	if app.sessionConsumersTable.Height() < 6 || app.sessionProducersTable.Height() < 6 {
		t.Errorf("session detail tables height not resized")
	}

	// 7. Mouse & modal fixes
	app.activeTab = TabArtemisJMX
	app.artemisJMXSubTab = jmxSubAttributes
	app.artemisJMXAttrFilterActive = true
	if !app.isModalActive() {
		t.Errorf("isModalActive() must return true when artemisJMXAttrFilterActive")
	}
	app.artemisJMXAttrFilterActive = false

	app.activeTab = TabJMX
	app.brokerJMXSubTab = jmxSubAttributes
	app.brokerJMXAttrFilterActive = true
	if !app.isModalActive() {
		t.Errorf("isModalActive() must return true when brokerJMXAttrFilterActive")
	}
	app.brokerJMXAttrFilterActive = false

	// focusTableRegion for sessionConsumers / sessionProducers
	app.focusTableRegion("sessionProducers")
	if app.sessionDetailTab != 1 || !app.sessionProducersTable.Focused() {
		t.Errorf("focusTableRegion(sessionProducers) did not focus producers table")
	}
	app.focusTableRegion("sessionConsumers")
	if app.sessionDetailTab != 0 || !app.sessionConsumersTable.Focused() {
		t.Errorf("focusTableRegion(sessionConsumers) did not focus consumers table")
	}

	// topTab click from artemisStateSessionDetail switches tabs cleanly
	app.activeTab = TabArtemis
	app.currentState = artemisStateSessionDetail
	app.selectedSession = &domain.Session{ID: "sess-1"}
	app.sessionConsumersTable.SetRows([]table.Row{{"c-1", "Q1", "-", "-", "-"}})
	m, _ = app.handleMouseZoneClick("topTab:1")
	app = m.(*ArtemisAppModel)
	if app.activeTab != TabArtemisJMX || app.currentState != artemisStateList {
		t.Errorf("topTab:1 from SessionDetail failed: tab=%v state=%v", app.activeTab, app.currentState)
	}
}
