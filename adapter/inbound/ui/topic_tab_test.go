package ui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

func TestClassicModel_TopicTabSwitching(t *testing.T) {
	uc := newMockM3UseCase()
	// Provide sample queues and topics
	sampleTopics := []domain.Topic{
		{Name: "ORDERS.TOPIC", ConsumerCount: 3, EnqueueCount: 150, DequeueCount: 120},
		{Name: "EVENTS.TOPIC", ConsumerCount: 5, EnqueueCount: 500, DequeueCount: 450},
	}
	uc.topics = sampleTopics

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ClassicAppModel)

	// Initial state must be classicStateList (Queue tab)
	if app.currentState != classicStateList {
		t.Fatalf("expected initial state classicStateList, got %v", app.currentState)
	}
	if app.activeSubTab != 0 {
		t.Fatalf("expected initial activeSubTab 0, got %d", app.activeSubTab)
	}

	// 1. Switch to Topic tab via Tab key
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopics {
		t.Fatalf("expected state classicStateTopics on Tab, got %v", app.currentState)
	}
	if app.activeSubTab != 1 {
		t.Fatalf("expected activeSubTab 1 on Tab, got %d", app.activeSubTab)
	}

	// Deliver topics
	m, _ = app.Update(sampleTopics)
	app = m.(*ClassicAppModel)
	if len(app.topicTable.Rows()) != 2 {
		t.Fatalf("expected 2 topic rows, got %d", len(app.topicTable.Rows()))
	}
	if app.topicTable.Rows()[0][0] != "ORDERS.TOPIC" {
		t.Errorf("expected first topic ORDERS.TOPIC, got %s", app.topicTable.Rows()[0][0])
	}

	// View rendering check
	viewStr := app.View()
	if len(viewStr) == 0 {
		t.Fatalf("expected non-empty view string on Topic tab")
	}

	// 2. Switch back to Queue tab via Tab key
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateList {
		t.Fatalf("expected state classicStateList on second Tab, got %v", app.currentState)
	}
	if app.activeSubTab != 0 {
		t.Fatalf("expected activeSubTab 0, got %d", app.activeSubTab)
	}

	// 3. Switch to Topic tab via 't' key
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopics {
		t.Fatalf("expected state classicStateTopics on 't', got %v", app.currentState)
	}

	// 4. Return to Queue tab via Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateList {
		t.Fatalf("expected state classicStateList on Esc, got %v", app.currentState)
	}
}

func TestArtemisModel_TopicTabSwitching(t *testing.T) {
	uc := newMockM3UseCase()
	sampleTopics := []domain.Topic{
		{Name: "CHAT.MULTICAST", ConsumerCount: 2, EnqueueCount: 50, DequeueCount: 50},
	}
	uc.topics = sampleTopics

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ArtemisAppModel)

	// 1. Initial state must be artemisStateList
	if app.currentState != artemisStateList {
		t.Fatalf("expected initial state artemisStateList, got %v", app.currentState)
	}

	// 2. Switch to Topic tab via 't' key
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected state artemisStateTopics on 't', got %v", app.currentState)
	}

	// Deliver topics
	m, _ = app.Update(sampleTopics)
	app = m.(*ArtemisAppModel)
	if len(app.topicTable.Rows()) != 1 {
		t.Fatalf("expected 1 topic row, got %d", len(app.topicTable.Rows()))
	}
	if app.topicTable.Rows()[0][0] != "CHAT.MULTICAST" {
		t.Errorf("expected first topic CHAT.MULTICAST, got %s", app.topicTable.Rows()[0][0])
	}

	// View rendering check
	viewStr := app.View()
	if len(viewStr) == 0 {
		t.Fatalf("expected non-empty view string on Artemis Topic tab")
	}

	// 3. Tab cycles forward to Broker Diagram, Shift+Tab returns to Topics, and Esc returns to Queue list
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateBrokerDiagram {
		t.Fatalf("expected state artemisStateBrokerDiagram on Tab from Topics, got %v", app.currentState)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyShiftTab})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected state artemisStateTopics on Shift+Tab from Broker Diagram, got %v", app.currentState)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateList {
		t.Fatalf("expected state artemisStateList on Esc, got %v", app.currentState)
	}
}

func TestRenderHtopTabs(t *testing.T) {
	tabs := []string{"Queue", "Topic"}
	resQueueActive := RenderHtopTabs(tabs, 0)
	if len(resQueueActive) == 0 {
		t.Fatalf("expected non-empty RenderHtopTabs for Queue active")
	}
	resTopicActive := RenderHtopTabs(tabs, 1)
	if len(resTopicActive) == 0 {
		t.Fatalf("expected non-empty RenderHtopTabs for Topic active")
	}
}

type mockTopicUseCase struct {
	mockAdaptiveE2EUseCase
	createdTopics []string
	deletedTopics []string
	sentTopics    []string
	detailCalls   []string
	topicDetail   *domain.TopicDetail
}

func (m *mockTopicUseCase) GetTopicDetail(name string) (*domain.TopicDetail, error) {
	m.detailCalls = append(m.detailCalls, name)
	if m.topicDetail != nil {
		return m.topicDetail, m.err
	}
	return &domain.TopicDetail{Name: name}, m.err
}

func (m *mockTopicUseCase) CreateTopic(name string) error {
	m.createdTopics = append(m.createdTopics, name)
	return m.err
}

func (m *mockTopicUseCase) DeleteTopic(name string) error {
	m.deletedTopics = append(m.deletedTopics, name)
	return m.err
}

func (m *mockTopicUseCase) SendToTopic(t string, c string, ttl time.Duration, b string) error {
	m.sentTopics = append(m.sentTopics, t)
	return m.err
}

func TestClassicModel_TopicControls_CRUD(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "activemq",
			topics: []domain.Topic{
				{Name: "ORDERS.TOPIC", ConsumerCount: 3, EnqueueCount: 150, DequeueCount: 120},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ClassicAppModel)

	// Switch to Topic tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ClassicAppModel)
	m, _ = app.Update(uc.topics)
	app = m.(*ClassicAppModel)

	// 1. Verify standardized columns: Name, Consumers, Enqueued, Dequeued
	cols := app.topicTable.Columns()
	if len(cols) != 4 {
		t.Fatalf("expected 4 columns, got %d", len(cols))
	}
	if cols[0].Title != "Name" || cols[1].Title != "   Consumers" || cols[2].Title != "    Enqueued" || cols[3].Title != "    Dequeued" {
		t.Errorf("unexpected column headers: %v, %v, %v, %v", cols[0].Title, cols[1].Title, cols[2].Title, cols[3].Title)
	}

	// 2. Test Create Topic popup ('c')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateCreateTopic {
		t.Fatalf("expected classicStateCreateTopic, got %v", app.currentState)
	}
	// Cancel popup with Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopics {
		t.Fatalf("expected return to classicStateTopics on Cancel, got %v", app.currentState)
	}

	// Re-open and submit Create Topic
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	app = m.(*ClassicAppModel)
	// Type topic name
	for _, r := range "NEW.TOPIC" {
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
		app = m.(*ClassicAppModel)
	}
	// Submit with Enter (first enter focuses OK button, second enter triggers SubmitOptOk)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ClassicAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ClassicAppModel)
	if len(uc.createdTopics) != 1 || uc.createdTopics[0] != "NEW.TOPIC" {
		t.Fatalf("expected created topic NEW.TOPIC, got %v", uc.createdTopics)
	}
	if app.currentState != classicStateTopics {
		t.Fatalf("expected classicStateTopics after create submit, got %v", app.currentState)
	}

	// 3. Test Send To Topic popup ('s')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("s")})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateSendToTopic {
		t.Fatalf("expected classicStateSendToTopic, got %v", app.currentState)
	}
	// Cancel with Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopics {
		t.Fatalf("expected return to classicStateTopics on Cancel, got %v", app.currentState)
	}
	// Re-open and submit Send To Topic
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("s")})
	app = m.(*ClassicAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ClassicAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ClassicAppModel)
	if len(uc.sentTopics) != 1 || uc.sentTopics[0] != "ORDERS.TOPIC" {
		t.Fatalf("expected sent to topic ORDERS.TOPIC, got %v", uc.sentTopics)
	}

	// 4. Test Delete Topic popup ('d')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateConfirmDeleteTopic {
		t.Fatalf("expected classicStateConfirmDeleteTopic, got %v", app.currentState)
	}
	// Cancel with Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopics {
		t.Fatalf("expected return to classicStateTopics on Cancel, got %v", app.currentState)
	}
	// Re-open and type confirmation name
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	app = m.(*ClassicAppModel)
	for _, r := range "ORDERS.TOPIC" {
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
		app = m.(*ClassicAppModel)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ClassicAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ClassicAppModel)
	if len(uc.deletedTopics) != 1 || uc.deletedTopics[0] != "ORDERS.TOPIC" {
		t.Fatalf("expected deleted topic ORDERS.TOPIC, got %v", uc.deletedTopics)
	}
	if app.currentState != classicStateTopics {
		t.Fatalf("expected classicStateTopics after delete submit, got %v", app.currentState)
	}
}

func TestArtemisModel_TopicControls_CRUD(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			topics: []domain.Topic{
				{Name: "CHAT.MULTICAST", ConsumerCount: 4, EnqueueCount: 200, DequeueCount: 180},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ArtemisAppModel)

	// Switch to Topic tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.topics)
	app = m.(*ArtemisAppModel)

	// 1. Verify standardized columns: Name, Consumers, Enqueued, Dequeued
	cols := app.topicTable.Columns()
	if len(cols) != 4 {
		t.Fatalf("expected 4 columns, got %d", len(cols))
	}
	if cols[0].Title != "Name" || cols[1].Title != "   Consumers" || cols[2].Title != "    Enqueued" || cols[3].Title != "    Dequeued" {
		t.Errorf("unexpected column headers: %v, %v, %v, %v", cols[0].Title, cols[1].Title, cols[2].Title, cols[3].Title)
	}

	// 2. Test Create Topic popup ('c')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateCreateTopic {
		t.Fatalf("expected artemisStateCreateTopic, got %v", app.currentState)
	}
	// Cancel popup with Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected return to artemisStateTopics on Cancel, got %v", app.currentState)
	}

	// Re-open and submit Create Topic
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	app = m.(*ArtemisAppModel)
	for _, r := range "NEW.ARTEMIS.TOPIC" {
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
		app = m.(*ArtemisAppModel)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if len(uc.createdTopics) != 1 || uc.createdTopics[0] != "NEW.ARTEMIS.TOPIC" {
		t.Fatalf("expected created topic NEW.ARTEMIS.TOPIC, got %v", uc.createdTopics)
	}
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected artemisStateTopics after create submit, got %v", app.currentState)
	}

	// 3. Test Send To Topic popup ('S')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateSendToTopic {
		t.Fatalf("expected artemisStateSendToTopic, got %v", app.currentState)
	}
	// Cancel with Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected return to artemisStateTopics on Cancel, got %v", app.currentState)
	}
	// Re-open and submit Send To Topic
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if len(uc.sentTopics) != 1 || uc.sentTopics[0] != "CHAT.MULTICAST" {
		t.Fatalf("expected sent to topic CHAT.MULTICAST, got %v", uc.sentTopics)
	}

	// 4. Test Delete Topic popup ('d')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConfirmDeleteTopic {
		t.Fatalf("expected artemisStateConfirmDeleteTopic, got %v", app.currentState)
	}
	// Cancel with Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected return to artemisStateTopics on Cancel, got %v", app.currentState)
	}
	// Re-open and type confirmation name
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	app = m.(*ArtemisAppModel)
	for _, r := range "CHAT.MULTICAST" {
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
		app = m.(*ArtemisAppModel)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if len(uc.deletedTopics) != 1 || uc.deletedTopics[0] != "CHAT.MULTICAST" {
		t.Fatalf("expected deleted topic CHAT.MULTICAST, got %v", uc.deletedTopics)
	}
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected artemisStateTopics after delete submit, got %v", app.currentState)
	}
}

func TestClassicModel_TopicDetails_SubscribersAndProducers(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "activemq",
			topics: []domain.Topic{
				{Name: "ORDERS.TOPIC", ConsumerCount: 1, EnqueueCount: 100, DequeueCount: 80},
			},
		},
		topicDetail: &domain.TopicDetail{
			Name:          "ORDERS.TOPIC",
			ConsumerCount: 1,
			EnqueueCount:  100,
			DequeueCount:  80,
			Subscribers: []domain.Consumer{
				{ConsumerID: "cons-101", ClientID: "client-sub-1", RemoteAddress: "192.168.1.50:5000", Enqueues: 100, Dequeues: 80, Filter: "region = 'KR'"},
			},
			Producers: []domain.Producer{
				{ProducerID: "prod-201", ClientID: "client-pub-1", RemoteAddress: "192.168.1.60:6000", SentCount: 100, User: "order-service"},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ClassicAppModel)

	// Switch to Topic tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ClassicAppModel)
	m, _ = app.Update(uc.topics)
	app = m.(*ClassicAppModel)

	// 1. Press Enter to view Topic Details
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopicDetail {
		t.Fatalf("expected classicStateTopicDetail on Enter, got %v", app.currentState)
	}
	if cmd != nil {
		m, _ = app.Update(cmd())
		app = m.(*ClassicAppModel)
	}

	// Verify subscribers table populated
	if len(app.topicSubscribersTable.Rows()) != 1 {
		t.Fatalf("expected 1 subscriber row, got %d", len(app.topicSubscribersTable.Rows()))
	}
	if app.topicDetailTab != 0 {
		t.Errorf("expected initial topicDetailTab 0 (Subscribers), got %d", app.topicDetailTab)
	}

	// 2. Switch to Producers sub-tab via Tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ClassicAppModel)
	if app.topicDetailTab != 1 {
		t.Errorf("expected topicDetailTab 1 (Producers) on Tab, got %d", app.topicDetailTab)
	}
	if len(app.topicProducersTable.Rows()) != 1 {
		t.Fatalf("expected 1 producer row, got %d", len(app.topicProducersTable.Rows()))
	}

	// View rendering check
	viewStr := app.View()
	if !strings.Contains(viewStr, "Active Subscribers") || !strings.Contains(viewStr, "Active Producers") {
		t.Errorf("expected view to contain subscriber and producer sections, got:\n%s", viewStr)
	}
	if !strings.Contains(viewStr, "Topic Info: ORDERS.TOPIC") {
		t.Errorf("expected view to contain 'Topic Info: ORDERS.TOPIC', got:\n%s", viewStr)
	}

	// 3. Return via Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopics {
		t.Fatalf("expected return to classicStateTopics on Esc, got %v", app.currentState)
	}

	// 4. Test direct 'p' key jump to Producers
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopicDetail || app.topicDetailTab != 1 {
		t.Fatalf("expected classicStateTopicDetail with tab 1 on 'p', got state %v, tab %d", app.currentState, app.topicDetailTab)
	}
	if cmd != nil {
		m, _ = app.Update(cmd())
		app = m.(*ClassicAppModel)
	}
	_ = app
}

func TestArtemisModel_TopicDetails_SubscribersAndProducers(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			topics: []domain.Topic{
				{Name: "CHAT.TOPIC", ConsumerCount: 2, EnqueueCount: 50, DequeueCount: 50},
			},
		},
		topicDetail: &domain.TopicDetail{
			Name:          "CHAT.TOPIC",
			ConsumerCount: 2,
			EnqueueCount:  50,
			DequeueCount:  50,
			Subscribers: []domain.Consumer{
				{ConsumerID: "sub-1", ClientID: "user-1", RemoteAddress: "127.0.0.1:4001"},
			},
			Producers: []domain.Producer{
				{ProducerID: "pub-1", ClientID: "sender-1", RemoteAddress: "127.0.0.1:4002", SentCount: 50},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ArtemisAppModel)

	// Switch to Topic tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.topics)
	app = m.(*ArtemisAppModel)

	// 1. Press Enter to view Topic Details
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopicDetail {
		t.Fatalf("expected artemisStateTopicDetail on Enter, got %v", app.currentState)
	}
	if cmd != nil {
		m, _ = app.Update(cmd())
		app = m.(*ArtemisAppModel)
	}

	// Verify subscribers table
	if len(app.topicSubscribersTable.Rows()) != 1 {
		t.Fatalf("expected 1 subscriber row, got %d", len(app.topicSubscribersTable.Rows()))
	}

	// 2. Switch to Producers via Tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ArtemisAppModel)
	if app.topicDetailTab != 1 {
		t.Errorf("expected topicDetailTab 1 on Tab, got %d", app.topicDetailTab)
	}
	if len(app.topicProducersTable.Rows()) != 1 {
		t.Fatalf("expected 1 producer row, got %d", len(app.topicProducersTable.Rows()))
	}

	// View rendering check
	viewStr := app.View()
	if !strings.Contains(viewStr, "Active Subscribers") || !strings.Contains(viewStr, "Active Producers") {
		t.Errorf("expected view to contain subscriber and producer sections, got:\n%s", viewStr)
	}
	if !strings.Contains(viewStr, "Topic Info: CHAT.TOPIC") {
		t.Errorf("expected view to contain 'Topic Info: CHAT.TOPIC', got:\n%s", viewStr)
	}

	// 3. Return via Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected return to artemisStateTopics on Esc, got %v", app.currentState)
	}
	_ = app
}

func TestClassicModel_QueueInfo_Producers(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "activemq",
			queues: []domain.Queue{
				{Name: "ORDERS.Q", Pending: 5, Consumers: 1, Enqueued: 20, Dequeued: 15},
			},
			queueDetail: &domain.QueueDetail{
				Name:          "ORDERS.Q",
				ConsumerCount: 1,
				ProducerCount: 1,
				Consumers: []domain.Consumer{
					{ConsumerID: "c1", ClientID: "client-1", RemoteAddress: "127.0.0.1:5001"},
				},
				Producers: []domain.Producer{
					{ProducerID: "p1", ClientID: "client-2", RemoteAddress: "127.0.0.1:5002", SentCount: 20},
				},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ClassicAppModel)

	// Deliver queue list
	m, _ = app.Update(uc.queues)
	app = m.(*ClassicAppModel)

	// Press 'I' for Queue Info
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("I")})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateQueueInfo {
		t.Fatalf("expected classicStateQueueInfo on 'I', got %v", app.currentState)
	}
	if cmd != nil {
		m, _ = app.Update(cmd())
		app = m.(*ClassicAppModel)
	}

	viewStr := app.View()
	if !strings.Contains(viewStr, "Active Consumers") || !strings.Contains(viewStr, "Active Producers") {
		t.Errorf("expected Queue Info view to contain Active Consumers and Active Producers, got:\n%s", viewStr)
	}
	if len(app.queueProducersTable.Rows()) != 1 {
		t.Fatalf("expected 1 queue producer row, got %d", len(app.queueProducersTable.Rows()))
	}
}

func TestClassicModel_TopicTab_VimNavigation(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "activemq",
			topics: []domain.Topic{
				{Name: "TOPIC.1", ConsumerCount: 1},
				{Name: "TOPIC.2", ConsumerCount: 2},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ClassicAppModel)

	// Switch to Topic tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ClassicAppModel)
	m, _ = app.Update(uc.topics)
	app = m.(*ClassicAppModel)

	// Initial cursor is 0
	if app.topicTable.Cursor() != 0 {
		t.Fatalf("expected cursor at 0, got %d", app.topicTable.Cursor())
	}

	// Move DOWN via 'j'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("j")})
	app = m.(*ClassicAppModel)
	if app.topicTable.Cursor() != 1 {
		t.Fatalf("expected cursor at 1 after 'j', got %d", app.topicTable.Cursor())
	}
	if app.currentState != classicStateTopics {
		t.Fatalf("expected state classicStateTopics after 'j', got %v", app.currentState)
	}

	// Move UP via 'k' - MUST move cursor back to 0, NOT enter Topic Details!
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("k")})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateTopics {
		t.Fatalf("expected state classicStateTopics after 'k', got %v (must NOT enter topic details)", app.currentState)
	}
	if app.topicTable.Cursor() != 0 {
		t.Fatalf("expected cursor at 0 after 'k', got %d", app.topicTable.Cursor())
	}
}

func TestArtemisModel_TopicTab_VimNavigation(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			topics: []domain.Topic{
				{Name: "TOPIC.A", ConsumerCount: 1},
				{Name: "TOPIC.B", ConsumerCount: 2},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ArtemisAppModel)

	// Switch to Topic tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(uc.topics)
	app = m.(*ArtemisAppModel)

	// Move DOWN via 'j'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("j")})
	app = m.(*ArtemisAppModel)
	if app.topicTable.Cursor() != 1 {
		t.Fatalf("expected cursor at 1 after 'j', got %d", app.topicTable.Cursor())
	}
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected state artemisStateTopics after 'j', got %v", app.currentState)
	}

	// Move UP via 'k' - MUST move cursor back to 0, NOT enter Topic Details!
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("k")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateTopics {
		t.Fatalf("expected state artemisStateTopics after 'k', got %v (must NOT enter topic details)", app.currentState)
	}
	if app.topicTable.Cursor() != 0 {
		t.Fatalf("expected cursor at 0 after 'k', got %d", app.topicTable.Cursor())
	}
}

func TestClassicModel_QueueInfo_FocusToggle(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "activemq",
			queues: []domain.Queue{
				{Name: "TEST.Q", Pending: 10, Consumers: 2},
			},
			queueDetail: &domain.QueueDetail{
				Name: "TEST.Q",
				Consumers: []domain.Consumer{
					{ConsumerID: "c1", ClientID: "client1"},
				},
				Producers: []domain.Producer{
					{ProducerID: "p1", ClientID: "prod1"},
				},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ClassicAppModel)
	m, _ = app.Update(uc.queues)
	app = m.(*ClassicAppModel)

	// Enter Queue Info via 'i'
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("i")})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateQueueInfo {
		t.Fatalf("expected classicStateQueueInfo, got %v", app.currentState)
	}
	if app.queueDetailTab != 0 {
		t.Fatalf("expected initial queueDetailTab 0, got %d", app.queueDetailTab)
	}
	if cmd != nil {
		m, _ = app.Update(cmd())
		app = m.(*ClassicAppModel)
	}

	// Verify command bar contains Switch Con/Prod
	viewStr := app.View()
	if !strings.Contains(viewStr, "Switch Con/Prod") {
		t.Errorf("expected view to contain 'Switch Con/Prod', got:\n%s", viewStr)
	}

	// Toggle to Producers via Tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ClassicAppModel)
	if app.queueDetailTab != 1 {
		t.Fatalf("expected queueDetailTab 1 on Tab, got %d", app.queueDetailTab)
	}

	// Toggle back to Consumers via Tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ClassicAppModel)
	if app.queueDetailTab != 0 {
		t.Fatalf("expected queueDetailTab 0 on second Tab, got %d", app.queueDetailTab)
	}

	// Exit via Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ClassicAppModel)
	if app.currentState != classicStateList {
		t.Fatalf("expected classicStateList on Esc, got %v", app.currentState)
	}
	if app.queueDetailTab != 0 {
		t.Fatalf("expected queueDetailTab reset to 0, got %d", app.queueDetailTab)
	}
}

func TestArtemisModel_QueueInfo_FocusToggle(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "TEST.Q", Pending: 10, Consumers: 2},
			},
			queueDetail: &domain.QueueDetail{
				Name: "TEST.Q",
				Consumers: []domain.Consumer{
					{ConsumerID: "c1", ClientID: "client1"},
				},
				Producers: []domain.Producer{
					{ProducerID: "p1", ClientID: "prod1"},
				},
			},
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ArtemisAppModel)
	m, _ = app.Update(uc.queues)
	app = m.(*ArtemisAppModel)

	// Enter Queue Info via 'i'
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("i")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateQueueInfo {
		t.Fatalf("expected artemisStateQueueInfo, got %v", app.currentState)
	}
	if app.queueDetailTab != 0 {
		t.Fatalf("expected initial queueDetailTab 0, got %d", app.queueDetailTab)
	}
	if cmd != nil {
		m, _ = app.Update(cmd())
		app = m.(*ArtemisAppModel)
	}

	// Verify command bar contains Switch Con/Prod
	viewStr := app.View()
	if !strings.Contains(viewStr, "Switch Con/Prod") {
		t.Errorf("expected view to contain 'Switch Con/Prod', got:\n%s", viewStr)
	}

	// Toggle to Producers via Tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ArtemisAppModel)
	if app.queueDetailTab != 1 {
		t.Fatalf("expected queueDetailTab 1 on Tab, got %d", app.queueDetailTab)
	}

	// Toggle back to Consumers via Tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ArtemisAppModel)
	if app.queueDetailTab != 0 {
		t.Fatalf("expected queueDetailTab 0 on second Tab, got %d", app.queueDetailTab)
	}

	// Exit via Esc
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateList {
		t.Fatalf("expected artemisStateList on Esc, got %v", app.currentState)
	}
	if app.queueDetailTab != 0 {
		t.Fatalf("expected queueDetailTab reset to 0, got %d", app.queueDetailTab)
	}
}

func TestClassicModel_TopicDetail_RefreshNilGuard(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "activemq",
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ClassicAppModel)

	app.currentState = classicStateTopicDetail
	app.selectedTopicDetail = nil // simulates loading in progress

	// Press 'r' - must not panic and must not call GetTopicDetail when selectedTopicDetail is nil
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("r")})
	if cmd != nil {
		executeTestCmd(m, cmd)
	}
	if len(uc.detailCalls) != 0 {
		t.Errorf("expected 0 GetTopicDetail calls when selectedTopicDetail is nil, got %v", uc.detailCalls)
	}
}

func TestArtemisModel_TopicDetail_RefreshNilGuard(t *testing.T) {
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
		},
	}

	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ArtemisAppModel)

	app.currentState = artemisStateTopicDetail
	app.selectedTopicDetail = nil // simulates loading in progress

	// Press 'r' - must not panic and must not call GetTopicDetail when selectedTopicDetail is nil
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("r")})
	if cmd != nil {
		executeTestCmd(m, cmd)
	}
	if len(uc.detailCalls) != 0 {
		t.Errorf("expected 0 GetTopicDetail calls when selectedTopicDetail is nil, got %v", uc.detailCalls)
	}
}

func TestClassicModel_TopicDynamicColumnWidthAndUsageToggle(t *testing.T) {
	longName := "ActiveMQ.Advisory.Consumer.Queue.APIRCV.RTN.S.LQ"
	uc := &mockTopicUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "activemq",
			queues: []domain.Queue{
				{Name: "TEST.Q", Pending: 1, Consumers: 2, MemoryPercentUsage: 10, MemoryUsageBytes: 4096, StoreMessageSize: 8192},
			},
			topics: []domain.Topic{
				{
					Name:               longName,
					ConsumerCount:      2,
					EnqueueCount:       1622,
					DequeueCount:       1600,
					MemoryPercentUsage: 15,
					MemoryUsageBytes:   65536,
					MemoryLimit:        1048576,
					StoreMessageSize:   131072,
				},
			},
		},
	}

	model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	app := m.(*ClassicAppModel)

	// Switch to Topic tab and load long topic name
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	app = m.(*ClassicAppModel)
	m, _ = app.Update(uc.queues)
	app = m.(*ClassicAppModel)
	m, _ = app.Update(uc.topics)
	app = m.(*ClassicAppModel)

	// 1. Dynamic Name column widens past old 46-char cap so full advisory topic name fits
	cols := app.topicTable.Columns()
	if len(cols) != 4 {
		t.Fatalf("expected 4 topic columns with viewStats=false, got %d", len(cols))
	}
	if cols[0].Width < len(longName) {
		t.Errorf("expected Name column width >= %d for %q, got %d", len(longName), longName, cols[0].Width)
	}
	viewOff := stripANSI(app.View())
	if !strings.Contains(viewOff, longName) {
		t.Errorf("expected full topic name %q without truncation in wide terminal view", longName)
	}
	if !strings.Contains(viewOff, "[U] Usage") {
		t.Errorf("expected [U] Usage shortcut in Classic Topic footer")
	}

	// 2. Press 'u' on Topic tab -> toggles viewStats ON, adds Memory & Disk columns, syncs Queue table
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("u")})
	app = m.(*ClassicAppModel)
	if !app.viewStats {
		t.Fatalf("expected viewStats=true after pressing 'u' in Topic tab")
	}
	topicColsOn := app.topicTable.Columns()
	if len(topicColsOn) != 6 {
		t.Fatalf("expected 6 topic columns with viewStats=true, got %d", len(topicColsOn))
	}
	if topicColsOn[4].Title != "Memory" || topicColsOn[5].Title != "Disk" {
		t.Errorf("unexpected usage columns: %+v", topicColsOn[4:])
	}
	if len(app.topicTable.Rows()) != 1 || len(app.topicTable.Rows()[0]) != 6 {
		t.Fatalf("expected 6 cells per topic row with viewStats=true, got %+v", app.topicTable.Rows())
	}
	if !strings.Contains(app.topicTable.Rows()[0][4], "15%") {
		t.Errorf("expected topic Memory cell to contain 15%%, got %q", app.topicTable.Rows()[0][4])
	}
	if !strings.Contains(app.topicTable.Rows()[0][5], "128.0 KB") {
		t.Errorf("expected topic Disk cell to contain 128.0 KB, got %q", app.topicTable.Rows()[0][5])
	}
	// Queue table must stay synchronized with 7 columns
	if len(app.queueTable.Columns()) != 7 || len(app.queueTable.Rows()[0]) != 7 {
		t.Errorf("expected queueTable synced to 7 cols/cells on Topic 'u' toggle, got cols=%d cells=%d",
			len(app.queueTable.Columns()), len(app.queueTable.Rows()[0]))
	}
	viewOn := stripANSI(app.View())
	if !strings.Contains(viewOn, "System Usage:") || !strings.Contains(viewOn, "JVM Runtime:") {
		t.Errorf("expected System Usage and JVM Runtime bars when viewStats=true on Topic view")
	}

	// 3. Narrow terminal clamps Name width safely without overflowing
	m, _ = app.Update(tea.WindowSizeMsg{Width: 110, Height: 40})
	app = m.(*ClassicAppModel)
	if w := app.topicTable.Columns()[0].Width; w < 10 || w > 110-10-86 {
		t.Errorf("expected narrow terminal topic Name width clamped within [10, %d], got %d", 110-10-86, w)
	}

	// 4. Press 'U' again -> toggles viewStats OFF back to 4 columns
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("U")})
	app = m.(*ClassicAppModel)
	if app.viewStats {
		t.Fatalf("expected viewStats=false after second 'U'")
	}
	if len(app.topicTable.Columns()) != 4 || len(app.queueTable.Columns()) != 5 {
		t.Errorf("expected 4 topic cols and 5 queue cols after toggling OFF, got topic=%d queue=%d",
			len(app.topicTable.Columns()), len(app.queueTable.Columns()))
	}

	// 5. TopicDetail renders Memory Usage, Memory Percent, and Store Size
	app.currentState = classicStateTopicDetail
	m, _ = app.Update(&domain.TopicDetail{
		Name:               longName,
		ConsumerCount:      2,
		EnqueueCount:       1622,
		DequeueCount:       1600,
		MemoryUsageBytes:   65536,
		MemoryPercentUsage: 15,
		StoreMessageSize:   131072,
	})
	app = m.(*ClassicAppModel)
	detailOut := stripANSI(app.renderTopicDetail(140, 2, 4))
	for _, want := range []string{"Memory Usage", "64.0 KB", "Memory Percent", "15%", "Store Size", "128.0 KB"} {
		if !strings.Contains(detailOut, want) {
			t.Errorf("TopicDetail output missing %q:\n%s", want, detailOut)
		}
	}
}
