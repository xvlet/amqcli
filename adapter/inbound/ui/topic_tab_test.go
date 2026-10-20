package ui

import (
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

	// 3. Return to Queue list via Tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateList {
		t.Fatalf("expected state artemisStateList on Tab, got %v", app.currentState)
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

	// 3. Test Send To Topic popup ('s')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("s")})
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
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("s")})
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
