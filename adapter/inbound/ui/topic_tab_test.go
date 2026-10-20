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
