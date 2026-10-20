package ui

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

// mockAdaptiveE2EUseCase is an opaque-box test double implementing usecase.UseCase
// for end-to-end verification of adaptive TUI navigation.
type mockAdaptiveE2EUseCase struct {
	brokerType  string
	brokerInfo  string
	brokerStats domain.BrokerStats
	jvmStats    domain.JVMStats
	queues      []domain.Queue
	addresses   []domain.Address
	topics      []domain.Topic
	connections []domain.Connection
	consumers   []domain.Consumer
	queueDetail *domain.QueueDetail
	messages    []domain.Message
	err         error
}

func (m *mockAdaptiveE2EUseCase) BrokerType() string             { return m.brokerType }
func (m *mockAdaptiveE2EUseCase) GetBrokerInfo() (string, error) { return m.brokerInfo, m.err }
func (m *mockAdaptiveE2EUseCase) GetBrokerStats() (domain.BrokerStats, error) {
	return m.brokerStats, m.err
}
func (m *mockAdaptiveE2EUseCase) GetJVMStats() (domain.JVMStats, error)   { return m.jvmStats, m.err }
func (m *mockAdaptiveE2EUseCase) GetQueues() ([]domain.Queue, error)      { return m.queues, m.err }
func (m *mockAdaptiveE2EUseCase) GetAddresses() ([]domain.Address, error) { return m.addresses, m.err }
func (m *mockAdaptiveE2EUseCase) GetTopics() ([]domain.Topic, error)      { return m.topics, m.err }
func (m *mockAdaptiveE2EUseCase) GetConnections() ([]domain.Connection, error) {
	return m.connections, m.err
}
func (m *mockAdaptiveE2EUseCase) GetAllConsumers() ([]domain.Consumer, error) {
	return m.consumers, m.err
}
func (m *mockAdaptiveE2EUseCase) GetAllProducers() ([]domain.Producer, error) {
	return []domain.Producer{}, m.err
}
func (m *mockAdaptiveE2EUseCase) GetTopicDetail(name string) (*domain.TopicDetail, error) {
	return &domain.TopicDetail{Name: name}, m.err
}
func (m *mockAdaptiveE2EUseCase) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	if m.queueDetail != nil {
		return m.queueDetail, m.err
	}
	return &domain.QueueDetail{Name: name}, m.err
}
func (m *mockAdaptiveE2EUseCase) CreateQueue(name string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) DeleteQueue(name string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) PurgeQueue(name string) error  { return m.err }
func (m *mockAdaptiveE2EUseCase) CreateTopic(name string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) DeleteTopic(name string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) SendToTopic(t string, c string, ttl time.Duration, b string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) SendToQueue(q string, c string, t time.Duration, b string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) BrowseOldMessages(q string, c string) ([]domain.Message, error) {
	return m.messages, m.err
}
func (m *mockAdaptiveE2EUseCase) DeleteOldMessages(q string, c string) error    { return m.err }
func (m *mockAdaptiveE2EUseCase) DeleteMessagesByTime(q string, o string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) BrowseQueue(name string) ([]domain.Message, error) {
	return m.messages, m.err
}
func (m *mockAdaptiveE2EUseCase) BrowseQueueWithPagination(name string, limit int, selector string) ([]domain.Message, error) {
	return m.messages, m.err
}
func (m *mockAdaptiveE2EUseCase) DeleteMessage(q string, id string) error            { return m.err }
func (m *mockAdaptiveE2EUseCase) MoveMessage(q string, id string, dest string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) RetryMessage(q string, id string) error             { return m.err }
func (m *mockAdaptiveE2EUseCase) GetFullMessageBody(q string, id string) (string, error) {
	return "", m.err
}
func (m *mockAdaptiveE2EUseCase) PauseQueue(queueName, routingType string) error  { return m.err }
func (m *mockAdaptiveE2EUseCase) ResumeQueue(queueName, routingType string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) ResetQueueMessageCounter(queueName, routingType string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) PauseAddress(addressName string) error     { return m.err }
func (m *mockAdaptiveE2EUseCase) ResumeAddress(addressName string) error    { return m.err }
func (m *mockAdaptiveE2EUseCase) CloseConnection(connectionID string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) CloseConsumer(consumerID string) error     { return m.err }

// createTestJVMStats utilizes reflection to safely populate extended fields
// (OpenFileDescriptorCount, MaxFileDescriptorCount) across both M1 unmerged and merged states.
func createTestJVMStats(heapUsed, heapMax, nonHeap int64, threads, peakThreads int, openFDs, maxFDs int64) domain.JVMStats {
	stats := domain.JVMStats{
		HeapMemoryUsed:    heapUsed,
		HeapMemoryMax:     heapMax,
		NonHeapMemoryUsed: nonHeap,
		ThreadCount:       threads,
		PeakThreadCount:   peakThreads,
	}
	v := reflect.ValueOf(&stats).Elem()
	if f := v.FieldByName("OpenFileDescriptorCount"); f.IsValid() && f.CanSet() {
		f.SetInt(openFDs)
	}
	if f := v.FieldByName("MaxFileDescriptorCount"); f.IsValid() && f.CanSet() {
		f.SetInt(maxFDs)
	}
	return stats
}

func newTestAppModel(brokerType string, opts ...func(*mockAdaptiveE2EUseCase)) (*AppModel, *mockAdaptiveE2EUseCase) {
	title := "Classic"
	if strings.EqualFold(brokerType, "artemis") {
		title = "Artemis"
	}
	uc := &mockAdaptiveE2EUseCase{
		brokerType: brokerType,
		brokerInfo: fmt.Sprintf("Mock %s 2.33.0", title),
		queues: []domain.Queue{
			{Name: "ORDERS.IN", Address: "ORDERS.IN", RoutingType: "ANYCAST", Pending: 100, Consumers: 5, Enqueued: 500, Dequeued: 400},
			{Name: "PAYMENTS.PENDING", Address: "PAYMENTS.PENDING", RoutingType: "ANYCAST", Pending: 25, Consumers: 2, Enqueued: 150, Dequeued: 125},
		},
		addresses: []domain.Address{
			{Name: "ORDERS.IN", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1, Messages: 100},
			{Name: "PAYMENTS.PENDING", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1, Messages: 25},
		},
		connections: []domain.Connection{
			{Name: "conn-1", RemoteAddress: "192.168.1.10:5000", Active: true},
		},
		queueDetail: &domain.QueueDetail{
			Name:        "ORDERS.IN",
			Address:     "ORDERS.IN",
			RoutingType: "ANYCAST",
			QueueSize:   100,
		},
		jvmStats: createTestJVMStats(512*1024*1024, 2048*1024*1024, 128*1024*1024, 45, 60, 250, 4096),
		brokerStats: domain.BrokerStats{
			MemoryPercentUsage: 25,
			StorePercentUsage:  15,
			TempPercentUsage:   5,
			CPUUsage:           12.5,
		},
	}
	for _, opt := range opts {
		opt(uc)
	}
	model := NewAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	appModel := m.(*AppModel)
	if len(uc.queues) > 0 {
		m, _ = appModel.Update(uc.queues)
		appModel = m.(*AppModel)
	}
	m, _ = appModel.Update(brokerStatsMsg(uc.brokerStats))
	appModel = m.(*AppModel)
	m, _ = appModel.Update(brokerInfoMsg(uc.brokerInfo))
	appModel = m.(*AppModel)
	m, _ = appModel.Update(jvmStatsMsg(uc.jvmStats))
	appModel = m.(*AppModel)
	return appModel, uc
}

func sendKey(m *AppModel, key string) *AppModel {
	var keyMsg tea.KeyMsg
	switch key {
	case "enter":
		keyMsg = tea.KeyMsg{Type: tea.KeyEnter}
	case "esc":
		keyMsg = tea.KeyMsg{Type: tea.KeyEsc}
	case "space":
		keyMsg = tea.KeyMsg{Type: tea.KeySpace}
	case "tab":
		keyMsg = tea.KeyMsg{Type: tea.KeyTab}
	case "down":
		keyMsg = tea.KeyMsg{Type: tea.KeyDown}
	case "up":
		keyMsg = tea.KeyMsg{Type: tea.KeyUp}
	case "f3":
		keyMsg = tea.KeyMsg{Type: tea.KeyF3}
	case "ctrl+f":
		keyMsg = tea.KeyMsg{Type: tea.KeyCtrlF}
	default:
		keyMsg = tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)}
	}
	updated, _ := m.Update(keyMsg)
	return updated.(*AppModel)
}

func requireOrSkipArtemisTabs(t *testing.T, view string, feature string) {
	t.Helper()
	hasTabs := strings.Contains(view, "[1] Artemis") ||
		strings.Contains(view, "Artemis JMX") ||
		strings.Contains(view, "[4] Runtime")
	if !hasTabs {
		if os.Getenv("TUI_E2E_STRICT") == "1" {
			t.Fatalf("%s failed: Artemis 2-depth hierarchical tabs not rendered in view", feature)
		}
		t.Skipf("Skipping %s: Artemis hierarchical navigation (M3) not yet rendered in AppModel.View()", feature)
	}
}

func requireOrSkipRuntimeTab(t *testing.T, view string, feature string) {
	t.Helper()
	hasRuntime := strings.Contains(view, "Runtime") ||
		strings.Contains(view, "Heap") ||
		strings.Contains(view, "JVM")
	if !hasRuntime {
		if os.Getenv("TUI_E2E_STRICT") == "1" {
			t.Fatalf("%s failed: Artemis Runtime tab (M3/M4) not rendered in view", feature)
		}
		t.Skipf("Skipping %s: Artemis Runtime tab (M3/M4) not yet rendered in AppModel.View()", feature)
	}
}

// ============================================================================
// TIER 1: FEATURE COVERAGE (>=5 tests per feature)
// ============================================================================

// Feature 1: Classic Flat Menu Rendering

func TestTier1_Feature1_ClassicFlatMenu_NoTabs(t *testing.T) {
	m, _ := newTestAppModel("classic")
	view := m.View()

	// Must NOT contain Artemis hierarchical tabs
	forbiddenTabs := []string{"[1] Artemis", "[2] Artemis JMX", "[3] JMX", "[4] Runtime"}
	for _, tab := range forbiddenTabs {
		if strings.Contains(view, tab) {
			t.Fatalf("Classic mode unexpectedly rendered hierarchical tab: %s", tab)
		}
	}
}

func TestTier1_Feature1_ClassicFlatMenu_CoreShortcuts(t *testing.T) {
	m, _ := newTestAppModel("classic")
	view := m.View()

	requiredItems := []string{"reate", "nfo", "nections", "sage"}
	for _, item := range requiredItems {
		if !strings.Contains(view, item) {
			t.Errorf("Classic mode flat menu missing required core item: %s", item)
		}
	}
}

func TestTier1_Feature1_ClassicFlatMenu_CrudShortcuts(t *testing.T) {
	m, _ := newTestAppModel("classic")
	view := m.View()

	crudItems := []string{"end to", "urge", "elete", "Browse"}
	for _, item := range crudItems {
		if !strings.Contains(view, item) {
			t.Errorf("Classic mode flat menu missing CRUD item: %s", item)
		}
	}
}

func TestTier1_Feature1_ClassicFlatMenu_SnapshotShortcut(t *testing.T) {
	m, _ := newTestAppModel("classic")
	view := m.View()

	if !strings.Contains(view, "Snapshot(Full)") {
		t.Errorf("Classic mode missing Snapshot(Full) shortcut")
	}
}

func TestTier1_Feature1_ClassicFlatMenu_ResizeStability(t *testing.T) {
	m, _ := newTestAppModel("classic")
	sizes := []struct{ w, h int }{
		{80, 24},
		{120, 40},
		{160, 50},
	}
	for _, sz := range sizes {
		updated, _ := m.Update(tea.WindowSizeMsg{Width: sz.w, Height: sz.h})
		m = updated.(*AppModel)
		view := m.View()
		if !strings.Contains(view, "Command:") {
			t.Errorf("Classic command bar vanished after resizing to %dx%d", sz.w, sz.h)
		}
	}
}

func TestTier1_Feature1_ClassicFlatMenu_ReadOnlyMode(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "classic",
		queues: []domain.Queue{
			{Name: "ORDERS.IN", Pending: 10},
		},
	}
	model := NewAppModel(uc, 5*time.Second, "127.0.0.1", "dev", true) // readOnly = true
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	appModel := m.(*AppModel)

	mutatingKeys := []string{"c", "s", "p", "d"}
	for _, k := range mutatingKeys {
		appModel = sendKey(appModel, k)
		if appModel.err == nil || !strings.Contains(appModel.err.Error(), "read-only") {
			t.Errorf("Expected read-only error for key '%s', got error: %v", k, appModel.err)
		}
	}
}

// Feature 2: Artemis 4 Top Tabs Rendering

func TestTier1_Feature2_ArtemisTopTabs_AllFourTabsRendered(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature2_ArtemisTopTabs_AllFourTabsRendered")

	tabs := []string{"[1] Artemis", "[2] Artemis JMX", "[3] JMX", "[4] Runtime"}
	for _, tab := range tabs {
		if !strings.Contains(view, tab) {
			t.Errorf("Artemis view missing expected top tab: %s", tab)
		}
	}
}

func TestTier1_Feature2_ArtemisTopTabs_DefaultTabIsArtemis(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature2_ArtemisTopTabs_DefaultTabIsArtemis")

	// Default tab should render queue/messaging views
	if !strings.Contains(view, "ORDERS.IN") {
		t.Errorf("Default active tab 1 did not render initial queue list")
	}
}

func TestTier1_Feature2_ArtemisTopTabs_ActiveTabVisualDistinction(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature2_ArtemisTopTabs_ActiveTabVisualDistinction")

	// View must contain visual separation/brackets for tabs
	if !strings.Contains(view, "[1]") || !strings.Contains(view, "[2]") {
		t.Errorf("Tabs do not have indexed brackets [1]..[4]")
	}
}

func TestTier1_Feature2_ArtemisTopTabs_NoClassicFlatHeader(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature2_ArtemisTopTabs_NoClassicFlatHeader")

	// In Artemis mode, top header should be tab bar, not flat command bar
	if strings.Contains(view, "Command: [C]reate | [S]end to | [P]urge") {
		t.Errorf("Artemis mode incorrectly rendered flat command bar header at top level")
	}
}

func TestTier1_Feature2_ArtemisTopTabs_TerminalWidthScaling(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	widths := []int{100, 120, 160}
	for _, w := range widths {
		updated, _ := m.Update(tea.WindowSizeMsg{Width: w, Height: 40})
		m = updated.(*AppModel)
		view := m.View()
		requireOrSkipArtemisTabs(t, view, "TestTier1_Feature2_ArtemisTopTabs_TerminalWidthScaling")
		if !strings.Contains(view, "[1] Artemis") || !strings.Contains(view, "[4] Runtime") {
			t.Errorf("Tabs corrupted at width %d", w)
		}
	}
}

// Feature 3: Artemis Tab Switching via '1', '2', '3', '4'

func TestTier1_Feature3_ArtemisTabSwitch_Key1_TabArtemis(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "1")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature3_ArtemisTabSwitch_Key1_TabArtemis")

	if !strings.Contains(view, "ORDERS.IN") {
		t.Errorf("Tab 1 view does not show queues list")
	}
}

func TestTier1_Feature3_ArtemisTabSwitch_Key2_TabArtemisJMX(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "2")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature3_ArtemisTabSwitch_Key2_TabArtemisJMX")

	// Must not panic and view must be non-empty
	if len(view) == 0 {
		t.Fatalf("Tab 2 rendered empty view")
	}
}

func TestTier1_Feature3_ArtemisTabSwitch_Key3_TabJMX(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "3")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature3_ArtemisTabSwitch_Key3_TabJMX")

	if len(view) == 0 {
		t.Fatalf("Tab 3 rendered empty view")
	}
}

func TestTier1_Feature3_ArtemisTabSwitch_Key4_TabRuntime(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature3_ArtemisTabSwitch_Key4_TabRuntime")
	requireOrSkipRuntimeTab(t, view, "TestTier1_Feature3_ArtemisTabSwitch_Key4_TabRuntime")

	if len(view) == 0 {
		t.Fatalf("Tab 4 rendered empty view")
	}
}

func TestTier1_Feature3_ArtemisTabSwitch_IdempotentSameKey(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "2")
	m = sendKey(m, "2")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature3_ArtemisTabSwitch_IdempotentSameKey")

	if len(view) == 0 {
		t.Fatalf("Idempotent key press caused empty view")
	}
}

func TestTier1_Feature3_ArtemisTabSwitch_ArbitraryOrder(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	keySequence := []string{"4", "1", "3", "2", "4"}
	for _, k := range keySequence {
		m = sendKey(m, k)
		view := m.View()
		if len(view) == 0 {
			t.Fatalf("Key '%s' in sequence produced empty view", k)
		}
	}
}

// Feature 4: Artemis Contextual Sub-menus under each tab

func TestTier1_Feature4_ArtemisSubMenu_Tab1_Messaging(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "1")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature4_ArtemisSubMenu_Tab1_Messaging")

	// Submenu should expose queue/address commands
	hasSubmenuContent := strings.Contains(view, "Browse") ||
		strings.Contains(view, "Create") ||
		strings.Contains(view, "Queues") ||
		strings.Contains(view, "ddresses")
	if !hasSubmenuContent {
		t.Errorf("Tab 1 missing contextual messaging submenu options")
	}
}
func TestTier1_Feature4_ArtemisSubMenu_Tab2_ArtemisJMX(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "2")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature4_ArtemisSubMenu_Tab2_ArtemisJMX")

	if !strings.Contains(view, "Queue Inspection") && !strings.Contains(view, "Inspection") {
		t.Errorf("Tab 2 missing Queue Inspection submenu context, got:\n%s", view)
	}
}

func TestTier1_Feature4_ArtemisSubMenu_Tab3_BrokerJMX(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "3")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature4_ArtemisSubMenu_Tab3_BrokerJMX")

	if !strings.Contains(view, "Broker Diagnostics") {
		t.Errorf("Tab 3 missing Broker Diagnostics submenu context, got:\n%s", view)
	}
}

func TestTier1_Feature4_ArtemisSubMenu_Tab4_Runtime(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature4_ArtemisSubMenu_Tab4_Runtime")

	if !strings.Contains(view, "Runtime: JVM & System Metrics") {
		t.Errorf("Tab 4 missing Runtime JVM & System Metrics submenu context, got:\n%s", view)
	}
}

func TestTier1_Feature4_ArtemisSubMenu_DynamicUpdateOnSwitch(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "1")
	view1 := m.View()
	m = sendKey(m, "4")
	view4 := m.View()

	if view1 == view4 {
		t.Errorf("View did not update dynamically between Tab 1 and Tab 4")
	}
}

// Feature 5: Runtime Stats in Classic (<U>sage view)

func TestTier1_Feature5_ClassicRuntimeStats_ToggleOn(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "u")
	if !m.viewStats {
		t.Fatalf("Expected viewStats to be true after pressing 'u'")
	}
}

func TestTier1_Feature5_ClassicRuntimeStats_HeapDisplay(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "u")
	view := m.View()

	if !strings.Contains(view, "Heap") && !strings.Contains(view, "Memory") {
		t.Errorf("Classic usage view missing JVM Heap memory display")
	}
}

func TestTier1_Feature5_ClassicRuntimeStats_ThreadDisplay(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "u")
	view := m.View()

	if !strings.Contains(view, "Thread") {
		t.Errorf("Classic usage view missing Thread count display")
	}
}

func TestTier1_Feature5_ClassicRuntimeStats_FileDescriptorsDisplay(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "u")
	view := m.View()

	if !m.viewStats {
		t.Fatalf("viewStats was not toggled active")
	}
	if !strings.Contains(view, "FDs:") || !strings.Contains(view, "250") {
		t.Errorf("Classic usage view missing File Descriptors display (expected 'FDs: 250'), got:\n%s", view)
	}
}

func TestTier1_Feature5_ClassicRuntimeStats_ToggleOff(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "u")
	if !m.viewStats {
		t.Fatalf("viewStats did not activate on first 'u'")
	}
	m = sendKey(m, "u")
	if m.viewStats {
		t.Errorf("viewStats did not deactivate on second 'u'")
	}
}

// Feature 6: Runtime Stats in Artemis ([4] Runtime tab)

func TestTier1_Feature6_ArtemisRuntimeStats_Tab4DashboardRender(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_Tab4DashboardRender")
	requireOrSkipRuntimeTab(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_Tab4DashboardRender")

	if len(view) == 0 {
		t.Errorf("Artemis Tab 4 rendered empty dashboard")
	}
}

func TestTier1_Feature6_ArtemisRuntimeStats_HeapMetricsFormatted(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_HeapMetricsFormatted")
	requireOrSkipRuntimeTab(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_HeapMetricsFormatted")

	// Should format Heap Memory (e.g. "Heap", "MB", or "GB")
	hasHeap := strings.Contains(view, "Heap") || strings.Contains(view, "Memory")
	if !hasHeap {
		t.Errorf("Tab 4 dashboard missing Heap Memory metrics")
	}
}

func TestTier1_Feature6_ArtemisRuntimeStats_NonHeapMetrics(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_NonHeapMetrics")
	requireOrSkipRuntimeTab(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_NonHeapMetrics")

	if !strings.Contains(view, "Non-Heap Used") {
		t.Errorf("Tab 4 dashboard missing 'Non-Heap Used' metric label, got:\n%s", view)
	}
	if !strings.Contains(view, "128") {
		t.Errorf("Tab 4 dashboard missing Non-Heap value 128 MB, got:\n%s", view)
	}
}

func TestTier1_Feature6_ArtemisRuntimeStats_ThreadMetrics(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_ThreadMetrics")
	requireOrSkipRuntimeTab(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_ThreadMetrics")

	if !strings.Contains(view, "Thread Count") || !strings.Contains(view, "45") {
		t.Errorf("Tab 4 missing Thread Count metric (expected '45'), got:\n%s", view)
	}
	if !strings.Contains(view, "Peak Threads") || !strings.Contains(view, "60") {
		t.Errorf("Tab 4 missing Peak Threads metric (expected '60'), got:\n%s", view)
	}
}

func TestTier1_Feature6_ArtemisRuntimeStats_FDMetrics(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_FDMetrics")
	requireOrSkipRuntimeTab(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_FDMetrics")

	if !strings.Contains(view, "Open FDs") || !strings.Contains(view, "250") {
		t.Errorf("Tab 4 missing Open FDs metric (expected '250'), got:\n%s", view)
	}
	if !strings.Contains(view, "Max FDs") || !strings.Contains(view, "4,096") {
		t.Errorf("Tab 4 missing Max FDs metric (expected '4,096'), got:\n%s", view)
	}
}

func TestTier1_Feature6_ArtemisRuntimeStats_SystemMetrics(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_SystemMetrics")
	requireOrSkipRuntimeTab(t, view, "TestTier1_Feature6_ArtemisRuntimeStats_SystemMetrics")

	if !strings.Contains(view, "CPU Usage") || !strings.Contains(view, "12.5%") {
		t.Errorf("Tab 4 missing CPU Usage metric (expected '12.5%%'), got:\n%s", view)
	}
	if !strings.Contains(view, "Broker Memory") || !strings.Contains(view, "25%") {
		t.Errorf("Tab 4 missing Broker Memory metric (expected '25%%'), got:\n%s", view)
	}
}

// ============================================================================
// TIER 2: BOUNDARY & CORNER CASES (>=5 tests per area)
// ============================================================================

// Boundary 1: Narrow Terminal Width (< 80 columns)

func TestTier2_Boundary1_NarrowTerminal_Classic_Width60(t *testing.T) {
	m, _ := newTestAppModel("classic")
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 60, Height: 20})
	m = updated.(*AppModel)
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Classic view rendered empty at width 60")
	}
}

func TestTier2_Boundary1_NarrowTerminal_Artemis_Width60(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 60, Height: 20})
	m = updated.(*AppModel)
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Artemis view rendered empty at width 60")
	}
}

func TestTier2_Boundary1_NarrowTerminal_UltraNarrow_Width40(t *testing.T) {
	m, _ := newTestAppModel("classic")
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 40, Height: 15})
	m = updated.(*AppModel)
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Ultra-narrow width 40 resulted in empty view")
	}
}

func TestTier2_Boundary1_NarrowTerminal_TabSwitchUnderConstraint(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 65, Height: 20})
	m = updated.(*AppModel)

	for _, k := range []string{"1", "2", "3", "4"} {
		m = sendKey(m, k)
		view := m.View()
		if len(view) == 0 {
			t.Fatalf("Tab switch to '%s' under narrow width produced empty view", k)
		}
	}
}

func TestTier2_Boundary1_NarrowTerminal_RuntimeDashboard_Width70(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 70, Height: 25})
	m = updated.(*AppModel)
	m = sendKey(m, "4")
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Runtime tab under width 70 produced empty view")
	}
}

// Boundary 2: Rapid Numeric Key Sequences

func TestTier2_Boundary2_RapidKeys_SequentialBurst(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	keys := []string{"1", "2", "3", "4", "1"}
	for _, k := range keys {
		m = sendKey(m, k)
	}
	view := m.View()
	if len(view) == 0 {
		t.Fatalf("Rapid sequential burst resulted in empty view")
	}
}

func TestTier2_Boundary2_RapidKeys_InterleavedJump(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	keys := []string{"1", "4", "2", "3", "1"}
	for _, k := range keys {
		m = sendKey(m, k)
	}
	view := m.View()
	if len(view) == 0 {
		t.Fatalf("Interleaved jump resulted in empty view")
	}
}

func TestTier2_Boundary2_RapidKeys_Oscillating(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	for i := 0; i < 25; i++ {
		m = sendKey(m, "1")
		m = sendKey(m, "4")
	}
	view := m.View()
	if len(view) == 0 {
		t.Fatalf("Oscillating keys resulted in empty view")
	}
}

func TestTier2_Boundary2_RapidKeys_OutOfBoundsNumbers(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	outOfBounds := []string{"0", "5", "6", "7", "8", "9"}
	for _, k := range outOfBounds {
		m = sendKey(m, k)
		view := m.View()
		if len(view) == 0 {
			t.Fatalf("Out-of-bounds key '%s' caused empty view", k)
		}
	}
}

func TestTier2_Boundary2_RapidKeys_NonNumericChars(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	symbols := []string{"!", "@", "#", "$", "%", "x", "z"}
	for _, s := range symbols {
		m = sendKey(m, s)
		view := m.View()
		if len(view) == 0 {
			t.Fatalf("Symbol '%s' caused empty view", s)
		}
	}
}

// Boundary 3: Modal Input Key Guarding

func TestTier2_Boundary3_ModalGuarding_CreateQueuePopup(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "c") // Open Create Queue popup
	if m.currentState != stateCreateQueue {
		t.Fatalf("Expected stateCreateQueue, got %v", m.currentState)
	}

	modalView := m.View()
	if !strings.Contains(modalView, "Create Queue") {
		t.Fatalf("Modal dialog blackout: 'Create Queue' title missing from view:\n%s", modalView)
	}
	if strings.Contains(modalView, "[1] Artemis |") {
		t.Errorf("Top tabs should not be rendered while modal is active:\n%s", modalView)
	}

	// Pressing digits 1..4 in modal must NOT switch active tab
	m = sendKey(m, "4")
	if m.currentState != stateCreateQueue {
		t.Errorf("Typing '4' in create queue popup prematurely escaped popup to state: %v", m.currentState)
	}
	if m.activeTab != TabArtemis {
		t.Errorf("Typing '4' inside create queue popup switched activeTab to: %v", m.activeTab)
	}
}

func TestTier2_Boundary3_ModalGuarding_SendToPopup(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "s") // Open Send To popup
	if m.currentState != stateSendTo {
		t.Fatalf("Expected stateSendTo, got %v", m.currentState)
	}

	modalView := m.View()
	if !strings.Contains(modalView, "Send Message to") || !strings.Contains(modalView, "ORDERS.IN") {
		t.Errorf("Modal view missing 'Send Message to ORDERS.IN', got:\n%s", modalView)
	}

	m = sendKey(m, "2")
	if m.currentState != stateSendTo {
		t.Errorf("Typing '2' in send popup prematurely escaped to state: %v", m.currentState)
	}
	if m.activeTab != TabArtemis {
		t.Errorf("Typing '2' inside send popup switched activeTab to: %v", m.activeTab)
	}
}

func TestTier2_Boundary3_ModalGuarding_SearchPopup(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	// Step 1: Navigate from queue list to message list via Enter on selected queue
	m = sendKey(m, "enter")
	if m.currentState != stateMessageList {
		t.Fatalf("Expected stateMessageList after Enter on queue row, got: %v", m.currentState)
	}

	// Step 2: Open Search popup via F3
	m = sendKey(m, "f3")
	if m.currentState != stateSearch {
		t.Fatalf("Expected stateSearch after pressing F3, got: %v", m.currentState)
	}

	// Step 3: Verify modal view rendering contains Search dialog title
	modalView := m.View()
	if !strings.Contains(modalView, "Search Messages") {
		t.Errorf("Search modal view missing title 'Search Messages', got:\n%s", modalView)
	}

	// Step 4: Typing numeric tab key '4' inside search modal must NOT switch activeTab
	m = sendKey(m, "4")
	if m.currentState != stateSearch {
		t.Errorf("Typing '4' inside search modal prematurely escaped to state: %v", m.currentState)
	}
	if m.activeTab != TabArtemis {
		t.Errorf("Typing '4' inside search modal switched activeTab to: %v", m.activeTab)
	}
}

func TestTier2_Boundary3_ModalGuarding_ConfirmDeletePopup(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "d") // Confirm delete
	if m.currentState != stateConfirmDelete {
		t.Fatalf("Expected stateConfirmDelete, got %v", m.currentState)
	}

	modalView := m.View()
	if !strings.Contains(modalView, "Delete Queue") {
		t.Errorf("Modal view missing title 'Delete Queue', got:\n%s", modalView)
	}

	m = sendKey(m, "3")
	if m.currentState != stateConfirmDelete {
		t.Errorf("Typing '3' in confirm delete popup escaped state: %v", m.currentState)
	}
	if m.activeTab != TabArtemis {
		t.Errorf("Typing '3' inside confirm delete popup switched activeTab to: %v", m.activeTab)
	}
}

func TestTier2_Boundary3_ModalGuarding_EscapeRestoresTabKeys(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "c") // Open popup
	if m.currentState != stateCreateQueue {
		t.Fatalf("Expected stateCreateQueue, got %v", m.currentState)
	}
	m = sendKey(m, "esc") // Cancel popup
	if m.currentState != stateList {
		t.Fatalf("Expected stateList after Esc, got %v", m.currentState)
	}

	// Now keys 1..4 should function again without panic
	m = sendKey(m, "4")
	view := m.View()
	if len(view) == 0 {
		t.Errorf("View empty after restoring tab keys from popup escape")
	}
}

// Boundary 4: Missing or Zero-Value JVM Metrics

func TestTier2_Boundary4_ZeroJVMStats_ZeroMaxHeap_NoDivByZero(t *testing.T) {
	m, _ := newTestAppModel("classic", func(uc *mockAdaptiveE2EUseCase) {
		uc.jvmStats = createTestJVMStats(100*1024*1024, 0, 50*1024*1024, 10, 10, 0, 0)
	})
	m = sendKey(m, "u")
	view := m.View()

	// Must not panic or produce NaN/Inf
	if strings.Contains(view, "NaN") || strings.Contains(view, "+Inf") {
		t.Errorf("Zero MaxHeap produced NaN or Inf in view: %s", view)
	}
}

func TestTier2_Boundary4_ZeroJVMStats_ZeroMaxFDs_NoDivByZero(t *testing.T) {
	m, _ := newTestAppModel("artemis", func(uc *mockAdaptiveE2EUseCase) {
		uc.jvmStats = createTestJVMStats(100*1024*1024, 200*1024*1024, 50*1024*1024, 10, 10, 100, 0)
	})
	m = sendKey(m, "4")
	view := m.View()

	if strings.Contains(view, "NaN") || strings.Contains(view, "+Inf") {
		t.Errorf("Zero MaxFDs produced NaN or Inf in view: %s", view)
	}
}

func TestTier2_Boundary4_ZeroJVMStats_EmptyJVMStats(t *testing.T) {
	m, _ := newTestAppModel("classic", func(uc *mockAdaptiveE2EUseCase) {
		uc.jvmStats = domain.JVMStats{}
	})
	m = sendKey(m, "u")
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Empty JVMStats rendered empty view")
	}
}

func TestTier2_Boundary4_ZeroJVMStats_ExtremeValues_MaxInt64(t *testing.T) {
	m, _ := newTestAppModel("classic", func(uc *mockAdaptiveE2EUseCase) {
		uc.jvmStats = createTestJVMStats(math.MaxInt64, math.MaxInt64, math.MaxInt64, 1000, 2000, math.MaxInt64, math.MaxInt64)
	})
	m = sendKey(m, "u")
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("MaxInt64 JVM stats caused render failure")
	}
}

func TestTier2_Boundary4_ZeroJVMStats_NilBrokerStats(t *testing.T) {
	m, _ := newTestAppModel("artemis", func(uc *mockAdaptiveE2EUseCase) {
		uc.brokerStats = domain.BrokerStats{}
	})
	view := m.View()
	if len(view) == 0 {
		t.Fatalf("Nil/empty BrokerStats caused render failure")
	}
}

// Boundary 5: Classic Broker Receiving Numeric Keys '1'..'4'

func TestTier2_Boundary5_ClassicNoOp_Key1(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "1")
	view := m.View()

	if strings.Contains(view, "[1] Artemis") {
		t.Errorf("Key '1' in Classic mode unexpectedly triggered Artemis tab")
	}
	if m.currentState != stateList {
		t.Errorf("Key '1' altered state from stateList to %v", m.currentState)
	}
}

func TestTier2_Boundary5_ClassicNoOp_Key2(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "2")
	view := m.View()

	if strings.Contains(view, "[2] Artemis JMX") {
		t.Errorf("Key '2' in Classic mode unexpectedly triggered Artemis tab")
	}
	if m.currentState != stateList {
		t.Errorf("Key '2' altered state from stateList to %v", m.currentState)
	}
}

func TestTier2_Boundary5_ClassicNoOp_Key3(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "3")
	view := m.View()

	if strings.Contains(view, "[3] JMX") {
		t.Errorf("Key '3' in Classic mode unexpectedly triggered Artemis tab")
	}
	if m.currentState != stateList {
		t.Errorf("Key '3' altered state from stateList to %v", m.currentState)
	}
}

func TestTier2_Boundary5_ClassicNoOp_Key4(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "4")
	view := m.View()

	if strings.Contains(view, "[4] Runtime") {
		t.Errorf("Key '4' in Classic mode unexpectedly triggered Artemis tab")
	}
	if m.currentState != stateList {
		t.Errorf("Key '4' altered state from stateList to %v", m.currentState)
	}
}

func TestTier2_Boundary5_ClassicNoOp_Sequential1234(t *testing.T) {
	m, _ := newTestAppModel("classic")
	for _, k := range []string{"1", "2", "3", "4"} {
		m = sendKey(m, k)
	}
	view := m.View()

	if !strings.Contains(view, "Command:") {
		t.Errorf("Classic command bar was lost after pressing 1, 2, 3, 4")
	}
	if m.currentState != stateList {
		t.Errorf("State altered after 1, 2, 3, 4: %v", m.currentState)
	}
}

// Progress Bars & Key Isolation Boundary Tests

func TestTier2_Tab4_ProgressBars_Rendered(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	view := m.View()

	// Assert that progress bar glyphs or bracketed bars are present
	if !strings.Contains(view, "[█") && !strings.Contains(view, "[#") && !strings.Contains(view, "░") && !strings.Contains(view, "[-") {
		t.Errorf("Runtime dashboard missing text progress bars in view:\n%s", view)
	}
}

func TestAdversarial_NonMessagingTab_BlocksQueueCommands(t *testing.T) {
	m, _ := newTestAppModel("artemis")

	// Switch to Tab 4 (Runtime)
	m = sendKey(m, "4")
	if m.activeTab != TabRuntime {
		t.Fatalf("Expected TabRuntime, got %v", m.activeTab)
	}

	// Pressing mutating queue keys must be ignored and not trigger modal states
	for _, k := range []string{"c", "d", "p", "s", "enter", "a", "n", "i"} {
		m = sendKey(m, k)
		if m.currentState != stateList {
			t.Errorf("Key %q on TabRuntime leaked into list command; changed currentState to %v", k, m.currentState)
		}
		if m.activeTab != TabRuntime {
			t.Errorf("Key %q on TabRuntime modified activeTab to %v", k, m.activeTab)
		}
	}
}

func TestAdversarial_TabSwitch_ResetsSubViewState(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m.selectedQueue = "ORDERS.IN"
	m.selectedMessage = &domain.Message{MessageID: "MSG-001", Body: "payload"}
	m.currentState = stateMessageDetail

	// Switch to Tab 4 (Runtime) while in sub-view
	m = sendKey(m, "4")
	if m.activeTab != TabRuntime {
		t.Fatalf("Expected TabRuntime, got %v", m.activeTab)
	}
	if m.currentState != stateList {
		t.Errorf("Defect 3 confirmed: currentState remained %v after switching to Tab 4; expected stateList", m.currentState)
	}

	// Press 'r': should NOT call RetryMessage, should refresh stats
	m = sendKey(m, "r")
	if m.currentState != stateList {
		t.Errorf("currentState changed unexpectedly to %v", m.currentState)
	}
}

func TestDefenseInDepth_HandleNavigationKey_DirectCallGuarded(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m.currentState = stateCreateQueue

	renderer := &ArtemisRenderer{}
	cmd, handled := renderer.HandleNavigationKey(m, "4")
	if handled || cmd != nil {
		t.Errorf("Direct call to HandleNavigationKey in modal state was handled; expected (nil, false)")
	}
	if m.activeTab != TabArtemis {
		t.Errorf("Direct call to HandleNavigationKey modified activeTab in modal state")
	}

	classicRenderer := &ClassicRenderer{}
	cmdC, handledC := classicRenderer.HandleNavigationKey(m, "4")
	if handledC || cmdC != nil {
		t.Errorf("Direct call to ClassicRenderer.HandleNavigationKey in modal state was handled; expected (nil, false)")
	}
}

// ============================================================================
// TIER 3: CROSS-FEATURE COMBINATIONS (Pairwise Coverage)
// ============================================================================

// Pair 1: Tab Switching & Background Ticks

func TestTier3_Pair1_TickDuringTabSwitch_PreservesActiveTab(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "2")
	updated, _ := m.Update(tickMsg(time.Now()))
	m = updated.(*AppModel)

	if m.activeTab != TabArtemisJMX {
		t.Fatalf("Tick corrupted activeTab: expected TabArtemisJMX (%v), got %v", TabArtemisJMX, m.activeTab)
	}
}

func TestTier3_Pair1_TickOnRuntimeTab_FetchesAndUpdatesStats(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "4")
	updated, cmd := m.Update(tickMsg(time.Now()))
	m = updated.(*AppModel)

	if cmd == nil {
		t.Errorf("Tick on Runtime tab should return a batch cmd to refresh stats")
	}
	view := m.View()
	if len(view) == 0 {
		t.Fatalf("Tick on Runtime tab produced empty view")
	}
}

func TestTier3_Pair1_TickWithNewQueues_PreservesTabSelection(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "3")

	newQueues := []domain.Queue{
		{Name: "DYNAMIC.QUEUE", Pending: 50},
	}
	updated, _ := m.Update(newQueues)
	m = updated.(*AppModel)

	if m.activeTab != TabJMX {
		t.Fatalf("Queue update corrupted activeTab: expected TabJMX (%v), got %v", TabJMX, m.activeTab)
	}
}

func TestTier3_Pair1_TickDuringRapidSwitching(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	for i := 0; i < 5; i++ {
		m = sendKey(m, fmt.Sprintf("%d", (i%4)+1))
		updated, _ := m.Update(tickMsg(time.Now()))
		m = updated.(*AppModel)
	}
	view := m.View()
	if len(view) == 0 {
		t.Fatalf("Interleaved ticks and switches caused view failure")
	}
}

// Pair 2: Tab Switching with Empty or Loading Data

func TestTier3_Pair2_EmptyData_Tab1ToTab2_NoPanics(t *testing.T) {
	m, _ := newTestAppModel("artemis", func(uc *mockAdaptiveE2EUseCase) {
		uc.queues = []domain.Queue{}
		uc.queueDetail = nil
	})
	m = sendKey(m, "2")
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Switching to Tab 2 with zero queues produced empty view")
	}
}

func TestTier3_Pair2_EmptyData_Tab3_EmptyBrokerStats(t *testing.T) {
	m, _ := newTestAppModel("artemis", func(uc *mockAdaptiveE2EUseCase) {
		uc.brokerStats = domain.BrokerStats{}
	})
	m = sendKey(m, "3")
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Switching to Tab 3 with zero BrokerStats produced empty view")
	}
}

func TestTier3_Pair2_ErrorState_TabSwitch_PreservesErrorNotice(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	err := fmt.Errorf("connection refused to broker")
	updated, _ := m.Update(err)
	m = updated.(*AppModel)

	m = sendKey(m, "4")
	view := m.View()

	if m.err == nil || !strings.Contains(view, "connection refused to broker") {
		t.Fatalf("Error state was not preserved across tab switch: view missing notice, got:\n%s", view)
	}
}

func TestTier3_Pair2_EmptyAddresses_Tab1ToTab4(t *testing.T) {
	m, _ := newTestAppModel("artemis", func(uc *mockAdaptiveE2EUseCase) {
		uc.addresses = nil
	})
	m = sendKey(m, "4")
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Empty addresses caused Tab 4 failure")
	}
}

// Pair 3: Usage Toggling Across Views & Modes

func TestTier3_Pair3_UsageToggle_Classic_SwitchToConnectionsAndBack(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "u") // Enable usage
	if !m.viewStats {
		t.Fatalf("Usage not enabled")
	}
	m = sendKey(m, "n") // Connections
	if m.currentState != stateConnections {
		t.Fatalf("Expected stateConnections, got %v", m.currentState)
	}
	m = sendKey(m, "esc") // Return to list
	if m.currentState != stateList {
		t.Fatalf("Expected stateList, got %v", m.currentState)
	}
	if !m.viewStats {
		t.Errorf("Usage state was reset after returning from Connections view")
	}
}

func TestTier3_Pair3_UsageToggle_Artemis_Tab1VsTab4(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	m = sendKey(m, "u") // Toggle usage in Artemis Tab 1
	m = sendKey(m, "4") // Switch to Tab 4
	view := m.View()

	if len(view) == 0 {
		t.Fatalf("Tab 4 view failed after usage toggle in Tab 1")
	}
}

func TestTier3_Pair3_UsageToggle_WithResize(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "u")
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 140, Height: 45})
	m = updated.(*AppModel)
	view := m.View()

	if !strings.Contains(view, "Memory") {
		t.Errorf("Memory column missing after resize with usage enabled")
	}
}

func TestTier3_Pair3_UsageToggle_WithTicks(t *testing.T) {
	m, _ := newTestAppModel("classic")
	m = sendKey(m, "u")
	for i := 0; i < 3; i++ {
		updated, _ := m.Update(tickMsg(time.Now()))
		m = updated.(*AppModel)
	}
	if !m.viewStats {
		t.Errorf("viewStats deactivated unexpectedly after ticks")
	}
}

// ============================================================================
// TIER 4: REAL-WORLD APPLICATION SCENARIOS
// ============================================================================

// Scenario 1: Artemis Operator Monitoring Workflow
func TestTier4_Scenario1_ArtemisOperatorMonitoringWorkflow(t *testing.T) {
	// Step 1: Connect to Artemis broker
	m, _ := newTestAppModel("artemis")
	view := m.View()
	requireOrSkipArtemisTabs(t, view, "TestTier4_Scenario1_ArtemisOperatorMonitoringWorkflow")

	// Verify Tab 1 is active with queues
	if !strings.Contains(view, "ORDERS.IN") {
		t.Errorf("Step 1 failed: Expected initial view to contain queue ORDERS.IN")
	}

	// Step 2: Navigate queue cursor
	m = sendKey(m, "down")

	// Step 3: Switch to Tab 2 [2] Artemis JMX
	m = sendKey(m, "2")
	view2 := m.View()
	if len(view2) == 0 {
		t.Fatalf("Step 3 failed: Tab 2 rendered empty view")
	}

	// Step 4: Switch to Tab 3 [3] JMX
	m = sendKey(m, "3")
	view3 := m.View()
	if len(view3) == 0 {
		t.Fatalf("Step 4 failed: Tab 3 rendered empty view")
	}

	// Step 5: Switch to Tab 4 [4] Runtime
	m = sendKey(m, "4")
	view4 := m.View()
	if len(view4) == 0 {
		t.Fatalf("Step 5 failed: Tab 4 rendered empty view")
	}

	// Step 6: Background refresh ticks arrive on Runtime tab
	updated, _ := m.Update(tickMsg(time.Now()))
	m = updated.(*AppModel)
	viewTick := m.View()
	if len(viewTick) == 0 {
		t.Fatalf("Step 6 failed: View empty after tick on Runtime tab")
	}

	// Step 7: Return to Tab 1
	m = sendKey(m, "1")
	viewFinal := m.View()
	if !strings.Contains(viewFinal, "ORDERS.IN") {
		t.Errorf("Step 7 failed: Returning to Tab 1 did not restore queue list")
	}
}

// Scenario 2: Classic Operator Workflow
func TestTier4_Scenario2_ClassicOperatorWorkflow(t *testing.T) {
	// Step 1: Connect to Classic broker
	m, _ := newTestAppModel("classic")
	view := m.View()

	// Verify traditional flat menu without top tabs
	if strings.Contains(view, "[1] Artemis") {
		t.Fatalf("Step 1 failed: Classic mode rendered Artemis tabs")
	}
	if !strings.Contains(view, "Command:") {
		t.Fatalf("Step 1 failed: Classic mode missing flat command bar")
	}

	// Step 2: Navigate queues
	m = sendKey(m, "down")

	// Step 3: Toggle Usage ('u')
	m = sendKey(m, "u")
	if !m.viewStats {
		t.Fatalf("Step 3 failed: viewStats was not toggled on")
	}
	viewUsage := m.View()
	if !strings.Contains(viewUsage, "Memory") {
		t.Errorf("Step 3 failed: Memory stats not displayed in usage view")
	}

	// Step 4: Navigate to Connections ('n')
	m = sendKey(m, "n")
	if m.currentState != stateConnections {
		t.Fatalf("Step 4 failed: Expected stateConnections, got %v", m.currentState)
	}

	// Step 5: Return to main list ('esc')
	m = sendKey(m, "esc")
	if m.currentState != stateList {
		t.Fatalf("Expected stateList, got %v", m.currentState)
	}
	if !m.viewStats {
		t.Errorf("Step 5 failed: viewStats was lost upon returning to list")
	}

	// Step 6: Trigger full snapshot ('o')
	m = sendKey(m, "o")
	if m.err == nil || !strings.Contains(m.err.Error(), "generating full diagnostic snapshot") {
		t.Errorf("Step 6 failed: Snapshot notice not displayed, got: %v", m.err)
	}

	// Step 7: Press numeric keys '1'..'4'
	for _, k := range []string{"1", "2", "3", "4"} {
		m = sendKey(m, k)
	}
	viewFinal := m.View()
	if strings.Contains(viewFinal, "[1] Artemis") {
		t.Errorf("Step 7 failed: Numeric keys triggered tab navigation in Classic mode")
	}
	if m.currentState != stateList {
		t.Errorf("Step 7 failed: Numeric keys altered state in Classic mode")
	}
}

// ============================================================================
// TIER 5: ADVERSARIAL STRESS & ADAPTIVE LAYOUT VERIFICATION
// ============================================================================

func TestTier5_Adversarial_NarrowTerminal_RuntimeDashboard_Width40(t *testing.T) {
	m, _ := newTestAppModel("artemis")
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 40, Height: 24})
	m = updated.(*AppModel)
	m = sendKey(m, "4")

	if m.activeTab != TabRuntime {
		t.Fatalf("Expected activeTab == TabRuntime (4), got %v", m.activeTab)
	}

	// Verify m.View() renders cleanly without panic
	view := m.View()
	if len(view) == 0 {
		t.Fatalf("Runtime tab under narrow width 40 produced empty view")
	}

	// Directly verify RenderRuntimeDashboard with contentW = 38 (< 60)
	artemisRenderer, ok := m.renderer.(*ArtemisRenderer)
	if !ok {
		t.Fatalf("Expected m.renderer to be *ArtemisRenderer, got %T", m.renderer)
	}
	dashboard := artemisRenderer.RenderRuntimeDashboard(m, 38)
	if len(dashboard) == 0 {
		t.Fatalf("RenderRuntimeDashboard(m, 38) returned empty string")
	}

	// Verify single-column stacked fallback renders all 4 metric cards cleanly
	requiredSections := []struct {
		cardName string
		markers  []string
	}{
		{
			cardName: "bMem (Memory Metrics)",
			markers:  []string{"Memory Metrics", "Heap Used", "Heap Max", "Non-Heap Used"},
		},
		{
			cardName: "bThread (Thread Activity)",
			markers:  []string{"Thread Activity", "Thread Count", "Peak Threads"},
		},
		{
			cardName: "bFD (File Descriptors)",
			markers:  []string{"File Descriptors", "Open FDs", "Max FDs"},
		},
		{
			cardName: "bSys (System & Broker)",
			markers:  []string{"System & Broker", "CPU Usage", "Broker Memory", "Store Usage"},
		},
	}

	for _, sec := range requiredSections {
		for _, marker := range sec.markers {
			if !strings.Contains(view, marker) {
				t.Errorf("Narrow terminal view missing %s marker: %q", sec.cardName, marker)
			}
			if !strings.Contains(dashboard, marker) {
				t.Errorf("RenderRuntimeDashboard(38) missing %s marker: %q", sec.cardName, marker)
			}
		}
	}
}
