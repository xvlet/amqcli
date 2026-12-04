package ui

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

func leftClick(x, y int) tea.MouseMsg {
	return tea.MouseMsg{
		X:      x,
		Y:      y,
		Button: tea.MouseButtonLeft,
		Action: tea.MouseActionPress,
	}
}

func wheelDown(x, y int) tea.MouseMsg {
	return tea.MouseMsg{
		X:      x,
		Y:      y,
		Button: tea.MouseButtonWheelDown,
		Action: tea.MouseActionPress,
	}
}

func wheelUp(x, y int) tea.MouseMsg {
	return tea.MouseMsg{
		X:      x,
		Y:      y,
		Button: tea.MouseButtonWheelUp,
		Action: tea.MouseActionPress,
	}
}

func TestMouseZoneMap_HitBoundariesAndReset(t *testing.T) {
	var zm MouseZoneMap
	zm.Add("a", 2, 1, 10, 1) // X: [2,12), Y: [1,2)
	zm.Add("b", 8, 1, 10, 2) // overlaps "a" at X=[8,12), Y=1; last added wins
	zm.Add("empty", 0, 0, 0, 1)
	zm.Add("", 0, 0, 5, 1)

	if id, ok := zm.Hit(1, 1); ok || id != "" {
		t.Fatalf("expected miss at (1,1), got (%q, %v)", id, ok)
	}
	if id, ok := zm.Hit(2, 1); !ok || id != "a" {
		t.Fatalf("expected 'a' at (2,1), got (%q, %v)", id, ok)
	}
	if id, ok := zm.Hit(7, 1); !ok || id != "a" {
		t.Fatalf("expected 'a' at (7,1), got (%q, %v)", id, ok)
	}
	if id, ok := zm.Hit(8, 1); !ok || id != "b" {
		t.Fatalf("expected topmost 'b' at overlap (8,1), got (%q, %v)", id, ok)
	}
	if id, ok := zm.Hit(17, 2); !ok || id != "b" {
		t.Fatalf("expected 'b' at (17,2), got (%q, %v)", id, ok)
	}
	if id, ok := zm.Hit(18, 2); ok || id != "" {
		t.Fatalf("expected miss at exclusive X2 (18,2), got (%q, %v)", id, ok)
	}
	if id, ok := zm.Hit(10, 3); ok || id != "" {
		t.Fatalf("expected miss at exclusive Y2 (10,3), got (%q, %v)", id, ok)
	}

	if z, ok := zm.Find("a"); !ok || z.X1 != 2 || z.X2 != 12 {
		t.Fatalf("Find('a') returned unexpected zone: %+v, ok=%v", z, ok)
	}
	if len(zm.Zones()) != 2 {
		t.Fatalf("expected 2 valid zones, got %d", len(zm.Zones()))
	}

	zm.Reset()
	if _, ok := zm.Hit(5, 1); ok {
		t.Fatalf("expected miss after Reset()")
	}
	if len(zm.Zones()) != 0 {
		t.Fatalf("expected 0 zones after Reset(), got %d", len(zm.Zones()))
	}
}

func TestClickTracker_DoubleClickWindow(t *testing.T) {
	var ct clickTracker
	base := time.Now()

	if ct.Record("queues", 2, base) {
		t.Fatalf("first click must not be double-click")
	}
	if !ct.Record("queues", 2, base.Add(250*time.Millisecond)) {
		t.Fatalf("second click within 400ms on same target/row must be double-click")
	}
	// Third click immediately after double-click starts a fresh sequence.
	if ct.Record("queues", 2, base.Add(300*time.Millisecond)) {
		t.Fatalf("third click after double-click reset must not trigger another double-click")
	}
	// Different row resets sequence.
	if ct.Record("queues", 3, base.Add(350*time.Millisecond)) {
		t.Fatalf("different row must not be double-click")
	}
	// Outside 400ms window must not be double-click.
	if ct.Record("queues", 3, base.Add(900*time.Millisecond)) {
		t.Fatalf("click outside 400ms window must not be double-click")
	}
}

func TestRenderViewTabsAndShortcutBarWithZones_Wrapping(t *testing.T) {
	tabs := []ShortcutItem{
		{Key: "1", Label: "Status"},
		{Key: "2", Label: "Connections"},
		{Key: "3", Label: "Sessions"},
		{Key: "4", Label: "Producers"},
		{Key: "5", Label: "Consumers"},
	}

	plain := RenderViewTabs("Views:", tabs, 0, 34)
	var zm MouseZoneMap
	withZones := RenderViewTabsWithZones("Views:", tabs, 0, 34, 2, 10, "view:", &zm)
	if plain != withZones {
		t.Fatalf("RenderViewTabsWithZones output diverged from RenderViewTabs:\nwant:\n%s\ngot:\n%s", plain, withZones)
	}

	lines := strings.Split(withZones, "\n")
	if len(lines) < 2 {
		t.Fatalf("expected narrow width=34 to wrap into >=2 lines, got %d", len(lines))
	}
	for i := range tabs {
		z, ok := zm.Find(fmt.Sprintf("view:%d", i))
		if !ok {
			t.Fatalf("missing zone view:%d", i)
		}
		if z.X1 < 2 || z.Y1 < 10 || z.Y1 >= 10+len(lines) {
			t.Fatalf("zone view:%d out of expected bounds: %+v", i, z)
		}
		if hitID, hit := zm.Hit(z.X1, z.Y1); !hit || hitID != fmt.Sprintf("view:%d", i) {
			t.Fatalf("expected hit view:%d at (%d,%d), got (%q, %v)", i, z.X1, z.Y1, hitID, hit)
		}
	}

	// Verify wrapping moved later tabs to a greater Y line.
	z0, _ := zm.Find("view:0")
	z4, _ := zm.Find("view:4")
	if z4.Y1 <= z0.Y1 {
		t.Fatalf("expected wrapped tab view:4 (Y=%d) to be below view:0 (Y=%d)", z4.Y1, z0.Y1)
	}

	// Shortcut bar wrapping test.
	shortcuts := []ShortcutItem{
		{Key: "C", Label: "Create"},
		{Key: "S", Label: "Send"},
		{Key: "P", Label: "Purge"},
		{Key: "D", Label: "Delete"},
		{Key: "Enter", Label: "Browse"},
		{Key: "Esc", Label: "Back"},
	}
	plainSC := FormatShortcutBar(shortcuts, 30)
	zm.Reset()
	withZonesSC := FormatShortcutBarWithZones(shortcuts, 30, 2, 20, &zm)
	if plainSC != withZonesSC {
		t.Fatalf("FormatShortcutBarWithZones output diverged from FormatShortcutBar")
	}
	zC, okC := zm.Find("shortcut:C")
	zEsc, okEsc := zm.Find("shortcut:Esc")
	if !okC || !okEsc {
		t.Fatalf("missing shortcut zones: C=%v Esc=%v", okC, okEsc)
	}
	if zEsc.Y1 <= zC.Y1 {
		t.Fatalf("expected wrapped shortcut:Esc (Y=%d) below shortcut:C (Y=%d)", zEsc.Y1, zC.Y1)
	}
}

func TestShortcutKeyToMsg(t *testing.T) {
	cases := []struct {
		key      string
		wantOK   bool
		wantText string
	}{
		{"Enter", true, "enter"},
		{"Esc", true, "esc"},
		{"Esc/Tab", true, "esc"},
		{"Tab", true, "tab"},
		{"Space", true, " "},
		{"/", true, "/"},
		{"C", true, "C"},
		{"q", true, "q"},
		{"↑/↓", false, ""},
		{"1-4", false, ""},
	}
	for _, tc := range cases {
		msg, ok := shortcutKeyToMsg(tc.key)
		if ok != tc.wantOK {
			t.Fatalf("shortcutKeyToMsg(%q) ok=%v, want %v", tc.key, ok, tc.wantOK)
		}
		if ok && msg.String() != tc.wantText {
			t.Fatalf("shortcutKeyToMsg(%q).String()=%q, want %q", tc.key, msg.String(), tc.wantText)
		}
	}
}

func TestResolveTableClickedRow_WithScroll(t *testing.T) {
	cols := []table.Column{
		{Title: "Name", Width: 20},
		{Title: "Count", Width: 8},
	}
	rows := make([]table.Row, 30)
	for i := range rows {
		rows[i] = table.Row{fmt.Sprintf("queue.item.%02d", i), fmt.Sprintf("%d", i*10)}
	}
	tbl := table.New(
		table.WithColumns(cols),
		table.WithRows(rows),
		table.WithFocused(true),
		table.WithHeight(6),
	)

	// Unscrolled: relY=2 should map to row 2.
	if got, ok := resolveTableClickedRow(tbl, 2); !ok || got != 2 {
		t.Fatalf("unscrolled relY=2: got (%d, %v), want (2, true)", got, ok)
	}

	// Scroll down past the viewport height.
	for i := 0; i < 15; i++ {
		tbl.MoveDown(1)
	}
	// Resolve visible row 0 and check it matches the first visible data line in tbl.View().
	topIdx, ok := resolveTableClickedRow(tbl, 0)
	if !ok {
		t.Fatalf("expected scrolled relY=0 to resolve")
	}
	if topIdx == 0 {
		t.Fatalf("expected scrolled topIdx > 0 after 15 MoveDown calls, got 0")
	}
	lines := strings.Split(tbl.View(), "\n")
	if !strings.Contains(stripANSICSI(lines[1]), fmt.Sprintf("queue.item.%02d", topIdx)) {
		t.Fatalf("resolved topIdx=%d does not match visible row 0: %q", topIdx, stripANSICSI(lines[1]))
	}
	row3, ok := resolveTableClickedRow(tbl, 3)
	if !ok || row3 != topIdx+3 {
		t.Fatalf("expected relY=3 to map to %d, got (%d, %v)", topIdx+3, row3, ok)
	}

	// Short table: clicking below last row must return false.
	shortTbl := table.New(
		table.WithColumns(cols),
		table.WithRows(rows[:2]),
		table.WithFocused(true),
		table.WithHeight(6),
	)
	if _, ok := resolveTableClickedRow(shortTbl, 4); ok {
		t.Fatalf("expected click on empty space below last row to return false")
	}
}

func newMouseTestArtemisModel() *ArtemisAppModel {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			queues: []domain.Queue{
				{Name: "orders.q", Pending: 12, Consumers: 2, RoutingType: "ANYCAST"},
				{Name: "payments.q", Pending: 5, Consumers: 1, RoutingType: "ANYCAST"},
				{Name: "audit.q", Pending: 0, Consumers: 0, RoutingType: "ANYCAST"},
				{Name: "notify.q", Pending: 3, Consumers: 1, RoutingType: "ANYCAST"},
				{Name: "retry.q", Pending: 1, Consumers: 1, RoutingType: "ANYCAST"},
			},
			topics: []domain.Topic{
				{Name: "events.topic", ConsumerCount: 2},
				{Name: "alerts.topic", ConsumerCount: 1},
			},
			addresses: []domain.Address{
				{Name: "orders.q", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1},
				{Name: "events.topic", RoutingTypes: []string{"MULTICAST"}, BoundQueues: 2},
			},
			messages: []domain.Message{
				{MessageID: "msg-1", Body: "hello world"},
				{MessageID: "msg-2", Body: "second payload"},
			},
			sysProps: []domain.SystemProperty{
				{Key: "java.version", Value: "17.0.10"},
			},
			threads: []domain.ThreadInfo{
				{ID: 1, Name: "main", State: "RUNNABLE"},
			},
		},
		queueOps: []domain.JMXOperation{
			{Name: "countMessages", ReturnType: "long"},
		},
		brokerOps: []domain.JMXOperation{
			{Name: "getVersion", ReturnType: "String"},
		},
	}

	m := NewArtemisAppModel(uc, 5, "localhost:61616", "test", false, 0, false)
	m.Update(tea.WindowSizeMsg{Width: 140, Height: 42})
	m = drainSubTabCmd(m, m.fetchQueues())
	m = drainSubTabCmd(m, m.fetchTopics())
	m = drainSubTabCmd(m, m.fetchAddresses())
	return m
}

func TestArtemisMouse_TopTabsAndViewSubTabs(t *testing.T) {
	m := newMouseTestArtemisModel()
	_ = m.View()

	// Click top tabs [2], [3], [4], then back to [1].
	expectedTabs := []struct {
		zoneID string
		want   ArtemisTab
	}{
		{"topTab:1", TabArtemisJMX},
		{"topTab:2", TabJMX},
		{"topTab:3", TabRuntime},
		{"topTab:0", TabArtemis},
	}
	for _, tc := range expectedTabs {
		_ = m.View()
		z, ok := m.mouseZones.Find(tc.zoneID)
		if !ok {
			t.Fatalf("missing top tab zone %q", tc.zoneID)
		}
		_, _ = m.Update(leftClick(z.X1+1, z.Y1))
		if m.activeTab != tc.want {
			t.Fatalf("after clicking %q: activeTab=%v, want %v", tc.zoneID, m.activeTab, tc.want)
		}
	}

	// Click bottom Views tabs inside [1] Artemis (Status, Topics, Broker Diagram, Queues).
	viewCases := []struct {
		zoneID string
		want   artemisState
	}{
		{"view:0", artemisStateStatus},
		{"view:7", artemisStateTopics},
		{"view:8", artemisStateBrokerDiagram},
		{"view:6", artemisStateList},
	}
	for _, tc := range viewCases {
		_ = m.View()
		z, ok := m.mouseZones.Find(tc.zoneID)
		if !ok {
			t.Fatalf("missing view zone %q", tc.zoneID)
		}
		_, _ = m.Update(leftClick(z.X1+1, z.Y1))
		if m.currentState != tc.want {
			t.Fatalf("after clicking %q: currentState=%v, want %v", tc.zoneID, m.currentState, tc.want)
		}
	}

	// Switch to [4] Runtime and click sub-tabs: System Properties (subTab:1) & Threads (subTab:2).
	_ = m.View()
	zRuntime, ok := m.mouseZones.Find("topTab:3")
	if !ok {
		t.Fatalf("missing topTab:3")
	}
	_, _ = m.Update(leftClick(zRuntime.X1+1, zRuntime.Y1))
	_ = m.View()
	zSub1, ok := m.mouseZones.Find("subTab:1")
	if !ok {
		t.Fatalf("missing subTab:1 in Runtime")
	}
	_, _ = m.Update(leftClick(zSub1.X1+1, zSub1.Y1))
	if m.runtimeSubTab != runtimeSubSysProps {
		t.Fatalf("expected runtimeSubSysProps after clicking subTab:1, got %v", m.runtimeSubTab)
	}
	_ = m.View()
	zSub2, ok := m.mouseZones.Find("subTab:2")
	if !ok {
		t.Fatalf("missing subTab:2 in Runtime")
	}
	_, _ = m.Update(leftClick(zSub2.X1+1, zSub2.Y1))
	if m.runtimeSubTab != runtimeSubThreads {
		t.Fatalf("expected runtimeSubThreads after clicking subTab:2, got %v", m.runtimeSubTab)
	}

	// Switch to [2] Artemis JMX and click Operations (subTab:1).
	_ = m.View()
	zAJMX, _ := m.mouseZones.Find("topTab:1")
	_, _ = m.Update(leftClick(zAJMX.X1+1, zAJMX.Y1))
	_ = m.View()
	zOps, ok := m.mouseZones.Find("subTab:1")
	if !ok {
		t.Fatalf("missing subTab:1 in Artemis JMX")
	}
	_, _ = m.Update(leftClick(zOps.X1+1, zOps.Y1))
	if m.artemisJMXSubTab != jmxSubOperations {
		t.Fatalf("expected jmxSubOperations after clicking subTab:1, got %v", m.artemisJMXSubTab)
	}
}

func TestArtemisMouse_TableClickDoubleClickWheelAndShortcuts(t *testing.T) {
	m := newMouseTestArtemisModel()
	_ = m.View()

	if len(m.tableRegions) == 0 {
		t.Fatalf("expected queues tableRegion to be recorded")
	}
	reg := m.tableRegions[0]
	if reg.ID != "queues" {
		t.Fatalf("expected tableRegion 'queues', got %q", reg.ID)
	}

	// Single click on row 2 moves cursor to 2.
	_, _ = m.Update(leftClick(reg.X1+2, reg.Y1+2))
	if m.queueTable.Cursor() != 2 {
		t.Fatalf("expected queueTable cursor=2 after single click, got %d", m.queueTable.Cursor())
	}

	// Mouse wheel down scrolls cursor down, wheel up scrolls back up.
	_, _ = m.Update(wheelDown(reg.X1+2, reg.Y1+2))
	if m.queueTable.Cursor() <= 2 {
		t.Fatalf("expected wheelDown to move cursor past 2, got %d", m.queueTable.Cursor())
	}
	_, _ = m.Update(wheelUp(reg.X1+2, reg.Y1+2))
	if m.queueTable.Cursor() >= 4 {
		t.Fatalf("expected wheelUp to move cursor up, got %d", m.queueTable.Cursor())
	}

	// Double-click on row 1 enters MessageList.
	_, _ = m.Update(leftClick(reg.X1+2, reg.Y1+1))
	_, cmd := m.Update(leftClick(reg.X1+2, reg.Y1+1))
	m = drainSubTabCmd(m, cmd)
	if m.currentState != artemisStateMessageList {
		t.Fatalf("expected double-click on queue row to open artemisStateMessageList, got %v", m.currentState)
	}

	// Click bottom shortcut [Esc] Back to return to queue list.
	_ = m.View()
	zEsc, ok := m.mouseZones.Find("shortcut:Esc")
	if !ok {
		t.Fatalf("missing shortcut:Esc zone in MessageList")
	}
	_, _ = m.Update(leftClick(zEsc.X1+1, zEsc.Y1))
	if m.currentState != artemisStateList {
		t.Fatalf("expected shortcut:Esc click to return to artemisStateList, got %v", m.currentState)
	}
}

func TestArtemisMouse_DiagramToolbarStatusToggleAndModalGuard(t *testing.T) {
	m := newMouseTestArtemisModel()

	// 1. Broker Diagram toolbar clicks.
	m.currentState = artemisStateBrokerDiagram
	_ = m.View()

	origInternal := m.diagramShowInternal
	zInt, ok := m.mouseZones.Find("diagram:internal")
	if !ok {
		t.Fatalf("missing diagram:internal zone")
	}
	_, _ = m.Update(leftClick(zInt.X1+1, zInt.Y1))
	if m.diagramShowInternal == origInternal {
		t.Fatalf("expected clicking diagram:internal to toggle diagramShowInternal")
	}

	_ = m.View()
	origQueues := m.diagramShowQueues
	zQ, ok := m.mouseZones.Find("diagram:queues")
	if !ok {
		t.Fatalf("missing diagram:queues zone")
	}
	_, _ = m.Update(leftClick(zQ.X1+1, zQ.Y1))
	if m.diagramShowQueues == origQueues {
		t.Fatalf("expected clicking diagram:queues to toggle diagramShowQueues")
	}

	// 2. Status view Broker Network toggle + wheel scroll.
	m.currentState = artemisStateStatus
	m.statusNetworkExpanded = false
	_ = m.View()
	zNet, ok := m.mouseZones.Find("status:networkToggle")
	if !ok {
		t.Fatalf("missing status:networkToggle zone in Status view")
	}
	_, _ = m.Update(leftClick(zNet.X1+1, zNet.Y1))
	if !m.statusNetworkExpanded {
		t.Fatalf("expected clicking status:networkToggle to expand Broker Network")
	}

	// 3. Modal safety guard: open Create Queue form, click topTab:3 -> ignored, click shortcut:Esc -> closes modal.
	m.currentState = artemisStateList
	_ = m.View()
	zTab3, _ := m.mouseZones.Find("topTab:3")
	_, _ = m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'C'}})
	if m.currentState != artemisStateCreateQueue {
		t.Fatalf("expected artemisStateCreateQueue, got %v", m.currentState)
	}
	_ = m.View()
	_, _ = m.Update(leftClick(zTab3.X1+1, zTab3.Y1))
	if m.activeTab != TabArtemis || m.currentState != artemisStateCreateQueue {
		t.Fatalf("modal guard failed: background topTab click leaked during modal (tab=%v, state=%v)", m.activeTab, m.currentState)
	}
	zEsc, ok := m.mouseZones.Find("shortcut:Esc")
	if !ok {
		t.Fatalf("expected shortcut:Esc zone in modal")
	}
	_, _ = m.Update(leftClick(zEsc.X1+1, zEsc.Y1))
	if m.currentState != artemisStateList {
		t.Fatalf("expected shortcut:Esc click to close Create Queue modal, got %v", m.currentState)
	}
}

func drainClassicCmd(m *ClassicAppModel, cmd tea.Cmd) *ClassicAppModel {
	if cmd == nil {
		return m
	}
	msg := cmd()
	if msg == nil {
		return m
	}
	if batch, ok := msg.(tea.BatchMsg); ok {
		for _, sub := range batch {
			m = drainClassicCmd(m, sub)
		}
		return m
	}
	updated, next := m.Update(msg)
	if cm, ok := updated.(*ClassicAppModel); ok {
		m = cm
	}
	if next != nil {
		m = drainClassicCmd(m, next)
	}
	return m
}

func newMouseTestClassicModel() *ClassicAppModel {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "classic",
		queues: []domain.Queue{
			{Name: "classic.orders", Pending: 10, Consumers: 2},
			{Name: "classic.payments", Pending: 4, Consumers: 1},
			{Name: "classic.audit", Pending: 1, Consumers: 0},
			{Name: "classic.dlq", Pending: 7, Consumers: 0},
		},
		topics: []domain.Topic{
			{Name: "classic.events", ConsumerCount: 2},
			{Name: "classic.alerts", ConsumerCount: 1},
		},
		messages: []domain.Message{
			{MessageID: "c-msg-1", Body: "classic body 1"},
		},
		consumers: []domain.Consumer{
			{ClientID: "c1", ConnectionID: "conn-1"},
			{ClientID: "c2", ConnectionID: "conn-2"},
		},
		queueDetail: &domain.QueueDetail{
			Name: "classic.orders",
			Consumers: []domain.Consumer{
				{ClientID: "c1", ConnectionID: "conn-1"},
				{ClientID: "c2", ConnectionID: "conn-2"},
			},
			Producers: []domain.Producer{
				{ClientID: "p1", ProducerID: "prod-1"},
				{ClientID: "p2", ProducerID: "prod-2"},
			},
		},
	}

	m := NewClassicAppModel(uc, 5, "localhost:61613", "dev", false, 0, false)
	m.Update(tea.WindowSizeMsg{Width: 140, Height: 42})
	m = drainClassicCmd(m, m.fetchQueues())
	m = drainClassicCmd(m, m.fetchTopics())
	return m
}

func TestClassicMouse_TabsShortcutsTableDoubleClickAndWheel(t *testing.T) {
	m := newMouseTestClassicModel()
	_ = m.View()

	// 1. Click Topic tab (classicTab:1), then Queue tab (classicTab:0).
	zTopic, ok := m.mouseZones.Find("classicTab:1")
	if !ok {
		t.Fatalf("missing classicTab:1 zone")
	}
	_, _ = m.Update(leftClick(zTopic.X1+1, zTopic.Y1))
	if m.activeSubTab != 1 || m.currentState != classicStateTopics {
		t.Fatalf("expected classicStateTopics after clicking classicTab:1, got subTab=%d state=%v", m.activeSubTab, m.currentState)
	}

	// Double-click Topic row 0 -> enters TopicDetail.
	_ = m.View()
	if len(m.tableRegions) == 0 || m.tableRegions[0].ID != "topics" {
		t.Fatalf("expected 'topics' tableRegion, got %+v", m.tableRegions)
	}
	tReg := m.tableRegions[0]
	_, _ = m.Update(leftClick(tReg.X1+2, tReg.Y1))
	_, _ = m.Update(leftClick(tReg.X1+2, tReg.Y1))
	if m.currentState != classicStateTopicDetail {
		t.Fatalf("expected double-click on topic row to open classicStateTopicDetail, got %v", m.currentState)
	}

	// Click shortcut [Esc] Back -> returns to classicStateTopics.
	_ = m.View()
	zEsc, ok := m.mouseZones.Find("shortcut:Esc")
	if !ok {
		t.Fatalf("missing shortcut:Esc in TopicDetail")
	}
	_, _ = m.Update(leftClick(zEsc.X1+1, zEsc.Y1))
	if m.currentState != classicStateTopics {
		t.Fatalf("expected shortcut:Esc to return to classicStateTopics, got %v", m.currentState)
	}

	// Click Queue tab (classicTab:0).
	_ = m.View()
	zQueue, ok := m.mouseZones.Find("classicTab:0")
	if !ok {
		t.Fatalf("missing classicTab:0 zone")
	}
	_, _ = m.Update(leftClick(zQueue.X1+1, zQueue.Y1))
	if m.activeSubTab != 0 || m.currentState != classicStateList {
		t.Fatalf("expected classicStateList after clicking classicTab:0, got subTab=%d state=%v", m.activeSubTab, m.currentState)
	}

	// 2. Bottom shortcut clicks: [U] Usage toggle & [n] Connections + [Esc] Back.
	_ = m.View()
	origStats := m.viewStats
	zUsage, ok := m.mouseZones.Find("shortcut:U")
	if !ok {
		t.Fatalf("missing shortcut:U zone")
	}
	_, _ = m.Update(leftClick(zUsage.X1+1, zUsage.Y1))
	if m.viewStats == origStats {
		t.Fatalf("expected clicking shortcut:U to toggle viewStats")
	}

	_ = m.View()
	zConn, ok := m.mouseZones.Find("shortcut:n")
	if !ok {
		t.Fatalf("missing shortcut:n zone")
	}
	_, _ = m.Update(leftClick(zConn.X1+1, zConn.Y1))
	if m.currentState != classicStateConnections {
		t.Fatalf("expected clicking shortcut:n to open classicStateConnections, got %v", m.currentState)
	}
	_ = m.View()
	zEscConn, ok := m.mouseZones.Find("shortcut:Esc")
	if !ok {
		t.Fatalf("missing shortcut:Esc in Connections")
	}
	_, _ = m.Update(leftClick(zEscConn.X1+1, zEscConn.Y1))
	if m.currentState != classicStateList {
		t.Fatalf("expected shortcut:Esc to return to classicStateList, got %v", m.currentState)
	}

	// 3. Queue table click, wheel scroll, and double-click -> MessageList.
	_ = m.View()
	if len(m.tableRegions) == 0 || m.tableRegions[0].ID != "queues" {
		t.Fatalf("expected 'queues' tableRegion, got %+v", m.tableRegions)
	}
	qReg := m.tableRegions[0]
	_, _ = m.Update(leftClick(qReg.X1+2, qReg.Y1+1))
	if m.queueTable.Cursor() != 1 {
		t.Fatalf("expected queueTable cursor=1, got %d", m.queueTable.Cursor())
	}
	_, _ = m.Update(wheelDown(qReg.X1+2, qReg.Y1+1))
	if m.queueTable.Cursor() <= 1 {
		t.Fatalf("expected wheelDown to scroll queueTable down, got %d", m.queueTable.Cursor())
	}
	_, _ = m.Update(wheelUp(qReg.X1+2, qReg.Y1+1))
	if m.queueTable.Cursor() >= 3 {
		t.Fatalf("expected wheelUp to scroll queueTable up, got %d", m.queueTable.Cursor())
	}
	_, _ = m.Update(leftClick(qReg.X1+2, qReg.Y1))
	_, _ = m.Update(leftClick(qReg.X1+2, qReg.Y1))
	if m.currentState != classicStateMessageList {
		t.Fatalf("expected double-click on queue row to enter classicStateMessageList, got %v", m.currentState)
	}
}

func TestClassicMouse_QueueInfoDualTableAndModalGuard(t *testing.T) {
	m := newMouseTestClassicModel()

	// 1. Open QueueInfo via 'I' and populate detail via command.
	_, cmd := m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'I'}})
	m = drainClassicCmd(m, cmd)
	_ = m.View()

	var consReg, prodReg tableRegion
	var hasCons, hasProd bool
	for _, r := range m.tableRegions {
		switch r.ID {
		case "consumers":
			consReg = r
			hasCons = true
		case "producers":
			prodReg = r
			hasProd = true
		}
	}
	if !hasCons || !hasProd {
		t.Fatalf("expected both consumers and producers tableRegions in QueueInfo, got %+v", m.tableRegions)
	}

	// Click producers table row 1 -> focus switches to producers (queueDetailTab == 1) and cursor == 1.
	_, _ = m.Update(leftClick(prodReg.X1+2, prodReg.Y1+1))
	if m.queueDetailTab != 1 || m.queueProducersTable.Cursor() != 1 {
		t.Fatalf("expected focus=1 and producers cursor=1, got tab=%d cursor=%d", m.queueDetailTab, m.queueProducersTable.Cursor())
	}

	// Click consumers table row 1 -> focus switches back to consumers (queueDetailTab == 0) and cursor == 1.
	_, _ = m.Update(leftClick(consReg.X1+2, consReg.Y1+1))
	if m.queueDetailTab != 0 || m.consumersTable.Cursor() != 1 {
		t.Fatalf("expected focus=0 and consumers cursor=1, got tab=%d cursor=%d", m.queueDetailTab, m.consumersTable.Cursor())
	}

	// 2. Modal safety guard: return to list, open Create Queue modal, verify background clicks ignored, Esc cancels.
	_, _ = m.handleKey(tea.KeyMsg{Type: tea.KeyEsc})
	_ = m.View()
	zTopic, _ := m.mouseZones.Find("classicTab:1")

	_, _ = m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'C'}})
	if m.currentState != classicStateCreateQueue {
		t.Fatalf("expected classicStateCreateQueue, got %v", m.currentState)
	}
	_ = m.View()
	_, _ = m.Update(leftClick(zTopic.X1+1, zTopic.Y1))
	if m.currentState != classicStateCreateQueue || m.activeSubTab != 0 {
		t.Fatalf("modal guard failed: background tab click leaked (state=%v, subTab=%d)", m.currentState, m.activeSubTab)
	}
	zEsc, ok := m.mouseZones.Find("shortcut:Esc")
	if !ok {
		t.Fatalf("expected shortcut:Esc in Create Queue modal")
	}
	_, _ = m.Update(leftClick(zEsc.X1+1, zEsc.Y1))
	if m.currentState != classicStateList {
		t.Fatalf("expected shortcut:Esc to close Create Queue modal, got %v", m.currentState)
	}
}

// TestMouseZones_PixelAccurateRenderedCoordinates verifies that recorded MouseZone
// and tableRegion coordinates align with the actual rendered lines in View().
func TestMouseZones_PixelAccurateRenderedCoordinates(t *testing.T) {
	// Artemis rendered coordinate check.
	am := newMouseTestArtemisModel()
	artemisView := am.View()
	artemisLines := strings.Split(artemisView, "\n")

	checkZoneText := func(label string, lines []string, z MouseZone, wantSubstr string) {
		t.Helper()
		if z.Y1 < 0 || z.Y1 >= len(lines) {
			t.Fatalf("%s: Y1=%d out of rendered range [0,%d)", label, z.Y1, len(lines))
		}
		plain := stripANSICSI(lines[z.Y1])
		runes := []rune(plain)
		if z.X1 < 0 || z.X1 >= len(runes) {
			t.Fatalf("%s: X1=%d out of line width %d: %q", label, z.X1, len(runes), plain)
		}
		endX := z.X2
		if endX > len(runes) {
			endX = len(runes)
		}
		slice := string(runes[z.X1:endX])
		if !strings.Contains(slice, wantSubstr) {
			t.Fatalf("%s at (%d..%d, %d): got %q, want substring %q (full line: %q)", label, z.X1, z.X2, z.Y1, slice, wantSubstr, plain)
		}
	}

	if z, ok := am.mouseZones.Find("topTab:0"); !ok {
		t.Fatalf("Artemis missing topTab:0")
	} else {
		checkZoneText("Artemis topTab:0", artemisLines, z, "Artemis")
	}
	if z, ok := am.mouseZones.Find("topTab:3"); !ok {
		t.Fatalf("Artemis missing topTab:3")
	} else {
		checkZoneText("Artemis topTab:3", artemisLines, z, "Runtime")
	}
	if z, ok := am.mouseZones.Find("view:0"); !ok {
		t.Fatalf("Artemis missing view:0")
	} else {
		checkZoneText("Artemis view:0", artemisLines, z, "Status")
	}
	if z, ok := am.mouseZones.Find("shortcut:q"); !ok {
		t.Fatalf("Artemis missing shortcut:q")
	} else {
		checkZoneText("Artemis shortcut:q", artemisLines, z, "[q]")
	}
	if len(am.tableRegions) == 0 {
		t.Fatalf("Artemis missing queues tableRegion")
	} else {
		reg := am.tableRegions[0]
		if reg.Y1 < 0 || reg.Y1 >= len(artemisLines) {
			t.Fatalf("Artemis tableRegion Y1=%d out of bounds (%d lines)", reg.Y1, len(artemisLines))
		}
		row0Line := stripANSICSI(artemisLines[reg.Y1])
		if !strings.Contains(row0Line, "orders.q") {
			t.Fatalf("Artemis tableRegion row 0 at Y=%d expected 'orders.q', got %q", reg.Y1, row0Line)
		}
	}

	// Classic rendered coordinate check.
	cm := newMouseTestClassicModel()
	classicView := cm.View()
	classicLines := strings.Split(classicView, "\n")

	if z, ok := cm.mouseZones.Find("classicTab:0"); !ok {
		t.Fatalf("Classic missing classicTab:0")
	} else {
		checkZoneText("Classic classicTab:0", classicLines, z, "Queue")
	}
	if z, ok := cm.mouseZones.Find("classicTab:1"); !ok {
		t.Fatalf("Classic missing classicTab:1")
	} else {
		checkZoneText("Classic classicTab:1", classicLines, z, "Topic")
	}
	if z, ok := cm.mouseZones.Find("shortcut:q"); !ok {
		t.Fatalf("Classic missing shortcut:q")
	} else {
		checkZoneText("Classic shortcut:q", classicLines, z, "[q]")
	}
	if len(cm.tableRegions) == 0 {
		t.Fatalf("Classic missing queues tableRegion")
	} else {
		reg := cm.tableRegions[0]
		if reg.Y1 < 0 || reg.Y1 >= len(classicLines) {
			t.Fatalf("Classic tableRegion Y1=%d out of bounds (%d lines)", reg.Y1, len(classicLines))
		}
		row0Line := stripANSICSI(classicLines[reg.Y1])
		if !strings.Contains(row0Line, "classic.orders") {
			t.Fatalf("Classic tableRegion row 0 at Y=%d expected 'classic.orders', got %q", reg.Y1, row0Line)
		}
	}
}

func TestArtemisMouse_DualTableFocusSyncAndClassicTimeDeletePopupVisibility(t *testing.T) {
	// 1. Artemis QueueInfo dual-table click must sync Focus()/Blur() on both tables.
	am := newMouseTestArtemisModel()
	am.currentState = artemisStateQueueInfo
	am.selectedQueue = "orders.q"
	_, _ = am.Update(&domain.QueueDetail{
		Name: "orders.q",
		Consumers: []domain.Consumer{
			{ConsumerID: "c-1", ClientID: "client-a", RemoteAddress: "127.0.0.1:50001"},
		},
		Producers: []domain.Producer{
			{ProducerID: "p-1", ClientID: "prod-a", RemoteAddress: "127.0.0.1:50002", SentCount: 4},
		},
	})
	_ = am.View()

	var consReg, prodReg tableRegion
	var hasCons, hasProd bool
	for _, r := range am.tableRegions {
		switch r.ID {
		case "consumers":
			consReg = r
			hasCons = true
		case "producers":
			prodReg = r
			hasProd = true
		}
	}
	if !hasCons || !hasProd {
		t.Fatalf("expected consumers and producers tableRegions in Artemis QueueInfo, got %+v", am.tableRegions)
	}

	_, _ = am.Update(leftClick(prodReg.X1+2, prodReg.Y1))
	if am.queueDetailTab != 1 || !am.queueProducersTable.Focused() || am.consumersTable.Focused() {
		t.Fatalf("expected producers focused and consumers blurred, got tab=%d prodFocused=%v consFocused=%v",
			am.queueDetailTab, am.queueProducersTable.Focused(), am.consumersTable.Focused())
	}

	_, _ = am.Update(leftClick(consReg.X1+2, consReg.Y1))
	if am.queueDetailTab != 0 || !am.consumersTable.Focused() || am.queueProducersTable.Focused() {
		t.Fatalf("expected consumers focused and producers blurred, got tab=%d consFocused=%v prodFocused=%v",
			am.queueDetailTab, am.consumersTable.Focused(), am.queueProducersTable.Focused())
	}

	// 2. Classic viewTimeDeletePopup must not render focused input with invisible dark AppTheme.Background foreground.
	origProfile := lipgloss.ColorProfile()
	t.Cleanup(func() { lipgloss.SetColorProfile(origProfile) })
	lipgloss.SetColorProfile(termenv.TrueColor)

	cm := newMouseTestClassicModel()
	cm.currentState = classicStateTimeDeletePopup
	cm.timeDeleteFocus = 0
	cm.timeDeleteVal = "30"
	cm.timeDeleteUnit = "d"

	popup := cm.viewTimeDeletePopup()
	// AppTheme.Background is #181926 (RGB 24;25;38). It must not appear as a foreground escape sequence on the input line.
	if strings.Contains(popup, "38;2;24;25;38") {
		t.Errorf("viewTimeDeletePopup still uses dark AppTheme.Background as foreground:\n%q", popup)
	}
	plain := stripANSICSI(popup)
	for _, want := range []string{"Delete By Time", "30", "(d)ays"} {
		if !strings.Contains(plain, want) {
			t.Errorf("viewTimeDeletePopup missing %q:\n%s", want, plain)
		}
	}
}
