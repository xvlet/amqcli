package ui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type jmxTargetsMockUseCase struct {
	*parityMockUseCase
	attrsByTarget map[string][]domain.JMXAttribute
	opsByTarget   map[string][]domain.JMXOperation
	attrCalls     []string
	opsCalls      []string
	execCalls     []struct {
		targetType, name, rt, op string
	}
}

func newJMXTargetsMock() *jmxTargetsMockUseCase {
	return &jmxTargetsMockUseCase{
		parityMockUseCase: &parityMockUseCase{},
		attrsByTarget:     make(map[string][]domain.JMXAttribute),
		opsByTarget:       make(map[string][]domain.JMXOperation),
	}
}

func (m *jmxTargetsMockUseCase) GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error) {
	m.attrCalls = append(m.attrCalls, targetType+":"+name)
	if attrs, ok := m.attrsByTarget[targetType+":"+name]; ok {
		return attrs, nil
	}
	return m.attrsByTarget[targetType], nil
}

func (m *jmxTargetsMockUseCase) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	m.opsCalls = append(m.opsCalls, targetType+":"+queueName)
	if ops, ok := m.opsByTarget[targetType+":"+queueName]; ok {
		return ops, nil
	}
	return m.opsByTarget[targetType], nil
}

func (m *jmxTargetsMockUseCase) ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error) {
	m.execCalls = append(m.execCalls, struct {
		targetType, name, rt, op string
	}{targetType, queueName, routingType, operation})
	return "ok", nil
}

func drainCmd(m tea.Model, cmd tea.Cmd, depth int) tea.Model {
	if cmd == nil || depth <= 0 {
		return m
	}
	msg := cmd()
	if msg == nil {
		return m
	}
	if batch, ok := msg.(tea.BatchMsg); ok {
		for _, sub := range batch {
			m = drainCmd(m, sub, depth-1)
		}
		return m
	}
	next, nextCmd := m.Update(msg)
	return drainCmd(next, nextCmd, depth-1)
}

func TestArtemisJMX_AutoTargetsAddressFromAddressesTab(t *testing.T) {
	uc := newJMXTargetsMock()
	uc.attrsByTarget["address:ORDERS.ADDR"] = []domain.JMXAttribute{
		{Name: "Address", Value: "ORDERS.ADDR"},
		{Name: "Paused", Value: "false"},
		{Name: "RoutedMessageCount", Value: "42"},
	}
	uc.opsByTarget["address:ORDERS.ADDR"] = []domain.JMXOperation{
		{Name: "block", ReturnType: "void", Desc: "Block address"},
		{Name: "unblock", ReturnType: "void", Desc: "Unblock address"},
	}

	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:6161", "dev", false)
	var mod tea.Model = app
	mod, _ = mod.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	mod, _ = mod.Update([]domain.Address{
		{Name: "ORDERS.ADDR", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1},
	})
	mod.(*ArtemisAppModel).currentState = artemisStateAddresses

	// Pressing '2' from Addresses tab auto-targets Address in [2] Artemis JMX.
	mod, cmd := mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
	mod = drainCmd(mod, cmd, 4)

	a := mod.(*ArtemisAppModel)
	if a.activeTab != TabArtemisJMX || a.currentArtemisJMXTargetType() != "address" {
		t.Fatalf("expected TabArtemisJMX with target=address, got tab=%v target=%q", a.activeTab, a.currentArtemisJMXTargetType())
	}
	if a.inspectedAddressName() != "ORDERS.ADDR" {
		t.Fatalf("expected inspectedAddressName=ORDERS.ADDR, got %q", a.inspectedAddressName())
	}
	view := a.View()
	if !strings.Contains(view, "[Address] ORDERS.ADDR") || !strings.Contains(view, "RoutedMessageCount") {
		t.Fatalf("expected Address JMX attributes in view, got:\n%s", view)
	}

	// Switch to Operations sub-tab -> lists Address operations.
	mod, cmd = mod.Update(tea.KeyMsg{Type: tea.KeyTab})
	mod = drainCmd(mod, cmd, 4)
	opsView := mod.(*ArtemisAppModel).View()
	if !strings.Contains(opsView, "Address Operations: ORDERS.ADDR") || !strings.Contains(opsView, "block") {
		t.Fatalf("expected Address Operations view, got:\n%s", opsView)
	}
}

func TestArtemisJMX_CycleTargetTypeAndAcceptorConfirmation(t *testing.T) {
	uc := newJMXTargetsMock()
	uc.attrsByTarget["acceptor:amqp"] = []domain.JMXAttribute{
		{Name: "Name", Value: "amqp"},
		{Name: "Started", Value: "true"},
	}
	uc.attrsByTarget["acceptor:stomp"] = []domain.JMXAttribute{
		{Name: "Name", Value: "stomp"},
		{Name: "Started", Value: "true"},
	}
	uc.opsByTarget["acceptor:stomp"] = []domain.JMXOperation{
		{Name: "reload", ReturnType: "void", Desc: "Reload acceptor"},
		{Name: "start", ReturnType: "void", Desc: "Start acceptor"},
		{Name: "stop", ReturnType: "void", Desc: "Stop acceptor"},
	}

	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:6161", "dev", false)
	var mod tea.Model = app
	mod, _ = mod.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	mod, _ = mod.Update(artemisAcceptorsMsg{
		{Name: "amqp", Started: true},
		{Name: "stomp", Started: true},
	})
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})

	// Press 't' twice: queue -> address -> acceptor
	mod, cmd := mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	mod = drainCmd(mod, cmd, 4)
	if mod.(*ArtemisAppModel).currentArtemisJMXTargetType() != "address" {
		t.Fatalf("expected address after first 't', got %q", mod.(*ArtemisAppModel).currentArtemisJMXTargetType())
	}
	mod, cmd = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
	mod = drainCmd(mod, cmd, 4)
	if mod.(*ArtemisAppModel).currentArtemisJMXTargetType() != "acceptor" {
		t.Fatalf("expected acceptor after second 't', got %q", mod.(*ArtemisAppModel).currentArtemisJMXTargetType())
	}

	// Press ']' to cycle acceptor from amqp -> stomp
	mod, cmd = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("]")})
	mod = drainCmd(mod, cmd, 4)
	if mod.(*ArtemisAppModel).inspectedAcceptorName() != "stomp" {
		t.Fatalf("expected stomp after ']', got %q", mod.(*ArtemisAppModel).inspectedAcceptorName())
	}

	// Tab to Operations sub-tab
	mod, cmd = mod.Update(tea.KeyMsg{Type: tea.KeyTab})
	mod = drainCmd(mod, cmd, 4)

	// Press Enter on reload() -> MUST open 2-step confirmation, NOT execute immediately.
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if len(uc.execCalls) != 0 {
		t.Fatalf("acceptor op must not execute before confirmation, got %d calls", len(uc.execCalls))
	}
	if !mod.(*ArtemisAppModel).jmxOpConfirmPending {
		t.Fatalf("expected jmxOpConfirmPending=true")
	}
	confirmView := mod.(*ArtemisAppModel).View()
	if !strings.Contains(confirmView, "Confirm JMX Operation: reload()") || !strings.Contains(confirmView, "[acceptor] stomp") {
		t.Fatalf("expected confirmation dialog, got:\n%s", confirmView)
	}

	// Trailing Enter must be ignored; explicit 'y' executes.
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if len(uc.execCalls) != 0 {
		t.Fatalf("trailing Enter must not confirm acceptor operation")
	}
	mod, cmd = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	mod = drainCmd(mod, cmd, 4)
	if len(uc.execCalls) != 1 || uc.execCalls[0].targetType != "acceptor" || uc.execCalls[0].name != "stomp" || uc.execCalls[0].op != "reload()" {
		t.Fatalf("unexpected acceptor exec calls: %+v", uc.execCalls)
	}

	// Chart sub-tab for acceptor shows clean non-chartable message.
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyEsc})
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyTab})
	chartView := mod.(*ArtemisAppModel).View()
	if !strings.Contains(chartView, "No chartable time-series data for acceptor MBean.") {
		t.Fatalf("expected non-chartable acceptor message, got:\n%s", chartView)
	}

	// Read-only mode blocks acceptor mutating ops completely.
	roApp := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:6161", "dev", true)
	var roMod tea.Model = roApp
	roMod, _ = roMod.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	roMod, _ = roMod.Update(artemisAcceptorsMsg{{Name: "stomp", Started: true}})
	roMod.(*ArtemisAppModel).activeTab = TabArtemisJMX
	roMod.(*ArtemisAppModel).artemisJMXTargetType = "acceptor"
	roMod.(*ArtemisAppModel).artemisJMXSubTab = jmxSubOperations
	roMod, _ = roMod.Update(artemisJMXOpsMsg{targetType: "acceptor", name: "stomp", ops: uc.opsByTarget["acceptor:stomp"]})
	roMod, _ = roMod.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if roMod.(*ArtemisAppModel).jmxOpConfirmPending || roMod.(*ArtemisAppModel).err == nil {
		t.Fatalf("expected read-only mode to block acceptor reload()")
	}
}

func TestBrokerJMX_FullAttributesFilterAndEdit(t *testing.T) {
	uc := newJMXTargetsMock()
	uc.attrsByTarget["broker"] = []domain.JMXAttribute{
		{Name: "Active", Value: "true"},
		{Name: "GlobalMaxSize", Value: "1073741824"},
		{Name: "JournalType", Value: "ASYNCIO"},
		{Name: "MessageCounterSamplePeriod", Value: "10000", Writable: true},
		{Name: "SecurityEnabled", Value: "true"},
	}

	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:6161", "dev", false)
	var mod tea.Model = app
	mod, _ = mod.Update(tea.WindowSizeMsg{Width: 140, Height: 40})

	// Switch to [3] JMX -> fetches full broker attributes.
	mod, cmd := mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("3")})
	mod = drainCmd(mod, cmd, 4)

	view := mod.(*ArtemisAppModel).View()
	for _, want := range []string{"GlobalMaxSize", "JournalType", "SecurityEnabled", "MessageCounterSamplePeriod"} {
		if !strings.Contains(view, want) {
			t.Fatalf("expected broker attribute %q in [3] JMX view, got:\n%s", want, view)
		}
	}

	// Inline '/' filter narrows to MessageCounterSamplePeriod, then 'e' opens edit modal.
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	for _, r := range "SamplePeriod" {
		mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
	}
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyEnter})
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	editView := mod.(*ArtemisAppModel).View()
	if !strings.Contains(editView, "Edit Broker JMX Attribute: MessageCounterSamplePeriod") {
		t.Fatalf("expected edit modal for filtered MessageCounterSamplePeriod, got:\n%s", editView)
	}
}

func TestArtemisJMX_TickTargetAwareStaleOpsAndLiveAttrRefresh(t *testing.T) {
	uc := newJMXTargetsMock()
	uc.attrsByTarget["broker"] = []domain.JMXAttribute{
		{Name: "TotalMessageCount", Value: "10"},
	}
	uc.attrsByTarget["address:ADDR.A"] = []domain.JMXAttribute{
		{Name: "Address", Value: "ADDR.A"},
		{Name: "RoutedMessageCount", Value: "5"},
	}
	uc.opsByTarget["address:ADDR.A"] = []domain.JMXOperation{
		{Name: "purge", ReturnType: "long", Desc: "Purge address"},
	}

	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:6161", "dev", false)
	var mod tea.Model = app
	mod, _ = mod.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	mod, _ = mod.Update([]domain.Queue{{Name: "Q.1", RoutingType: "ANYCAST"}})
	mod, _ = mod.Update([]domain.Address{{Name: "ADDR.A", RoutingTypes: []string{"ANYCAST"}}})

	// 1. Mid #1: Tick on TabArtemisJMX with target=address & subTab=Operations must query address ops (NOT queue ops).
	a := mod.(*ArtemisAppModel)
	a.activeTab = TabArtemisJMX
	a.currentState = artemisStateList
	a.artemisJMXTargetType = "address"
	a.artemisJMXAddress = "ADDR.A"
	a.artemisJMXSubTab = jmxSubOperations
	a.queueOps = nil
	a.isFetching = false

	mod, cmd := mod.Update(tickMsg(time.Now()))
	mod = drainCmd(mod, cmd, 3)

	sawAddrOps := false
	for _, c := range uc.opsCalls {
		if c == "queue:Q.1" {
			t.Fatalf("tick on address target must NOT query queue ops; opsCalls=%v", uc.opsCalls)
		}
		if c == "address:ADDR.A" {
			sawAddrOps = true
		}
	}
	if !sawAddrOps {
		t.Fatalf("expected tick to query address:ADDR.A ops; opsCalls=%v", uc.opsCalls)
	}

	// 2. Mid #2: Stale artemisJMXOpsMsg from another target must NOT overwrite current address ops.
	mod, _ = mod.Update(artemisJMXOpsMsg{
		targetType: "queue",
		name:       "Q.1",
		ops:        []domain.JMXOperation{{Name: "staleQueueOp"}},
	})
	if len(mod.(*ArtemisAppModel).queueOps) != 1 || mod.(*ArtemisAppModel).queueOps[0].Name != "purge" {
		t.Fatalf("stale ops overwrote active target ops: %+v", mod.(*ArtemisAppModel).queueOps)
	}

	// 3. Mid #3: Tick on TabJMX Attributes refreshes brokerJMXAttrs in real time.
	a = mod.(*ArtemisAppModel)
	a.activeTab = TabJMX
	a.brokerJMXSubTab = jmxSubAttributes
	a.isFetching = false
	uc.attrsByTarget["broker"] = []domain.JMXAttribute{
		{Name: "TotalMessageCount", Value: "99"},
	}
	mod, cmd = mod.Update(tickMsg(time.Now()))
	mod = drainCmd(mod, cmd, 3)
	if !strings.Contains(mod.(*ArtemisAppModel).View(), "99") {
		t.Fatalf("expected live broker attribute value 99 after tick refresh, got:\n%s", mod.(*ArtemisAppModel).View())
	}
}

func TestArtemisJMX_DestructiveZeroArgOpsRequireConfirmAcrossTargets(t *testing.T) {
	uc := newJMXTargetsMock()
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:6161", "dev", false)
	var mod tea.Model = app
	mod, _ = mod.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	mod, _ = mod.Update([]domain.Address{{Name: "ADDR.PURGE", RoutingTypes: []string{"ANYCAST"}}})
	mod, _ = mod.Update([]domain.Queue{{Name: "Q.DEST", RoutingType: "ANYCAST"}})

	// Address purge() must require explicit 'y' confirmation (not instant on Enter).
	a := mod.(*ArtemisAppModel)
	a.activeTab = TabArtemisJMX
	a.artemisJMXTargetType = "address"
	a.artemisJMXAddress = "ADDR.PURGE"
	a.artemisJMXSubTab = jmxSubOperations
	mod, _ = mod.Update(artemisJMXOpsMsg{
		targetType: "address",
		name:       "ADDR.PURGE",
		ops:        []domain.JMXOperation{{Name: "purge", ReturnType: "long"}},
	})
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if len(uc.execCalls) != 0 || !mod.(*ArtemisAppModel).jmxOpConfirmPending {
		t.Fatalf("expected address purge() to require confirmation, execCalls=%d pending=%v", len(uc.execCalls), mod.(*ArtemisAppModel).jmxOpConfirmPending)
	}
	// Cancel with 'n' -> 0 executions.
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	if len(uc.execCalls) != 0 || mod.(*ArtemisAppModel).jmxOpConfirmPending {
		t.Fatalf("expected cancel to clear confirmation without executing")
	}

	// Queue removeAllMessages() must also require explicit 'y' confirmation.
	a = mod.(*ArtemisAppModel)
	a.artemisJMXTargetType = "queue"
	a.selectedQueue = "Q.DEST"
	mod, _ = mod.Update(artemisJMXOpsMsg{
		targetType: "queue",
		name:       "Q.DEST",
		ops:        []domain.JMXOperation{{Name: "removeAllMessages", ReturnType: "int"}},
	})
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if len(uc.execCalls) != 0 || !mod.(*ArtemisAppModel).jmxOpConfirmPending {
		t.Fatalf("expected queue removeAllMessages() to require confirmation")
	}
	mod, cmd := mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	mod = drainCmd(mod, cmd, 3)
	if len(uc.execCalls) != 1 || uc.execCalls[0].targetType != "queue" || uc.execCalls[0].op != "removeAllMessages()" {
		t.Fatalf("expected queue removeAllMessages() after 'y', got %+v", uc.execCalls)
	}
	if !mod.(*ArtemisAppModel).jmxOpResultOpen {
		t.Fatalf("expected jmxOpResultOpen=true after removeAllMessages() execution")
	}
}

func TestArtemisJMX_QueueFullAttrsAndWritableSourceOfTruth(t *testing.T) {
	uc := newJMXTargetsMock()
	uc.attrsByTarget["queue:Q.FULL"] = []domain.JMXAttribute{
		{Name: "AcknowledgeAttempts", Value: "7"},
		{Name: "RingSize", Value: "-1"},
	}
	uc.attrsByTarget["broker"] = []domain.JMXAttribute{
		{Name: "CustomWritableAttr", Value: "123", Writable: true},
		{Name: "MessageCounterSamplePeriod", Value: "10000", Writable: false},
	}

	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:6161", "dev", false)
	var mod tea.Model = app
	mod, _ = mod.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	mod, _ = mod.Update([]domain.Queue{{Name: "Q.FULL", RoutingType: "ANYCAST"}})

	// Low #1: Queue target shows full live JMX attributes when fetched.
	mod, cmd := mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
	mod = drainCmd(mod, cmd, 4)
	view := mod.(*ArtemisAppModel).View()
	if !strings.Contains(view, "AcknowledgeAttempts") || !strings.Contains(view, "RingSize") {
		t.Fatalf("expected full queue JMX attributes in [2] Artemis JMX view, got:\n%s", view)
	}

	// Low #2: JMXAttribute.Writable from adapter is authoritative for [3] JMX 'e' edit.
	mod, cmd = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("3")})
	mod = drainCmd(mod, cmd, 4)
	// Row 0 is CustomWritableAttr (Writable: true) -> edit opens.
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	if !strings.Contains(mod.(*ArtemisAppModel).View(), "Edit Broker JMX Attribute: CustomWritableAttr") {
		t.Fatalf("expected Writable=true attr to allow edit, got:\n%s", mod.(*ArtemisAppModel).View())
	}
	// Cancel edit, move to Row 1 (Writable: false) -> edit rejected.
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyEsc})
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyDown})
	mod, _ = mod.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	if mod.(*ArtemisAppModel).currentState == artemisStateJMXAttrEdit || mod.(*ArtemisAppModel).err == nil {
		t.Fatalf("expected Writable=false attr to be rejected for edit")
	}
}
