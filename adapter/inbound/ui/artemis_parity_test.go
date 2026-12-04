package ui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type parityMockUseCase struct {
	mockAdaptiveE2EUseCase

	connTotal     int
	connTruncated bool
	connWarning   string
	connKnown     bool

	producers []domain.Producer
	topology  []domain.TopologyResource

	createdQueueOpts []domain.CreateQueueOptions
	createdAddresses []struct{ name, rt string }
	deletedAddresses []struct {
		name  string
		force bool
	}
	sentToAddress []struct {
		addr, rt, body string
		headers        map[string]string
	}
	closedSessions []struct{ connID, sessID string }
	expiredCalls   []struct{ queue, rt, filter string }
	priorityCalls  []struct {
		queue, rt, msgID string
		priority         int
	}
	jmxWriteCalls []struct {
		targetType, queueName, rt, attr string
		val                             interface{}
	}
}

func (m *parityMockUseCase) GetConnectionsMeta() (int, bool, string, bool) {
	known := m.connKnown || m.connTotal > 0 || m.connTruncated || m.connWarning != ""
	return m.connTotal, m.connTruncated, m.connWarning, known
}

func (m *parityMockUseCase) GetAllProducers() ([]domain.Producer, error) {
	return m.producers, m.err
}

func (m *parityMockUseCase) GetTopologyResources() ([]domain.TopologyResource, error) {
	return m.topology, m.err
}

func (m *parityMockUseCase) CreateQueueWithOptions(opts domain.CreateQueueOptions) error {
	m.createdQueueOpts = append(m.createdQueueOpts, opts)
	return m.err
}

func (m *parityMockUseCase) CreateAddress(name, routingTypes string) error {
	m.createdAddresses = append(m.createdAddresses, struct{ name, rt string }{name, routingTypes})
	return m.err
}

func (m *parityMockUseCase) DeleteAddress(name string, force bool) error {
	m.deletedAddresses = append(m.deletedAddresses, struct {
		name  string
		force bool
	}{name, force})
	return m.err
}

func (m *parityMockUseCase) SendToAddress(addressName, routingType, body string, headers map[string]string) error {
	m.sentToAddress = append(m.sentToAddress, struct {
		addr, rt, body string
		headers        map[string]string
	}{addressName, routingType, body, headers})
	return m.err
}

func (m *parityMockUseCase) CloseSession(connectionID, sessionID string) error {
	m.closedSessions = append(m.closedSessions, struct{ connID, sessID string }{connectionID, sessionID})
	return m.err
}

func (m *parityMockUseCase) ExpireMessages(queueName, routingType, filter string) (int, error) {
	m.expiredCalls = append(m.expiredCalls, struct{ queue, rt, filter string }{queueName, routingType, filter})
	return 3, m.err
}

func (m *parityMockUseCase) ChangeMessagePriority(queueName, routingType, messageID string, newPriority int) error {
	m.priorityCalls = append(m.priorityCalls, struct {
		queue, rt, msgID string
		priority         int
	}{queueName, routingType, messageID, newPriority})
	return m.err
}

func (m *parityMockUseCase) GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error) {
	return nil, m.err
}

func (m *parityMockUseCase) WriteJMXAttribute(targetType, queueName, routingType, attribute string, value interface{}) error {
	m.jmxWriteCalls = append(m.jmxWriteCalls, struct {
		targetType, queueName, rt, attr string
		val                             interface{}
	}{targetType, queueName, routingType, attribute, value})
	return m.err
}

func newParityTestApp(uc *parityMockUseCase, readOnly bool) *ArtemisAppModel {
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", readOnly)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	return m.(*ArtemisAppModel)
}

func TestParity_ConnectionsTruncationWarningBadge(t *testing.T) {
	uc := &parityMockUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			connections: []domain.Connection{
				{Name: "conn-1", ClientID: "cli-1", Protocol: "CORE", SessionCount: 2, RemoteAddress: "10.0.0.1:1234"},
				{Name: "conn-2", ClientID: "cli-2", Protocol: "AMQP", SessionCount: 1, RemoteAddress: "10.0.0.2:5672"},
			},
		},
		connTotal:     500,
		connTruncated: true,
		connWarning:   "results capped at 100",
	}
	app := newParityTestApp(uc, false)
	cmd := app.switchArtemisView(artemisStateConnections)
	if cmd == nil {
		t.Fatal("expected fetchConnections command")
	}
	m := executeTestCmd(app, cmd)
	app = m.(*ArtemisAppModel)

	if !app.connTruncated || app.connTotal != 500 {
		t.Fatalf("expected connTruncated=true, connTotal=500, got truncated=%v total=%d", app.connTruncated, app.connTotal)
	}
	view := stripANSI(app.View())
	if !strings.Contains(view, "Partial/Capped (shown 2 / total 500)") {
		t.Errorf("expected truncation badge in Connections view, got:\n%s", view)
	}
	if !strings.Contains(view, "results capped at 100") {
		t.Errorf("expected warning text in Connections view, got:\n%s", view)
	}
}

func TestParity_AddressesCRUDAndSend(t *testing.T) {
	uc := &parityMockUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			addresses: []domain.Address{
				{Name: "orders.addr", RoutingTypes: []string{"ANYCAST", "MULTICAST"}, BoundQueues: 1, Messages: 5},
			},
		},
	}

	t.Run("CreateAddress with routing type cycling", func(t *testing.T) {
		app := newParityTestApp(uc, false)
		app.currentState = artemisStateAddresses
		m, _ := app.Update(uc.addresses)
		app = m.(*ArtemisAppModel)

		// Press 'C' to open Create Address
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("C")})
		app = m.(*ArtemisAppModel)
		if app.currentState != artemisStateCreateAddress {
			t.Fatalf("expected artemisStateCreateAddress, got %v", app.currentState)
		}
		m, _ = typeString(app, "billing.addr")
		// Tab to Routing Types and press Space twice -> ANYCAST,MULTICAST
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeySpace})
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeySpace})
		// Enter (to OK) + Enter (submit)
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = m.(*ArtemisAppModel)

		if len(uc.createdAddresses) != 1 || uc.createdAddresses[0].name != "billing.addr" || uc.createdAddresses[0].rt != "ANYCAST,MULTICAST" {
			t.Fatalf("unexpected CreateAddress calls: %+v", uc.createdAddresses)
		}
		if app.currentState != artemisStateAddresses {
			t.Errorf("expected return to artemisStateAddresses, got %v", app.currentState)
		}
	})

	t.Run("DeleteAddress with force toggle", func(t *testing.T) {
		app := newParityTestApp(uc, false)
		app.currentState = artemisStateAddresses
		m, _ := app.Update(uc.addresses)
		app = m.(*ArtemisAppModel)

		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("D")})
		app = m.(*ArtemisAppModel)
		if app.currentState != artemisStateConfirmDeleteAddress {
			t.Fatalf("expected artemisStateConfirmDeleteAddress, got %v", app.currentState)
		}
		// Toggle force with 'f'
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("f")})
		// Confirm with 'y'
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
		_ = m.(*ArtemisAppModel)

		if len(uc.deletedAddresses) != 1 || uc.deletedAddresses[0].name != "orders.addr" || !uc.deletedAddresses[0].force {
			t.Fatalf("unexpected DeleteAddress calls: %+v", uc.deletedAddresses)
		}
	})

	t.Run("Create Queue on selected address via Q", func(t *testing.T) {
		app := newParityTestApp(uc, false)
		app.currentState = artemisStateAddresses
		m, _ := app.Update(uc.addresses)
		app = m.(*ArtemisAppModel)

		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("Q")})
		app = m.(*ArtemisAppModel)
		if app.currentState != artemisStateCreateQueue {
			t.Fatalf("expected artemisStateCreateQueue, got %v", app.currentState)
		}
		if app.createQueueForm.addressInput.Value() != "orders.addr" {
			t.Fatalf("expected prefilled address 'orders.addr', got %q", app.createQueueForm.addressInput.Value())
		}
		m, _ = typeString(app, "orders.sub.q")
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		_ = m.(*ArtemisAppModel)

		if len(uc.createdQueueOpts) != 1 || uc.createdQueueOpts[0].Address != "orders.addr" || uc.createdQueueOpts[0].Name != "orders.sub.q" {
			t.Fatalf("unexpected CreateQueueWithOptions calls: %+v", uc.createdQueueOpts)
		}
	})

	t.Run("SendToAddress via S", func(t *testing.T) {
		app := newParityTestApp(uc, false)
		app.currentState = artemisStateAddresses
		m, _ := app.Update(uc.addresses)
		app = m.(*ArtemisAppModel)

		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("S")})
		app = m.(*ArtemisAppModel)
		if app.currentState != artemisStateSendToAddress {
			t.Fatalf("expected artemisStateSendToAddress, got %v", app.currentState)
		}
		// Field 0 is prefilled ANYCAST; tab to headers, tab to body
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
		m, _ = typeString(m, "cid=ADDR-1")
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
		m, _ = typeString(m, "hello address")
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		_ = m.(*ArtemisAppModel)

		if len(uc.sentToAddress) != 1 || uc.sentToAddress[0].addr != "orders.addr" || uc.sentToAddress[0].body != "hello address" {
			t.Fatalf("unexpected SendToAddress calls: %+v", uc.sentToAddress)
		}
	})

	t.Run("ReadOnly blocks C, D, Q, S on Addresses", func(t *testing.T) {
		roUC := &parityMockUseCase{mockAdaptiveE2EUseCase: uc.mockAdaptiveE2EUseCase}
		app := newParityTestApp(roUC, true)
		app.currentState = artemisStateAddresses
		m, _ := app.Update(roUC.addresses)
		app = m.(*ArtemisAppModel)

		for _, key := range []string{"C", "D", "Q", "S"} {
			app.err = nil
			m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
			app = m.(*ArtemisAppModel)
			if app.err == nil || !strings.Contains(app.err.Error(), "read-only") {
				t.Errorf("Addresses key %q was not blocked in read-only mode (err=%v)", key, app.err)
			}
			if app.currentState != artemisStateAddresses {
				t.Errorf("Addresses key %q transitioned state to %v in read-only mode", key, app.currentState)
			}
		}
	})
}

func TestParity_ExtendedCreateQueueForm(t *testing.T) {
	uc := &parityMockUseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	app := newParityTestApp(uc, false)

	// Open Create Queue
	m, _ := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	app = m.(*ArtemisAppModel)

	// Field 0: Queue Name
	m, _ = typeString(app, "CUSTOM.Q")
	// Field 1: Address
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = typeString(m, "CUSTOM.ADDR")
	// Field 2: Routing Type -> toggle to MULTICAST
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeySpace})
	// Field 3: Filter
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = typeString(m, "region='US'")
	// Field 4: Durable -> toggle to false
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeySpace})
	// Field 5: Max Consumers -> backspace "-1" and type "5"
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	m, _ = typeString(m, "5")
	// Field 6: Purge On No Consumers -> toggle to true
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeySpace})
	// Enter (to OK) + Enter (submit)
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	_, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})

	if len(uc.createdQueueOpts) != 1 {
		t.Fatalf("expected 1 CreateQueueWithOptions call, got %d", len(uc.createdQueueOpts))
	}
	got := uc.createdQueueOpts[0]
	if got.Name != "CUSTOM.Q" || got.Address != "CUSTOM.ADDR" || got.RoutingType != "MULTICAST" ||
		got.Filter != "region='US'" || got.Durable != false || got.MaxConsumers != 5 || got.PurgeOnNoConsumers != true {
		t.Fatalf("unexpected CreateQueueOptions: %+v", got)
	}
}

func TestParity_SessionsDetailAndClose(t *testing.T) {
	uc := &parityMockUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			sessions: []domain.Session{
				{ID: "sess-1", ConnectionID: "conn-1", User: "admin", ConsumerCount: 2, ProducerCount: 1},
			},
			consumers: []domain.Consumer{
				{ConsumerID: "cons-exact", SessionID: "sess-1", ConnectionID: "conn-1", DestinationName: "Q.EXACT"},
				{ConsumerID: "cons-fallback", SessionID: "", ConnectionID: "conn-1", DestinationName: "Q.FALLBACK"},
				{ConsumerID: "cons-other", SessionID: "sess-99", ConnectionID: "conn-99", DestinationName: "Q.OTHER"},
			},
		},
		producers: []domain.Producer{
			{ProducerID: "prod-1", SessionID: "sess-1", ConnectionID: "conn-1", DestinationName: "Q.OUT", SentCount: 42, User: "admin"},
			{ProducerID: "prod-other", SessionID: "sess-99", ConnectionID: "conn-99", DestinationName: "Q.OTHER", SentCount: 1},
		},
	}

	app := newParityTestApp(uc, false)
	app.currentState = artemisStateSessions
	m, _ := app.Update(uc.sessions)
	app = m.(*ArtemisAppModel)

	// Enter -> Session Detail
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateSessionDetail {
		t.Fatalf("expected artemisStateSessionDetail, got %v", app.currentState)
	}
	if cmd != nil {
		m = executeTestCmd(app, cmd)
		app = m.(*ArtemisAppModel)
	}
	// Zero-Fake Policy: strict SessionID matching only (consumers with empty SessionID must NOT bleed across sessions)
	if len(app.sessionConsumersTable.Rows()) != 1 {
		t.Fatalf("expected 1 strictly matched consumer (no ConnectionID fallback bleed), got %d", len(app.sessionConsumersTable.Rows()))
	}
	if len(app.sessionProducersTable.Rows()) != 1 {
		t.Fatalf("expected 1 matched producer, got %d", len(app.sessionProducersTable.Rows()))
	}

	// Tab switches focus between Consumers (0) and Producers (1)
	if app.sessionDetailTab != 0 {
		t.Fatalf("expected initial sessionDetailTab=0, got %d", app.sessionDetailTab)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ArtemisAppModel)
	if app.sessionDetailTab != 1 {
		t.Fatalf("expected sessionDetailTab=1 after Tab, got %d", app.sessionDetailTab)
	}
	view := stripANSI(app.View())
	if !strings.Contains(view, "cons-exact") || !strings.Contains(view, "prod-1") {
		t.Errorf("expected session detail view to render consumer & producer rows:\n%s", view)
	}
	if strings.Contains(view, "cons-fallback") {
		t.Errorf("expected consumer with empty SessionID NOT to bleed into session detail:\n%s", view)
	}

	// Esc returns to Sessions
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateSessions {
		t.Fatalf("expected return to artemisStateSessions on Esc, got %v", app.currentState)
	}
	m, _ = app.Update(uc.sessions)
	app = m.(*ArtemisAppModel)

	// 'd' -> Close Session confirm -> 'y'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConfirmCloseSession {
		t.Fatalf("expected artemisStateConfirmCloseSession, got %v", app.currentState)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	_ = m.(*ArtemisAppModel)
	if len(uc.closedSessions) != 1 || uc.closedSessions[0].connID != "conn-1" || uc.closedSessions[0].sessID != "sess-1" {
		t.Fatalf("unexpected CloseSession calls: %+v", uc.closedSessions)
	}

	// Read-only guard
	roApp := newParityTestApp(uc, true)
	roApp.currentState = artemisStateSessions
	m, _ = roApp.Update(uc.sessions)
	roApp = m.(*ArtemisAppModel)
	m, _ = roApp.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	roApp = m.(*ArtemisAppModel)
	if roApp.err == nil || !strings.Contains(roApp.err.Error(), "read-only") {
		t.Errorf("expected read-only error on CloseSession, got %v", roApp.err)
	}
}

func TestParity_InlineFilterAndColumnSortPersistence(t *testing.T) {
	uc := &parityMockUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ZEBRA.Q", Address: "ZEBRA.Q", Pending: 10},
				{Name: "ALPHA.Q", Address: "ALPHA.Q", Pending: 30},
				{Name: "BETA.Q", Address: "BETA.Q", Pending: 20},
			},
			addresses: []domain.Address{
				{Name: "z.addr", BoundQueues: 1},
				{Name: "a.addr", BoundQueues: 3},
			},
			connections: []domain.Connection{
				{Name: "c2", ClientID: "z-cli", Protocol: "AMQP"},
				{Name: "c1", ClientID: "a-cli", Protocol: "CORE"},
			},
			sessions: []domain.Session{
				{ID: "s2", ConnectionID: "c2", User: "bob"},
				{ID: "s1", ConnectionID: "c1", User: "alice"},
			},
			consumers: []domain.Consumer{
				{ConsumerID: "k2", DestinationName: "Q2"},
				{ConsumerID: "k1", DestinationName: "Q1"},
			},
		},
		producers: []domain.Producer{
			{ProducerID: "p2", DestinationName: "Q2"},
			{ProducerID: "p1", DestinationName: "Q1"},
		},
	}

	app := newParityTestApp(uc, false)
	m, _ := app.Update(uc.queues)
	app = m.(*ArtemisAppModel)

	// Sort col 0 ascending ('s')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("s")})
	app = m.(*ArtemisAppModel)
	if !strings.Contains(app.queueTable.Columns()[0].Title, "▲") {
		t.Errorf("expected ascending indicator ▲ in col 0 header, got %q", app.queueTable.Columns()[0].Title)
	}
	if app.queueTable.Rows()[0][0] != "ALPHA.Q" {
		t.Errorf("expected ALPHA.Q first on asc sort, got %q", app.queueTable.Rows()[0][0])
	}

	// Sort col 0 descending ('s')
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("s")})
	app = m.(*ArtemisAppModel)
	if !strings.Contains(app.queueTable.Columns()[0].Title, "▼") {
		t.Errorf("expected descending indicator ▼ in col 0 header, got %q", app.queueTable.Columns()[0].Title)
	}
	if app.queueTable.Rows()[0][0] != "ZEBRA.Q" {
		t.Errorf("expected ZEBRA.Q first on desc sort, got %q", app.queueTable.Rows()[0][0])
	}

	// Inline filter '/' -> type "A" -> Enter (lock)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	m, _ = typeString(m, "beta")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if len(app.queueTable.Rows()) != 1 || app.queueTable.Rows()[0][0] != "BETA.Q" {
		t.Fatalf("expected 1 filtered row BETA.Q, got %+v", app.queueTable.Rows())
	}

	// Simulate auto-refresh tick delivering new queues -> filter & sort must persist!
	m, _ = app.Update([]domain.Queue{
		{Name: "ZEBRA.Q"},
		{Name: "BETA.2"},
		{Name: "BETA.1"},
	})
	app = m.(*ArtemisAppModel)
	if len(app.queueTable.Rows()) != 2 || app.queueTable.Rows()[0][0] != "BETA.2" {
		t.Fatalf("expected filter+desc sort to persist across refresh, got %+v", app.queueTable.Rows())
	}

	// Esc clears locked filter
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	app = m.(*ArtemisAppModel)
	if len(app.queueTable.Rows()) != 3 {
		t.Fatalf("expected Esc to clear locked filter and restore 3 rows, got %d", len(app.queueTable.Rows()))
	}

	// Verify sort + filter also work on the other 5 tables
	otherStates := []struct {
		state artemisState
		data  tea.Msg
	}{
		{artemisStateAddresses, uc.addresses},
		{artemisStateConnections, uc.connections},
		{artemisStateSessions, uc.sessions},
		{artemisStateConsumers, uc.consumers},
		{artemisStateProducers, uc.producers},
	}
	for _, tc := range otherStates {
		app.currentState = tc.state
		m, _ = app.Update(tc.data)
		app = m.(*ArtemisAppModel)
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("s")})
		app = m.(*ArtemisAppModel)
		tbl := app.tableForFilterableState(tc.state)
		if tbl == nil || !strings.Contains(tbl.Columns()[0].Title, "▲") {
			t.Errorf("state %v: expected ▲ sort indicator after pressing 's'", tc.state)
		}
	}
}

func TestParity_QueueAuxOpsAndExtendedCounters(t *testing.T) {
	uc := &parityMockUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "WORK.Q", RoutingType: "ANYCAST", Pending: 2},
			},
			queueDetail: &domain.QueueDetail{
				Name:                 "WORK.Q",
				QueueSize:            2,
				MessagesAdded:        1234,
				MessagesAcknowledged: 1200,
				DeliveringCount:      5,
				ScheduledCount:       7,
				MessagesExpired:      9,
				MessagesKilled:       3,
			},
			messages: []domain.Message{
				{MessageID: "ID:msg-1", Priority: 4, Body: "payload"},
			},
		},
	}

	app := newParityTestApp(uc, false)
	m, _ := app.Update(uc.queues)
	app = m.(*ArtemisAppModel)

	// 1. QueueInfo extended counters
	app.selectedQueue = "WORK.Q"
	app.currentState = artemisStateQueueInfo
	m, _ = app.Update(uc.queueDetail)
	app = m.(*ArtemisAppModel)
	infoView := stripANSI(app.View())
	for _, want := range []string{"Messages Added", "1,234", "Messages Acked", "1,200", "Delivering Count", "Scheduled Count", "Messages Expired", "Messages Killed"} {
		if !strings.Contains(infoView, want) {
			t.Errorf("QueueInfo missing %q:\n%s", want, infoView)
		}
	}

	// 2. Expire Messages ('E') from Queues list
	app.currentState = artemisStateList
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("E")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateExpireMessages {
		t.Fatalf("expected artemisStateExpireMessages, got %v", app.currentState)
	}
	m, _ = typeString(app, "priority=1")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if len(uc.expiredCalls) != 1 || uc.expiredCalls[0].queue != "WORK.Q" || uc.expiredCalls[0].filter != "priority=1" {
		t.Fatalf("unexpected ExpireMessages calls: %+v", uc.expiredCalls)
	}

	// 3. Change Priority ('H') from Message List
	app.selectedQueue = "WORK.Q"
	app.currentState = artemisStateMessageList
	m, _ = app.Update(uc.messages)
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("H")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateChangePriority {
		t.Fatalf("expected artemisStateChangePriority, got %v", app.currentState)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	m, _ = typeString(m, "8")
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	_ = m.(*ArtemisAppModel)
	if len(uc.priorityCalls) != 1 || uc.priorityCalls[0].msgID != "ID:msg-1" || uc.priorityCalls[0].priority != 8 {
		t.Fatalf("unexpected ChangeMessagePriority calls: %+v", uc.priorityCalls)
	}

	// 4. Read-only guards for E and H
	roApp := newParityTestApp(uc, true)
	m, _ = roApp.Update(uc.queues)
	roApp = m.(*ArtemisAppModel)
	m, _ = roApp.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("E")})
	roApp = m.(*ArtemisAppModel)
	if roApp.err == nil || !strings.Contains(roApp.err.Error(), "read-only") {
		t.Errorf("expected read-only error for E, got %v", roApp.err)
	}
	roApp.selectedQueue = "WORK.Q"
	roApp.currentState = artemisStateMessageList
	m, _ = roApp.Update(uc.messages)
	roApp = m.(*ArtemisAppModel)
	roApp.err = nil
	m, _ = roApp.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("H")})
	roApp = m.(*ArtemisAppModel)
	if roApp.err == nil || !strings.Contains(roApp.err.Error(), "read-only") {
		t.Errorf("expected read-only error for H, got %v", roApp.err)
	}
}

func boolPtr(b bool) *bool { return &b }

func TestParity_TopologyResourcesToggle(t *testing.T) {
	uc := &parityMockUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"},
		topology: []domain.TopologyResource{
			{Kind: "ClusterConnection", Name: "my-cluster", Started: boolPtr(true), Address: "jms", Details: map[string]string{"maxHops": "1"}},
			{Kind: "Bridge", Name: "br-1", Started: boolPtr(true), Address: "src.q", ForwardingAddress: "dst.q"},
			{Kind: "Divert", Name: "div-1", Started: nil, Address: "orders", ForwardingAddress: "audit"},
		},
	}

	for _, st := range []artemisState{artemisStateStatus, artemisStateBrokerDiagram} {
		app := newParityTestApp(uc, false)
		app.currentState = st
		m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
		app = m.(*ArtemisAppModel)
		if !app.topologyExpanded {
			t.Fatalf("state %v: expected topologyExpanded=true after 't'", st)
		}
		if cmd == nil {
			t.Fatalf("state %v: expected fetchTopologyResources cmd", st)
		}
		m = executeTestCmd(app, cmd)
		app = m.(*ArtemisAppModel)
		view := stripANSI(app.View())
		for _, want := range []string{"Topology Resources (3)", "my-cluster", "br-1", "src.q -> dst.q"} {
			if !strings.Contains(view, want) {
				t.Errorf("state %v: expected topology view to contain %q:\n%s", st, want, view)
			}
		}
	}
}

func int64Ptr(v int64) *int64 { return &v }

func TestParity_JMXAttributeInlineEdit(t *testing.T) {
	uc := &parityMockUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			brokerStats: domain.BrokerStats{
				BrokerName:                 "artemis-broker",
				Active:                     true,
				MessageCounterSamplePeriod: int64Ptr(10000),
			},
			queues: []domain.Queue{
				{Name: "EDIT.Q", RoutingType: "ANYCAST", MaxConsumers: -1, HasMaxConsumers: true, Durable: true},
			},
		},
	}

	app := newParityTestApp(uc, false)
	m, _ := app.Update(uc.queues)
	m, _ = m.Update(brokerStatsMsg(uc.brokerStats))
	app = m.(*ArtemisAppModel)
	app.activeTab = TabArtemisJMX
	app.artemisJMXSubTab = jmxSubAttributes
	app.selectedQueue = "EDIT.Q"

	// 1. Queue attributes are read-only on Artemis 2.x -> blocked before Jolokia write
	_, rows := app.buildArtemisJMXAttributeRows()
	targetIdx := -1
	for i, r := range rows {
		if r[0] == "MaxConsumers" {
			targetIdx = i
			break
		}
	}
	if targetIdx < 0 {
		t.Fatal("MaxConsumers attribute not found")
	}
	for i := 0; i < targetIdx; i++ {
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyDown})
		app = m.(*ArtemisAppModel)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	app = m.(*ArtemisAppModel)
	if app.currentState == artemisStateJMXAttrEdit {
		t.Fatal("expected read-only queue attribute MaxConsumers to be blocked from edit")
	}
	if app.err == nil || !strings.Contains(app.err.Error(), "read-only") {
		t.Errorf("expected read-only guidance error for queue attr, got %v", app.err)
	}
	if len(uc.jmxWriteCalls) != 0 {
		t.Fatalf("expected 0 WriteJMXAttribute calls for read-only queue attr, got %+v", uc.jmxWriteCalls)
	}

	// 2. Broker JMX tab: read-only attribute ("Active") blocked, writable ("MessageCounterSamplePeriod") allowed
	app.activeTab = TabJMX
	app.brokerJMXSubTab = jmxSubAttributes
	app.brokerJMXAttrCursor = 0 // "Active" (read-only)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	app = m.(*ArtemisAppModel)
	if app.currentState == artemisStateJMXAttrEdit || app.err == nil || !strings.Contains(app.err.Error(), "read-only") {
		t.Fatalf("expected read-only broker attr Active to be blocked, state=%v err=%v", app.currentState, app.err)
	}

	_, brokerRows := app.buildBrokerJMXAttributeRows()
	sampleIdx := -1
	for i, r := range brokerRows {
		if r[0] == "MessageCounterSamplePeriod" {
			sampleIdx = i
			break
		}
	}
	if sampleIdx < 0 {
		t.Fatal("MessageCounterSamplePeriod attribute not found in broker JMX rows")
	}
	app.brokerJMXAttrCursor = 0
	for i := 0; i < sampleIdx; i++ {
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyDown})
		app = m.(*ArtemisAppModel)
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateJMXAttrEdit {
		t.Fatalf("expected artemisStateJMXAttrEdit for writable broker attr, got %v", app.currentState)
	}
	// Clear "10000" (5 chars) and type "5000"
	for i := 0; i < 5; i++ {
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	}
	m, _ = typeString(m, "5000")
	// Enter (to OK) + Enter (to Confirm Step) + 'y' (confirm write)
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if !app.jmxEditConfirmStep {
		t.Fatal("expected confirmation step before WriteJMXAttribute")
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	_ = m.(*ArtemisAppModel)

	if len(uc.jmxWriteCalls) != 1 || uc.jmxWriteCalls[0].targetType != "broker" || uc.jmxWriteCalls[0].attr != "MessageCounterSamplePeriod" || uc.jmxWriteCalls[0].val != int64(5000) {
		t.Fatalf("unexpected WriteJMXAttribute calls: %+v", uc.jmxWriteCalls)
	}

	// Verify typed parser
	if v := parseJMXAttrValue("true"); v != true {
		t.Errorf("expected bool true, got %#v", v)
	}
	if v := parseJMXAttrValue("3.14"); v != float64(3.14) {
		t.Errorf("expected float64 3.14, got %#v", v)
	}
	if v := parseJMXAttrValue("hello"); v != "hello" {
		t.Errorf("expected string hello, got %#v", v)
	}

	// Read-only CLI guard on TabJMX
	roApp := newParityTestApp(uc, true)
	m, _ = roApp.Update(uc.queues)
	roApp = m.(*ArtemisAppModel)
	roApp.activeTab = TabJMX
	roApp.brokerJMXSubTab = jmxSubAttributes
	roApp.brokerJMXAttrCursor = sampleIdx
	m, _ = roApp.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	roApp = m.(*ArtemisAppModel)
	if roApp.err == nil || !strings.Contains(roApp.err.Error(), "read-only") {
		t.Errorf("expected read-only error on JMX attr edit, got %v", roApp.err)
	}
}

func TestParity_UpdatedFootersFit120Columns(t *testing.T) {
	uc := &parityMockUseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	states := []struct {
		name  string
		tab   ArtemisTab
		state artemisState
	}{
		{"Status", TabArtemis, artemisStateStatus},
		{"BrokerDiagram", TabArtemis, artemisStateBrokerDiagram},
		{"Queues", TabArtemis, artemisStateList},
		{"Addresses", TabArtemis, artemisStateAddresses},
		{"Connections", TabArtemis, artemisStateConnections},
		{"Sessions", TabArtemis, artemisStateSessions},
		{"SessionDetail", TabArtemis, artemisStateSessionDetail},
		{"Consumers", TabArtemis, artemisStateConsumers},
		{"Producers", TabArtemis, artemisStateProducers},
		{"MessageList", TabArtemis, artemisStateMessageList},
		{"MessageDetail", TabArtemis, artemisStateMessageDetail},
		{"ArtemisJMX", TabArtemisJMX, artemisStateList},
	}

	for _, tc := range states {
		t.Run(tc.name, func(t *testing.T) {
			app := newParityTestApp(uc, false)
			app.activeTab = tc.tab
			app.currentState = tc.state
			out := stripANSI(app.renderShortcuts(116, 2, 0))
			for _, ln := range strings.Split(out, "\n") {
				if len([]rune(strings.TrimRight(ln, " "))) > 120 {
					t.Errorf("%s shortcut line exceeded 120 cols: %q", tc.name, ln)
				}
			}
		})
	}
}

func TestArtemisParity_ExpireAllRequiresTwoStepConfirmation(t *testing.T) {
	uc := &parityMockUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "WORK.Q", Address: "WORK.Q", RoutingType: "ANYCAST", Pending: 10},
			},
		},
	}
	app := newParityTestApp(uc, false)
	m, _ := app.Update(uc.queues)
	app = m.(*ArtemisAppModel)
	app.currentState = artemisStateList

	// Open Expire popup and submit blank filter -> MUST transition to confirmation, NOT expire immediately.
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("E")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConfirmExpireAll {
		t.Fatalf("expected artemisStateConfirmExpireAll for blank filter, got %v", app.currentState)
	}
	if len(uc.expiredCalls) != 0 {
		t.Fatalf("expected 0 ExpireMessages calls before confirmation, got %d", len(uc.expiredCalls))
	}
	if view := stripANSI(app.View()); !strings.Contains(view, "Confirm: expire ALL messages") {
		t.Errorf("expected confirmation prompt in view, got:\n%s", view)
	}

	// Pressing Enter MUST NOT confirm destructive expire-all (only explicit y/Y confirms)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateConfirmExpireAll {
		t.Fatalf("expected Enter to be ignored in artemisStateConfirmExpireAll, got %v", app.currentState)
	}
	if len(uc.expiredCalls) != 0 {
		t.Fatalf("expected 0 ExpireMessages calls after Enter, got %d", len(uc.expiredCalls))
	}

	// Cancel with 'n' -> returns to list without expiring
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateList {
		t.Fatalf("expected return to artemisStateList on cancel, got %v", app.currentState)
	}
	if len(uc.expiredCalls) != 0 {
		t.Fatalf("expected 0 ExpireMessages calls after cancel, got %d", len(uc.expiredCalls))
	}

	// Re-open, submit blank filter, confirm with 'y' -> expires all once
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("E")})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateList {
		t.Fatalf("expected return to artemisStateList after confirm, got %v", app.currentState)
	}
	if len(uc.expiredCalls) != 1 || uc.expiredCalls[0].queue != "WORK.Q" || uc.expiredCalls[0].filter != "" {
		t.Fatalf("expected single ExpireMessages('', WORK.Q) after confirm, got %+v", uc.expiredCalls)
	}
}

func TestParseJMXAttrValueWithHint(t *testing.T) {
	tests := []struct {
		name   string
		newVal string
		oldVal string
		want   interface{}
	}{
		{name: "string attr stays string even when numeric", newVal: "123", oldVal: "my-filter", want: "123"},
		{name: "leading zero stays string without hint", newVal: "0010", oldVal: "", want: "0010"},
		{name: "leading zero stays string with int hint", newVal: "0010", oldVal: "10", want: "0010"},
		{name: "explicit quotes force string", newVal: `"true"`, oldVal: "false", want: "true"},
		{name: "explicit quotes force numeric string", newVal: `"42"`, oldVal: "10", want: "42"},
		{name: "int hint parses int64", newVal: "42", oldVal: "10", want: int64(42)},
		{name: "bool hint parses bool", newVal: "true", oldVal: "false", want: true},
		{name: "float hint parses float64", newVal: "2.5", oldVal: "1.5", want: float64(2.5)},
		{name: "zero parses int64", newVal: "0", oldVal: "10", want: int64(0)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parseJMXAttrValueWithHint(tc.newVal, tc.oldVal)
			if got != tc.want {
				t.Errorf("parseJMXAttrValueWithHint(%q, %q) = %#v (%T), want %#v (%T)", tc.newVal, tc.oldVal, got, got, tc.want, tc.want)
			}
		})
	}
}

func TestParseJMXAttrValueForAttr_AndConfirmTypePreview(t *testing.T) {
	cases := []struct {
		attr   string
		newVal string
		oldVal string
		want   interface{}
	}{
		{attr: "Filter", newVal: "123", oldVal: "-", want: "123"},
		{attr: "DeadLetterAddress", newVal: "999", oldVal: "", want: "999"},
		{attr: "MaxConsumers", newVal: "20", oldVal: "-", want: int64(20)},
		{attr: "Durable", newVal: "true", oldVal: "-", want: true},
		{attr: "MaxConsumers", newVal: `"20"`, oldVal: "10", want: "20"},
	}
	for _, tc := range cases {
		if got := parseJMXAttrValueForAttr(tc.attr, tc.newVal, tc.oldVal); got != tc.want {
			t.Errorf("parseJMXAttrValueForAttr(%q, %q, %q) = %#v (%T), want %#v (%T)", tc.attr, tc.newVal, tc.oldVal, got, got, tc.want, tc.want)
		}
	}

	uc := &parityMockUseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	app := newParityTestApp(uc, false)
	app.jmxEditAttrName = "Filter"
	app.jmxEditAttrOldVal = "-"
	app.jmxEditAttrNewVal = "123"
	app.jmxEditConfirmStep = true
	rendered := stripANSI(app.renderJMXAttrEdit())
	if !strings.Contains(rendered, "(type: string)") {
		t.Errorf("expected inferred type preview '(type: string)' in confirm modal, got:\n%s", rendered)
	}
}
