package ui

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/atotto/clipboard"
	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"
)

type ArtemisTab int

const (
	TabArtemis    ArtemisTab = iota // 0: [1] Artemis
	TabArtemisJMX                   // 1: [2] Artemis JMX
	TabJMX                          // 2: [3] JMX
	TabRuntime                      // 3: [4] Runtime
)

type artemisState int

const (
	artemisStateList artemisState = iota
	artemisStateAddresses
	artemisStateMessageList
	artemisStateMessageDetail
	artemisStateCreateQueue
	artemisStateSendTo
	artemisStateConfirmDelete
	artemisStateConfirmPurge
	artemisStateQueueInfo
	artemisStateSearch
	artemisStateConfirmMultiDelete
	artemisStateMoveMessage
	artemisStateCopyMessage
	artemisStateConfirmRetryAll
	artemisStateConfirmMoveAll
	artemisStateConfirmPauseResume
	artemisStateConfirmResetCounter
	artemisStateConnections
	artemisStateConsumers
	artemisStateProducers
	artemisStateSessions
	artemisStateConfirmDisconnect
	artemisStateConfirmPauseResumeAddress
	artemisStateTopics
	artemisStateCreateTopic
	artemisStateSendToTopic
	artemisStateConfirmDeleteTopic
	artemisStateTopicDetail
)

// ArtemisAppModel is the dedicated TUI model and controller for ActiveMQ Artemis.
// It reproduces the Hawtio Artemis Web Console 1:1 across 4 tabs:
// [1] Artemis (Queues & Addresses)
// [2] Artemis JMX (Queue Attributes inspection)
// [3] JMX (Broker Diagnostics)
// [4] Runtime (System & JVM Metrics)
type ArtemisAppModel struct {
	uc              usecase.UseCase
	env             string
	refreshInterval time.Duration
	readOnly        bool

	activeTab ArtemisTab

	queues         []domain.Queue
	queueTable     table.Model
	topics         []domain.Topic
	topicTable     table.Model
	addresses      []domain.Address
	addressesTable table.Model

	connections      []domain.Connection
	connectionsTable table.Model

	globalConsumers   []domain.Consumer
	allConsumersTable table.Model

	globalProducers   []domain.Producer
	allProducersTable table.Model

	sessions             []domain.Session
	sessionsTable        table.Model
	selectedConnectionID string

	disconnectTargetID   string
	disconnectTargetType string

	selectedQueue       string
	selectedQueueDetail *domain.QueueDetail

	selectedTopicDetail   *domain.TopicDetail
	topicSubscribersTable table.Model
	topicProducersTable   table.Model
	queueProducersTable   table.Model
	topicDetailTab        int // 0: Subscribers, 1: Producers
	queueDetailTab        int // 0: Consumers, 1: Producers

	messages        []domain.Message
	selectedMessage *domain.Message
	msgTable        table.Model

	brokerStats domain.BrokerStats
	jvmStats    domain.JVMStats
	brokerInfo  string

	width       int
	height      int
	host        string
	startTime   time.Time
	lastUpdated time.Time
	err         error

	currentState  artemisState
	viewport      viewport.Model
	viewportReady bool
	msgFirstLoad  bool
	defaultTTL    time.Duration
	isFetching    bool

	popupForm        FormModel
	confirmTarget    string
	searchForm       SearchFormModel
	isFiltered       bool
	filterType       string
	filterKeyword    string
	selectedMessages map[string]bool
	confirmFocus     int
	consumersTable   table.Model
}

// NewArtemisAppModel constructs a fully independent Artemis TUI stack.
func NewArtemisAppModel(uc usecase.UseCase, interval time.Duration, host string, env string, readOnly bool, opts ...interface{}) *ArtemisAppModel {
	defaultTTL := 30 * time.Second
	for _, opt := range opts {
		switch v := opt.(type) {
		case time.Duration:
			if v > 0 {
				defaultTTL = v
			}
		}
	}

	detectedProfile := lipgloss.ColorProfile()
	if detectedProfile == termenv.Ascii && os.Getenv("TERM") != "" {
		lipgloss.SetColorProfile(termenv.ANSI)
	}

	// 9-column Hawtio Artemis Queues Table (admin_queues.jpg)
	qCols := []table.Column{
		{Title: "Name", Width: 32},
		{Title: "Address", Width: 28},
		{Title: "Routing Type", Width: 12},
		{Title: "Filter", Width: 8},
		{Title: "Durable", Width: 7},
		{Title: fmt.Sprintf("%13s", "Max Consumers"), Width: 13},
		{Title: "Purge On No Consu...", Width: 19},
		{Title: fmt.Sprintf("%14s", "Consumer Count"), Width: 14},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
	}
	qTable := table.New(table.WithColumns(qCols), table.WithFocused(true))

	// 7-column Hawtio Artemis Addresses Table (addresses_screen.jpg)
	addrCols := []table.Column{
		{Title: "Address", Width: 34},
		{Title: "Routing Types", Width: 18},
		{Title: fmt.Sprintf("%11s", "Queue Count"), Width: 11},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
		{Title: fmt.Sprintf("%21s", "Address Memory Limit %"), Width: 21},
		{Title: "Paging", Width: 7},
		{Title: fmt.Sprintf("%12s", "Address Size"), Width: 12},
	}
	addrTable := table.New(table.WithColumns(addrCols), table.WithFocused(true))

	// Message browsing table
	mCols := []table.Column{
		{Title: "SEQ", Width: 5},
		{Title: "Message ID", Width: 36},
		{Title: "Correlation ID", Width: 24},
		{Title: "Persistence", Width: 12},
		{Title: "Priority", Width: 8},
		{Title: "Redelivered", Width: 12},
		{Title: "Timestamp", Width: 24},
		{Title: "Action", Width: 10},
	}
	mTable := table.New(table.WithColumns(mCols), table.WithFocused(true))

	tblStyles := DefaultTableStyles()
	qTable.SetStyles(tblStyles)
	addrTable.SetStyles(tblStyles)
	mTable.SetStyles(tblStyles)

	conCols := []table.Column{
		{Title: "PID", Width: 10},
		{Title: "Remote Address", Width: 22},
		{Title: "Client ID", Width: 46},
		{Title: "Dequeues", Width: 10},
		{Title: "Uptime", Width: 12},
	}
	conTable := table.New(table.WithColumns(conCols), table.WithFocused(true))
	conTable.SetStyles(tblStyles)

	connCols := []table.Column{
		{Title: "Connection ID", Width: 32},
		{Title: "Remote Address", Width: 24},
		{Title: "Creation Time", Width: 20},
		{Title: "Protocol", Width: 10},
		{Title: "Client ID", Width: 24},
		{Title: "Session Count", Width: 13},
	}
	connTable := table.New(table.WithColumns(connCols), table.WithFocused(true))
	connTable.SetStyles(tblStyles)

	allConCols := []table.Column{
		{Title: "Consumer ID", Width: 28},
		{Title: "Queue Name", Width: 24},
		{Title: "Session ID", Width: 32},
		{Title: "Creation Time", Width: 18},
		{Title: "Filter", Width: 18},
		{Title: "Remote Address", Width: 22},
	}
	allConTable := table.New(table.WithColumns(allConCols), table.WithFocused(true))
	allConTable.SetStyles(tblStyles)

	// Topics Table (multicast queues/topics)
	topCols := []table.Column{
		{Title: "Name", Width: 46},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
	}
	topTable := table.New(table.WithColumns(topCols), table.WithFocused(true))
	topTable.SetStyles(tblStyles)

	prodCols := []table.Column{
		{Title: "Producer ID", Width: 28},
		{Title: "Client ID", Width: 24},
		{Title: "Remote Address", Width: 22},
		{Title: "Sent", Width: 12},
		{Title: "User", Width: 12},
	}
	qProdTable := table.New(table.WithColumns(prodCols), table.WithFocused(true))
	qProdTable.SetStyles(tblStyles)
	tProdTable := table.New(table.WithColumns(prodCols), table.WithFocused(true))
	tProdTable.SetStyles(tblStyles)

	subCols := []table.Column{
		{Title: "Consumer ID", Width: 28},
		{Title: "Client ID", Width: 24},
		{Title: "Remote Address", Width: 22},
		{Title: "Enqueued", Width: 10},
		{Title: "Dequeued", Width: 10},
		{Title: "Filter", Width: 14},
	}
	tSubTable := table.New(table.WithColumns(subCols), table.WithFocused(true))
	tSubTable.SetStyles(tblStyles)

	allProdCols := []table.Column{
		{Title: "Producer ID", Width: 28},
		{Title: "Destination", Width: 26},
		{Title: "Remote Address", Width: 22},
		{Title: "Sent", Width: 12},
		{Title: "User", Width: 12},
		{Title: "Connection ID", Width: 28},
	}
	allProdTable := table.New(table.WithColumns(allProdCols), table.WithFocused(true))
	allProdTable.SetStyles(tblStyles)

	sessCols := []table.Column{
		{Title: "Session ID", Width: 32},
		{Title: "Connection ID", Width: 28},
		{Title: "User", Width: 14},
		{Title: fmt.Sprintf("%10s", "Consumers"), Width: 10},
		{Title: fmt.Sprintf("%10s", "Producers"), Width: 10},
		{Title: "Creation Time", Width: 20},
	}
	sessTable := table.New(table.WithColumns(sessCols), table.WithFocused(true))
	sessTable.SetStyles(tblStyles)

	now := time.Now()
	return &ArtemisAppModel{
		uc:                    uc,
		refreshInterval:       interval,
		host:                  host,
		env:                   strings.ToUpper(env),
		readOnly:              readOnly,
		startTime:             now,
		lastUpdated:           now,
		activeTab:             TabArtemis,
		currentState:          artemisStateList,
		queueTable:            qTable,
		topicTable:            topTable,
		addressesTable:        addrTable,
		msgTable:              mTable,
		consumersTable:        conTable,
		connectionsTable:      connTable,
		allConsumersTable:     allConTable,
		allProducersTable:     allProdTable,
		sessionsTable:         sessTable,
		topicSubscribersTable: tSubTable,
		topicProducersTable:   tProdTable,
		queueProducersTable:   qProdTable,
		selectedMessages:      make(map[string]bool),
		searchForm:            NewSearchFormModel(),
		defaultTTL:            defaultTTL,
	}
}

// Init starts Artemis polling routines.
func (m *ArtemisAppModel) Init() tea.Cmd {
	m.isFetching = true
	return tea.Batch(
		m.tickRefresh(),
		m.fetchQueues(),
		m.fetchTopics(),
		m.fetchAddresses(),
		m.fetchBrokerInfo(),
		m.fetchBrokerStats(),
		m.fetchJVMStats(),
	)
}

func (m *ArtemisAppModel) tickRefresh() tea.Cmd {
	return tea.Tick(m.refreshInterval, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func (m *ArtemisAppModel) fetchQueues() tea.Cmd {
	return func() tea.Msg {
		q, err := m.uc.GetQueues()
		if err != nil {
			return err
		}
		return q
	}
}

func (m *ArtemisAppModel) fetchTopics() tea.Cmd {
	return func() tea.Msg {
		t, err := m.uc.GetTopics()
		if err != nil {
			return err
		}
		return t
	}
}

func (m *ArtemisAppModel) fetchAddresses() tea.Cmd {
	return func() tea.Msg {
		addrs, err := m.uc.GetAddresses()
		if err != nil {
			return err
		}
		return addrs
	}
}

func (m *ArtemisAppModel) fetchBrokerStats() tea.Cmd {
	return func() tea.Msg {
		stats, err := m.uc.GetBrokerStats()
		if err != nil {
			return brokerStatsMsg(domain.BrokerStats{})
		}
		return brokerStatsMsg(stats)
	}
}

func (m *ArtemisAppModel) fetchJVMStats() tea.Cmd {
	return func() tea.Msg {
		stats, err := m.uc.GetJVMStats()
		if err != nil {
			return jvmStatsMsg(domain.JVMStats{})
		}
		return jvmStatsMsg(stats)
	}
}

func (m *ArtemisAppModel) fetchBrokerInfo() tea.Cmd {
	return func() tea.Msg {
		info, err := m.uc.GetBrokerInfo()
		if err != nil {
			return brokerInfoMsg("")
		}
		return brokerInfoMsg(info)
	}
}

func (m *ArtemisAppModel) fetchQueueDetail(name string) tea.Cmd {
	return func() tea.Msg {
		qd, err := m.uc.GetQueueDetail(name)
		if err != nil {
			return err
		}
		return qd
	}
}

func (m *ArtemisAppModel) fetchMessages() tea.Cmd {
	return func() tea.Msg {
		if m.selectedQueue == "" {
			return nil
		}
		limit := 1000
		if len(m.messages) > 900 {
			limit = len(m.messages) + 100
		}
		msgs, err := m.uc.BrowseQueueWithPagination(m.selectedQueue, limit, "")
		if err != nil {
			return err
		}
		return msgs
	}
}

type globalConsumersMsg []domain.Consumer

func (m *ArtemisAppModel) fetchConnections() tea.Cmd {
	return func() tea.Msg {
		c, err := m.uc.GetConnections()
		if err != nil {
			return err
		}
		return c
	}
}

func (m *ArtemisAppModel) fetchConsumers() tea.Cmd {
	return func() tea.Msg {
		consumers, err := m.uc.GetAllConsumers()
		if err != nil {
			return err
		}
		return globalConsumersMsg(consumers)
	}
}

func (m *ArtemisAppModel) fetchGlobalProducers() tea.Cmd {
	return func() tea.Msg {
		producers, err := m.uc.GetAllProducers()
		if err != nil {
			return err
		}
		return producers
	}
}

func (m *ArtemisAppModel) fetchSessions() tea.Cmd {
	return func() tea.Msg {
		var sessions []domain.Session
		var err error
		if m.selectedConnectionID != "" {
			sessions, err = m.uc.GetSessionsByConnection(m.selectedConnectionID)
		} else {
			sessions, err = m.uc.GetSessions()
		}
		if err != nil {
			return err
		}
		return sessions
	}
}

func (m *ArtemisAppModel) buildConnectionRows(connections []domain.Connection) []table.Row {
	rows := make([]table.Row, len(connections))
	for i, c := range connections {
		creationStr := "-"
		if c.CreationTime > 0 {
			creationStr = time.UnixMilli(c.CreationTime).Format("2006-01-02 15:04:05")
		}
		protocol := c.Protocol
		if protocol == "" {
			protocol = "-"
		}
		clientID := c.ClientID
		if clientID == "" {
			clientID = "-"
		}
		sessionCount := strconv.Itoa(c.SessionCount)
		rows[i] = table.Row{
			c.Name,
			stripProtocol(c.RemoteAddress),
			creationStr,
			protocol,
			clientID,
			sessionCount,
		}
	}
	return rows
}

func (m *ArtemisAppModel) buildGlobalConsumerRows(consumers []domain.Consumer) []table.Row {
	rows := make([]table.Row, len(consumers))
	for i, c := range consumers {
		filter := c.Filter
		if filter == "" {
			filter = "-"
		}
		sessionID := c.ClientID
		if sessionID == "" {
			sessionID = "-"
		}
		creationStr := c.Uptime
		if creationStr == "" {
			creationStr = "-"
		}
		rows[i] = table.Row{
			c.ConsumerID,
			c.DestinationName,
			sessionID,
			creationStr,
			filter,
			stripProtocol(c.RemoteAddress),
		}
	}
	return rows
}

func (m *ArtemisAppModel) takeSnapshot() tea.Cmd {
	return func() tea.Msg {
		now := time.Now()
		filename := fmt.Sprintf("artemis_snapshot_%s.txt", now.Format("20060102_150405"))
		// #nosec G304 -- filename is auto-generated locally
		f, err := os.Create(filename)
		if err != nil {
			return snapshotSavedMsg{err: err}
		}
		defer func() { _ = f.Close() }()

		sep := strings.Repeat("=", 80)
		_, _ = fmt.Fprintf(f, "%s\nActiveMQ Artemis Diagnostic Snapshot\nTime: %s\nHost: %s\n%s\n\n",
			sep, now.Format(time.RFC3339), m.host, sep)

		_, _ = fmt.Fprintf(f, "[ Broker Info ]\n%s\n\n", m.brokerInfo)
		_, _ = fmt.Fprintf(f, "[ Queues: %d ]\n", len(m.queues))
		for _, q := range m.queues {
			_, _ = fmt.Fprintf(f, " - %s (Address: %s, Messages: %d, Consumers: %d)\n",
				q.Name, q.Address, q.Pending, q.Consumers)
		}
		_, _ = fmt.Fprintf(f, "\n[ Addresses: %d ]\n", len(m.addresses))
		for _, a := range m.addresses {
			_, _ = fmt.Fprintf(f, " - %s (Queues: %d, Messages: %d)\n",
				a.Name, a.BoundQueues, a.Messages)
		}
		return snapshotSavedMsg{err: nil, filename: filename}
	}
}

func (m *ArtemisAppModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	if keyMsg, ok := msg.(tea.KeyMsg); ok {
		if keyMsg.String() == "ctrl+c" {
			return m, tea.Quit
		}
	}

	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		m.recalculateTableWidths()
		if !m.viewportReady {
			m.viewport = viewport.New(m.width-4, m.height-14)
			m.viewportReady = true
		} else {
			m.viewport.Width = msg.Width - 4
			m.viewport.Height = msg.Height - 14
		}
		return m, nil

	case error:
		m.err = msg
		m.isFetching = false
		return m, nil // Crucial: Do NOT call tickRefresh() here! tickMsg already manages the tick loop.

	case tickMsg:
		nextTickCmd := m.tickRefresh()

		if m.err != nil && (strings.Contains(m.err.Error(), "read-only") || strings.Contains(m.err.Error(), "snapshot")) {
			m.err = nil
		}

		if m.isFetching {
			return m, nextTickCmd
		}

		m.isFetching = true
		switch m.currentState {
		case artemisStateList:
			switch m.activeTab {
			case TabRuntime:
				return m, tea.Batch(m.fetchJVMStats(), m.fetchBrokerStats(), nextTickCmd)
			case TabArtemisJMX:
				if m.selectedQueue != "" {
					return m, tea.Batch(m.fetchQueueDetail(m.selectedQueue), m.fetchBrokerStats(), nextTickCmd)
				}
				return m, tea.Batch(m.fetchBrokerStats(), nextTickCmd)
			case TabJMX:
				return m, tea.Batch(m.fetchBrokerStats(), nextTickCmd)
			default:
				return m, tea.Batch(m.fetchQueues(), m.fetchTopics(), nextTickCmd, m.fetchBrokerStats())
			}
		case artemisStateTopics:
			return m, tea.Batch(m.fetchTopics(), nextTickCmd, m.fetchBrokerStats())
		case artemisStateTopicDetail:
			if m.selectedTopicDetail != nil {
				return m, tea.Batch(m.fetchTopicDetail(m.selectedTopicDetail.Name), nextTickCmd, m.fetchBrokerStats())
			}
			return m, nextTickCmd
		case artemisStateAddresses:
			return m, tea.Batch(m.fetchAddresses(), nextTickCmd, m.fetchBrokerStats())
		case artemisStateConnections:
			return m, tea.Batch(m.fetchConnections(), nextTickCmd, m.fetchBrokerStats())
		case artemisStateConsumers:
			return m, tea.Batch(m.fetchConsumers(), nextTickCmd, m.fetchBrokerStats())
		case artemisStateProducers:
			return m, tea.Batch(m.fetchGlobalProducers(), nextTickCmd, m.fetchBrokerStats())
		case artemisStateSessions:
			return m, tea.Batch(m.fetchSessions(), nextTickCmd, m.fetchBrokerStats())
		case artemisStateMessageList:
			return m, tea.Batch(m.fetchMessages(), nextTickCmd, m.fetchBrokerStats())
		case artemisStateQueueInfo:
			return m, tea.Batch(m.fetchQueueDetail(m.selectedQueue), nextTickCmd, m.fetchBrokerStats())
		default:
			m.isFetching = false
			return m, nextTickCmd
		}

	case brokerInfoMsg:
		if string(msg) != "" {
			m.brokerInfo = string(msg)
		}
		return m, nil

	case brokerStatsMsg:
		m.lastUpdated = time.Now()
		m.brokerStats = domain.BrokerStats(msg)
		return m, nil

	case jvmStatsMsg:
		m.lastUpdated = time.Now()
		m.jvmStats = domain.JVMStats(msg)
		return m, nil

	case []domain.Queue:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.queues = msg
		m.queueTable.SetRows(m.buildQueueRows(msg))
		return m, nil

	case []domain.Topic:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.topics = msg
		m.topicTable.SetRows(m.buildTopicRows(msg))
		if len(msg) > 0 && m.topicTable.Cursor() < 0 {
			m.topicTable.SetCursor(0)
		}
		return m, nil

	case []domain.Address:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.addresses = msg
		addrRows := make([]table.Row, len(msg))
		for i, a := range msg {
			rTypes := "[]"
			if len(a.RoutingTypes) > 0 {
				quoted := make([]string, len(a.RoutingTypes))
				for idx, rt := range a.RoutingTypes {
					quoted[idx] = fmt.Sprintf("%q", rt)
				}
				rTypes = fmt.Sprintf("[%s]", strings.Join(quoted, ", "))
			}
			nameDisplay := a.Name
			if a.Paused {
				nameDisplay = "[PAUSED] " + a.Name
			}
			addrRows[i] = table.Row{
				nameDisplay,
				rTypes,
				fmt.Sprintf("%11d", a.BoundQueues),
				fmt.Sprintf("%13d", a.Messages),
				fmt.Sprintf("%21d", a.AddressLimitPercent),
				fmt.Sprintf("%t", a.Paging),
				fmt.Sprintf("%12d", a.AddressSize),
			}
		}
		m.addressesTable.SetRows(addrRows)
		return m, nil

	case []domain.Connection:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.connections = msg
		m.connectionsTable.SetRows(m.buildConnectionRows(msg))
		if len(msg) > 0 && m.connectionsTable.Cursor() < 0 {
			m.connectionsTable.SetCursor(0)
		}
		return m, nil

	case globalConsumersMsg:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.globalConsumers = msg
		m.allConsumersTable.SetRows(m.buildGlobalConsumerRows(msg))
		if len(msg) > 0 && m.allConsumersTable.Cursor() < 0 {
			m.allConsumersTable.SetCursor(0)
		}
		return m, nil

	case []domain.Consumer:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.globalConsumers = msg
		m.allConsumersTable.SetRows(m.buildGlobalConsumerRows(msg))
		if len(msg) > 0 && m.allConsumersTable.Cursor() < 0 {
			m.allConsumersTable.SetCursor(0)
		}
		return m, nil

	case []domain.Producer:
		if m.currentState == artemisStateProducers {
			m.isFetching = false
			m.err = nil
			m.lastUpdated = time.Now()
			m.globalProducers = msg
			m.allProducersTable.SetRows(m.buildAllProducerRows(msg))
			if len(msg) > 0 && m.allProducersTable.Cursor() < 0 {
				m.allProducersTable.SetCursor(0)
			}
			return m, nil
		}

	case []domain.Session:
		if m.currentState == artemisStateSessions {
			m.isFetching = false
			m.err = nil
			m.lastUpdated = time.Now()
			m.sessions = msg
			m.sessionsTable.SetRows(m.buildSessionRows(msg))
			if len(msg) > 0 && m.sessionsTable.Cursor() < 0 {
				m.sessionsTable.SetCursor(0)
			}
			return m, nil
		}

	case *domain.QueueDetail:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.selectedQueueDetail = msg
		if msg != nil {
			rows := make([]table.Row, len(msg.Consumers))
			for i, c := range msg.Consumers {
				rows[i] = table.Row{
					c.PID,
					stripProtocol(c.RemoteAddress),
					c.ClientID,
					strconv.FormatInt(c.Dequeues, 10),
					c.Uptime,
				}
			}
			m.consumersTable.SetRows(rows)
			m.queueProducersTable.SetRows(m.buildProducerRows(msg.Producers))
		}
		return m, nil

	case *domain.TopicDetail:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.selectedTopicDetail = msg
		if msg != nil {
			m.topicSubscribersTable.SetRows(m.buildTopicSubscriberRows(msg.Subscribers))
			m.topicProducersTable.SetRows(m.buildProducerRows(msg.Producers))
		}
		return m, nil

	case []domain.Message:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.messages = msg
		m.updateMessageTableRows()
		if m.msgFirstLoad {
			m.msgTable.SetCursor(0)
			m.msgFirstLoad = false
		}
		return m, nil

	case snapshotSavedMsg:
		if msg.err != nil {
			m.err = fmt.Errorf("failed to save snapshot: %v", msg.err)
		} else {
			m.err = fmt.Errorf("snapshot saved to %s", msg.filename)
		}
		return m, nil

	case tea.KeyMsg:
		return m.handleKey(msg)
	}

	return m, nil
}

func (m *ArtemisAppModel) handleKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	keyStr := msg.String()

	// 1. Critical Modal Key Guarding:
	// Intercept all interactive modal states BEFORE evaluating global keys
	// so digits '1'..'4', quit 'q', and refresh 'r' do not disrupt form input.
	switch m.currentState {
	case artemisStateCreateQueue,
		artemisStateSendTo,
		artemisStateConfirmDelete,
		artemisStateConfirmPurge,
		artemisStateMoveMessage,
		artemisStateCopyMessage,
		artemisStateConfirmRetryAll,
		artemisStateConfirmMoveAll,
		artemisStateConfirmPauseResume,
		artemisStateConfirmResetCounter,
		artemisStateConfirmDisconnect,
		artemisStateConfirmPauseResumeAddress,
		artemisStateCreateTopic,
		artemisStateSendToTopic,
		artemisStateConfirmDeleteTopic:
		if keyStr == "ctrl+c" {
			return m, tea.Quit
		}
		return m.updatePopup(msg)
	case artemisStateSearch:
		if keyStr == "ctrl+c" {
			return m, tea.Quit
		}
		return m.updateSearch(msg)
	case artemisStateConfirmMultiDelete:
		if keyStr == "ctrl+c" {
			return m, tea.Quit
		}
		return m.updateConfirmMultiDelete(msg)
	case artemisStateQueueInfo:
		if keyStr == "ctrl+c" {
			return m, tea.Quit
		}
		return m.updateQueueInfo(msg)
	case artemisStateTopicDetail:
		if keyStr == "ctrl+c" {
			return m, tea.Quit
		}
		return m.updateTopicDetail(msg)
	}

	switch keyStr {
	case "1":
		m.activeTab = TabArtemis
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	case "2":
		m.activeTab = TabArtemisJMX
		m.currentState = artemisStateList
		if m.selectedQueue == "" && len(m.queues) > 0 {
			cursor := m.queueTable.Cursor()
			if cursor >= 0 && cursor < len(m.queues) {
				m.selectedQueue = m.queues[cursor].Name
			} else {
				m.selectedQueue = m.queues[0].Name
			}
		}
		if m.selectedQueue != "" {
			return m, tea.Batch(m.fetchQueueDetail(m.selectedQueue), m.fetchBrokerStats())
		}
		return m, m.fetchBrokerStats()
	case "3":
		m.activeTab = TabJMX
		m.currentState = artemisStateList
		return m, m.fetchBrokerStats()
	case "4":
		m.activeTab = TabRuntime
		m.currentState = artemisStateList
		return m, tea.Batch(m.fetchJVMStats(), m.fetchBrokerStats())
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		if m.currentState == artemisStateMessageDetail {
			m.currentState = artemisStateMessageList
			return m, nil
		}
		if m.currentState == artemisStateMessageList {
			if m.isFiltered {
				m.isFiltered = false
				m.filterKeyword = ""
				m.updateMessageTableRows()
				return m, m.fetchMessages()
			}
			m.currentState = artemisStateList
			m.selectedQueue = ""
			m.selectedMessages = make(map[string]bool)
			return m, m.fetchQueues()
		}
		if m.currentState == artemisStateSessions && m.selectedConnectionID != "" {
			m.currentState = artemisStateConnections
			return m, m.fetchConnections()
		}
		if m.currentState == artemisStateAddresses || m.currentState == artemisStateConnections || m.currentState == artemisStateConsumers || m.currentState == artemisStateTopics || m.currentState == artemisStateProducers || m.currentState == artemisStateSessions {
			m.currentState = artemisStateList
			return m, m.fetchQueues()
		}
		if m.activeTab != TabArtemis {
			m.activeTab = TabArtemis
			m.currentState = artemisStateList
			return m, m.fetchQueues()
		}
		return m, nil
	case "r", "R":
		if m.currentState == artemisStateMessageDetail {
			break // Allow message detail to process RetryMessage below
		}
		if keyStr == "R" && m.activeTab == TabArtemis && m.currentState == artemisStateList {
			break // Allow artemisStateList to process ResetQueueMessageCounter below
		}
		switch m.activeTab {
		case TabRuntime:
			return m, tea.Batch(m.fetchJVMStats(), m.fetchBrokerStats())
		case TabArtemisJMX:
			if m.selectedQueue != "" {
				return m, tea.Batch(m.fetchQueueDetail(m.selectedQueue), m.fetchBrokerStats())
			}
			return m, m.fetchBrokerStats()
		case TabJMX:
			return m, m.fetchBrokerStats()
		default:
			if m.currentState == artemisStateAddresses {
				return m, m.fetchAddresses()
			}
			if m.currentState == artemisStateConnections {
				return m, m.fetchConnections()
			}
			if m.currentState == artemisStateConsumers {
				return m, m.fetchConsumers()
			}
			if m.currentState == artemisStateTopics {
				return m, m.fetchTopics()
			}
			return m, tea.Batch(m.fetchQueues(), m.fetchTopics(), m.fetchBrokerStats())
		}
	case "o", "O":
		if m.activeTab == TabArtemis && (m.currentState == artemisStateList || m.currentState == artemisStateConnections || m.currentState == artemisStateConsumers || m.currentState == artemisStateAddresses || m.currentState == artemisStateTopics) {
			m.currentState = artemisStateProducers
			m.globalProducers = nil
			m.allProducersTable.SetRows([]table.Row{})
			m.allProducersTable.SetCursor(0)
			return m, m.fetchGlobalProducers()
		}
		m.err = fmt.Errorf("generating diagnostic snapshot")
		return m, m.takeSnapshot()
	}

	switch m.activeTab {
	case TabArtemis:
		switch m.currentState {
		case artemisStateList:
			switch keyStr {
			case "a", "A":
				m.currentState = artemisStateAddresses
				return m, m.fetchAddresses()
			case "c", "C":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				m.currentState = artemisStateCreateQueue
				m.popupForm = NewFormModel("Create Queue", []string{"Queue Name"})
				return m, m.popupForm.Init()
			case "s", "S":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.queueTable.SelectedRow(); row != nil {
					m.selectedQueue = cleanQueueDisplayName(row[0])
					m.currentState = artemisStateSendTo
					m.popupForm = NewFormModel("Send Message to "+m.selectedQueue, []string{"CorrelationID", "TTL (seconds)", "Message Body"})
					return m, m.popupForm.Init()
				}
			case "Y":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.queueTable.SelectedRow(); row != nil {
					m.selectedQueue = cleanQueueDisplayName(row[0])
					m.currentState = artemisStateConfirmRetryAll
					m.popupForm = NewFormModel(fmt.Sprintf("Retry ALL messages in '%s' back to original queues? (y/n)", m.selectedQueue), []string{})
					return m, m.popupForm.Init()
				}
			case "M":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.queueTable.SelectedRow(); row != nil {
					m.selectedQueue = cleanQueueDisplayName(row[0])
					m.currentState = artemisStateConfirmMoveAll
					m.popupForm = NewFormModel(fmt.Sprintf("Move ALL Messages from [%s]", m.selectedQueue), []string{"Destination Queue Name"})
					return m, m.popupForm.Init()
				}
			case "p":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.queueTable.SelectedRow(); row != nil {
					m.selectedQueue = cleanQueueDisplayName(row[0])
					m.currentState = artemisStateConfirmPurge
					m.popupForm = NewFormModel(fmt.Sprintf("Purge Queue: %s\nType queue name to confirm", m.selectedQueue), []string{"Queue Name"})
					return m, m.popupForm.Init()
				}
			case "P":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.queueTable.SelectedRow(); row != nil {
					qName := cleanQueueDisplayName(row[0])
					m.selectedQueue = qName
					isPaused := false
					for _, q := range m.queues {
						if q.Name == qName {
							isPaused = q.Paused
							break
						}
					}
					var prompt string
					if isPaused {
						prompt = fmt.Sprintf("Resume queue %s?", qName)
					} else {
						prompt = fmt.Sprintf("Pause queue %s?", qName)
					}
					m.currentState = artemisStateConfirmPauseResume
					m.popupForm = NewFormModel(prompt, []string{})
					return m, m.popupForm.Init()
				}
			case "R":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.queueTable.SelectedRow(); row != nil {
					qName := cleanQueueDisplayName(row[0])
					m.selectedQueue = qName
					prompt := fmt.Sprintf("Reset message counter for queue %s?", qName)
					m.currentState = artemisStateConfirmResetCounter
					m.popupForm = NewFormModel(prompt, []string{})
					return m, m.popupForm.Init()
				}
			case "d", "D":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.queueTable.SelectedRow(); row != nil {
					m.confirmTarget = cleanQueueDisplayName(row[0])
					m.currentState = artemisStateConfirmDelete
					m.popupForm = NewFormModel(fmt.Sprintf("Delete Queue: %s\nType queue name to confirm", m.confirmTarget), []string{"Queue Name"})
					return m, m.popupForm.Init()
				}
			case "i", "I":
				if row := m.queueTable.SelectedRow(); row != nil {
					m.selectedQueue = cleanQueueDisplayName(row[0])
					m.currentState = artemisStateQueueInfo
					m.queueDetailTab = 0
					m.selectedQueueDetail = nil
					m.consumersTable.SetCursor(0)
					m.queueProducersTable.SetCursor(0)
					return m, m.fetchQueueDetail(m.selectedQueue)
				}
			case "enter":
				if row := m.queueTable.SelectedRow(); row != nil {
					m.selectedQueue = cleanQueueDisplayName(row[0])
					m.currentState = artemisStateMessageList
					m.msgFirstLoad = true
					m.messages = []domain.Message{}
					m.msgTable.SetRows([]table.Row{})
					m.selectedMessages = make(map[string]bool)
					m.isFiltered = false
					m.filterKeyword = ""
					return m, m.fetchMessages()
				}
			case "n", "N":
				m.currentState = artemisStateConnections
				m.connections = nil
				m.connectionsTable.SetRows([]table.Row{})
				m.connectionsTable.SetCursor(0)
				return m, m.fetchConnections()
			case "k", "K":
				m.currentState = artemisStateConsumers
				m.globalConsumers = nil
				m.allConsumersTable.SetRows([]table.Row{})
				m.allConsumersTable.SetCursor(0)
				return m, m.fetchConsumers()
			case "o", "O":
				m.currentState = artemisStateProducers
				m.globalProducers = nil
				m.allProducersTable.SetRows([]table.Row{})
				m.allProducersTable.SetCursor(0)
				return m, m.fetchGlobalProducers()
			case "e", "E":
				m.currentState = artemisStateSessions
				m.selectedConnectionID = ""
				m.sessions = nil
				m.sessionsTable.SetRows([]table.Row{})
				m.sessionsTable.SetCursor(0)
				return m, m.fetchSessions()
			case "t", "T", "tab":
				m.currentState = artemisStateTopics
				m.topics = nil
				m.topicTable.SetRows([]table.Row{})
				m.topicTable.SetCursor(0)
				return m, m.fetchTopics()
			}
			var cmd tea.Cmd
			m.queueTable, cmd = m.queueTable.Update(msg)
			return m, cmd

		case artemisStateTopics:
			switch keyStr {
			case "esc", "tab":
				m.currentState = artemisStateList
				return m, m.fetchQueues()
			case "enter":
				cursor := m.topicTable.Cursor()
				if cursor < 0 && len(m.topics) > 0 {
					cursor = 0
				}
				if len(m.topics) > 0 && cursor >= 0 && cursor < len(m.topics) {
					topicName := m.topics[cursor].Name
					m.currentState = artemisStateTopicDetail
					m.topicDetailTab = 0
					m.selectedTopicDetail = nil
					return m, m.fetchTopicDetail(topicName)
				}
			case "p", "P":
				cursor := m.topicTable.Cursor()
				if cursor < 0 && len(m.topics) > 0 {
					cursor = 0
				}
				if len(m.topics) > 0 && cursor >= 0 && cursor < len(m.topics) {
					topicName := m.topics[cursor].Name
					m.currentState = artemisStateTopicDetail
					m.topicDetailTab = 1
					m.selectedTopicDetail = nil
					return m, m.fetchTopicDetail(topicName)
				}
			case "c", "C", "alt+c":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				m.currentState = artemisStateCreateTopic
				m.popupForm = NewFormModel("Create Topic", []string{"Topic Name"})
				return m, m.popupForm.Init()
			case "s", "S", "alt+s":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				selectedTopic := ""
				cursor := m.topicTable.Cursor()
				if cursor < 0 && len(m.topics) > 0 {
					cursor = 0
				}
				if len(m.topics) > 0 && cursor >= 0 && cursor < len(m.topics) {
					selectedTopic = m.topics[cursor].Name
				}
				m.currentState = artemisStateSendToTopic
				m.popupForm = NewFormModel("Send Message to "+selectedTopic, []string{"CorrelationID", "TTL (seconds)", "Message Body"})
				return m, m.popupForm.Init()
			case "d", "D", "alt+d":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				cursor := m.topicTable.Cursor()
				if cursor < 0 && len(m.topics) > 0 {
					cursor = 0
				}
				if len(m.topics) == 0 || cursor < 0 || cursor >= len(m.topics) {
					return m, nil
				}
				m.confirmTarget = m.topics[cursor].Name
				m.currentState = artemisStateConfirmDeleteTopic
				m.popupForm = NewFormModel(fmt.Sprintf("Delete Topic: %s\nType topic name to confirm", m.confirmTarget), []string{"Topic Name"})
				return m, m.popupForm.Init()
			case "r", "R":
				return m, m.fetchTopics()
			case "a", "A":
				m.currentState = artemisStateAddresses
				return m, m.fetchAddresses()
			case "n", "N":
				m.currentState = artemisStateConnections
				return m, m.fetchConnections()
			}
			var cmd tea.Cmd
			m.topicTable, cmd = m.topicTable.Update(msg)
			return m, cmd

		case artemisStateAddresses:
			switch keyStr {
			case "esc":
				m.currentState = artemisStateList
				return m, m.fetchQueues()
			case "r", "R":
				return m, m.fetchAddresses()
			case "p", "P", " ":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.addressesTable.SelectedRow(); len(row) > 0 {
					addrName := strings.TrimPrefix(row[0], "[PAUSED] ")
					isPaused := false
					for _, a := range m.addresses {
						if a.Name == addrName {
							isPaused = a.Paused
							break
						}
					}
					var prompt string
					if isPaused {
						prompt = fmt.Sprintf("Resume address %s?", addrName)
					} else {
						prompt = fmt.Sprintf("Pause address %s?", addrName)
					}
					m.confirmTarget = addrName
					m.currentState = artemisStateConfirmPauseResumeAddress
					m.popupForm = NewFormModel(prompt, []string{})
					return m, m.popupForm.Init()
				}
			}
			var cmd tea.Cmd
			m.addressesTable, cmd = m.addressesTable.Update(msg)
			return m, cmd

		case artemisStateConnections:
			switch keyStr {
			case "esc":
				m.currentState = artemisStateList
				return m, m.fetchQueues()
			case "r", "R":
				return m, m.fetchConnections()
			case "enter":
				if row := m.connectionsTable.SelectedRow(); len(row) > 0 {
					m.selectedConnectionID = row[0]
					m.currentState = artemisStateSessions
					m.sessions = nil
					m.sessionsTable.SetRows([]table.Row{})
					m.sessionsTable.SetCursor(0)
					return m, m.fetchSessions()
				}
			case "x", "X", "d", "D":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.connectionsTable.SelectedRow(); len(row) > 0 {
					m.disconnectTargetID = row[0]
					m.disconnectTargetType = "connection"
					prompt := fmt.Sprintf("Are you sure you want to disconnect client %s?", m.disconnectTargetID)
					m.currentState = artemisStateConfirmDisconnect
					m.popupForm = NewFormModel(prompt, []string{})
					return m, m.popupForm.Init()
				}
			}
			var cmd tea.Cmd
			m.connectionsTable, cmd = m.connectionsTable.Update(msg)
			return m, cmd

		case artemisStateConsumers:
			switch keyStr {
			case "esc":
				m.currentState = artemisStateList
				return m, m.fetchQueues()
			case "r", "R":
				return m, m.fetchConsumers()
			case "x", "X", "d", "D":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if row := m.allConsumersTable.SelectedRow(); len(row) > 0 {
					m.disconnectTargetID = row[0]
					m.disconnectTargetType = "consumer"
					prompt := fmt.Sprintf("Are you sure you want to close consumer %s?", m.disconnectTargetID)
					m.currentState = artemisStateConfirmDisconnect
					m.popupForm = NewFormModel(prompt, []string{})
					return m, m.popupForm.Init()
				}
			}
			var cmd tea.Cmd
			m.allConsumersTable, cmd = m.allConsumersTable.Update(msg)
			return m, cmd

		case artemisStateProducers:
			switch keyStr {
			case "esc":
				m.currentState = artemisStateList
				return m, m.fetchQueues()
			case "r", "R":
				return m, m.fetchGlobalProducers()
			}
			var cmd tea.Cmd
			m.allProducersTable, cmd = m.allProducersTable.Update(msg)
			return m, cmd

		case artemisStateSessions:
			switch keyStr {
			case "esc":
				if m.selectedConnectionID != "" {
					m.currentState = artemisStateConnections
					return m, m.fetchConnections()
				}
				m.currentState = artemisStateList
				return m, m.fetchQueues()
			case "r", "R":
				return m, m.fetchSessions()
			}
			var cmd tea.Cmd
			m.sessionsTable, cmd = m.sessionsTable.Update(msg)
			return m, cmd

		case artemisStateMessageList:
			switch keyStr {
			case "f3", "ctrl+f", "/":
				m.currentState = artemisStateSearch
				m.searchForm = NewSearchFormModel()
				return m, m.searchForm.Init()
			case " ":
				dispMsgs := m.getFilteredMessages()
				cursor := m.msgTable.Cursor()
				if cursor >= 0 && cursor < len(dispMsgs) {
					msgID := dispMsgs[cursor].MessageID
					if m.selectedMessages == nil {
						m.selectedMessages = make(map[string]bool)
					}
					m.selectedMessages[msgID] = !m.selectedMessages[msgID]
					m.msgTable.MoveDown(1)
					m.updateMessageTableRows()
					return m, nil
				}
			case "enter":
				dispMsgs := m.getFilteredMessages()
				if row := m.msgTable.SelectedRow(); row != nil && len(dispMsgs) > 0 {
					cursor := m.msgTable.Cursor()
					if cursor >= 0 && cursor < len(dispMsgs) {
						copiedMsg := dispMsgs[cursor]
						if m.uc != nil {
							fullBody, err := m.uc.GetFullMessageBody(m.selectedQueue, copiedMsg.MessageID)
							if err == nil && fullBody != "" {
								copiedMsg.Body = fullBody
							}
						}
						m.selectedMessage = &copiedMsg
						m.currentState = artemisStateMessageDetail
						if m.viewportReady {
							m.viewport.SetContent(copiedMsg.Body)
							m.viewport.GotoTop()
						}
						return m, nil
					}
				}
			case "d", "D":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				selectedCount := 0
				for _, sel := range m.selectedMessages {
					if sel {
						selectedCount++
					}
				}
				if selectedCount > 0 {
					m.confirmFocus = 1 // Default to Cancel for safety
					m.currentState = artemisStateConfirmMultiDelete
					return m, nil
				}
				dispMsgs := m.getFilteredMessages()
				if row := m.msgTable.SelectedRow(); row != nil && len(dispMsgs) > 0 {
					cursor := m.msgTable.Cursor()
					if cursor >= 0 && cursor < len(dispMsgs) {
						msgID := dispMsgs[cursor].MessageID
						return m, func() tea.Msg {
							err := m.uc.DeleteMessage(m.selectedQueue, msgID)
							if err != nil {
								return err
							}
							return m.fetchMessages()()
						}
					}
				}
			case "c", "C":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				dispMsgs := m.getFilteredMessages()
				if row := m.msgTable.SelectedRow(); row != nil && len(dispMsgs) > 0 {
					cursor := m.msgTable.Cursor()
					if cursor >= 0 && cursor < len(dispMsgs) {
						m.selectedMessage = &dispMsgs[cursor]
						m.currentState = artemisStateCopyMessage
						m.popupForm = NewFormModel("Copy Message", []string{"Destination Queue Name"})
						return m, m.popupForm.Init()
					}
				}
			case "m":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				dispMsgs := m.getFilteredMessages()
				if row := m.msgTable.SelectedRow(); row != nil && len(dispMsgs) > 0 {
					cursor := m.msgTable.Cursor()
					if cursor >= 0 && cursor < len(dispMsgs) {
						m.selectedMessage = &dispMsgs[cursor]
						m.currentState = artemisStateMoveMessage
						m.popupForm = NewFormModel("Move Message", []string{"Destination Queue Name"})
						return m, m.popupForm.Init()
					}
				}
			case "M":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if m.selectedQueue != "" {
					m.currentState = artemisStateConfirmMoveAll
					m.popupForm = NewFormModel(fmt.Sprintf("Move ALL Messages from [%s]", m.selectedQueue), []string{"Destination Queue Name"})
					return m, m.popupForm.Init()
				}
			case "Y":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if m.selectedQueue != "" {
					m.currentState = artemisStateConfirmRetryAll
					m.popupForm = NewFormModel(fmt.Sprintf("Retry ALL messages in '%s' back to original queues? (y/n)", m.selectedQueue), []string{})
					return m, m.popupForm.Init()
				}
			}
			var cmd tea.Cmd
			m.msgTable, cmd = m.msgTable.Update(msg)
			return m, cmd

		case artemisStateMessageDetail:
			switch keyStr {
			case "c":
				if m.selectedMessage != nil {
					_ = clipboard.WriteAll(m.selectedMessage.Body)
					m.err = fmt.Errorf("payload copied to clipboard")
				}
				return m, nil
			case "C":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if m.selectedMessage != nil {
					m.currentState = artemisStateCopyMessage
					m.popupForm = NewFormModel("Copy Message", []string{"Destination Queue Name"})
					return m, m.popupForm.Init()
				}
			case "d", "D":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if m.selectedMessage != nil {
					msgID := m.selectedMessage.MessageID
					return m, func() tea.Msg {
						err := m.uc.DeleteMessage(m.selectedQueue, msgID)
						if err != nil {
							return err
						}
						m.currentState = artemisStateMessageList
						m.selectedMessage = nil
						return m.fetchMessages()()
					}
				}
			case "m", "M":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if m.selectedMessage != nil {
					m.currentState = artemisStateMoveMessage
					m.popupForm = NewFormModel("Move Message", []string{"Destination Queue Name"})
					return m, m.popupForm.Init()
				}
			case "r", "R":
				if m.readOnly {
					m.err = fmt.Errorf("read-only mode is active")
					return m, nil
				}
				if m.selectedMessage != nil {
					msgID := m.selectedMessage.MessageID
					return m, func() tea.Msg {
						err := m.uc.RetryMessage(m.selectedQueue, msgID)
						if err != nil {
							return err
						}
						m.currentState = artemisStateMessageList
						m.selectedMessage = nil
						return m.fetchMessages()()
					}
				}
			}
			var cmd tea.Cmd
			m.viewport, cmd = m.viewport.Update(msg)
			return m, cmd
		}
	}

	return m, nil
}

func (m *ArtemisAppModel) View() string {
	contentW := m.width - 6
	if contentW < 20 {
		contentW = 20
	}

	envStyle := lipgloss.NewStyle().Bold(true)
	if strings.Contains(strings.ToLower(m.env), "prod") {
		envStyle = envStyle.Foreground(AppTheme.Error)
	} else {
		envStyle = envStyle.Foreground(AppTheme.Success)
	}
	envStr := envStyle.Render(fmt.Sprintf("[%s] ", m.env))

	var connPart string
	brokerInfoStr := ""
	if m.brokerInfo != "" {
		brokerInfoStr = fmt.Sprintf(" [%s]", m.brokerInfo)
	}
	if m.err != nil && !strings.Contains(m.err.Error(), "read-only") && !strings.Contains(m.err.Error(), "snapshot") {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Error).Render(fmt.Sprintf("%s Disconnected", m.host))
	} else {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success).Render(fmt.Sprintf("%s Connected%s", m.host, brokerInfoStr))
	}

	logoText := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#8bd5ca")).Render("A M Q C L I ")

	topNav := m.renderTopNav()
	headerSpace := m.width - lipgloss.Width(topNav) - lipgloss.Width(logoText) - 2
	if headerSpace < 0 {
		headerSpace = 0
	}
	topHeader := "\n" + lipgloss.JoinHorizontal(lipgloss.Top, topNav, strings.Repeat(" ", headerSpace), logoText)

	subHeader := m.renderSubMenu()
	body := m.renderBody(contentW)
	footer := m.renderFooter(contentW, connPart)

	return lipgloss.JoinVertical(lipgloss.Left, topHeader, subHeader, body, footer)
}

func (m *ArtemisAppModel) renderTopNav() string {
	tabs := []string{
		"[1] Artemis",
		"[2] Artemis JMX",
		"[3] JMX",
		"[4] Runtime",
	}

	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")
	renderedTabs := make([]string, len(tabs))
	for i, t := range tabs {
		if ArtemisTab(i) == m.activeTab {
			renderedTabs[i] = lipgloss.NewStyle().
				Bold(true).
				Foreground(AppTheme.ActiveItem).
				Render(t)
		} else {
			renderedTabs[i] = lipgloss.NewStyle().
				Foreground(AppTheme.MutedText).
				Render(t)
		}
	}

	return lipgloss.NewStyle().MarginLeft(2).Render(strings.Join(renderedTabs, dimPipe))
}

func (m *ArtemisAppModel) renderSubMenu() string {
	y := lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render

	switch m.activeTab {
	case TabRuntime:
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Runtime: JVM & System Metrics | Sub-tabs: System properties | [%s] | Threads | Action: <%s>efresh | <%s> Back",
				y("Metrics"), y("R"), y("Esc")),
		)
	case TabArtemisJMX:
		qName := m.selectedQueue
		if qName == "" && len(m.queues) > 0 {
			qName = m.queues[0].Name
		}
		if qName != "" {
			return lipgloss.NewStyle().MarginLeft(2).Render(
				fmt.Sprintf("Queue Inspection: %s | Sub-tabs: [%s] | Operations | Chart | Browse Messages | Action: <%s> Back | <%s>efresh | <%s> Snapshot(Queue)",
					qName, y("Attributes"), y("Esc"), y("R"), y("o")),
			)
		}
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Queue Inspection | Sub-tabs: [%s] | Operations | Chart | Action: <%s> Back | <%s>efresh",
				y("Attributes"), y("Esc"), y("R")),
		)
	case TabJMX:
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Broker Diagnostics | Sub-tabs: [%s] | Operations | Chart | Action: <%s> Back | <%s> Snapshot(Full) | <%s>efresh",
				y("Attributes"), y("Esc"), y("o"), y("R")),
		)
	case TabArtemis:
		fallthrough
	default:
		switch m.currentState {
		case artemisStateList:
			tabBar := RenderHtopTabs([]string{"Queue", "Topic"}, 0)
			subTabs := fmt.Sprintf("Sub-tabs: Status | <%s>onnections | <%s>essions | <%s>roducers | <%s>onsumers | <%s>ddresses | [%s] | <%s>opics | Broker Diagram",
				y("N"), y("E"), y("O"), y("K"), y("A"), y("Queues"), y("T"))
			action := fmt.Sprintf("Action: <%s> Browse | <%s> Addrs | <%s> Conns | <%s> Consumers | <%s> Topics | <%s> Create | <%s> Delete | <%s> Purge | <%s> Pause | <%s> Reset | <%s> Send | <%s> MoveAll | <%s> RetryAll | <%s> Info | <%s>efresh",
				y("Enter"), y("A"), y("N"), y("K"), y("T"), y("C"), y("D"), y("p"), y("P"), y("R"), y("S"), y("M"), y("Y"), y("I"), y("r"))
			return lipgloss.NewStyle().MarginLeft(2).Render(tabBar) + "\n" + lipgloss.NewStyle().MarginLeft(2).Render(subTabs+" | "+action)
		case artemisStateTopics:
			tabBar := RenderHtopTabs([]string{"Queue", "Topic"}, 1)
			subTabs := fmt.Sprintf("Sub-tabs: Status | <%s>onnections | Sessions | Producers | <%s>onsumers | <%s>ddresses | <%s>ueues | [%s] | Broker Diagram",
				y("N"), y("K"), y("A"), y("Esc/Tab"), y("Topics"))
			action := fmt.Sprintf("Action: <%s> View Sub/Prod | <%s> Back to Queues | <%s> Create | <%s> Send | <%s> Delete | <%s> Addrs | <%s> Conns | <%s> Consumers | <%s>efresh",
				y("Enter"), y("Esc/Tab"), y("C"), y("S"), y("D"), y("A"), y("N"), y("K"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(tabBar) + "\n" + lipgloss.NewStyle().MarginLeft(2).Render(subTabs+" | "+action)
		case artemisStateTopicDetail:
			topicName := ""
			if m.selectedTopicDetail != nil {
				topicName = m.selectedTopicDetail.Name
			}
			action := fmt.Sprintf("Topic Info: %s | Action: <%s> Back | <%s>efresh",
				topicName, y("Esc"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(action)
		case artemisStateConnections:
			subTabs := fmt.Sprintf("Sub-tabs: Status | [%s] | <%s>essions | <%s>roducers | <%s>onsumers | <%s>ddresses | <%s>ueues | Broker Diagram",
				y("Connections"), y("E"), y("O"), y("K"), y("A"), y("Esc"))
			action := fmt.Sprintf("Action: <%s> View Sessions (Drilldown) | <%s> Back to Queues | <%s> Disconnect | <%s>efresh", y("Enter"), y("Esc"), y("d/x"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
		case artemisStateProducers:
			subTabs := fmt.Sprintf("Sub-tabs: Status | <%s>onnections | <%s>essions | [%s] | <%s>onsumers | <%s>ddresses | <%s>ueues | Broker Diagram",
				y("N"), y("E"), y("Producers"), y("K"), y("A"), y("Esc"))
			action := fmt.Sprintf("Action: <%s> Back to Queues | <%s>efresh", y("Esc"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
		case artemisStateSessions:
			title := "All Sessions"
			if m.selectedConnectionID != "" {
				title = fmt.Sprintf("Sessions (Connection: %s)", m.selectedConnectionID)
			}
			subTabs := fmt.Sprintf("Sub-tabs: Status | <%s>onnections | [%s] | <%s>roducers | <%s>onsumers | <%s>ddresses | <%s>ueues | Broker Diagram",
				y("N"), y("Sessions"), y("O"), y("K"), y("A"), y("Esc"))
			action := fmt.Sprintf("Action: %s | <%s> Back | <%s>efresh", title, y("Esc"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
		case artemisStateConsumers:
			subTabs := fmt.Sprintf("Sub-tabs: Status | <%s>onnections | Sessions | Producers | [%s] | <%s>ddresses | <%s>ueues | Broker Diagram",
				y("N"), y("Consumers"), y("A"), y("Esc"))
			action := fmt.Sprintf("Action: <%s> Back to Queues | <%s> Close Consumer | <%s>efresh", y("Esc"), y("d/x"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
		case artemisStateAddresses:
			subTabs := fmt.Sprintf("Sub-tabs: Status | Connections | Sessions | Producers | Consumers | [%s] | <%s>ueues | Broker Diagram",
				y("Addresses"), y("Esc"))
			action := fmt.Sprintf("Action: <%s> Back to Queues | <%s> Pause/Resume | <%s>efresh", y("Esc"), y("P"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
		case artemisStateMessageList:
			filterInfo := ""
			if m.isFiltered && m.filterKeyword != "" {
				filterInfo = lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render(
					fmt.Sprintf(" [Filter: %s (%s)]", m.filterKeyword, m.filterType),
				)
			}
			return lipgloss.NewStyle().MarginLeft(2).Render(
				fmt.Sprintf("Browsing Messages: %s (%d messages)%s | Action: <%s> Back | <%s> Detail | <%s>opy | <%s> Move | <%s> MoveAll | <%s> RetryAll | [%s]elete | [%s]earch | <%s> Select | <%s>efresh",
					m.selectedQueue, len(m.getFilteredMessages()), filterInfo, y("Esc"), y("Enter"), y("C"), y("m"), y("M"), y("Y"), y("D"), y("/"), y("Space"), y("R")),
			)
		case artemisStateMessageDetail:
			return lipgloss.NewStyle().MarginLeft(2).Render(
				fmt.Sprintf("Message Detail: %s | Action: <%s> Back | <%s> Clip | <%s>opy Queue | [%s]elete | [%s] Move | [%s] Retry",
					m.selectedQueue, y("Esc"), y("c"), y("C"), y("D"), y("M"), y("R")),
			)
		case artemisStateQueueInfo:
			return lipgloss.NewStyle().MarginLeft(2).Render(
				fmt.Sprintf("Queue Info: %s | Action: <%s> Back | <%s> Switch Con/Prod | <%s>efresh",
					m.selectedQueue, y("Esc"), y("Tab"), y("R")),
			)
		}
	}
	return ""
}

func (m *ArtemisAppModel) renderBody(contentW int) string {
	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	switch m.activeTab {
	case TabArtemis:
		switch m.currentState {
		case artemisStateList:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.queueTable.View())
		case artemisStateTopics:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.topicTable.View())
		case artemisStateTopicDetail:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.renderTopicDetail(contentW))
		case artemisStateAddresses:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.addressesTable.View())
		case artemisStateConnections:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.connectionsTable.View())
		case artemisStateConsumers:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.allConsumersTable.View())
		case artemisStateProducers:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.allProducersTable.View())
		case artemisStateSessions:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.sessionsTable.View())
		case artemisStateMessageList:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.msgTable.View())
		case artemisStateMessageDetail:
			if m.selectedMessage != nil {
				var b strings.Builder
				fmt.Fprintf(&b, "Destination:   queue://%s\n", m.selectedQueue)
				fmt.Fprintf(&b, "Message ID:    %s\n", m.selectedMessage.MessageID)
				fmt.Fprintf(&b, "Correlation:   %s\n", m.selectedMessage.CorrelationID)
				fmt.Fprintf(&b, "Timestamp:     %s\n\n", m.selectedMessage.Timestamp.String())
				fmt.Fprintf(&b, "--- Properties ---\n")
				for k, v := range m.selectedMessage.Properties {
					fmt.Fprintf(&b, "%s: %s\n", k, v)
				}
				fmt.Fprintf(&b, "\n--- Payload ---\n%s\n", m.selectedMessage.Body)
				m.viewport.SetContent(wrapText(b.String(), contentW-4))
				return lipgloss.NewStyle().MarginLeft(2).Padding(1, 2).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(m.viewport.View())
			}
			return ""
		case artemisStateCreateQueue, artemisStateSendTo, artemisStateConfirmPurge, artemisStateConfirmDelete, artemisStateMoveMessage, artemisStateCopyMessage, artemisStateConfirmRetryAll, artemisStateConfirmMoveAll, artemisStateConfirmPauseResume, artemisStateConfirmResetCounter, artemisStateConfirmDisconnect, artemisStateConfirmPauseResumeAddress,
			artemisStateCreateTopic, artemisStateSendToTopic, artemisStateConfirmDeleteTopic:
			return lipgloss.NewStyle().MarginLeft(2).Render(m.popupForm.View())
		case artemisStateSearch:
			return lipgloss.NewStyle().MarginLeft(2).Render(m.searchForm.View())
		case artemisStateConfirmMultiDelete:
			return lipgloss.NewStyle().MarginLeft(2).Render(m.renderConfirmMultiDelete())
		case artemisStateQueueInfo:
			return lipgloss.NewStyle().MarginLeft(2).Padding(0, 1).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(m.renderQueueInfo(contentW))
		}

	case TabArtemisJMX:
		return m.renderArtemisJMXAttributes(contentW)

	case TabJMX:
		return m.renderJMXDiagnosticsAttributes(contentW)

	case TabRuntime:
		return m.renderRuntimeDashboard(contentW)
	}

	return ""
}

func (m *ArtemisAppModel) renderArtemisJMXAttributes(contentW int) string {
	qName := m.selectedQueue
	if qName == "" && len(m.queues) > 0 {
		qName = m.queues[0].Name
	}
	if qName == "" {
		return lipgloss.NewStyle().MarginLeft(2).Render("\n  No queue selected for inspection.")
	}

	var curQueue *domain.Queue
	for i := range m.queues {
		if m.queues[i].Name == qName {
			curQueue = &m.queues[i]
			break
		}
	}

	qd := m.selectedQueueDetail
	if qd != nil && qd.Name != "" && qd.Name != qName {
		qd = nil
	}

	var rows [][]string
	rows = append(rows, []string{"Address", qName})
	if curQueue != nil || qd != nil {
		memUsage := 0
		if curQueue != nil {
			memUsage = curQueue.MemoryPercentUsage
		} else if qd != nil {
			memUsage = qd.MemoryPercentUsage
		}
		rows = append(rows, []string{"AddressMemoryUsagePercentage", fmt.Sprintf("%d", memUsage)})

		consCount := int64(0)
		if curQueue != nil {
			consCount = curQueue.Consumers
		} else if qd != nil {
			consCount = qd.ConsumerCount
		}
		rows = append(rows, []string{"ConsumerCount", fmt.Sprintf("%d", consCount)})

		deliveringStr := "0"
		if qd != nil {
			deliveringStr = strconv.FormatInt(qd.DeliveringCount, 10)
		} else if curQueue != nil {
			deliveringStr = strconv.FormatInt(curQueue.InFlightCount, 10)
		}
		rows = append(rows, []string{"DeliveringCount", deliveringStr})

		durable := false
		if curQueue != nil {
			durable = curQueue.Durable
		} else if qd != nil {
			durable = qd.Durable
		}
		rows = append(rows, []string{"Durable", fmt.Sprintf("%t", durable)})

		filterStr := "-"
		if qd != nil && qd.Filter != "" {
			filterStr = qd.Filter
		} else if curQueue != nil && curQueue.Filter != "" {
			filterStr = curQueue.Filter
		}
		rows = append(rows, []string{"Filter", filterStr})

		idStr := "-"
		if qd != nil && qd.ID != "" {
			idStr = qd.ID
		}
		rows = append(rows, []string{"ID", idStr})

		maxCons := -1
		if curQueue != nil {
			maxCons = curQueue.MaxConsumers
		} else if qd != nil {
			maxCons = qd.MaxConsumers
		}
		rows = append(rows, []string{"MaxConsumers", fmt.Sprintf("%d", maxCons)})

		msgCount := int64(0)
		if curQueue != nil {
			msgCount = curQueue.Pending
		} else if qd != nil {
			msgCount = qd.QueueSize
		}
		rows = append(rows, []string{"MessageCount", fmt.Sprintf("%d", msgCount)})

		ackCount := int64(0)
		if curQueue != nil {
			ackCount = curQueue.Dequeued
		} else if qd != nil {
			ackCount = qd.DequeueCount
		}
		rows = append(rows, []string{"MessagesAcknowledged", fmt.Sprintf("%d", ackCount)})

		addedCount := int64(0)
		if curQueue != nil {
			addedCount = curQueue.Enqueued
		} else if qd != nil {
			addedCount = qd.EnqueueCount
		}
		rows = append(rows, []string{"MessagesAdded", fmt.Sprintf("%d", addedCount)})

		expiredStr := "0"
		if qd != nil {
			expiredStr = strconv.FormatInt(qd.MessagesExpired, 10)
		} else if curQueue != nil {
			expiredStr = strconv.FormatInt(curQueue.ExpiredCount, 10)
		}
		rows = append(rows, []string{"MessagesExpired", expiredStr})

		killedStr := "0"
		if qd != nil {
			killedStr = strconv.FormatInt(qd.MessagesKilled, 10)
		}
		rows = append(rows, []string{"MessagesKilled", killedStr})

		nameStr := qName
		if curQueue != nil {
			nameStr = curQueue.Name
		} else if qd != nil && qd.Name != "" {
			nameStr = qd.Name
		}
		rows = append(rows, []string{"Name", nameStr})

		paused := false
		if qd != nil {
			paused = qd.Paused
		} else if curQueue != nil {
			paused = curQueue.Paused
		}
		rows = append(rows, []string{"Paused", strconv.FormatBool(paused)})

		purgeNoCons := false
		if curQueue != nil {
			purgeNoCons = curQueue.PurgeOnNoConsumers
		} else if qd != nil {
			purgeNoCons = qd.PurgeOnNoConsumers
		}
		rows = append(rows, []string{"PurgeOnNoConsumers", fmt.Sprintf("%t", purgeNoCons)})

		rt := ""
		if curQueue != nil {
			rt = curQueue.RoutingType
		} else if qd != nil {
			rt = qd.RoutingType
		}
		if rt == "" {
			rt = "ANYCAST"
		}
		rows = append(rows, []string{"RoutingType", rt})

		temp := false
		if qd != nil {
			temp = qd.Temporary
		}
		rows = append(rows, []string{"Temporary", strconv.FormatBool(temp)})

		userStr := "-"
		if qd != nil && qd.User != "" {
			userStr = qd.User
		}
		rows = append(rows, []string{"User", userStr})
	}

	return m.renderAttributeTable(qName, "Queue Attributes", rows, contentW)
}

func (m *ArtemisAppModel) renderJMXDiagnosticsAttributes(contentW int) string {
	var rows [][]string
	activeStr := "true"
	if m.brokerStats.NodeID != "" || m.brokerStats.BrokerName != "" {
		activeStr = strconv.FormatBool(m.brokerStats.Active)
	} else if m.brokerStats.Active {
		activeStr = "true"
	}
	rows = append(rows, []string{"Active", activeStr})
	rows = append(rows, []string{"Architecture", "-"})
	procs := "-"
	if m.jvmStats.AvailableProcessors > 0 {
		procs = fmt.Sprintf("%d", m.jvmStats.AvailableProcessors)
	}
	rows = append(rows, []string{"AvailableProcessors", procs})
	rows = append(rows, []string{"BrokerVersion", m.brokerInfo})
	brokerName := m.brokerStats.BrokerName
	if brokerName == "" {
		brokerName = "default"
	}
	rows = append(rows, []string{"Name", brokerName})
	nodeID := m.brokerStats.NodeID
	if nodeID == "" {
		nodeID = "-"
	}
	rows = append(rows, []string{"NodeID", nodeID})
	rows = append(rows, []string{"TotalConnectionCount", fmt.Sprintf("%d", m.brokerStats.TotalConsumerCount+m.brokerStats.TotalProducerCount)})
	rows = append(rows, []string{"TotalConsumerCount", fmt.Sprintf("%d", m.brokerStats.TotalConsumerCount)})
	rows = append(rows, []string{"TotalMessageCount", fmt.Sprintf("%d", m.brokerStats.TotalEnqueueCount-m.brokerStats.TotalDequeueCount)})
	rows = append(rows, []string{"TotalMessagesAcknowledged", fmt.Sprintf("%d", m.brokerStats.TotalDequeueCount)})
	rows = append(rows, []string{"TotalMessagesAdded", fmt.Sprintf("%d", m.brokerStats.TotalEnqueueCount)})
	uptime := "0 days, 0 hours"
	if m.brokerStats.Uptime != "" {
		uptime = m.brokerStats.Uptime
	} else if !m.startTime.IsZero() {
		d := time.Since(m.startTime)
		days := int(d.Hours()) / 24
		hours := int(d.Hours()) % 24
		uptime = fmt.Sprintf("%d days, %d hours", days, hours)
	}
	rows = append(rows, []string{"Uptime", uptime})
	rows = append(rows, []string{"Version", m.brokerInfo})

	mbeanTitle := fmt.Sprintf("org.apache.activemq.artemis:broker=%q", brokerName)
	return m.renderAttributeTable(mbeanTitle, "Broker Diagnostics", rows, contentW)
}

func (m *ArtemisAppModel) renderAttributeTable(title, subTitle string, rows [][]string, contentW int) string {
	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	subStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	hdr := titleStyle.Render(title) + "\n" + subStyle.Render(subTitle) + "\n\n"

	attrW := 32
	valW := contentW - attrW - 6
	if valW < 24 {
		valW = 24
	}

	colHdr := lipgloss.NewStyle().Bold(true).Render(
		fmt.Sprintf("  %-*s  %-*s", attrW, "Attribute", valW, "Value"),
	)
	div := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(strings.Repeat("-", contentW-4))

	var b strings.Builder
	b.WriteString(colHdr + "\n" + div + "\n")

	for _, r := range rows {
		val := r[1]
		if len(val) > valW {
			val = val[:valW-3] + "..."
		}
		b.WriteString(fmt.Sprintf("  %-*s  %-*s\n", attrW, r[0], valW, val))
	}

	box := lipgloss.NewStyle().
		Border(appBorder).
		BorderForeground(AppTheme.Border).
		Padding(0, 1).
		Width(contentW).
		Render(b.String())

	return lipgloss.NewStyle().MarginLeft(2).Render(hdr + box)
}

func (m *ArtemisAppModel) renderRuntimeDashboard(contentW int) string {
	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	cardTitleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	lblStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)

	renderKV := func(lbl, val string) string {
		const lblW = 22
		paddedLbl := lbl
		for len([]rune(paddedLbl)) < lblW {
			paddedLbl += " "
		}
		return fmt.Sprintf("%s  %s", lblStyle.Render(paddedLbl), val)
	}

	stats := m.jvmStats

	heapPct := safePercent(stats.HeapMemoryUsed, stats.HeapMemoryMax)
	var heapMaxStr, heapPctStr string
	if stats.HeapMemoryMax <= 0 {
		heapMaxStr = "No Limit"
		heapPctStr = "-"
	} else {
		heapMaxStr = formatBytes(stats.HeapMemoryMax)
		heapPctStr = fmt.Sprintf("%.1f%%", heapPct)
	}

	fdPct := safePercent(stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	var fdMaxStr string
	if stats.MaxFileDescriptorCount <= 0 {
		fdMaxStr = "No OS Limit"
	} else {
		fdMaxStr = formatWithCommas(stats.MaxFileDescriptorCount)
	}

	var cardW int
	if contentW >= 60 {
		cardW = (contentW - 4) / 2
	} else {
		cardW = contentW - 2
	}
	if cardW < 28 {
		cardW = 28
	}
	innerW := cardW - 4

	subTabActive := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem).Render("[Metrics]")
	subTabs := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("System properties | ") + subTabActive + lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | Threads")
	runtimeHdr := titleStyle.Render("Runtime") + "\n" + subTabs + "\n\n"

	// Card 1: System & Broker
	var bSys strings.Builder
	bSys.WriteString(cardTitleStyle.Render("System & Broker") + "\n\n")
	availProcs := "-"
	if stats.AvailableProcessors > 0 {
		availProcs = fmt.Sprintf("%d", stats.AvailableProcessors)
	}
	bSys.WriteString(renderKV("Available Processors", availProcs) + "\n")
	bSys.WriteString(renderKV("CPU Usage", fmt.Sprintf("%.1f%%", m.brokerStats.CPUUsage)) + "\n")
	bSys.WriteString(renderKV("CPU Load", fmt.Sprintf("%.1f%% of 100%%", m.brokerStats.CPUUsage)) + "\n")
	if bar := renderProgressBar(m.brokerStats.CPUUsage, innerW); bar != "" {
		bSys.WriteString(bar + "\n\n")
	} else {
		bSys.WriteString("\n")
	}

	loadAvgStr := "-"
	if stats.SystemLoadAverage > 0 {
		loadAvgStr = fmt.Sprintf("%.2f", stats.SystemLoadAverage)
	}
	bSys.WriteString(renderKV("Load Average", loadAvgStr) + "\n")
	bSys.WriteString(renderKV("Memory Used", fmt.Sprintf("%s of %s", formatBytes(stats.HeapMemoryUsed), heapMaxStr)) + "\n")
	bSys.WriteString(renderKV("Broker Memory", fmt.Sprintf("%d%%", m.brokerStats.MemoryPercentUsage)) + "\n")
	bSys.WriteString(renderKV("Store Usage", fmt.Sprintf("%d%%", m.brokerStats.StorePercentUsage)) + "\n\n")

	bSys.WriteString(cardTitleStyle.Render("File Descriptors") + "\n\n")
	bSys.WriteString(renderKV("Open FDs", formatWithCommas(stats.OpenFileDescriptorCount)) + "\n")
	bSys.WriteString(renderKV("Max FDs", fdMaxStr) + "\n")
	if bar := renderProgressBar(fdPct, innerW); bar != "" {
		bSys.WriteString(bar + "\n")
	}

	// Card 2: JVM
	var bJVM strings.Builder
	bJVM.WriteString(cardTitleStyle.Render("Memory Metrics") + "\n\n")
	bJVM.WriteString(renderKV("Heap Used", formatBytes(stats.HeapMemoryUsed)) + "\n")
	bJVM.WriteString(renderKV("Heap Max", heapMaxStr) + "\n")
	bJVM.WriteString(renderKV("Heap Usage", heapPctStr) + "\n")
	if bar := renderProgressBar(heapPct, innerW); bar != "" {
		bJVM.WriteString(bar + "\n\n")
	} else {
		bJVM.WriteString("\n")
	}
	bJVM.WriteString(renderKV("Non-Heap Used", formatBytes(stats.NonHeapMemoryUsed)) + "\n\n")

	bJVM.WriteString(cardTitleStyle.Render("Thread Activity") + "\n\n")
	peakStr := "-"
	if stats.PeakThreadCount > 0 {
		peakStr = fmt.Sprintf("%d", stats.PeakThreadCount)
	}
	bJVM.WriteString(renderKV("Thread Count", fmt.Sprintf("%d", stats.ThreadCount)) + "\n")
	bJVM.WriteString(renderKV("Peak Threads", peakStr) + "\n\n")

	startTimeStr := m.startTime.Format("2006-01-02 15:04:05")
	if m.startTime.IsZero() {
		startTimeStr = time.Now().Format("2006-01-02 15:04:05")
	}
	bJVM.WriteString(renderKV("Start time", startTimeStr) + "\n")

	uptimeStr := "0 days, 0 hours"
	if m.brokerStats.Uptime != "" {
		uptimeStr = m.brokerStats.Uptime
	} else if !m.startTime.IsZero() {
		d := time.Since(m.startTime)
		days := int(d.Hours()) / 24
		hours := int(d.Hours()) % 24
		uptimeStr = fmt.Sprintf("%d days, %d hours", days, hours)
	}
	bJVM.WriteString(renderKV("Uptime", uptimeStr) + "\n")

	loadedClassesStr := "-"
	if stats.LoadedClassCount > 0 {
		loadedClassesStr = fmt.Sprintf("%d", stats.LoadedClassCount)
	}
	bJVM.WriteString(renderKV("Classes Loaded", loadedClassesStr))

	boxStyle := lipgloss.NewStyle().
		Border(appBorder).
		BorderForeground(AppTheme.Border).
		Padding(1, 2).
		Width(cardW)

	var cards string
	if contentW >= 60 {
		cards = lipgloss.JoinHorizontal(lipgloss.Top, boxStyle.Render(bSys.String()), "  ", boxStyle.Render(bJVM.String()))
	} else {
		singleColW := contentW - 2
		if singleColW < 20 {
			singleColW = 20
		}
		narrowBoxStyle := boxStyle.Width(singleColW)
		cards = lipgloss.JoinVertical(lipgloss.Left, narrowBoxStyle.Render(bSys.String()), narrowBoxStyle.Render(bJVM.String()))
	}

	return lipgloss.NewStyle().MarginLeft(2).Render(runtimeHdr + cards)
}

func (m *ArtemisAppModel) renderFooter(contentW int, connPart string) string {
	y := lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render
	g := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render
	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")

	leftBlock := fmt.Sprintf("%s%s", y("q"), g(" : Quit"))

	timeStr := m.lastUpdated.Format("2006-01-02 15:04:05")
	lastUpdatedText := g(fmt.Sprintf("Last Updated: %s", timeStr))
	versionStr := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(fmt.Sprintf("amqcli (%s)", config.Version))

	var rightParts []string
	if connPart != "" {
		rightParts = append(rightParts, connPart)
	}
	rightParts = append(rightParts, lastUpdatedText, versionStr)
	rightBlock := strings.Join(rightParts, dimPipe)

	spaceW := contentW - lipgloss.Width(leftBlock) - lipgloss.Width(rightBlock)
	if spaceW < 0 {
		spaceW = 0
	}

	footerOk := lipgloss.NewStyle().MarginLeft(2).Render(
		lipgloss.JoinHorizontal(lipgloss.Top, leftBlock, strings.Repeat(" ", spaceW), rightBlock),
	)

	if m.err != nil {
		var notice string
		if strings.Contains(m.err.Error(), "snapshot") {
			notice = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Success).Render(fmt.Sprintf("✔ %v", m.err))
		} else {
			notice = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Error).Render(fmt.Sprintf("⚠ %v", m.err))
		}
		footerOk = lipgloss.JoinVertical(lipgloss.Left, footerOk, notice)
	}

	return footerOk
}

func cleanQueueDisplayName(raw string) string {
	for {
		orig := raw
		raw = strings.TrimPrefix(raw, "[PAGING] ")
		raw = strings.TrimPrefix(raw, "[PAUSED] ")
		if raw == orig {
			break
		}
	}
	return strings.TrimSpace(raw)
}

func (m *ArtemisAppModel) buildQueueRows(queues []domain.Queue) []table.Row {
	rows := make([]table.Row, len(queues))
	for i, q := range queues {
		addr := q.Address
		if addr == "" {
			addr = q.Name
		}
		rt := q.RoutingType
		if rt == "" {
			rt = "ANYCAST"
		}
		qDisplayName := q.Name
		if q.Paused {
			qDisplayName = "[PAUSED] " + qDisplayName
		}
		if q.Paging {
			qDisplayName = "[PAGING] " + qDisplayName
		}
		rows[i] = table.Row{
			qDisplayName,
			addr,
			rt,
			"-",
			fmt.Sprintf("%t", q.Durable),
			fmt.Sprintf("%13d", q.MaxConsumers),
			fmt.Sprintf("%t", q.PurgeOnNoConsumers),
			fmt.Sprintf("%14d", q.Consumers),
			fmt.Sprintf("%13d", q.Pending),
		}
	}
	return rows
}

func (m *ArtemisAppModel) buildAllProducerRows(producers []domain.Producer) []table.Row {
	rows := make([]table.Row, len(producers))
	for i, p := range producers {
		dest := p.DestinationName
		if dest == "" {
			dest = "-"
		}
		addr := p.RemoteAddress
		if addr == "" {
			addr = "-"
		}
		user := p.User
		if user == "" {
			user = "anonymous"
		}
		connID := p.ConnectionID
		if connID == "" {
			connID = "-"
		}
		rows[i] = table.Row{
			p.ProducerID,
			dest,
			addr,
			fmt.Sprintf("%d", p.SentCount),
			user,
			connID,
		}
	}
	return rows
}

func (m *ArtemisAppModel) buildSessionRows(sessions []domain.Session) []table.Row {
	rows := make([]table.Row, len(sessions))
	for i, s := range sessions {
		user := s.User
		if user == "" {
			user = "anonymous"
		}
		connID := s.ConnectionID
		if connID == "" {
			connID = "-"
		}
		tStr := "-"
		if s.CreationTime > 0 {
			tStr = time.UnixMilli(s.CreationTime).Format("2006-01-02 15:04:05")
		}
		rows[i] = table.Row{
			s.ID,
			connID,
			user,
			fmt.Sprintf("%10d", s.ConsumerCount),
			fmt.Sprintf("%10d", s.ProducerCount),
			tStr,
		}
	}
	return rows
}

func (m *ArtemisAppModel) buildTopicRows(topics []domain.Topic) []table.Row {
	rows := make([]table.Row, len(topics))
	for i, t := range topics {
		rows[i] = table.Row{
			t.Name,
			fmt.Sprintf("%12d", t.ConsumerCount),
			fmt.Sprintf("%12d", t.EnqueueCount),
			fmt.Sprintf("%12d", t.DequeueCount),
		}
	}
	return rows
}

func (m *ArtemisAppModel) recalculateTableWidths() {
	if m.width <= 0 {
		return
	}
	innerUsableWidth := m.width - 10
	if innerUsableWidth < 40 {
		innerUsableWidth = 40
	}

	fixedW := 12 + 8 + 7 + 13 + 19 + 14 + 13 // 86
	slack := innerUsableWidth - fixedW - 20
	if slack < 24 {
		slack = 24
	}
	qNameW := int(float64(slack) * 0.45)
	addrW := slack - qNameW
	if qNameW < 12 {
		qNameW = 12
	}
	if addrW < 12 {
		addrW = 12
	}

	m.queueTable.SetColumns([]table.Column{
		{Title: "Name", Width: qNameW},
		{Title: "Address", Width: addrW},
		{Title: "Routing Type", Width: 12},
		{Title: "Filter", Width: 8},
		{Title: "Durable", Width: 7},
		{Title: fmt.Sprintf("%13s", "Max Consumers"), Width: 13},
		{Title: "Purge On No Consu...", Width: 19},
		{Title: fmt.Sprintf("%14s", "Consumer Count"), Width: 14},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
	})

	addrSlack := innerUsableWidth - (18 + 11 + 13 + 21 + 7 + 12) - 16
	if addrSlack < 16 {
		addrSlack = 16
	}
	m.addressesTable.SetColumns([]table.Column{
		{Title: "Address", Width: addrSlack},
		{Title: "Routing Types", Width: 18},
		{Title: fmt.Sprintf("%11s", "Queue Count"), Width: 11},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
		{Title: fmt.Sprintf("%21s", "Address Memory Limit %"), Width: 21},
		{Title: "Paging", Width: 7},
		{Title: fmt.Sprintf("%12s", "Address Size"), Width: 12},
	})

	connSlack := innerUsableWidth - (24 + 20 + 10 + 24 + 13) - 16
	if connSlack < 20 {
		connSlack = 20
	}
	m.connectionsTable.SetColumns([]table.Column{
		{Title: "Connection ID", Width: connSlack},
		{Title: "Remote Address", Width: 24},
		{Title: "Creation Time", Width: 20},
		{Title: "Protocol", Width: 10},
		{Title: "Client ID", Width: 24},
		{Title: "Session Count", Width: 13},
	})

	allConSlack := innerUsableWidth - (24 + 32 + 18 + 18 + 22) - 16
	if allConSlack < 20 {
		allConSlack = 20
	}
	m.allConsumersTable.SetColumns([]table.Column{
		{Title: "Consumer ID", Width: allConSlack},
		{Title: "Queue Name", Width: 24},
		{Title: "Session ID", Width: 32},
		{Title: "Creation Time", Width: 18},
		{Title: "Filter", Width: 18},
		{Title: "Remote Address", Width: 22},
	})

	topNameW := innerUsableWidth - 44 - 2
	if topNameW > 46 {
		topNameW = 46
	}
	if topNameW < 10 {
		topNameW = 10
	}
	m.topicTable.SetColumns([]table.Column{
		{Title: "Name", Width: topNameW},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
	})

	prodSlack := innerUsableWidth - 70 - 2
	if prodSlack < 16 {
		prodSlack = 16
	}
	prodCols := []table.Column{
		{Title: "Producer ID", Width: prodSlack},
		{Title: "Client ID", Width: 24},
		{Title: "Remote Address", Width: 22},
		{Title: "Sent", Width: 12},
		{Title: "User", Width: 12},
	}
	m.topicProducersTable.SetColumns(prodCols)
	m.queueProducersTable.SetColumns(prodCols)

	allProdSlack := innerUsableWidth - (26 + 22 + 12 + 12 + 28) - 16
	if allProdSlack < 20 {
		allProdSlack = 20
	}
	m.allProducersTable.SetColumns([]table.Column{
		{Title: "Producer ID", Width: allProdSlack},
		{Title: "Destination", Width: 26},
		{Title: "Remote Address", Width: 22},
		{Title: "Sent", Width: 12},
		{Title: "User", Width: 12},
		{Title: "Connection ID", Width: 28},
	})

	sessSlack := innerUsableWidth - (28 + 14 + 10 + 10 + 20) - 16
	if sessSlack < 20 {
		sessSlack = 20
	}
	m.sessionsTable.SetColumns([]table.Column{
		{Title: "Session ID", Width: sessSlack},
		{Title: "Connection ID", Width: 28},
		{Title: "User", Width: 14},
		{Title: fmt.Sprintf("%10s", "Consumers"), Width: 10},
		{Title: fmt.Sprintf("%10s", "Producers"), Width: 10},
		{Title: "Creation Time", Width: 20},
	})

	subSlack := innerUsableWidth - 80 - 2
	if subSlack < 16 {
		subSlack = 16
	}
	subCols := []table.Column{
		{Title: "Consumer ID", Width: subSlack},
		{Title: "Client ID", Width: 24},
		{Title: "Remote Address", Width: 22},
		{Title: "Enqueued", Width: 10},
		{Title: "Dequeued", Width: 10},
		{Title: "Filter", Width: 14},
	}
	m.topicSubscribersTable.SetColumns(subCols)
}

func (m *ArtemisAppModel) updatePopup(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	var event string

	if m.currentState == artemisStateConfirmDisconnect || m.currentState == artemisStateConfirmPauseResume || m.currentState == artemisStateConfirmResetCounter || m.currentState == artemisStateConfirmPauseResumeAddress || m.currentState == artemisStateConfirmRetryAll {
		switch msg.String() {
		case "y", "Y":
			event = SubmitOptOk
		case "n", "N":
			event = SubmitOptCancel
		}
	}
	if event == "" {
		m.popupForm, cmd, event = m.popupForm.Update(msg)
	}

	switch event {
	case SubmitOptCancel:
		if m.currentState == artemisStateMoveMessage || m.currentState == artemisStateCopyMessage {
			m.currentState = artemisStateMessageDetail
			return m, nil
		}
		if m.currentState == artemisStateConfirmRetryAll || m.currentState == artemisStateConfirmMoveAll {
			m.currentState = artemisStateList
			return m, nil
		}
		if m.currentState == artemisStateConfirmDisconnect {
			if m.disconnectTargetType == "consumer" {
				m.currentState = artemisStateConsumers
			} else {
				m.currentState = artemisStateConnections
			}
			return m, nil
		}
		if m.currentState == artemisStateConfirmPauseResumeAddress {
			m.currentState = artemisStateAddresses
			return m, nil
		}
		if m.currentState == artemisStateCreateTopic || m.currentState == artemisStateSendToTopic || m.currentState == artemisStateConfirmDeleteTopic {
			m.currentState = artemisStateTopics
			return m, nil
		}
		m.currentState = artemisStateList
		return m, nil
	case SubmitOptOk:
		vals := m.popupForm.GetValues()
		switch m.currentState {
		case artemisStateCreateQueue:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
				err := m.uc.CreateQueue(strings.TrimSpace(vals[0]))
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("queue '%s' created successfully", vals[0])
				}
			}
		case artemisStateCreateTopic:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
				topicName := strings.TrimSpace(vals[0])
				err := m.uc.CreateTopic(topicName)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("topic '%s' created successfully", topicName)
				}
			}
			m.currentState = artemisStateTopics
			return m, m.fetchTopics()
		case artemisStateConfirmDeleteTopic:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.confirmTarget {
				err := m.uc.DeleteTopic(m.confirmTarget)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("topic '%s' deleted successfully", m.confirmTarget)
				}
			}
			m.currentState = artemisStateTopics
			return m, m.fetchTopics()
		case artemisStateSendToTopic:
			if len(vals) >= 3 {
				ttl := m.defaultTTL
				if vals[1] != "" {
					if ttlSec, err := strconv.Atoi(vals[1]); err == nil && ttlSec >= 0 {
						ttl = time.Duration(ttlSec) * time.Second
					}
				}
				corrID, headers, body := ExtractHeadersAndBody(vals[0], vals[2])
				selectedTopic := ""
				cursor := m.topicTable.Cursor()
				if cursor < 0 && len(m.topics) > 0 {
					cursor = 0
				}
				if len(m.topics) > 0 && cursor >= 0 && cursor < len(m.topics) {
					selectedTopic = m.topics[cursor].Name
				}
				var err error
				if len(headers) > 0 {
					err = m.uc.SendToTopicWithHeaders(selectedTopic, corrID, ttl, headers, body)
				} else {
					err = m.uc.SendToTopic(selectedTopic, corrID, ttl, body)
				}
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("message sent to topic '%s'", selectedTopic)
				}
			}
			m.currentState = artemisStateTopics
			return m, m.fetchTopics()
		case artemisStateConfirmPurge:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.selectedQueue {
				err := m.uc.PurgeQueue(m.selectedQueue)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("queue '%s' purged successfully", m.selectedQueue)
				}
			}
		case artemisStateConfirmDelete:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.confirmTarget {
				err := m.uc.DeleteQueue(m.confirmTarget)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("queue '%s' deleted successfully", m.confirmTarget)
				}
			}
		case artemisStateSendTo:
			if len(vals) >= 3 {
				ttl := m.defaultTTL
				if vals[1] != "" {
					if ttlSec, err := strconv.Atoi(vals[1]); err == nil && ttlSec >= 0 {
						ttl = time.Duration(ttlSec) * time.Second
					}
				}
				corrID, headers, body := ExtractHeadersAndBody(vals[0], vals[2])
				var err error
				if len(headers) > 0 {
					err = m.uc.SendToQueueWithHeaders(m.selectedQueue, corrID, ttl, headers, body)
				} else {
					err = m.uc.SendToQueue(m.selectedQueue, corrID, ttl, body)
				}
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("message sent to '%s'", m.selectedQueue)
				}
			}
		case artemisStateMoveMessage:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" && m.selectedMessage != nil {
				destQueue := strings.TrimSpace(vals[0])
				msgID := m.selectedMessage.MessageID
				err := m.uc.MoveMessage(m.selectedQueue, msgID, destQueue)
				if err != nil {
					m.err = err
					m.currentState = artemisStateMessageDetail
					return m, nil
				}
				m.err = fmt.Errorf("message '%s' moved to '%s'", msgID, destQueue)
				m.currentState = artemisStateMessageList
				m.selectedMessage = nil
				return m, m.fetchMessages()
			}
			m.currentState = artemisStateMessageDetail
			return m, nil
		case artemisStateCopyMessage:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" && m.selectedMessage != nil {
				destQueue := strings.TrimSpace(vals[0])
				msgID := m.selectedMessage.MessageID
				err := m.uc.CopyMessage(m.selectedQueue, msgID, destQueue)
				if err != nil {
					m.err = err
					m.currentState = artemisStateMessageDetail
					return m, nil
				}
				m.err = fmt.Errorf("message '%s' copied to '%s'", msgID, destQueue)
				m.currentState = artemisStateMessageList
				m.selectedMessage = nil
				return m, m.fetchMessages()
			}
			m.currentState = artemisStateMessageDetail
			return m, nil
		case artemisStateConfirmRetryAll:
			retried, err := m.uc.RetryAllMessages(m.selectedQueue)
			if err != nil {
				m.err = err
			} else {
				m.err = fmt.Errorf("%d message(s) retried in '%s'", retried, m.selectedQueue)
			}
			m.currentState = artemisStateList
			return m, m.fetchQueues()
		case artemisStateConfirmMoveAll:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
				destQueue := strings.TrimSpace(vals[0])
				moved, err := m.uc.MoveAllMessages(m.selectedQueue, destQueue)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("%d message(s) moved from '%s' to '%s'", moved, m.selectedQueue, destQueue)
				}
			}
			m.currentState = artemisStateList
			return m, m.fetchQueues()
		case artemisStateConfirmPauseResume:
			isPaused := false
			routingType := "ANYCAST"
			for _, q := range m.queues {
				if q.Name == m.selectedQueue {
					isPaused = q.Paused
					if q.RoutingType != "" {
						routingType = q.RoutingType
					}
					break
				}
			}
			var err error
			if isPaused {
				err = m.uc.ResumeQueue(m.selectedQueue, routingType)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("queue '%s' resumed successfully", m.selectedQueue)
				}
			} else {
				err = m.uc.PauseQueue(m.selectedQueue, routingType)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("queue '%s' paused successfully", m.selectedQueue)
				}
			}
			m.currentState = artemisStateList
			cmds := []tea.Cmd{m.fetchQueues()}
			if m.selectedQueue != "" {
				cmds = append(cmds, m.fetchQueueDetail(m.selectedQueue))
			}
			return m, tea.Batch(cmds...)
		case artemisStateConfirmResetCounter:
			routingType := "ANYCAST"
			for _, q := range m.queues {
				if q.Name == m.selectedQueue {
					if q.RoutingType != "" {
						routingType = q.RoutingType
					}
					break
				}
			}
			err := m.uc.ResetQueueMessageCounter(m.selectedQueue, routingType)
			if err != nil {
				m.err = err
			} else {
				m.err = fmt.Errorf("message counter reset for queue '%s'", m.selectedQueue)
			}
			m.currentState = artemisStateList
			cmds := []tea.Cmd{m.fetchQueues(), m.fetchBrokerStats()}
			if m.selectedQueue != "" {
				cmds = append(cmds, m.fetchQueueDetail(m.selectedQueue))
			}
			return m, tea.Batch(cmds...)
		case artemisStateConfirmPauseResumeAddress:
			isPaused := false
			for _, a := range m.addresses {
				if a.Name == m.confirmTarget {
					isPaused = a.Paused
					break
				}
			}
			var err error
			if isPaused {
				err = m.uc.ResumeAddress(m.confirmTarget)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("address '%s' resumed successfully", m.confirmTarget)
				}
			} else {
				err = m.uc.PauseAddress(m.confirmTarget)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("address '%s' paused successfully", m.confirmTarget)
				}
			}
			m.currentState = artemisStateAddresses
			return m, m.fetchAddresses()
		case artemisStateConfirmDisconnect:
			if m.readOnly {
				m.err = fmt.Errorf("read-only mode is active")
				if m.disconnectTargetType == "consumer" {
					m.currentState = artemisStateConsumers
				} else {
					m.currentState = artemisStateConnections
				}
				return m, nil
			}
			if m.disconnectTargetType == "consumer" {
				err := m.uc.CloseConsumer(m.disconnectTargetID)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("consumer '%s' closed successfully", m.disconnectTargetID)
				}
				m.currentState = artemisStateConsumers
				return m, m.fetchConsumers()
			} else {
				err := m.uc.CloseConnection(m.disconnectTargetID)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("client '%s' disconnected successfully", m.disconnectTargetID)
				}
				m.currentState = artemisStateConnections
				return m, m.fetchConnections()
			}
		}
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	}
	return m, cmd
}

func (m *ArtemisAppModel) updateSearch(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	var event string
	m.searchForm, _, event = m.searchForm.Update(msg)

	switch event {
	case SubmitOptCancel:
		m.currentState = artemisStateMessageList
		return m, nil
	case SubmitOptOk:
		t, k := m.searchForm.GetValues()
		m.filterType = t
		m.filterKeyword = k
		m.isFiltered = (strings.TrimSpace(k) != "")
		m.currentState = artemisStateMessageList
		m.updateMessageTableRows()
		m.msgTable.GotoTop()
		return m, nil
	}
	return m, nil
}

func (m *ArtemisAppModel) updateConfirmMultiDelete(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "left", "right", "tab", "shift+tab":
		if m.confirmFocus == 0 {
			m.confirmFocus = 1
		} else {
			m.confirmFocus = 0
		}
		return m, nil
	case "enter":
		if m.confirmFocus == 0 {
			m.currentState = artemisStateMessageList
			var targets []string
			for id, sel := range m.selectedMessages {
				if sel {
					targets = append(targets, id)
				}
			}
			m.selectedMessages = make(map[string]bool)

			return m, func() tea.Msg {
				var errs []error
				for _, id := range targets {
					if err := m.uc.DeleteMessage(m.selectedQueue, id); err != nil {
						errs = append(errs, err)
					}
				}
				if len(errs) > 0 {
					return fmt.Errorf("failed to delete %d of %d messages: %v", len(errs), len(targets), errs[len(errs)-1])
				}
				return m.fetchMessages()()
			}
		}
		m.currentState = artemisStateMessageList
		return m, nil
	case "esc", "n", "N", "q", "ctrl+c":
		m.currentState = artemisStateMessageList
		return m, nil
	case "y", "Y":
		m.confirmFocus = 0
		return m.updateConfirmMultiDelete(tea.KeyMsg{Type: tea.KeyEnter})
	}
	return m, nil
}

func (m *ArtemisAppModel) updateQueueInfo(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		m.currentState = artemisStateList
		m.queueDetailTab = 0
		return m, nil
	case "tab", "1", "2", "left", "right":
		if m.queueDetailTab == 0 {
			m.queueDetailTab = 1
		} else {
			m.queueDetailTab = 0
		}
		return m, nil
	case "r", "R":
		return m, m.fetchQueueDetail(m.selectedQueue)
	}
	var cmd tea.Cmd
	if m.queueDetailTab == 0 {
		m.consumersTable, cmd = m.consumersTable.Update(msg)
	} else {
		m.queueProducersTable, cmd = m.queueProducersTable.Update(msg)
	}
	return m, cmd
}

func (m *ArtemisAppModel) getFilteredMessages() []domain.Message {
	if !m.isFiltered || strings.TrimSpace(m.filterKeyword) == "" {
		return m.messages
	}
	var filtered []domain.Message
	keyword := strings.ToLower(strings.TrimSpace(m.filterKeyword))
	for _, msg := range m.messages {
		target := msg.CorrelationID
		if m.filterType == SearchTypeMessageID {
			target = msg.MessageID
		}
		if strings.Contains(strings.ToLower(target), keyword) {
			filtered = append(filtered, msg)
		}
	}
	return filtered
}

func (m *ArtemisAppModel) updateMessageTableRows() {
	displayMsgs := m.getFilteredMessages()
	rows := make([]table.Row, len(displayMsgs))
	for i, message := range displayMsgs {
		persistStr := message.Persistence
		if persistStr == "" {
			persistStr = "Persistent"
		}
		redelivStr := "false"
		if message.Redelivered {
			redelivStr = "true"
		}
		seqNum := strconv.Itoa(i + 1)
		if m.selectedMessages != nil && m.selectedMessages[message.MessageID] {
			seqNum = "v " + seqNum
		} else {
			seqNum = "  " + seqNum
		}
		rows[i] = table.Row{
			seqNum,
			message.MessageID,
			message.CorrelationID,
			persistStr,
			strconv.Itoa(message.Priority),
			redelivStr,
			message.Timestamp.Format("2006-01-02 15:04:05"),
			"Detail",
		}
	}
	m.msgTable.SetRows(rows)
}

func (m *ArtemisAppModel) renderConfirmMultiDelete() string {
	title := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render("Delete Multiple Messages")
	selectedCount := 0
	for _, sel := range m.selectedMessages {
		if sel {
			selectedCount++
		}
	}
	body := fmt.Sprintf("Are you sure you want to delete %d selected message(s)?", selectedCount)

	okStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Padding(0, 1)
	cancelStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Padding(0, 1)
	focusedBtnStyle := lipgloss.NewStyle().Foreground(AppTheme.Background).Background(AppTheme.Secondary).Bold(true).Padding(0, 1)

	if m.confirmFocus == 0 {
		okStyle = focusedBtnStyle
	} else {
		cancelStyle = focusedBtnStyle
	}

	buttons := lipgloss.JoinHorizontal(lipgloss.Center, okStyle.Render("[  OK  ]"), "      ", cancelStyle.Render("[ Cancel ]"))
	content := lipgloss.JoinVertical(lipgloss.Left, title, "", body, "", buttons)
	return lipgloss.NewStyle().
		Border(lipgloss.NormalBorder()).
		BorderForeground(AppTheme.Secondary).
		Padding(1, 3).
		Width(50).
		Render(content)
}

func (m *ArtemisAppModel) renderQueueInfo(contentW int) string {
	qd := m.selectedQueueDetail
	if qd == nil {
		return "\n  Loading queue details..."
	}
	labelStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)
	lbl := func(s string) string {
		const w = 20
		padded := s
		for len([]rune(padded)) < w {
			padded += " "
		}
		return labelStyle.Render("[" + padded + "]")
	}
	indent := "   "
	var b strings.Builder
	fmt.Fprintf(&b, "\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Queue Statistics ] "))
	fmt.Fprintf(&b, "%s  %s %-20s    %s %d\n", indent, lbl(" Name "), qd.Name, lbl(" Queue Size "), qd.QueueSize)
	fmt.Fprintf(&b, "%s  %s %-20d    %s %d\n", indent, lbl(" Consumer Count "), qd.ConsumerCount, lbl(" In-Flight "), qd.InFlightCount)
	fmt.Fprintf(&b, "%s  %s %-20d    %s %d\n", indent, lbl(" Producer Count "), qd.ProducerCount, lbl(" Expired "), qd.ExpiredCount)
	fmt.Fprintf(&b, "%s  %s %-20s    %s %d%%\n", indent, lbl(" Memory Usage "), formatBytes(qd.MemoryUsageBytes), lbl(" Memory Percent "), qd.MemoryPercentUsage)
	fmt.Fprintf(&b, "%s  %s %-20s    %s %s\n", indent, lbl(" Store Size "), formatBytes(qd.StoreMessageSize), lbl(" Total Enqueued "), formatWithCommas(qd.EnqueueCount))
	fmt.Fprintf(&b, "%s  %s %-20s    %s %.2f ms\n", indent, lbl(" Total Dequeued "), formatWithCommas(qd.DequeueCount), lbl(" Avg Blocked Time "), qd.AverageBlockedTime)

	pagingStatus := "Inactive"
	for _, q := range m.queues {
		if q.Name == qd.Name && q.Paging {
			pagingStatus = "ACTIVE (PAGING)"
			break
		}
	}
	fmt.Fprintf(&b, "%s  %s %-20s    %s %s\n", indent, lbl(" Paging Status "), pagingStatus, lbl(" Scheduled Count "), formatWithCommas(qd.ScheduledCount))
	fmt.Fprintf(&b, "%s  %s %-20d    %s %d\n\n", indent, lbl(" Delivering Count "), qd.DeliveringCount, lbl(" Expired (Killed) "), qd.MessagesKilled)

	fmt.Fprintf(&b, "%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Consumers ] "))
	statsStr := b.String()

	var tableStr string
	if len(qd.Consumers) == 0 {
		tableStr = fmt.Sprintf("\n%s  No active consumers.\n", indent)
	} else {
		tableStr = m.consumersTable.View()
	}

	prodHeader := fmt.Sprintf("\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Producers ] "))
	var prodTableStr string
	if len(qd.Producers) == 0 {
		prodTableStr = fmt.Sprintf("%s  No active producers.\n", indent)
	} else {
		prodTableStr = m.queueProducersTable.View()
	}
	return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr, prodHeader, prodTableStr)
}

func (m *ArtemisAppModel) renderTopicDetail(contentW int) string {
	td := m.selectedTopicDetail
	if td == nil {
		return "\n  Loading topic details..."
	}
	labelStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)
	lbl := func(s string) string {
		const w = 20
		padded := s
		for len([]rune(padded)) < w {
			padded += " "
		}
		return labelStyle.Render("[" + padded + "]")
	}
	indent := "   "
	var b strings.Builder
	fmt.Fprintf(&b, "\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Topic Statistics ] "))

	col1W := 28
	if len([]rune(td.Name)) > col1W {
		col1W = len([]rune(td.Name))
	}

	fmt.Fprintf(&b, "%s  %s %-*s    %s topic://%s\n", indent, lbl(" Name "), col1W, td.Name, lbl(" Destination "), td.Name)
	fmt.Fprintf(&b, "%s  %s %-*d    %s %s\n", indent, lbl(" Consumer Count "), col1W, td.ConsumerCount, lbl(" Total Enqueued "), formatWithCommas(td.EnqueueCount))
	fmt.Fprintf(&b, "%s  %s %-*d    %s %s\n\n", indent, lbl(" Producer Count "), col1W, len(td.Producers), lbl(" Total Dequeued "), formatWithCommas(td.DequeueCount))

	fmt.Fprintf(&b, "%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Subscribers ] "))
	statsStr := b.String()

	var tableStr string
	if len(td.Subscribers) == 0 {
		tableStr = fmt.Sprintf("\n%s  No active subscribers.\n", indent)
	} else {
		tableStr = m.topicSubscribersTable.View()
	}

	prodHeader := fmt.Sprintf("\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Producers ] "))
	var prodTableStr string
	if len(td.Producers) == 0 {
		prodTableStr = fmt.Sprintf("\n%s  No active producers.\n", indent)
	} else {
		prodTableStr = m.topicProducersTable.View()
	}

	return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr, prodHeader, prodTableStr)
}

func (m *ArtemisAppModel) buildProducerRows(producers []domain.Producer) []table.Row {
	rows := make([]table.Row, len(producers))
	for i, p := range producers {
		rows[i] = table.Row{
			p.ProducerID,
			p.ClientID,
			stripProtocol(p.RemoteAddress),
			strconv.FormatInt(p.SentCount, 10),
			p.User,
		}
	}
	return rows
}

func (m *ArtemisAppModel) buildTopicSubscriberRows(subs []domain.Consumer) []table.Row {
	rows := make([]table.Row, len(subs))
	for i, c := range subs {
		rows[i] = table.Row{
			c.ConsumerID,
			c.ClientID,
			stripProtocol(c.RemoteAddress),
			strconv.FormatInt(c.Enqueues, 10),
			strconv.FormatInt(c.Dequeues, 10),
			c.Filter,
		}
	}
	return rows
}

func (m *ArtemisAppModel) updateTopicDetail(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		m.currentState = artemisStateTopics
		return m, nil
	case "tab", "1", "2", "left", "right":
		if m.topicDetailTab == 0 {
			m.topicDetailTab = 1
		} else {
			m.topicDetailTab = 0
		}
		return m, nil
	case "r", "R":
		if m.selectedTopicDetail != nil {
			return m, m.fetchTopicDetail(m.selectedTopicDetail.Name)
		}
		return m, nil
	}

	var cmd tea.Cmd
	if m.topicDetailTab == 0 {
		m.topicSubscribersTable, cmd = m.topicSubscribersTable.Update(msg)
	} else {
		m.topicProducersTable, cmd = m.topicProducersTable.Update(msg)
	}
	return m, cmd
}

func (m *ArtemisAppModel) fetchTopicDetail(name string) tea.Cmd {
	return func() tea.Msg {
		td, err := m.uc.GetTopicDetail(name)
		if err != nil {
			return err
		}
		return td
	}
}
