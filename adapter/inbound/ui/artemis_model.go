package ui

import (
	"fmt"
	"os"
	"sort"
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
	artemisStateJMXOpExec
	artemisStateStatus
	artemisStateBrokerDiagram
)

type jmxSubTab int

const (
	jmxSubAttributes jmxSubTab = iota
	jmxSubOperations
	jmxSubChart
)

type runtimeSubTab int

const (
	runtimeSubMetrics runtimeSubTab = iota
	runtimeSubSysProps
	runtimeSubThreads
)

const chartHistoryMax = 60

type queueChartHistory struct {
	MessageCount         []float64
	ConsumerCount        []float64
	MessagesAdded        []float64
	MessagesAcknowledged []float64
	DeliveringCount      []float64
}

type brokerChartHistory struct {
	TotalMessageCount         []float64
	TotalMessagesAdded        []float64
	TotalMessagesAcknowledged []float64
	TotalConsumerCount        []float64
	CPUUsage                  []float64
	MemoryPercentUsage        []float64
}

type (
	queueJMXOpsMsg         []domain.JMXOperation
	brokerJMXOpsMsg        []domain.JMXOperation
	sysPropsMsg            []domain.SystemProperty
	threadsMsg             []domain.ThreadInfo
	artemisBrokerStatusMsg domain.BrokerStatus
	artemisAcceptorsMsg    []domain.Acceptor
	jmxOpResultMsg         struct {
		title  string
		result string
		err    error
	}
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

	// Sub-tab state across [2] Artemis JMX, [3] JMX, [4] Runtime
	artemisJMXSubTab jmxSubTab
	brokerJMXSubTab  jmxSubTab
	runtimeSubTab    runtimeSubTab

	// Sub-tab tables and cached data
	queueOpsTable  table.Model
	brokerOpsTable table.Model
	sysPropsTable  table.Model
	threadsTable   table.Model
	queueOps       []domain.JMXOperation
	brokerOps      []domain.JMXOperation
	sysProps       []domain.SystemProperty
	threads        []domain.ThreadInfo

	// JMX operation execution state
	jmxOpTargetType     string
	jmxOpSelected       *domain.JMXOperation
	jmxOpResultOpen     bool
	jmxOpResultTitle    string
	jmxOpResult         string
	jmxOpResultViewport viewport.Model

	// Thread stack trace detail viewport
	threadDetailOpen     bool
	threadDetailTitle    string
	threadDetailViewport viewport.Model

	// System Properties live filter
	sysPropsFilter    string
	sysPropsFiltering bool

	// Rolling 60-sample chart history ring buffers
	queueChartTarget   string
	queueChartHistory  queueChartHistory
	brokerChartHistory brokerChartHistory

	// Status dashboard & Broker Diagram state
	brokerStatus          domain.BrokerStatus
	acceptors             []domain.Acceptor
	statusViewport        viewport.Model
	statusNetworkExpanded bool

	diagramViewport     viewport.Model
	diagramShowInternal bool
	diagramShowQueues   bool
	diagramFilter       string
	diagramFilterActive bool
	asciiMode           bool

	// Mouse hitbox tracking (populated during View(), consumed in handleMouse())
	mouseZones   MouseZoneMap
	lastClick    clickTracker
	tableRegions []tableRegion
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

	opsCols := []table.Column{
		{Title: "Operation", Width: 28},
		{Title: "Parameters", Width: 28},
		{Title: "Return Type", Width: 18},
		{Title: "Description", Width: 40},
	}
	qOpsTable := table.New(table.WithColumns(opsCols), table.WithFocused(true))
	qOpsTable.SetStyles(tblStyles)
	bOpsTable := table.New(table.WithColumns(opsCols), table.WithFocused(true))
	bOpsTable.SetStyles(tblStyles)

	sysPropsCols := []table.Column{
		{Title: "Key", Width: 36},
		{Title: "Value", Width: 56},
	}
	spTable := table.New(table.WithColumns(sysPropsCols), table.WithFocused(true))
	spTable.SetStyles(tblStyles)

	threadCols := []table.Column{
		{Title: fmt.Sprintf("%8s", "ID"), Width: 8},
		{Title: "Name", Width: 36},
		{Title: "State", Width: 15},
		{Title: fmt.Sprintf("%9s", "Blocked"), Width: 9},
		{Title: fmt.Sprintf("%9s", "Waited"), Width: 9},
		{Title: "Lock", Width: 32},
	}
	thTable := table.New(table.WithColumns(threadCols), table.WithFocused(true))
	thTable.SetStyles(tblStyles)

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
		queueOpsTable:         qOpsTable,
		brokerOpsTable:        bOpsTable,
		sysPropsTable:         spTable,
		threadsTable:          thTable,
		jmxOpResultViewport:   viewport.New(80, 18),
		threadDetailViewport:  viewport.New(80, 18),
		statusViewport:        viewport.New(80, 24),
		diagramViewport:       viewport.New(80, 22),
		diagramShowQueues:     true,
		asciiMode:             lipgloss.ColorProfile() == termenv.Ascii,
		selectedMessages:      make(map[string]bool),
		searchForm:            NewSearchFormModel(),
		defaultTTL:            defaultTTL,
	}
}

// SetStartOnStatus configures the Artemis TUI to open on the Status dashboard
// (matching the Artemis web console landing view).
func (m *ArtemisAppModel) SetStartOnStatus() {
	m.currentState = artemisStateStatus
}

// Init starts Artemis polling routines.
func (m *ArtemisAppModel) Init() tea.Cmd {
	m.isFetching = true
	cmds := []tea.Cmd{
		m.tickRefresh(),
		m.fetchQueues(),
		m.fetchTopics(),
		m.fetchAddresses(),
		m.fetchBrokerInfo(),
		m.fetchBrokerStats(),
		m.fetchJVMStats(),
	}
	if m.currentState == artemisStateStatus {
		cmds = append(cmds, m.fetchBrokerStatus(), m.fetchAcceptors())
	}
	return tea.Batch(cmds...)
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

func (m *ArtemisAppModel) fetchBrokerStatus() tea.Cmd {
	return func() tea.Msg {
		if m.uc == nil {
			return artemisBrokerStatusMsg(domain.BrokerStatus{})
		}
		st, err := m.uc.GetBrokerStatus()
		if err != nil {
			return artemisBrokerStatusMsg(domain.BrokerStatus{})
		}
		return artemisBrokerStatusMsg(st)
	}
}

func (m *ArtemisAppModel) fetchAcceptors() tea.Cmd {
	return func() tea.Msg {
		if m.uc == nil {
			return artemisAcceptorsMsg(nil)
		}
		accs, err := m.uc.GetAcceptors()
		if err != nil {
			return artemisAcceptorsMsg(nil)
		}
		return artemisAcceptorsMsg(accs)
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

func (m *ArtemisAppModel) fetchQueueJMXOps(queueName, routingType string) tea.Cmd {
	if queueName == "" {
		return nil
	}
	return func() tea.Msg {
		ops, err := m.uc.ListJMXOperations("queue", queueName, routingType)
		if err != nil {
			return err
		}
		return queueJMXOpsMsg(ops)
	}
}

func (m *ArtemisAppModel) fetchBrokerJMXOps() tea.Cmd {
	return func() tea.Msg {
		ops, err := m.uc.ListJMXOperations("broker", "", "")
		if err != nil {
			return err
		}
		return brokerJMXOpsMsg(ops)
	}
}

func (m *ArtemisAppModel) fetchSystemProperties() tea.Cmd {
	return func() tea.Msg {
		props, err := m.uc.GetSystemProperties()
		if err != nil {
			return err
		}
		return sysPropsMsg(props)
	}
}

func (m *ArtemisAppModel) fetchThreads() tea.Cmd {
	return func() tea.Msg {
		threads, err := m.uc.GetThreads()
		if err != nil {
			return err
		}
		return threadsMsg(threads)
	}
}

func (m *ArtemisAppModel) executeJMXOperationCmd(targetType, queueName, routingType, opSignature string, args []interface{}) tea.Cmd {
	return func() tea.Msg {
		res, err := m.uc.ExecuteJMXOperation(targetType, queueName, routingType, opSignature, args)
		displayName := opSignature
		if idx := strings.Index(displayName, "("); idx >= 0 {
			displayName = displayName[:idx]
		}
		title := displayName + "()"
		if len(args) > 0 {
			argStrs := make([]string, len(args))
			for i, a := range args {
				argStrs[i] = fmt.Sprintf("%v", a)
			}
			title = fmt.Sprintf("%s(%s)", displayName, strings.Join(argStrs, ", "))
		}
		return jmxOpResultMsg{
			title:  title,
			result: res,
			err:    err,
		}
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
		var writeErr error
		writef := func(format string, args ...interface{}) {
			if writeErr != nil {
				return
			}
			_, writeErr = fmt.Fprintf(f, format, args...)
		}

		sep := strings.Repeat("=", 80)
		writef("%s\nActiveMQ Artemis Diagnostic Snapshot\nTime: %s\nHost: %s\n%s\n\n",
			sep, now.Format(time.RFC3339), m.host, sep)

		writef("[ Broker Info ]\n%s\n\n", m.brokerInfo)
		writef("[ Queues: %d ]\n", len(m.queues))
		for _, q := range m.queues {
			writef(" - %s (Address: %s, Messages: %d, Consumers: %d)\n",
				q.Name, q.Address, q.Pending, q.Consumers)
		}
		writef("\n[ Addresses: %d ]\n", len(m.addresses))
		for _, a := range m.addresses {
			writef(" - %s (Queues: %d, Messages: %d)\n",
				a.Name, a.BoundQueues, a.Messages)
		}
		if closeErr := f.Close(); closeErr != nil && writeErr == nil {
			writeErr = closeErr
		}
		if writeErr != nil {
			return snapshotSavedMsg{err: writeErr}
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
		vpW := msg.Width - 8
		if vpW < 30 {
			vpW = 30
		}
		vpH := msg.Height - 14
		if vpH < 8 {
			vpH = 8
		}
		if !m.viewportReady {
			m.viewport = viewport.New(m.width-4, m.height-14)
			m.viewportReady = true
		} else {
			m.viewport.Width = msg.Width - 4
			m.viewport.Height = msg.Height - 14
		}
		m.jmxOpResultViewport.Width = vpW
		m.jmxOpResultViewport.Height = vpH
		m.threadDetailViewport.Width = vpW
		m.threadDetailViewport.Height = vpH

		frameW := msg.Width - 4
		if frameW < 40 {
			frameW = 40
		}
		statusH := msg.Height - 11
		if statusH < 10 {
			statusH = 10
		}
		m.statusViewport.Width = frameW
		m.statusViewport.Height = statusH

		diagramH := msg.Height - 14
		if diagramH < 10 {
			diagramH = 10
		}
		m.diagramViewport.Width = frameW
		m.diagramViewport.Height = diagramH
		return m, nil

	case error:
		m.err = msg
		m.isFetching = false
		return m, nil // Crucial: Do NOT call tickRefresh() here! tickMsg already manages the tick loop.

	case tickMsg:
		nextTickCmd := m.tickRefresh()

		if isTransientUIError(m.err) {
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
				switch m.runtimeSubTab {
				case runtimeSubSysProps:
					return m, tea.Batch(m.fetchSystemProperties(), m.fetchJVMStats(), m.fetchBrokerStats(), nextTickCmd)
				case runtimeSubThreads:
					return m, tea.Batch(m.fetchThreads(), m.fetchJVMStats(), m.fetchBrokerStats(), nextTickCmd)
				default:
					return m, tea.Batch(m.fetchJVMStats(), m.fetchBrokerStats(), nextTickCmd)
				}
			case TabArtemisJMX:
				qName := m.inspectedQueueName()
				cmds := []tea.Cmd{m.fetchBrokerStats(), nextTickCmd}
				if qName != "" {
					cmds = append(cmds, m.fetchQueueDetail(qName))
					if m.artemisJMXSubTab == jmxSubOperations && len(m.queueOps) == 0 {
						cmds = append(cmds, m.fetchQueueJMXOps(qName, m.inspectedQueueRoutingType(qName)))
					}
				}
				return m, tea.Batch(cmds...)
			case TabJMX:
				cmds := []tea.Cmd{m.fetchBrokerStats(), nextTickCmd}
				if m.brokerJMXSubTab == jmxSubOperations && len(m.brokerOps) == 0 {
					cmds = append(cmds, m.fetchBrokerJMXOps())
				}
				return m, tea.Batch(cmds...)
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
		case artemisStateStatus:
			return m, tea.Batch(m.fetchBrokerStatus(), m.fetchAcceptors(), m.fetchBrokerStats(), nextTickCmd)
		case artemisStateBrokerDiagram:
			return m, tea.Batch(m.fetchAddresses(), m.fetchQueues(), m.fetchBrokerStatus(), m.fetchBrokerStats(), nextTickCmd)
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
		m.isFetching = false
		m.lastUpdated = time.Now()
		stats := domain.BrokerStats(msg)
		m.brokerStats = stats
		m.recordBrokerChartSample(stats)
		return m, nil

	case jvmStatsMsg:
		m.isFetching = false
		m.lastUpdated = time.Now()
		m.jvmStats = domain.JVMStats(msg)
		return m, nil

	case artemisBrokerStatusMsg:
		m.isFetching = false
		m.lastUpdated = time.Now()
		m.brokerStatus = domain.BrokerStatus(msg)
		return m, nil

	case artemisAcceptorsMsg:
		m.isFetching = false
		m.lastUpdated = time.Now()
		m.acceptors = []domain.Acceptor(msg)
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
			m.recordQueueChartSample(msg)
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

	case queueJMXOpsMsg:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.queueOps = msg
		m.queueOpsTable.SetRows(m.buildJMXOpsRows(msg))
		if len(msg) > 0 && m.queueOpsTable.Cursor() < 0 {
			m.queueOpsTable.SetCursor(0)
		}
		return m, nil

	case brokerJMXOpsMsg:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.brokerOps = msg
		m.brokerOpsTable.SetRows(m.buildJMXOpsRows(msg))
		if len(msg) > 0 && m.brokerOpsTable.Cursor() < 0 {
			m.brokerOpsTable.SetCursor(0)
		}
		return m, nil

	case sysPropsMsg:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		sorted := make([]domain.SystemProperty, len(msg))
		copy(sorted, msg)
		sort.Slice(sorted, func(i, j int) bool {
			return strings.ToLower(sorted[i].Key) < strings.ToLower(sorted[j].Key)
		})
		m.sysProps = sorted
		m.updateSysPropsTableRows()
		if len(sorted) > 0 && m.sysPropsTable.Cursor() < 0 {
			m.sysPropsTable.SetCursor(0)
		}
		return m, nil

	case threadsMsg:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.threads = msg
		m.threadsTable.SetRows(m.buildThreadRows(msg))
		if len(msg) > 0 && m.threadsTable.Cursor() < 0 {
			m.threadsTable.SetCursor(0)
		}
		return m, nil

	case jmxOpResultMsg:
		m.isFetching = false
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		m.jmxOpResultOpen = true
		m.jmxOpResultTitle = msg.title
		m.jmxOpResult = msg.result
		m.syncJMXOpResultViewport()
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

	case tea.MouseMsg:
		return m.handleMouse(msg)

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
		artemisStateConfirmDeleteTopic,
		artemisStateJMXOpExec:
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

	// 1b. Sub-tab Overlay Key Guarding (result viewports and inline filter input)
	if m.jmxOpResultOpen && (m.activeTab == TabArtemisJMX || m.activeTab == TabJMX) {
		switch keyStr {
		case "ctrl+c", "q":
			return m, tea.Quit
		case "esc":
			m.jmxOpResultOpen = false
			return m, nil
		}
		var cmd tea.Cmd
		m.jmxOpResultViewport, cmd = m.jmxOpResultViewport.Update(msg)
		return m, cmd
	}

	if m.threadDetailOpen && m.activeTab == TabRuntime {
		switch keyStr {
		case "ctrl+c", "q":
			return m, tea.Quit
		case "esc":
			m.threadDetailOpen = false
			return m, nil
		}
		var cmd tea.Cmd
		m.threadDetailViewport, cmd = m.threadDetailViewport.Update(msg)
		return m, cmd
	}

	if m.activeTab == TabArtemis && m.currentState == artemisStateBrokerDiagram && m.diagramFilterActive {
		switch msg.Type {
		case tea.KeyCtrlC:
			return m, tea.Quit
		case tea.KeyEsc:
			m.diagramFilterActive = false
			m.diagramFilter = ""
			m.diagramViewport.GotoTop()
			return m, nil
		case tea.KeyEnter:
			m.diagramFilterActive = false
			return m, nil
		case tea.KeyBackspace:
			runes := []rune(m.diagramFilter)
			if len(runes) > 0 {
				m.diagramFilter = string(runes[:len(runes)-1])
				m.diagramViewport.GotoTop()
			}
			return m, nil
		case tea.KeySpace:
			m.diagramFilter += " "
			m.diagramViewport.GotoTop()
			return m, nil
		case tea.KeyRunes:
			m.diagramFilter += string(msg.Runes)
			m.diagramViewport.GotoTop()
			return m, nil
		default:
			return m, nil
		}
	}

	if m.activeTab == TabRuntime && m.runtimeSubTab == runtimeSubSysProps && m.sysPropsFiltering {
		switch msg.Type {
		case tea.KeyCtrlC:
			return m, tea.Quit
		case tea.KeyEsc:
			m.sysPropsFiltering = false
			m.sysPropsFilter = ""
			m.updateSysPropsTableRows()
			m.sysPropsTable.GotoTop()
			return m, nil
		case tea.KeyEnter:
			m.sysPropsFiltering = false
			return m, nil
		case tea.KeyBackspace:
			runes := []rune(m.sysPropsFilter)
			if len(runes) > 0 {
				m.sysPropsFilter = string(runes[:len(runes)-1])
				m.updateSysPropsTableRows()
				m.sysPropsTable.GotoTop()
			}
			return m, nil
		case tea.KeySpace:
			m.sysPropsFilter += " "
			m.updateSysPropsTableRows()
			m.sysPropsTable.GotoTop()
			return m, nil
		case tea.KeyRunes:
			m.sysPropsFilter += string(msg.Runes)
			m.updateSysPropsTableRows()
			m.sysPropsTable.GotoTop()
			return m, nil
		default:
			return m, nil
		}
	}

	switch keyStr {
	case "1":
		m.activeTab = TabArtemis
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	case "2":
		prevQueue := m.selectedQueue
		comingFromQueueList := m.activeTab == TabArtemis && m.currentState == artemisStateList
		m.activeTab = TabArtemisJMX
		m.currentState = artemisStateList
		if comingFromQueueList && len(m.queues) > 0 {
			if row := m.queueTable.SelectedRow(); len(row) > 0 {
				m.selectedQueue = cleanQueueDisplayName(row[0])
			} else {
				cursor := m.queueTable.Cursor()
				if cursor >= 0 && cursor < len(m.queues) {
					m.selectedQueue = m.queues[cursor].Name
				} else {
					m.selectedQueue = m.queues[0].Name
				}
			}
		} else if m.selectedQueue == "" && len(m.queues) > 0 {
			cursor := m.queueTable.Cursor()
			if cursor >= 0 && cursor < len(m.queues) {
				m.selectedQueue = m.queues[cursor].Name
			} else {
				m.selectedQueue = m.queues[0].Name
			}
		}
		if m.selectedQueue != prevQueue {
			m.queueOps = nil
			m.queueOpsTable.SetRows(nil)
			m.selectedQueueDetail = nil
		}
		cmds := []tea.Cmd{m.fetchBrokerStats()}
		if qName := m.inspectedQueueName(); qName != "" {
			cmds = append(cmds, m.fetchQueueDetail(qName))
			if m.artemisJMXSubTab == jmxSubOperations {
				cmds = append(cmds, m.fetchQueueJMXOps(qName, m.inspectedQueueRoutingType(qName)))
			}
		}
		return m, tea.Batch(cmds...)
	case "3":
		m.activeTab = TabJMX
		m.currentState = artemisStateList
		cmds := []tea.Cmd{m.fetchBrokerStats()}
		if m.brokerJMXSubTab == jmxSubOperations {
			cmds = append(cmds, m.fetchBrokerJMXOps())
		}
		return m, tea.Batch(cmds...)
	case "4":
		m.activeTab = TabRuntime
		m.currentState = artemisStateList
		cmds := []tea.Cmd{m.fetchJVMStats(), m.fetchBrokerStats()}
		switch m.runtimeSubTab {
		case runtimeSubSysProps:
			cmds = append(cmds, m.fetchSystemProperties())
		case runtimeSubThreads:
			cmds = append(cmds, m.fetchThreads())
		}
		return m, tea.Batch(cmds...)
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		if m.activeTab == TabRuntime && m.runtimeSubTab == runtimeSubSysProps && m.sysPropsFilter != "" {
			m.sysPropsFilter = ""
			m.updateSysPropsTableRows()
			m.sysPropsTable.GotoTop()
			return m, nil
		}
		if m.activeTab == TabArtemis && m.currentState == artemisStateBrokerDiagram && m.diagramFilter != "" {
			m.diagramFilter = ""
			m.diagramViewport.GotoTop()
			return m, nil
		}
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
		if m.currentState == artemisStateAddresses ||
			m.currentState == artemisStateConnections ||
			m.currentState == artemisStateConsumers ||
			m.currentState == artemisStateTopics ||
			m.currentState == artemisStateProducers ||
			m.currentState == artemisStateSessions ||
			m.currentState == artemisStateStatus ||
			m.currentState == artemisStateBrokerDiagram {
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
			switch m.runtimeSubTab {
			case runtimeSubSysProps:
				return m, tea.Batch(m.fetchSystemProperties(), m.fetchJVMStats(), m.fetchBrokerStats())
			case runtimeSubThreads:
				return m, tea.Batch(m.fetchThreads(), m.fetchJVMStats(), m.fetchBrokerStats())
			default:
				return m, tea.Batch(m.fetchJVMStats(), m.fetchBrokerStats())
			}
		case TabArtemisJMX:
			cmds := []tea.Cmd{m.fetchBrokerStats()}
			if qName := m.inspectedQueueName(); qName != "" {
				cmds = append(cmds, m.fetchQueueDetail(qName))
				if m.artemisJMXSubTab == jmxSubOperations {
					cmds = append(cmds, m.fetchQueueJMXOps(qName, m.inspectedQueueRoutingType(qName)))
				}
			}
			return m, tea.Batch(cmds...)
		case TabJMX:
			cmds := []tea.Cmd{m.fetchBrokerStats()}
			if m.brokerJMXSubTab == jmxSubOperations {
				cmds = append(cmds, m.fetchBrokerJMXOps())
			}
			return m, tea.Batch(cmds...)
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
			if m.currentState == artemisStateProducers {
				return m, m.fetchGlobalProducers()
			}
			if m.currentState == artemisStateSessions {
				return m, m.fetchSessions()
			}
			if m.currentState == artemisStateTopics {
				return m, m.fetchTopics()
			}
			if m.currentState == artemisStateStatus {
				return m, tea.Batch(m.fetchBrokerStatus(), m.fetchAcceptors(), m.fetchBrokerStats())
			}
			if m.currentState == artemisStateBrokerDiagram {
				return m, tea.Batch(m.fetchAddresses(), m.fetchQueues(), m.fetchBrokerStatus(), m.fetchBrokerStats())
			}
			return m, tea.Batch(m.fetchQueues(), m.fetchTopics(), m.fetchBrokerStats())
		}
	case "o", "O":
		if m.activeTab == TabArtemis && artemisMainViewIndex(m.currentState) >= 0 {
			return m, m.switchArtemisView(artemisStateProducers)
		}
		m.err = fmt.Errorf("generating diagnostic snapshot")
		return m, m.takeSnapshot()
	}

	switch m.activeTab {
	case TabArtemis:
		if idx := artemisMainViewIndex(m.currentState); idx >= 0 {
			switch keyStr {
			case "tab":
				next := artemisMainViews[(idx+1)%len(artemisMainViews)]
				return m, m.switchArtemisView(next)
			case "shift+tab":
				prev := artemisMainViews[(idx-1+len(artemisMainViews))%len(artemisMainViews)]
				return m, m.switchArtemisView(prev)
			case "h", "H":
				return m, m.switchArtemisView(artemisStateStatus)
			case "b", "B":
				return m, m.switchArtemisView(artemisStateBrokerDiagram)
			case "t", "T":
				return m, m.switchArtemisView(artemisStateTopics)
			case "a", "A":
				return m, m.switchArtemisView(artemisStateAddresses)
			case "n", "N":
				return m, m.switchArtemisView(artemisStateConnections)
			case "e", "E":
				return m, m.switchArtemisView(artemisStateSessions)
			case "o", "O":
				return m, m.switchArtemisView(artemisStateProducers)
			case "K":
				return m, m.switchArtemisView(artemisStateConsumers)
			case "k":
				if m.currentState != artemisStateTopics && m.currentState != artemisStateStatus && m.currentState != artemisStateBrokerDiagram {
					return m, m.switchArtemisView(artemisStateConsumers)
				}
			}
		}

		switch m.currentState {
		case artemisStateStatus:
			switch keyStr {
			case "v", "V":
				m.statusNetworkExpanded = !m.statusNetworkExpanded
				return m, nil
			}
			var cmd tea.Cmd
			m.statusViewport, cmd = m.statusViewport.Update(msg)
			return m, cmd

		case artemisStateBrokerDiagram:
			switch keyStr {
			case "x", "X":
				m.diagramShowInternal = !m.diagramShowInternal
				m.diagramViewport.GotoTop()
				return m, nil
			case "d", "D":
				m.diagramShowQueues = !m.diagramShowQueues
				m.diagramViewport.GotoTop()
				return m, nil
			case "/":
				m.diagramFilterActive = true
				return m, nil
			}
			var cmd tea.Cmd
			m.diagramViewport, cmd = m.diagramViewport.Update(msg)
			return m, cmd

		case artemisStateList:
			switch keyStr {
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
			}
			var cmd tea.Cmd
			m.queueTable, cmd = m.queueTable.Update(msg)
			return m, cmd

		case artemisStateTopics:
			switch keyStr {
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
					if err := clipboard.WriteAll(m.selectedMessage.Body); err != nil {
						m.err = fmt.Errorf("failed to copy to clipboard: %v", err)
					} else {
						m.err = fmt.Errorf("payload copied to clipboard")
					}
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

	case TabArtemisJMX:
		switch keyStr {
		case "tab", "right":
			m.artemisJMXSubTab = (m.artemisJMXSubTab + 1) % 3
			return m, m.lazyLoadArtemisJMXSubTab()
		case "shift+tab", "left":
			m.artemisJMXSubTab = (m.artemisJMXSubTab + 2) % 3
			return m, m.lazyLoadArtemisJMXSubTab()
		}
		switch m.artemisJMXSubTab {
		case jmxSubOperations:
			if keyStr == "enter" {
				return m.triggerJMXOperation("queue")
			}
			var cmd tea.Cmd
			m.queueOpsTable, cmd = m.queueOpsTable.Update(msg)
			return m, cmd
		case jmxSubChart:
			if keyStr == "c" || keyStr == "C" {
				m.queueChartHistory = queueChartHistory{}
				m.err = fmt.Errorf("queue chart history cleared")
				return m, nil
			}
		}

	case TabJMX:
		switch keyStr {
		case "tab", "right":
			m.brokerJMXSubTab = (m.brokerJMXSubTab + 1) % 3
			return m, m.lazyLoadBrokerJMXSubTab()
		case "shift+tab", "left":
			m.brokerJMXSubTab = (m.brokerJMXSubTab + 2) % 3
			return m, m.lazyLoadBrokerJMXSubTab()
		}
		switch m.brokerJMXSubTab {
		case jmxSubOperations:
			if keyStr == "enter" {
				return m.triggerJMXOperation("broker")
			}
			var cmd tea.Cmd
			m.brokerOpsTable, cmd = m.brokerOpsTable.Update(msg)
			return m, cmd
		case jmxSubChart:
			if keyStr == "c" || keyStr == "C" {
				m.brokerChartHistory = brokerChartHistory{}
				m.err = fmt.Errorf("broker chart history cleared")
				return m, nil
			}
		}

	case TabRuntime:
		switch keyStr {
		case "tab", "right":
			m.runtimeSubTab = (m.runtimeSubTab + 1) % 3
			return m, m.lazyLoadRuntimeSubTab()
		case "shift+tab", "left":
			m.runtimeSubTab = (m.runtimeSubTab + 2) % 3
			return m, m.lazyLoadRuntimeSubTab()
		}
		switch m.runtimeSubTab {
		case runtimeSubSysProps:
			if keyStr == "/" {
				m.sysPropsFiltering = true
				return m, nil
			}
			var cmd tea.Cmd
			m.sysPropsTable, cmd = m.sysPropsTable.Update(msg)
			return m, cmd
		case runtimeSubThreads:
			if keyStr == "enter" {
				m.openSelectedThreadDetail()
				return m, nil
			}
			var cmd tea.Cmd
			m.threadsTable, cmd = m.threadsTable.Update(msg)
			return m, cmd
		}
	}

	return m, nil
}

func (m *ArtemisAppModel) View() string {
	m.mouseZones.Reset()
	m.tableRegions = m.tableRegions[:0]

	frameW := m.width - 4
	if frameW < 40 {
		frameW = 40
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
	if m.err != nil && !isTransientUIError(m.err) {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Error).Render(fmt.Sprintf("%s Disconnected", m.host))
	} else {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success).Render(fmt.Sprintf("%s Connected%s", m.host, brokerInfoStr))
	}

	logoText := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#8bd5ca")).Render("A M Q C L I")

	const baseX = 2
	topLeft := m.renderTopNav(baseX, 1)
	if ctx := m.renderHeaderContext(); ctx != "" {
		dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("  |  ")
		topLeft += dimPipe + ctx
	}
	topHeader := "\n" + lipgloss.NewStyle().MarginLeft(2).Render(JoinLeftRight(topLeft, logoText, frameW))

	bodyStartY := countLines(topHeader)
	body := m.renderBody(frameW, baseX, bodyStartY)

	bodyLines := countLines(body)
	if bodyLines == 0 {
		bodyLines = 1
	}
	footerStartY := bodyStartY + bodyLines
	footer := m.renderFooter(frameW, connPart, baseX, footerStartY)

	return lipgloss.JoinVertical(lipgloss.Left, topHeader, body, footer)
}

func (m *ArtemisAppModel) renderTopNav(baseX, baseY int) string {
	tabs := []string{
		"[1] Artemis",
		"[2] Artemis JMX",
		"[3] JMX",
		"[4] Runtime",
	}

	const sep = "  "
	const sepW = 2
	curX := baseX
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
		w := lipgloss.Width(renderedTabs[i])
		m.mouseZones.Add(fmt.Sprintf("topTab:%d", i), curX, baseY, w, 1)
		curX += w + sepW
	}

	return strings.Join(renderedTabs, sep)
}

func (m *ArtemisAppModel) renderHeaderContext() string {
	titleStyleLocal := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)

	switch m.activeTab {
	case TabRuntime:
		return titleStyleLocal.Render("Runtime: JVM & System Metrics")
	case TabArtemisJMX:
		qName := m.selectedQueue
		if qName == "" && len(m.queues) > 0 {
			qName = m.queues[0].Name
		}
		if qName != "" {
			return titleStyleLocal.Render(fmt.Sprintf("Queue Inspection: %s", qName))
		}
		return titleStyleLocal.Render("Queue Inspection")
	case TabJMX:
		return titleStyleLocal.Render("Broker Diagnostics")
	case TabArtemis:
		fallthrough
	default:
		switch m.currentState {
		case artemisStateTopicDetail:
			topicName := ""
			if m.selectedTopicDetail != nil {
				topicName = m.selectedTopicDetail.Name
			}
			return titleStyleLocal.Render(fmt.Sprintf("Topic Info: %s", topicName))
		case artemisStateSessions:
			if m.selectedConnectionID != "" {
				return titleStyleLocal.Render(fmt.Sprintf("Sessions (Connection: %s)", m.selectedConnectionID))
			}
		case artemisStateMessageList:
			filterInfo := ""
			if m.isFiltered && m.filterKeyword != "" {
				filterInfo = lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render(
					fmt.Sprintf(" [Filter: %s (%s)]", m.filterKeyword, m.filterType),
				)
			}
			return titleStyleLocal.Render(fmt.Sprintf("Browsing Messages: %s (%d messages)", m.selectedQueue, len(m.getFilteredMessages()))) + filterInfo
		case artemisStateMessageDetail:
			return titleStyleLocal.Render(fmt.Sprintf("Message Detail: %s", m.selectedQueue))
		case artemisStateQueueInfo:
			return titleStyleLocal.Render(fmt.Sprintf("Queue Info: %s", m.selectedQueue))
		}
	}
	return ""
}

var artemisMainViews = []artemisState{
	artemisStateStatus,
	artemisStateConnections,
	artemisStateSessions,
	artemisStateProducers,
	artemisStateConsumers,
	artemisStateAddresses,
	artemisStateList,
	artemisStateTopics,
	artemisStateBrokerDiagram,
}

func artemisMainViewIndex(s artemisState) int {
	for i, v := range artemisMainViews {
		if v == s {
			return i
		}
	}
	return -1
}

func (m *ArtemisAppModel) switchArtemisView(target artemisState) tea.Cmd {
	switch target {
	case artemisStateStatus:
		m.currentState = artemisStateStatus
		m.statusViewport.GotoTop()
		return tea.Batch(m.fetchBrokerStatus(), m.fetchAcceptors(), m.fetchBrokerStats())
	case artemisStateBrokerDiagram:
		m.currentState = artemisStateBrokerDiagram
		m.diagramFilterActive = false
		m.diagramViewport.GotoTop()
		return tea.Batch(m.fetchAddresses(), m.fetchQueues(), m.fetchBrokerStatus(), m.fetchBrokerStats())
	case artemisStateList:
		m.currentState = artemisStateList
		return m.fetchQueues()
	case artemisStateTopics:
		m.currentState = artemisStateTopics
		m.topics = nil
		m.topicTable.SetRows([]table.Row{})
		m.topicTable.SetCursor(0)
		return m.fetchTopics()
	case artemisStateAddresses:
		m.currentState = artemisStateAddresses
		return m.fetchAddresses()
	case artemisStateConnections:
		m.currentState = artemisStateConnections
		m.connections = nil
		m.connectionsTable.SetRows([]table.Row{})
		m.connectionsTable.SetCursor(0)
		return m.fetchConnections()
	case artemisStateSessions:
		m.currentState = artemisStateSessions
		m.selectedConnectionID = ""
		m.sessions = nil
		m.sessionsTable.SetRows([]table.Row{})
		m.sessionsTable.SetCursor(0)
		return m.fetchSessions()
	case artemisStateProducers:
		m.currentState = artemisStateProducers
		m.globalProducers = nil
		m.allProducersTable.SetRows([]table.Row{})
		m.allProducersTable.SetCursor(0)
		return m.fetchGlobalProducers()
	case artemisStateConsumers:
		m.currentState = artemisStateConsumers
		m.globalConsumers = nil
		m.allConsumersTable.SetRows([]table.Row{})
		m.allConsumersTable.SetCursor(0)
		return m.fetchConsumers()
	}
	return nil
}

func (m *ArtemisAppModel) renderBottomTabs(frameW, baseX, baseY int) string {
	mutedStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	accentStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Info)

	switch m.activeTab {
	case TabRuntime:
		sections := []ShortcutItem{
			{Label: "Metrics"},
			{Label: "System Properties"},
			{Label: "Threads"},
		}
		return RenderViewTabsWithZones("Section [Tab]:", sections, int(m.runtimeSubTab), frameW, baseX, baseY, "subTab:", &m.mouseZones)
	case TabArtemisJMX:
		sections := []ShortcutItem{
			{Label: "Attributes"},
			{Label: "Operations"},
			{Label: "Chart"},
		}
		return RenderViewTabsWithZones("Section [Tab]:", sections, int(m.artemisJMXSubTab), frameW, baseX, baseY, "subTab:", &m.mouseZones)
	case TabJMX:
		sections := []ShortcutItem{
			{Label: "Attributes"},
			{Label: "Operations"},
			{Label: "Chart"},
		}
		return RenderViewTabsWithZones("Section [Tab]:", sections, int(m.brokerJMXSubTab), frameW, baseX, baseY, "subTab:", &m.mouseZones)
	case TabArtemis:
		fallthrough
	default:
		views := []ShortcutItem{
			{Key: "H", Label: "Status"},
			{Key: "N", Label: "Connections"},
			{Key: "E", Label: "Sessions"},
			{Key: "O", Label: "Producers"},
			{Key: "K", Label: "Consumers"},
			{Key: "A", Label: "Addresses"},
			{Key: "Esc", Label: "Queues"},
			{Key: "T", Label: "Topics"},
			{Key: "B", Label: "Broker Diagram"},
		}
		var activeIdx int
		switch m.currentState {
		case artemisStateTopicDetail:
			topicName := ""
			if m.selectedTopicDetail != nil {
				topicName = m.selectedTopicDetail.Name
			}
			return mutedStyle.Render("Topic: ") + accentStyle.Render(topicName)
		case artemisStateMessageList, artemisStateMessageDetail, artemisStateQueueInfo:
			return mutedStyle.Render("Queue: ") + accentStyle.Render(m.selectedQueue)
		default:
			activeIdx = artemisMainViewIndex(m.currentState)
			if activeIdx < 0 {
				activeIdx = artemisMainViewIndex(artemisStateList)
			}
		}
		return RenderViewTabsWithZones("Views [Tab]:", views, activeIdx, frameW, baseX, baseY, "view:", &m.mouseZones)
	}
}

func (m *ArtemisAppModel) renderBody(frameW, baseX, bodyStartY int) string {
	margin := lipgloss.NewStyle().MarginLeft(2)
	topDiv := RenderDivider(frameW, AppTheme.Primary)

	switch m.activeTab {
	case TabArtemis:
		switch m.currentState {
		case artemisStateStatus:
			return margin.Render(topDiv + "\n" + m.renderStatusView(frameW, baseX, bodyStartY+1))
		case artemisStateBrokerDiagram:
			return margin.Render(topDiv + "\n" + m.renderBrokerDiagramView(frameW, baseX, bodyStartY+1))
		case artemisStateList:
			tblView := RenderStyledTable(m.queueTable, styleArtemisQueueCell)
			m.recordTableRegion("queues", tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
		case artemisStateTopics:
			tblView := RenderStyledTable(m.topicTable, styleTopicCell)
			m.recordTableRegion("topics", tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
		case artemisStateTopicDetail:
			return margin.Render(topDiv + "\n" + m.renderTopicDetail(frameW, baseX, bodyStartY+1))
		case artemisStateAddresses:
			tblView := RenderStyledTable(m.addressesTable, styleArtemisAddressCell)
			m.recordTableRegion("addresses", tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
		case artemisStateConnections:
			tblView := RenderStyledTable(m.connectionsTable, styleArtemisConnectionCell)
			m.recordTableRegion("connections", tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
		case artemisStateConsumers:
			tblView := RenderStyledTable(m.allConsumersTable, styleConsumerCell)
			m.recordTableRegion("allConsumers", tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
		case artemisStateProducers:
			tblView := RenderStyledTable(m.allProducersTable, styleProducerCell)
			m.recordTableRegion("allProducers", tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
		case artemisStateSessions:
			tblView := RenderStyledTable(m.sessionsTable, styleSessionCell)
			m.recordTableRegion("sessions", tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
		case artemisStateMessageList:
			tblView := RenderStyledTable(m.msgTable, styleMessageCell)
			m.recordTableRegion("messages", tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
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
				m.viewport.SetContent(wrapText(b.String(), frameW-4))
				return margin.Render(topDiv + "\n" + lipgloss.NewStyle().Padding(1, 1).Render(m.viewport.View()))
			}
			return margin.Render(topDiv)
		case artemisStateCreateQueue, artemisStateSendTo, artemisStateConfirmPurge, artemisStateConfirmDelete, artemisStateMoveMessage, artemisStateCopyMessage, artemisStateConfirmRetryAll, artemisStateConfirmMoveAll, artemisStateConfirmPauseResume, artemisStateConfirmResetCounter, artemisStateConfirmDisconnect, artemisStateConfirmPauseResumeAddress,
			artemisStateCreateTopic, artemisStateSendToTopic, artemisStateConfirmDeleteTopic:
			return margin.Render(topDiv + "\n" + m.popupForm.View())
		case artemisStateSearch:
			return margin.Render(topDiv + "\n" + m.searchForm.View())
		case artemisStateConfirmMultiDelete:
			return margin.Render(topDiv + "\n" + m.renderConfirmMultiDelete())
		case artemisStateQueueInfo:
			return margin.Render(topDiv + "\n" + m.renderQueueInfoAt(frameW, baseX, bodyStartY+1))
		}

	case TabArtemisJMX:
		if m.currentState == artemisStateJMXOpExec {
			return margin.Render(topDiv + "\n" + m.popupForm.View())
		}
		if m.jmxOpResultOpen {
			return margin.Render(topDiv + "\n" + m.renderJMXOpResult(frameW))
		}
		switch m.artemisJMXSubTab {
		case jmxSubOperations:
			return margin.Render(m.renderJMXOperationsView("queue", frameW, baseX, bodyStartY))
		case jmxSubChart:
			return margin.Render(topDiv + "\n" + m.renderQueueChartView(frameW))
		default:
			return margin.Render(topDiv) + "\n" + m.renderArtemisJMXAttributes(frameW)
		}

	case TabJMX:
		if m.currentState == artemisStateJMXOpExec {
			return margin.Render(topDiv + "\n" + m.popupForm.View())
		}
		if m.jmxOpResultOpen {
			return margin.Render(topDiv + "\n" + m.renderJMXOpResult(frameW))
		}
		switch m.brokerJMXSubTab {
		case jmxSubOperations:
			return margin.Render(m.renderJMXOperationsView("broker", frameW, baseX, bodyStartY))
		case jmxSubChart:
			return margin.Render(topDiv + "\n" + m.renderBrokerChartView(frameW))
		default:
			return margin.Render(topDiv) + "\n" + m.renderJMXDiagnosticsAttributes(frameW)
		}

	case TabRuntime:
		if m.threadDetailOpen {
			return margin.Render(topDiv + "\n" + m.renderThreadDetailView(frameW))
		}
		switch m.runtimeSubTab {
		case runtimeSubSysProps:
			return margin.Render(m.renderSysPropsView(frameW, baseX, bodyStartY))
		case runtimeSubThreads:
			return margin.Render(m.renderThreadsView(frameW, baseX, bodyStartY))
		default:
			return margin.Render(topDiv) + "\n" + m.renderRuntimeDashboard(frameW)
		}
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
	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	subStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	colHdrStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)

	hdr := JoinLeftRight(titleStyle.Render(title), subStyle.Render(subTitle), contentW)

	attrW := 32
	valW := contentW - attrW - 4
	if valW < 24 {
		valW = 24
	}

	div := RenderDivider(contentW, AppTheme.Primary)
	colHdr := colHdrStyle.Render(fmt.Sprintf(" %-*s  %-*s", attrW, "Attribute", valW, "Value"))

	var b strings.Builder
	b.WriteString(hdr + "\n")
	b.WriteString(div + "\n")
	b.WriteString(colHdr + "\n")
	b.WriteString(div + "\n")

	for i, r := range rows {
		val := r[1]
		if runes := []rune(val); len(runes) > valW {
			val = string(runes[:valW-3]) + "..."
		}
		line := fmt.Sprintf(" %-*s  %-*s", attrW, r[0], valW, val)
		if i < len(rows)-1 {
			line += "\n"
		}
		b.WriteString(line)
	}

	return lipgloss.NewStyle().MarginLeft(2).Render(b.String())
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

	runtimeHdr := titleStyle.Render("Runtime Metrics") + "\n\n"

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

func (m *ArtemisAppModel) renderShortcuts(contentW, baseX, baseY int) string {
	var items []ShortcutItem

	switch m.activeTab {
	case TabRuntime:
		if m.threadDetailOpen {
			items = []ShortcutItem{
				{Key: "↑/↓", Label: "Scroll"},
				{Key: "Esc", Label: "Close"},
				{Key: "q", Label: "Quit"},
			}
		} else {
			switch m.runtimeSubTab {
			case runtimeSubSysProps:
				items = []ShortcutItem{
					{Key: "/", Label: "Filter"},
					{Key: "R", Label: "Refresh"},
					{Key: "Esc", Label: "Back"},
					{Key: "q", Label: "Quit"},
				}
			case runtimeSubThreads:
				items = []ShortcutItem{
					{Key: "Enter", Label: "Stack Trace"},
					{Key: "R", Label: "Refresh"},
					{Key: "Esc", Label: "Back"},
					{Key: "q", Label: "Quit"},
				}
			default:
				items = []ShortcutItem{
					{Key: "R", Label: "Refresh"},
					{Key: "Esc", Label: "Back"},
					{Key: "q", Label: "Quit"},
				}
			}
		}
	case TabArtemisJMX:
		if m.currentState == artemisStateJMXOpExec {
			items = []ShortcutItem{
				{Key: "Enter", Label: "Execute"},
				{Key: "Tab", Label: "Next Field"},
				{Key: "Esc", Label: "Cancel"},
			}
		} else if m.jmxOpResultOpen {
			items = []ShortcutItem{
				{Key: "↑/↓", Label: "Scroll"},
				{Key: "Esc", Label: "Close"},
				{Key: "q", Label: "Quit"},
			}
		} else {
			switch m.artemisJMXSubTab {
			case jmxSubOperations:
				items = []ShortcutItem{
					{Key: "Enter", Label: "Execute"},
					{Key: "R", Label: "Refresh"},
					{Key: "Esc", Label: "Back"},
					{Key: "q", Label: "Quit"},
				}
			case jmxSubChart:
				items = []ShortcutItem{
					{Key: "c", Label: "Clear"},
					{Key: "R", Label: "Refresh"},
					{Key: "Esc", Label: "Back"},
					{Key: "q", Label: "Quit"},
				}
			default:
				qName := m.inspectedQueueName()
				items = []ShortcutItem{
					{Key: "Esc", Label: "Back"},
					{Key: "R", Label: "Refresh"},
				}
				if qName != "" {
					items = append(items, ShortcutItem{Key: "o", Label: "Snapshot(Queue)"})
				}
				items = append(items, ShortcutItem{Key: "q", Label: "Quit"})
			}
		}
	case TabJMX:
		if m.currentState == artemisStateJMXOpExec {
			items = []ShortcutItem{
				{Key: "Enter", Label: "Execute"},
				{Key: "Tab", Label: "Next Field"},
				{Key: "Esc", Label: "Cancel"},
			}
		} else if m.jmxOpResultOpen {
			items = []ShortcutItem{
				{Key: "↑/↓", Label: "Scroll"},
				{Key: "Esc", Label: "Close"},
				{Key: "q", Label: "Quit"},
			}
		} else {
			switch m.brokerJMXSubTab {
			case jmxSubOperations:
				items = []ShortcutItem{
					{Key: "Enter", Label: "Execute"},
					{Key: "R", Label: "Refresh"},
					{Key: "Esc", Label: "Back"},
					{Key: "q", Label: "Quit"},
				}
			case jmxSubChart:
				items = []ShortcutItem{
					{Key: "c", Label: "Clear"},
					{Key: "R", Label: "Refresh"},
					{Key: "Esc", Label: "Back"},
					{Key: "q", Label: "Quit"},
				}
			default:
				items = []ShortcutItem{
					{Key: "Esc", Label: "Back"},
					{Key: "o", Label: "Snapshot(Full)"},
					{Key: "R", Label: "Refresh"},
					{Key: "q", Label: "Quit"},
				}
			}
		}
	case TabArtemis:
		fallthrough
	default:
		switch m.currentState {
		case artemisStateStatus:
			items = []ShortcutItem{
				{Key: "↑/↓", Label: "Scroll"},
				{Key: "v", Label: "Toggle Network"},
				{Key: "R", Label: "Refresh"},
				{Key: "Esc", Label: "Queues"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateBrokerDiagram:
			items = []ShortcutItem{
				{Key: "x", Label: "Internal"},
				{Key: "d", Label: "Queues"},
				{Key: "/", Label: "Filter"},
				{Key: "↑/↓", Label: "Scroll"},
				{Key: "R", Label: "Refresh"},
				{Key: "Esc", Label: "Queues"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateList:
			items = []ShortcutItem{
				{Key: "Enter", Label: "Browse"},
				{Key: "I", Label: "Info"},
				{Key: "C", Label: "Create"},
				{Key: "S", Label: "Send"},
				{Key: "D", Label: "Delete"},
				{Key: "p", Label: "Purge"},
				{Key: "P", Label: "Pause"},
				{Key: "R", Label: "Reset"},
				{Key: "M", Label: "MoveAll"},
				{Key: "Y", Label: "RetryAll"},
				{Key: "r", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateTopics:
			items = []ShortcutItem{
				{Key: "Enter", Label: "View Sub/Prod"},
				{Key: "C", Label: "Create"},
				{Key: "S", Label: "Send"},
				{Key: "D", Label: "Delete"},
				{Key: "Esc", Label: "Queues"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateTopicDetail:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Back"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateConnections:
			items = []ShortcutItem{
				{Key: "Enter", Label: "Sessions"},
				{Key: "Esc", Label: "Back"},
				{Key: "d/x", Label: "Disconnect"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateProducers:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Back"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateSessions:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Back"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateConsumers:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Back"},
				{Key: "d/x", Label: "Close Consumer"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateAddresses:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Back"},
				{Key: "P", Label: "Pause/Resume"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateMessageList:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Back"},
				{Key: "Enter", Label: "Detail"},
				{Key: "C", Label: "Copy"},
				{Key: "m", Label: "Move"},
				{Key: "M", Label: "MoveAll"},
				{Key: "Y", Label: "RetryAll"},
				{Key: "D", Label: "Delete"},
				{Key: "/", Label: "Search"},
				{Key: "Space", Label: "Select"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateMessageDetail:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Back"},
				{Key: "c", Label: "Clip"},
				{Key: "C", Label: "Copy Queue"},
				{Key: "D", Label: "Delete"},
				{Key: "M", Label: "Move"},
				{Key: "R", Label: "Retry"},
				{Key: "q", Label: "Quit"},
			}
		case artemisStateQueueInfo:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Back"},
				{Key: "Tab", Label: "Switch Con/Prod"},
				{Key: "R", Label: "Refresh"},
				{Key: "q", Label: "Quit"},
			}
		default:
			items = []ShortcutItem{
				{Key: "Esc", Label: "Cancel"},
			}
		}
	}

	return FormatShortcutBarWithZones(items, contentW, baseX, baseY, &m.mouseZones)
}

func (m *ArtemisAppModel) renderFooter(frameW int, connPart string, baseX, startY int) string {
	g := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render
	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")

	timeStr := m.lastUpdated.Format("2006-01-02 15:04:05")
	lastUpdatedText := g(fmt.Sprintf("Last Updated: %s", timeStr))
	versionStr := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(fmt.Sprintf("amqcli (%s)", config.Version))

	div := RenderDivider(frameW, AppTheme.Border)
	curY := startY + 1 // Line 0 is top divider
	bottomTabs := m.renderBottomTabs(frameW, baseX, curY)
	curY += countLines(bottomTabs)
	curY++ // Middle divider
	shortcutBar := m.renderShortcuts(frameW, baseX, curY)

	footerLines := []string{div, bottomTabs, div}
	if shortcutBar != "" {
		footerLines = append(footerLines, shortcutBar)
	}
	footerLines = append(footerLines, div)
	footerLines = append(footerLines, FormatRightStatusLines(connPart, lastUpdatedText, versionStr, dimPipe, frameW)...)

	footerOk := lipgloss.NewStyle().MarginLeft(2).Render(strings.Join(footerLines, "\n"))

	if m.err != nil {
		var notice string
		errLower := strings.ToLower(m.err.Error())
		if (strings.Contains(errLower, "snapshot") && !strings.Contains(errLower, "failed")) ||
			strings.Contains(errLower, "chart history") ||
			strings.Contains(errLower, "copied") {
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
	if qNameW > 32 {
		qNameW = 32
	}
	if addrW > 32 {
		addrW = 32
	}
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
	if addrSlack > 46 {
		addrSlack = 46
	}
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
	if connSlack > 36 {
		connSlack = 36
	}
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
	if allConSlack > 36 {
		allConSlack = 36
	}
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
	if prodSlack > 40 {
		prodSlack = 40
	}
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
	if allProdSlack > 36 {
		allProdSlack = 36
	}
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
	if sessSlack > 36 {
		sessSlack = 36
	}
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
	if subSlack > 40 {
		subSlack = 40
	}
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

	// Sub-tab tables: JMX Operations, System Properties, Threads (left-aligned caps)
	opsSlack := innerUsableWidth - 18 - 10
	if opsSlack < 48 {
		opsSlack = 48
	}
	opNameW := int(float64(opsSlack) * 0.28)
	opParamW := int(float64(opsSlack) * 0.30)
	opDescW := opsSlack - opNameW - opParamW
	if opNameW > 36 {
		opNameW = 36
	}
	if opNameW < 18 {
		opNameW = 18
	}
	if opParamW > 36 {
		opParamW = 36
	}
	if opParamW < 16 {
		opParamW = 16
	}
	if opDescW > 48 {
		opDescW = 48
	}
	if opDescW < 18 {
		opDescW = 18
	}
	opsCols := []table.Column{
		{Title: "Operation", Width: opNameW},
		{Title: "Parameters", Width: opParamW},
		{Title: "Return Type", Width: 18},
		{Title: "Description", Width: opDescW},
	}
	m.queueOpsTable.SetColumns(opsCols)
	m.brokerOpsTable.SetColumns(opsCols)

	spSlack := innerUsableWidth - 6
	if spSlack < 40 {
		spSlack = 40
	}
	spKeyW := int(float64(spSlack) * 0.38)
	spValW := spSlack - spKeyW
	if spKeyW > 42 {
		spKeyW = 42
	}
	if spKeyW < 18 {
		spKeyW = 18
	}
	if spValW > 64 {
		spValW = 64
	}
	if spValW < 20 {
		spValW = 20
	}
	m.sysPropsTable.SetColumns([]table.Column{
		{Title: "Key", Width: spKeyW},
		{Title: "Value", Width: spValW},
	})

	thSlack := innerUsableWidth - (8 + 15 + 9 + 9) - 14
	if thSlack < 32 {
		thSlack = 32
	}
	thNameW := int(float64(thSlack) * 0.55)
	thLockW := thSlack - thNameW
	if thNameW > 40 {
		thNameW = 40
	}
	if thNameW < 16 {
		thNameW = 16
	}
	if thLockW > 36 {
		thLockW = 36
	}
	if thLockW < 14 {
		thLockW = 14
	}
	m.threadsTable.SetColumns([]table.Column{
		{Title: fmt.Sprintf("%8s", "ID"), Width: 8},
		{Title: "Name", Width: thNameW},
		{Title: "State", Width: 15},
		{Title: fmt.Sprintf("%9s", "Blocked"), Width: 9},
		{Title: fmt.Sprintf("%9s", "Waited"), Width: 9},
		{Title: "Lock", Width: thLockW},
	})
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
		if m.currentState == artemisStateJMXOpExec {
			m.currentState = artemisStateList
			m.jmxOpSelected = nil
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
		case artemisStateJMXOpExec:
			m.currentState = artemisStateList
			if m.jmxOpSelected == nil {
				return m, nil
			}
			op := *m.jmxOpSelected
			m.jmxOpSelected = nil
			if m.readOnly && !isReadOnlyJMXOperation(op.Name) {
				m.err = fmt.Errorf("read-only mode: operation '%s' is not allowed", op.Name)
				return m, nil
			}
			converted := make([]interface{}, len(op.Args))
			for i, arg := range op.Args {
				raw := ""
				if i < len(vals) {
					raw = vals[i]
				}
				v, convErr := convertJMXArg(raw, arg.Type)
				if convErr != nil {
					m.err = fmt.Errorf("invalid argument %s: %v", arg.Name, convErr)
					return m, nil
				}
				converted[i] = v
			}
			qName := ""
			routingType := ""
			if m.jmxOpTargetType == "queue" {
				qName = m.inspectedQueueName()
				routingType = m.inspectedQueueRoutingType(qName)
			}
			return m, m.executeJMXOperationCmd(m.jmxOpTargetType, qName, routingType, formatJMXOperationSignature(op), converted)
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
	return m.renderQueueInfoAt(contentW, 0, 0)
}

func (m *ArtemisAppModel) renderQueueInfoAt(contentW, baseX, startY int) string {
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

	consY := startY + countLines(statsStr)
	var tableStr string
	if len(qd.Consumers) == 0 {
		tableStr = fmt.Sprintf("\n%s  No active consumers.\n", indent)
	} else {
		tableStr = RenderStyledTable(m.consumersTable, styleDetailConsumerCell)
		m.recordTableRegion("consumers", tableStr, baseX, consY, contentW, false)
	}

	prodHeader := fmt.Sprintf("\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Producers ] "))
	prodY := consY + countLines(tableStr) + countLines(prodHeader)
	var prodTableStr string
	if len(qd.Producers) == 0 {
		prodTableStr = fmt.Sprintf("%s  No active producers.\n", indent)
	} else {
		prodTableStr = RenderStyledTable(m.queueProducersTable, styleDetailProducerCell)
		m.recordTableRegion("producers", prodTableStr, baseX, prodY, contentW, false)
	}
	return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr, prodHeader, prodTableStr)
}

func (m *ArtemisAppModel) renderTopicDetail(contentW, baseX, startY int) string {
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

	subsY := startY + countLines(statsStr)
	var tableStr string
	if len(td.Subscribers) == 0 {
		tableStr = fmt.Sprintf("\n%s  No active subscribers.\n", indent)
	} else {
		tableStr = RenderStyledTable(m.topicSubscribersTable, styleDetailSubscriberCell)
		m.recordTableRegion("topicSubs", tableStr, baseX, subsY, contentW, false)
	}

	prodHeader := fmt.Sprintf("\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Producers ] "))
	prodsY := subsY + countLines(tableStr) + countLines(prodHeader)
	var prodTableStr string
	if len(td.Producers) == 0 {
		prodTableStr = fmt.Sprintf("\n%s  No active producers.\n", indent)
	} else {
		prodTableStr = RenderStyledTable(m.topicProducersTable, styleDetailProducerCell)
		m.recordTableRegion("topicProds", prodTableStr, baseX, prodsY, contentW, false)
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

func (m *ArtemisAppModel) inspectedQueueName() string {
	if m.selectedQueue != "" {
		return m.selectedQueue
	}
	if len(m.queues) > 0 {
		return m.queues[0].Name
	}
	return ""
}

func (m *ArtemisAppModel) inspectedQueueRoutingType(qName string) string {
	if m.selectedQueueDetail != nil && m.selectedQueueDetail.Name == qName && m.selectedQueueDetail.RoutingType != "" {
		return m.selectedQueueDetail.RoutingType
	}
	for _, q := range m.queues {
		if q.Name == qName && q.RoutingType != "" {
			return q.RoutingType
		}
	}
	return "ANYCAST"
}

func (m *ArtemisAppModel) lazyLoadArtemisJMXSubTab() tea.Cmd {
	qName := m.inspectedQueueName()
	switch m.artemisJMXSubTab {
	case jmxSubOperations:
		if qName != "" {
			return m.fetchQueueJMXOps(qName, m.inspectedQueueRoutingType(qName))
		}
	case jmxSubChart:
		if qName != "" {
			return m.fetchQueueDetail(qName)
		}
	default:
		if qName != "" {
			return m.fetchQueueDetail(qName)
		}
	}
	return nil
}

func (m *ArtemisAppModel) lazyLoadBrokerJMXSubTab() tea.Cmd {
	switch m.brokerJMXSubTab {
	case jmxSubOperations:
		return m.fetchBrokerJMXOps()
	case jmxSubChart:
		return m.fetchBrokerStats()
	default:
		return m.fetchBrokerStats()
	}
}

func (m *ArtemisAppModel) lazyLoadRuntimeSubTab() tea.Cmd {
	switch m.runtimeSubTab {
	case runtimeSubSysProps:
		return m.fetchSystemProperties()
	case runtimeSubThreads:
		return m.fetchThreads()
	default:
		return tea.Batch(m.fetchJVMStats(), m.fetchBrokerStats())
	}
}

func appendChartSample(series []float64, v float64) []float64 {
	if len(series) >= chartHistoryMax {
		copy(series, series[len(series)-chartHistoryMax+1:])
		series = series[:chartHistoryMax-1]
	}
	return append(series, v)
}

func (m *ArtemisAppModel) recordQueueChartSample(qd *domain.QueueDetail) {
	if qd == nil {
		return
	}
	target := qd.Name
	if target == "" {
		target = m.selectedQueue
	}
	if target == "" {
		return
	}
	if m.queueChartTarget != target {
		m.queueChartHistory = queueChartHistory{}
		m.queueChartTarget = target
	}
	m.queueChartHistory.MessageCount = appendChartSample(m.queueChartHistory.MessageCount, float64(qd.QueueSize))
	m.queueChartHistory.ConsumerCount = appendChartSample(m.queueChartHistory.ConsumerCount, float64(qd.ConsumerCount))
	m.queueChartHistory.MessagesAdded = appendChartSample(m.queueChartHistory.MessagesAdded, float64(qd.EnqueueCount))
	m.queueChartHistory.MessagesAcknowledged = appendChartSample(m.queueChartHistory.MessagesAcknowledged, float64(qd.DequeueCount))
	m.queueChartHistory.DeliveringCount = appendChartSample(m.queueChartHistory.DeliveringCount, float64(qd.DeliveringCount))
}

func (m *ArtemisAppModel) recordBrokerChartSample(stats domain.BrokerStats) {
	totalMsgCount := stats.TotalEnqueueCount - stats.TotalDequeueCount
	m.brokerChartHistory.TotalMessageCount = appendChartSample(m.brokerChartHistory.TotalMessageCount, float64(totalMsgCount))
	m.brokerChartHistory.TotalMessagesAdded = appendChartSample(m.brokerChartHistory.TotalMessagesAdded, float64(stats.TotalEnqueueCount))
	m.brokerChartHistory.TotalMessagesAcknowledged = appendChartSample(m.brokerChartHistory.TotalMessagesAcknowledged, float64(stats.TotalDequeueCount))
	m.brokerChartHistory.TotalConsumerCount = appendChartSample(m.brokerChartHistory.TotalConsumerCount, float64(stats.TotalConsumerCount))
	m.brokerChartHistory.CPUUsage = appendChartSample(m.brokerChartHistory.CPUUsage, stats.CPUUsage)
	m.brokerChartHistory.MemoryPercentUsage = appendChartSample(m.brokerChartHistory.MemoryPercentUsage, float64(stats.MemoryPercentUsage))
}

func isTransientUIError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, kw := range []string{
		"read-only",
		"snapshot",
		"chart history",
		"invalid argument",
		"operation",
		"copied",
		"clipboard",
		"queue mbean not found",
		"instancenotfoundexception",
		"not authorized",
		"status 403",
		"status 404",
	} {
		if strings.Contains(msg, kw) {
			return true
		}
	}
	return false
}

func formatJMXOperationSignature(op domain.JMXOperation) string {
	if len(op.Args) == 0 {
		return op.Name + "()"
	}
	argTypes := make([]string, len(op.Args))
	for i, arg := range op.Args {
		argTypes[i] = strings.TrimSpace(arg.Type)
	}
	return op.Name + "(" + strings.Join(argTypes, ",") + ")"
}

func isReadOnlyJMXOperation(opName string) bool {
	lower := strings.ToLower(strings.TrimSpace(opName))
	return strings.HasPrefix(lower, "get") ||
		strings.HasPrefix(lower, "list") ||
		strings.HasPrefix(lower, "is") ||
		strings.HasPrefix(lower, "count")
}

func convertJMXArg(raw, javaType string) (interface{}, error) {
	trimmed := strings.TrimSpace(raw)
	switch strings.TrimSpace(javaType) {
	case "int", "java.lang.Integer":
		v, err := strconv.Atoi(trimmed)
		if err != nil {
			return nil, fmt.Errorf("expected int, got %q", raw)
		}
		return v, nil
	case "long", "java.lang.Long":
		v, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("expected long, got %q", raw)
		}
		return v, nil
	case "short", "java.lang.Short":
		v, err := strconv.ParseInt(trimmed, 10, 16)
		if err != nil {
			return nil, fmt.Errorf("expected short, got %q", raw)
		}
		return int16(v), nil
	case "byte", "java.lang.Byte":
		v, err := strconv.ParseInt(trimmed, 10, 8)
		if err != nil {
			return nil, fmt.Errorf("expected byte, got %q", raw)
		}
		return int8(v), nil
	case "boolean", "java.lang.Boolean":
		v, err := strconv.ParseBool(strings.ToLower(trimmed))
		if err != nil {
			return nil, fmt.Errorf("expected boolean (true/false), got %q", raw)
		}
		return v, nil
	case "double", "float", "java.lang.Double", "java.lang.Float":
		v, err := strconv.ParseFloat(trimmed, 64)
		if err != nil {
			return nil, fmt.Errorf("expected number, got %q", raw)
		}
		return v, nil
	default:
		return raw, nil
	}
}

func shortJavaType(t string) string {
	t = strings.TrimSpace(t)
	if t == "" {
		return "void"
	}
	if strings.HasPrefix(t, "[L") && strings.HasSuffix(t, ";") {
		inner := t[2 : len(t)-1]
		return shortJavaType(inner) + "[]"
	}
	if idx := strings.LastIndex(t, "."); idx >= 0 && idx < len(t)-1 {
		return t[idx+1:]
	}
	return t
}

func (m *ArtemisAppModel) buildJMXOpsRows(ops []domain.JMXOperation) []table.Row {
	rows := make([]table.Row, len(ops))
	for i, op := range ops {
		params := "()"
		if len(op.Args) > 0 {
			parts := make([]string, len(op.Args))
			for j, a := range op.Args {
				st := shortJavaType(a.Type)
				if a.Name != "" {
					parts[j] = st + " " + a.Name
				} else {
					parts[j] = st
				}
			}
			params = "(" + strings.Join(parts, ", ") + ")"
		}
		desc := strings.TrimSpace(op.Desc)
		if desc == "" {
			desc = "-"
		}
		rows[i] = table.Row{
			op.Name,
			params,
			shortJavaType(op.ReturnType),
			desc,
		}
	}
	return rows
}

func (m *ArtemisAppModel) triggerJMXOperation(targetType string) (tea.Model, tea.Cmd) {
	var ops []domain.JMXOperation
	var cursor int
	if targetType == "queue" {
		ops = m.queueOps
		cursor = m.queueOpsTable.Cursor()
	} else {
		ops = m.brokerOps
		cursor = m.brokerOpsTable.Cursor()
	}
	if len(ops) == 0 {
		return m, nil
	}
	if cursor < 0 {
		cursor = 0
	}
	if cursor >= len(ops) {
		return m, nil
	}
	op := ops[cursor]
	if m.readOnly && !isReadOnlyJMXOperation(op.Name) {
		m.err = fmt.Errorf("read-only mode: operation '%s' is not allowed", op.Name)
		return m, nil
	}

	opCopy := op
	m.jmxOpSelected = &opCopy
	m.jmxOpTargetType = targetType

	if len(op.Args) == 0 {
		qName := ""
		routingType := ""
		if targetType == "queue" {
			qName = m.inspectedQueueName()
			routingType = m.inspectedQueueRoutingType(qName)
		}
		return m, m.executeJMXOperationCmd(targetType, qName, routingType, formatJMXOperationSignature(op), nil)
	}

	labels := make([]string, len(op.Args))
	for i, arg := range op.Args {
		name := arg.Name
		if name == "" {
			name = fmt.Sprintf("arg%d", i)
		}
		labels[i] = fmt.Sprintf("%s (%s)", name, shortJavaType(arg.Type))
	}
	form := NewFormModel(fmt.Sprintf("Execute JMX Operation: %s", op.Name), labels)
	for i, arg := range op.Args {
		if i < len(form.inputs) {
			if strings.TrimSpace(arg.Desc) != "" {
				form.inputs[i].Placeholder = arg.Desc
			} else {
				form.inputs[i].Placeholder = shortJavaType(arg.Type)
			}
		}
	}
	m.popupForm = form
	m.currentState = artemisStateJMXOpExec
	return m, m.popupForm.Init()
}

func (m *ArtemisAppModel) syncJMXOpResultViewport() {
	vpW := m.jmxOpResultViewport.Width
	if vpW < 24 {
		vpW = 72
	}
	content := m.jmxOpResult
	if strings.TrimSpace(content) == "" {
		content = "(void / empty result)"
	}
	m.jmxOpResultViewport.SetContent(wrapText(content, vpW-2))
	m.jmxOpResultViewport.GotoTop()
}

func (m *ArtemisAppModel) getFilteredSysProps() []domain.SystemProperty {
	q := strings.ToLower(strings.TrimSpace(m.sysPropsFilter))
	if q == "" {
		return m.sysProps
	}
	filtered := make([]domain.SystemProperty, 0, len(m.sysProps))
	for _, sp := range m.sysProps {
		if strings.Contains(strings.ToLower(sp.Key), q) || strings.Contains(strings.ToLower(sp.Value), q) {
			filtered = append(filtered, sp)
		}
	}
	return filtered
}

func (m *ArtemisAppModel) updateSysPropsTableRows() {
	props := m.getFilteredSysProps()
	rows := make([]table.Row, len(props))
	for i, sp := range props {
		rows[i] = table.Row{sp.Key, sp.Value}
	}
	m.sysPropsTable.SetRows(rows)
}

func (m *ArtemisAppModel) buildThreadRows(threads []domain.ThreadInfo) []table.Row {
	rows := make([]table.Row, len(threads))
	for i, th := range threads {
		lockName := th.LockName
		if lockName == "" {
			lockName = "-"
		}
		rows[i] = table.Row{
			fmt.Sprintf("%8d", th.ID),
			th.Name,
			th.State,
			fmt.Sprintf("%9d", th.BlockedCount),
			fmt.Sprintf("%9d", th.WaitedCount),
			lockName,
		}
	}
	return rows
}

func (m *ArtemisAppModel) openSelectedThreadDetail() {
	if len(m.threads) == 0 {
		return
	}
	cursor := m.threadsTable.Cursor()
	if cursor < 0 {
		cursor = 0
	}
	if cursor >= len(m.threads) {
		return
	}
	th := m.threads[cursor]
	m.threadDetailOpen = true
	m.threadDetailTitle = fmt.Sprintf("Thread #%d: %s", th.ID, th.Name)

	lockName := th.LockName
	if lockName == "" {
		lockName = "-"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "ID:            %d\n", th.ID)
	fmt.Fprintf(&b, "Name:          %s\n", th.Name)
	fmt.Fprintf(&b, "State:         %s\n", th.State)
	fmt.Fprintf(&b, "Blocked Count: %d\n", th.BlockedCount)
	fmt.Fprintf(&b, "Waited Count:  %d\n", th.WaitedCount)
	fmt.Fprintf(&b, "Lock Name:     %s\n", lockName)
	fmt.Fprintf(&b, "In Native:     %t\n", th.InNative)
	fmt.Fprintf(&b, "Suspended:     %t\n\n", th.Suspended)
	fmt.Fprintf(&b, "--- Stack Trace ---\n")
	if len(th.StackTrace) == 0 {
		fmt.Fprintf(&b, "(no stack trace frames)\n")
	} else {
		for _, frame := range th.StackTrace {
			fmt.Fprintf(&b, "  at %s\n", frame)
		}
	}

	vpW := m.threadDetailViewport.Width
	if vpW < 24 {
		vpW = 72
	}
	m.threadDetailViewport.SetContent(wrapText(b.String(), vpW-2))
	m.threadDetailViewport.GotoTop()
}

func (m *ArtemisAppModel) renderJMXOperationsView(targetType string, frameW, baseX, startY int) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	warnSt := lipgloss.NewStyle().Foreground(AppTheme.Warning)

	var headerLeft string
	var tblView string
	var opCount int
	var regionID string

	if targetType == "queue" {
		qName := m.inspectedQueueName()
		if qName == "" {
			return RenderDivider(frameW, AppTheme.Primary) + "\n\n  No queue selected for inspection."
		}
		opCount = len(m.queueOps)
		headerLeft = titleSt.Render(fmt.Sprintf("Queue Operations: %s", qName)) + mutedSt.Render(fmt.Sprintf(" (%d)", opCount))
		tblView = RenderStyledTable(m.queueOpsTable, styleJMXOpCell)
		regionID = "queueOps"
	} else {
		opCount = len(m.brokerOps)
		headerLeft = titleSt.Render("Broker Operations") + mutedSt.Render(fmt.Sprintf(" (%d)", opCount))
		tblView = RenderStyledTable(m.brokerOpsTable, styleJMXOpCell)
		regionID = "brokerOps"
	}

	headerRight := mutedSt.Render("[Enter] Execute")
	if m.readOnly {
		headerRight = warnSt.Render("READ-ONLY (get/list/is/count only)")
	}
	banner := JoinLeftRight(headerLeft, headerRight, frameW)
	bandY := startY + 1 + countLines(banner)
	m.recordTableRegion(regionID, tblView, baseX, bandY, frameW, true)
	return RenderDivider(frameW, AppTheme.Primary) + "\n" + banner + "\n" + RenderTableBand(tblView, frameW)
}

func (m *ArtemisAppModel) renderJMXOpResult(frameW int) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	hdr := JoinLeftRight(
		titleSt.Render("Operation Result: "+m.jmxOpResultTitle),
		mutedSt.Render("[↑/↓] Scroll  [Esc] Close"),
		frameW,
	)
	return hdr + "\n\n" + lipgloss.NewStyle().Padding(0, 1).Render(m.jmxOpResultViewport.View())
}

func (m *ArtemisAppModel) renderCardGrid(cards []string, frameW int) string {
	if len(cards) == 0 {
		return ""
	}
	if frameW < 64 {
		return lipgloss.JoinVertical(lipgloss.Left, cards...)
	}
	var rows []string
	for i := 0; i < len(cards); i += 2 {
		if i+1 < len(cards) {
			rows = append(rows, lipgloss.JoinHorizontal(lipgloss.Top, cards[i], "  ", cards[i+1]))
		} else {
			rows = append(rows, cards[i])
		}
	}
	return lipgloss.JoinVertical(lipgloss.Left, rows...)
}

func (m *ArtemisAppModel) renderQueueChartView(frameW int) string {
	qName := m.inspectedQueueName()
	if qName == "" {
		return "\n  No queue selected for inspection."
	}

	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	hist := m.queueChartHistory
	if m.queueChartTarget != "" && m.queueChartTarget != qName {
		hist = queueChartHistory{}
	}

	sampleCount := len(hist.MessageCount)
	hdr := JoinLeftRight(
		titleSt.Render(fmt.Sprintf("Queue Metrics Chart: %s", qName)),
		mutedSt.Render(fmt.Sprintf("Samples: %d/%d  [c] Clear history  [R] Refresh", sampleCount, chartHistoryMax)),
		frameW,
	)

	cardW := frameW
	if frameW >= 64 {
		cardW = (frameW - 2) / 2
	}
	cards := []string{
		RenderMetricSeriesCard("MessageCount", "", hist.MessageCount, cardW),
		RenderMetricSeriesCard("ConsumerCount", "", hist.ConsumerCount, cardW),
		RenderMetricSeriesCard("MessagesAdded", "", hist.MessagesAdded, cardW),
		RenderMetricSeriesCard("MessagesAcknowledged", "", hist.MessagesAcknowledged, cardW),
		RenderMetricSeriesCard("DeliveringCount", "", hist.DeliveringCount, cardW),
	}

	return hdr + "\n" + m.renderCardGrid(cards, frameW)
}

func (m *ArtemisAppModel) renderBrokerChartView(frameW int) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	sampleCount := len(m.brokerChartHistory.TotalMessageCount)
	hdr := JoinLeftRight(
		titleSt.Render("Broker Metrics Chart"),
		mutedSt.Render(fmt.Sprintf("Samples: %d/%d  [c] Clear history  [R] Refresh", sampleCount, chartHistoryMax)),
		frameW,
	)

	cardW := frameW
	if frameW >= 64 {
		cardW = (frameW - 2) / 2
	}
	cards := []string{
		RenderMetricSeriesCard("TotalMessageCount", "", m.brokerChartHistory.TotalMessageCount, cardW),
		RenderMetricSeriesCard("TotalMessagesAdded", "", m.brokerChartHistory.TotalMessagesAdded, cardW),
		RenderMetricSeriesCard("TotalMessagesAcknowledged", "", m.brokerChartHistory.TotalMessagesAcknowledged, cardW),
		RenderMetricSeriesCard("TotalConsumerCount", "", m.brokerChartHistory.TotalConsumerCount, cardW),
		RenderMetricSeriesCard("CPUUsage", "%", m.brokerChartHistory.CPUUsage, cardW),
		RenderMetricSeriesCard("MemoryPercentUsage", "%", m.brokerChartHistory.MemoryPercentUsage, cardW),
	}

	return hdr + "\n" + m.renderCardGrid(cards, frameW)
}

func (m *ArtemisAppModel) renderSysPropsView(frameW, baseX, startY int) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	activeSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)

	filtered := m.getFilteredSysProps()
	var left string
	if strings.TrimSpace(m.sysPropsFilter) != "" {
		left = titleSt.Render("System Properties") + mutedSt.Render(fmt.Sprintf(" (%d / %d)", len(filtered), len(m.sysProps)))
	} else {
		left = titleSt.Render("System Properties") + mutedSt.Render(fmt.Sprintf(" (%d)", len(m.sysProps)))
	}

	var right string
	if m.sysPropsFiltering {
		right = activeSt.Render(fmt.Sprintf("Filter: %s_", m.sysPropsFilter)) + mutedSt.Render("  [Enter] Lock  [Esc] Clear")
	} else if m.sysPropsFilter != "" {
		right = activeSt.Render(fmt.Sprintf("Filter: %s", m.sysPropsFilter)) + mutedSt.Render("  [/] Edit  [Esc] Clear")
	} else {
		right = mutedSt.Render("Press [/] to filter")
	}

	banner := JoinLeftRight(left, right, frameW)
	tblView := RenderStyledTable(m.sysPropsTable, styleSysPropCell)
	bandY := startY + 1 + countLines(banner)
	m.recordTableRegion("sysProps", tblView, baseX, bandY, frameW, true)
	return RenderDivider(frameW, AppTheme.Primary) + "\n" + banner + "\n" + RenderTableBand(tblView, frameW)
}

func (m *ArtemisAppModel) renderThreadsView(frameW, baseX, startY int) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	runSt := lipgloss.NewStyle().Foreground(AppTheme.Success)
	waitSt := lipgloss.NewStyle().Foreground(AppTheme.Info)
	timedSt := lipgloss.NewStyle().Foreground(AppTheme.ActiveItem)
	blockedSt := lipgloss.NewStyle().Foreground(AppTheme.Error)

	var runnable, waiting, timedWaiting, blocked int
	for _, th := range m.threads {
		switch strings.ToUpper(strings.TrimSpace(th.State)) {
		case "RUNNABLE":
			runnable++
		case "WAITING":
			waiting++
		case "TIMED_WAITING":
			timedWaiting++
		case "BLOCKED":
			blocked++
		}
	}

	left := titleSt.Render(fmt.Sprintf("JVM Threads (%d)", len(m.threads)))
	summary := strings.Join([]string{
		runSt.Render(fmt.Sprintf("RUNNABLE: %d", runnable)),
		waitSt.Render(fmt.Sprintf("WAITING: %d", waiting)),
		timedSt.Render(fmt.Sprintf("TIMED_WAITING: %d", timedWaiting)),
		blockedSt.Render(fmt.Sprintf("BLOCKED: %d", blocked)),
	}, mutedSt.Render("  |  "))

	banner := JoinLeftRight(left, summary, frameW)
	tblView := RenderStyledTable(m.threadsTable, styleThreadCell)
	bandY := startY + 1 + countLines(banner)
	m.recordTableRegion("threads", tblView, baseX, bandY, frameW, true)
	return RenderDivider(frameW, AppTheme.Primary) + "\n" + banner + "\n" + RenderTableBand(tblView, frameW)
}

func (m *ArtemisAppModel) renderThreadDetailView(frameW int) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	hdr := JoinLeftRight(
		titleSt.Render(m.threadDetailTitle),
		mutedSt.Render("[↑/↓] Scroll  [Esc] Close"),
		frameW,
	)
	return hdr + "\n\n" + lipgloss.NewStyle().Padding(0, 1).Render(m.threadDetailViewport.View())
}

func isInternalArtemisName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(lower, "$sys.") || strings.HasPrefix(lower, "activemq.")
}

func distributeColumnWidths(frameW, cols, gap int) []int {
	if cols <= 1 {
		w := frameW
		if w < 20 {
			w = 20
		}
		return []int{w}
	}
	usable := frameW - gap*(cols-1)
	if usable < cols*20 {
		usable = cols * 20
	}
	base := usable / cols
	rem := usable % cols
	widths := make([]int, cols)
	for i := 0; i < cols; i++ {
		widths[i] = base
		if i < rem {
			widths[i]++
		}
	}
	return widths
}

func renderEqualizedCardGrid(contents []string, cols, frameW, gap int, border lipgloss.Border) string {
	if len(contents) == 0 {
		return ""
	}
	colWidths := distributeColumnWidths(frameW, cols, gap)
	baseBox := lipgloss.NewStyle().
		Border(border).
		BorderForeground(AppTheme.Border).
		Padding(0, 1)

	if cols <= 1 {
		w := colWidths[0] - 2
		if w < 1 {
			w = 1
		}
		box := baseBox.Width(w)
		rendered := make([]string, len(contents))
		for i, c := range contents {
			rendered[i] = box.Render(c)
		}
		return lipgloss.JoinVertical(lipgloss.Left, rendered...)
	}

	spacer := strings.Repeat(" ", gap)
	var rows []string
	for i := 0; i < len(contents); i += cols {
		end := i + cols
		if end > len(contents) {
			end = len(contents)
		}
		// Measure each card in this row after width wrapping to find uniform row height.
		maxInnerH := 1
		for offset := 0; offset < end-i; offset++ {
			w := colWidths[offset] - 2
			if w < 1 {
				w = 1
			}
			measured := baseBox.Width(w).Render(contents[i+offset])
			if innerH := lipgloss.Height(measured) - 2; innerH > maxInnerH {
				maxInnerH = innerH
			}
		}

		rowParts := make([]string, 0, (end-i)*2-1)
		for offset := 0; offset < end-i; offset++ {
			if offset > 0 {
				rowParts = append(rowParts, spacer)
			}
			w := colWidths[offset] - 2
			if w < 1 {
				w = 1
			}
			rowParts = append(rowParts, baseBox.Width(w).Height(maxInnerH).Render(contents[i+offset]))
		}
		rows = append(rows, lipgloss.JoinHorizontal(lipgloss.Top, rowParts...))
	}
	return lipgloss.JoinVertical(lipgloss.Left, rows...)
}

func (m *ArtemisAppModel) renderStatusView(frameW, baseX, startY int) string {
	isASCII := m.asciiMode || lipgloss.ColorProfile() == termenv.Ascii
	cardBorder := lipgloss.NormalBorder()
	if isASCII {
		cardBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	cols := 1
	if frameW >= 108 {
		cols = 3
	} else if frameW >= 72 {
		cols = 2
	}
	const gap = 2
	colWidths := distributeColumnWidths(frameW, cols, gap)
	// Use the narrowest column width for inner content sizing so every column fits without wrapping drift.
	minColW := colWidths[len(colWidths)-1]
	innerW := minColW - 4
	if innerW < 14 {
		innerW = 14
	}

	st := m.brokerStatus
	version := strings.TrimSpace(st.Version)
	if version == "" {
		version = strings.TrimSpace(m.brokerInfo)
	}
	if version == "" {
		version = "-"
	}
	uptime := strings.TrimSpace(st.Uptime)
	if uptime == "" {
		uptime = strings.TrimSpace(m.brokerStats.Uptime)
	}
	if uptime == "" {
		uptime = "-"
	}
	haPolicy := strings.TrimSpace(st.HAPolicy)
	if haPolicy == "" {
		haPolicy = "-"
	}

	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	sectionSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	lblSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	valSt := lipgloss.NewStyle().Foreground(AppTheme.Text)
	infoSt := lipgloss.NewStyle().Foreground(AppTheme.Info)
	warnSt := lipgloss.NewStyle().Foreground(AppTheme.Warning)
	succSt := lipgloss.NewStyle().Foreground(AppTheme.Success)
	okSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success)
	errSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Error)

	// 1. Top 3 cards: Broker Info, Address Memory Used, Disk Used
	lblW := 16
	if innerW < 28 {
		lblW = 12
	}
	valW := innerW - lblW - 2
	if valW < 6 {
		valW = 6
	}
	kvLineStyled := func(k, v string, st lipgloss.Style) string {
		padded := k
		for len([]rune(padded)) < lblW {
			padded += " "
		}
		return lblSt.Render(safeTruncateRunes(padded, lblW)) + "  " + st.Render(safeTruncateRunes(v, valW))
	}
	kvLine := func(k, v string) string {
		return kvLineStyled(k, v, valSt)
	}

	versionSt := infoSt
	if version == "-" {
		versionSt = lblSt
	}
	startedSt := errSt
	if st.Started {
		startedSt = okSt
	}
	backupSt := lblSt
	if st.Backup {
		backupSt = warnSt
	}
	clusteredSt := lblSt
	if st.Clustered {
		clusteredSt = succSt
	}
	replicaSyncSt := lblSt
	if st.ReplicaSync {
		replicaSyncSt = succSt
	}
	connCountSt := lblSt
	if st.ConnectionCount > 0 {
		connCountSt = succSt
	}

	brokerInfoLines := []string{
		titleSt.Render("Broker Info"),
		"",
		kvLineStyled("Version", version, versionSt),
		kvLine("Uptime", uptime),
		kvLineStyled("Started", strconv.FormatBool(st.Started), startedSt),
		kvLine("HA Policy", haPolicy),
		kvLineStyled("Is backup", strconv.FormatBool(st.Backup), backupSt),
		kvLineStyled("Clustered", strconv.FormatBool(st.Clustered), clusteredSt),
		kvLineStyled("Replica synced", strconv.FormatBool(st.ReplicaSync), replicaSyncSt),
		kvLineStyled("Connection count", formatWithCommas(st.ConnectionCount), connCountSt),
	}

	memMiB := float64(st.AddressMemoryUsageBytes) / (1024.0 * 1024.0)
	addrMemDonut := RenderDonutChart(
		"Address Memory Used",
		float64(st.AddressMemoryUsagePercent),
		fmt.Sprintf("%.2f MiB", memMiB),
		"Used",
		innerW,
		isASCII,
	)
	diskDonut := RenderDonutChart(
		"Disk Used",
		st.DiskStoreUsagePercent,
		fmt.Sprintf("%.2f%%", st.DiskStoreUsagePercent),
		"Disk Used",
		innerW,
		isASCII,
	)

	topContents := []string{
		strings.Join(brokerInfoLines, "\n"),
		addrMemDonut,
		diskDonut,
	}
	topGrid := renderEqualizedCardGrid(topContents, cols, frameW, gap, cardBorder)

	// 2. Middle Acceptors section
	var accSection strings.Builder
	accSection.WriteString(sectionSt.Render(fmt.Sprintf("Acceptors (%d)", len(m.acceptors))) + "\n")
	if len(m.acceptors) == 0 {
		accSection.WriteString(lblSt.Render("  No acceptors reported."))
	} else {
		accContents := make([]string, 0, len(m.acceptors))
		for _, acc := range m.acceptors {
			scheme := strings.ToUpper(strings.TrimSpace(acc.Scheme))
			if scheme == "" {
				scheme = "TCP"
			}
			statusMark := okSt.Render("✔")
			if isASCII {
				statusMark = okSt.Render("OK")
			}
			if !acc.Started {
				statusMark = errSt.Render("✖")
				if isASCII {
					statusMark = errSt.Render("X")
				}
			}
			hdr := titleSt.Render(fmt.Sprintf("%s (%s):", acc.Name, scheme)) + " " + statusMark

			var cardLines []string
			cardLines = append(cardLines, hdr)

			if strings.TrimSpace(acc.Protocols) != "" {
				rawProtos := strings.Split(acc.Protocols, ",")
				badges := make([]string, 0, len(rawProtos))
				for _, p := range rawProtos {
					if b := FormatProtocolBadge(p); b != "" {
						badges = append(badges, b)
					}
				}
				if len(badges) > 0 {
					cardLines = append(cardLines, strings.Join(badges, " "))
				}
			}

			if len(acc.Parameters) > 0 {
				keys := make([]string, 0, len(acc.Parameters))
				for k := range acc.Parameters {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				kColW := innerW / 2
				if kColW < 10 {
					kColW = 10
				}
				vColW := innerW - kColW - 3
				if vColW < 6 {
					vColW = 6
				}
				for _, k := range keys {
					kStr := safeTruncateRunes(k, kColW)
					for len([]rune(kStr)) < kColW {
						kStr += " "
					}
					vStr := safeTruncateRunes(acc.Parameters[k], vColW)
					cardLines = append(cardLines, lblSt.Render(kStr)+" | "+valSt.Render(vStr))
				}
			}
			accContents = append(accContents, strings.Join(cardLines, "\n"))
		}
		accSection.WriteString(renderEqualizedCardGrid(accContents, cols, frameW, gap, cardBorder))
	}

	// 3. Bottom collapsible Broker Network section
	arrow := "›"
	if m.statusNetworkExpanded {
		arrow = "⌄"
	}
	if isASCII {
		if m.statusNetworkExpanded {
			arrow = "v"
		} else {
			arrow = ">"
		}
	}
	var netSection strings.Builder
	netSection.WriteString(sectionSt.Render(fmt.Sprintf("%s Broker Network", arrow)) + "  " + lblSt.Render("[v] Toggle"))
	if m.statusNetworkExpanded {
		brokerName := strings.TrimSpace(m.brokerStats.BrokerName)
		if brokerName == "" {
			brokerName = strings.TrimSpace(m.host)
		}
		if brokerName == "" {
			brokerName = "default"
		}
		netLines := []string{
			kvLineStyled("Broker Name", brokerName, infoSt),
			kvLineStyled("Clustered", strconv.FormatBool(st.Clustered), clusteredSt),
			kvLine("HA Policy", haPolicy),
			kvLineStyled("Backup", strconv.FormatBool(st.Backup), backupSt),
			kvLineStyled("Replica synced", strconv.FormatBool(st.ReplicaSync), replicaSyncSt),
		}
		if !st.Clustered {
			netLines = append(netLines, "", lblSt.Render("Standalone broker (clustering is disabled)."))
		}
		netBox := lipgloss.NewStyle().
			Border(cardBorder).
			BorderForeground(AppTheme.Border).
			Padding(0, 1).
			Width(frameW - 2)
		netSection.WriteString("\n" + netBox.Render(strings.Join(netLines, "\n")))
	}

	fullContent := strings.Join([]string{topGrid, "", accSection.String(), "", netSection.String()}, "\n")

	vpH := m.height - 11
	if m.height <= 0 {
		vpH = 24
	} else if vpH < 10 {
		vpH = 10
	}
	m.statusViewport.Width = frameW
	m.statusViewport.Height = vpH
	m.statusViewport.SetContent(fullContent)

	netHeaderLine := countLines(topGrid) + 1 + countLines(accSection.String()) + 1
	relY := netHeaderLine - m.statusViewport.YOffset
	if relY >= 0 && relY < m.statusViewport.Height {
		m.mouseZones.Add("status:networkToggle", baseX, startY+relY, frameW, 1)
	}

	return m.statusViewport.View()
}

func (m *ArtemisAppModel) renderBrokerDiagramView(frameW, baseX, startY int) string {
	isASCII := m.asciiMode || lipgloss.ColorProfile() == termenv.Ascii
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	activeSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	onSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success)
	offSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	internalState := offSt.Render("OFF")
	if m.diagramShowInternal {
		internalState = onSt.Render("ON")
	}
	queuesState := offSt.Render("OFF")
	if m.diagramShowQueues {
		queuesState = onSt.Render("ON")
	}

	toolInternal := activeSt.Render("[x]") + " " + mutedSt.Render("Internal:") + " " + internalState
	toolQueues := activeSt.Render("[d]") + " " + mutedSt.Render("Queues:") + " " + queuesState
	toolRefresh := activeSt.Render("[R]") + " " + mutedSt.Render("Refresh")
	const toolSep = "   "
	const toolSepW = 3
	leftTools := toolInternal + toolSep + toolQueues + toolSep + toolRefresh

	wInternal := lipgloss.Width(toolInternal)
	wQueues := lipgloss.Width(toolQueues)
	wRefresh := lipgloss.Width(toolRefresh)
	m.mouseZones.Add("diagram:internal", baseX, startY, wInternal, 1)
	m.mouseZones.Add("diagram:queues", baseX+wInternal+toolSepW, startY, wQueues, 1)
	m.mouseZones.Add("diagram:refresh", baseX+wInternal+toolSepW+wQueues+toolSepW, startY, wRefresh, 1)

	var rightFilter string
	if m.diagramFilterActive {
		rightFilter = activeSt.Render(fmt.Sprintf("[/] Address Filter: %s_", m.diagramFilter)) + mutedSt.Render("  [Enter] Lock  [Esc] Clear")
	} else if m.diagramFilter != "" {
		rightFilter = activeSt.Render(fmt.Sprintf("[/] Address Filter: %s", m.diagramFilter)) + mutedSt.Render("  [Esc] Clear")
	} else {
		rightFilter = mutedSt.Render("[/] Address Filter")
	}
	leftW := lipgloss.Width(leftTools)
	rightW := lipgloss.Width(rightFilter)
	if leftW+2+rightW <= frameW {
		m.mouseZones.Add("diagram:filter", baseX+frameW-rightW, startY, rightW, 1)
	} else {
		pad := frameW - rightW
		if pad < 0 {
			pad = 0
		}
		m.mouseZones.Add("diagram:filter", baseX+pad, startY+1, rightW, 1)
	}
	toolbar := JoinLeftRight(leftTools, rightFilter, frameW)

	// Web-console topology color palette:
	// Broker: Purple (#9333EA), Address: Blue (#3B82F6), Queue: Olive/Green (#84CC16)
	brokerBadge := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#FFFFFF")).Background(lipgloss.Color("#9333EA")).Padding(0, 1).Render("Broker")
	addrBadge := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#FFFFFF")).Background(lipgloss.Color("#3B82F6")).Padding(0, 1).Render("Address")
	queueBadge := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#0F172A")).Background(lipgloss.Color("#84CC16")).Padding(0, 1).Render("Queue")
	nameSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)
	edgeSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	pausedSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Warning)

	brokerName := strings.TrimSpace(m.brokerStats.BrokerName)
	if brokerName == "" {
		brokerName = strings.TrimSpace(m.host)
	}
	if brokerName == "" {
		brokerName = "0.0.0.0"
	}
	ver := strings.TrimSpace(m.brokerStatus.Version)
	if ver == "" {
		ver = strings.TrimSpace(m.brokerInfo)
	}
	var rootMeta []string
	if ver != "" {
		rootMeta = append(rootMeta, ver)
	}
	rootMeta = append(rootMeta, fmt.Sprintf("connections: %d", m.brokerStatus.ConnectionCount))
	rootMeta = append(rootMeta, fmt.Sprintf("addresses: %d", len(m.addresses)))
	rootMeta = append(rootMeta, fmt.Sprintf("queues: %d", len(m.queues)))

	var lines []string
	lines = append(lines, brokerBadge+" "+nameSt.Render(brokerName)+"  "+mutedSt.Render("("+strings.Join(rootMeta, " | ")+")"))

	// Map queues by address
	queuesByAddr := make(map[string][]domain.Queue)
	for _, q := range m.queues {
		aName := strings.TrimSpace(q.Address)
		if aName == "" {
			aName = q.Name
		}
		queuesByAddr[aName] = append(queuesByAddr[aName], q)
	}

	// Build address list (synthesize from queues if addresses slice is empty)
	addrList := make([]domain.Address, 0, len(m.addresses))
	if len(m.addresses) > 0 {
		addrList = append(addrList, m.addresses...)
	} else if len(m.queues) > 0 {
		seen := make(map[string]bool)
		for aName, qs := range queuesByAddr {
			if seen[aName] {
				continue
			}
			seen[aName] = true
			addrList = append(addrList, domain.Address{
				Name:        aName,
				BoundQueues: len(qs),
			})
		}
	}
	sort.Slice(addrList, func(i, j int) bool {
		return strings.ToLower(addrList[i].Name) < strings.ToLower(addrList[j].Name)
	})

	filterLower := strings.ToLower(strings.TrimSpace(m.diagramFilter))
	filteredAddrs := make([]domain.Address, 0, len(addrList))
	for _, a := range addrList {
		if !m.diagramShowInternal && isInternalArtemisName(a.Name) {
			continue
		}
		if filterLower != "" && !strings.Contains(strings.ToLower(a.Name), filterLower) {
			continue
		}
		filteredAddrs = append(filteredAddrs, a)
	}

	branchMid := "├──▶ "
	branchEnd := "└──▶ "
	vertPipe := "│   "
	if isASCII {
		branchMid = "|--> "
		branchEnd = "\\--> "
		vertPipe = "|   "
	}

	if len(filteredAddrs) == 0 {
		lines = append(lines, "")
		if filterLower != "" {
			lines = append(lines, mutedSt.Render(fmt.Sprintf("  No addresses match filter %q.", m.diagramFilter)))
		} else {
			lines = append(lines, mutedSt.Render("  No addresses available."))
		}
	} else {
		for ai, a := range filteredAddrs {
			isLastAddr := ai == len(filteredAddrs)-1
			conn := branchMid
			childPrefix := vertPipe
			if isLastAddr {
				conn = branchEnd
				childPrefix = "    "
			}

			rtSummary := ""
			if len(a.RoutingTypes) > 0 {
				rtSummary = "[" + strings.Join(a.RoutingTypes, ", ") + "] "
			}
			addrMeta := fmt.Sprintf("%squeues: %d, msgs: %d", rtSummary, a.BoundQueues, a.Messages)
			addrLine := edgeSt.Render(conn) + addrBadge + " " + nameSt.Render(a.Name) + "  " + mutedSt.Render(addrMeta)
			if a.Paused {
				addrLine += " " + pausedSt.Render("[PAUSED]")
			}
			lines = append(lines, addrLine)

			if m.diagramShowQueues {
				rawQueues := queuesByAddr[a.Name]
				boundQs := make([]domain.Queue, 0, len(rawQueues))
				for _, q := range rawQueues {
					if !m.diagramShowInternal && isInternalArtemisName(q.Name) {
						continue
					}
					boundQs = append(boundQs, q)
				}
				sort.Slice(boundQs, func(i, j int) bool {
					return strings.ToLower(boundQs[i].Name) < strings.ToLower(boundQs[j].Name)
				})
				for qi, q := range boundQs {
					qConn := branchMid
					if qi == len(boundQs)-1 {
						qConn = branchEnd
					}
					qMeta := fmt.Sprintf("msgs: %d, consumers: %d", q.Pending, q.Consumers)
					qLine := edgeSt.Render(childPrefix+qConn) + queueBadge + " " + nameSt.Render(q.Name) + "  " + mutedSt.Render(qMeta)
					if q.Paused {
						qLine += " " + pausedSt.Render("[PAUSED]")
					}
					lines = append(lines, qLine)
				}
			}
		}
	}

	vpH := m.height - 14
	if m.height <= 0 {
		vpH = 22
	} else if vpH < 10 {
		vpH = 10
	}
	m.diagramViewport.Width = frameW
	m.diagramViewport.Height = vpH
	m.diagramViewport.SetContent(strings.Join(lines, "\n"))

	return toolbar + "\n" + RenderDivider(frameW, AppTheme.Border) + "\n" + m.diagramViewport.View()
}

func (m *ArtemisAppModel) recordTableRegion(id, tblView string, baseX, startY, frameW int, isBand bool) {
	lines := countLines(tblView)
	dataLines := lines - 1
	if dataLines <= 0 {
		return
	}
	headerOffset := 1
	if isBand {
		headerOffset = 3
	}
	w := frameW
	if tw := lipgloss.Width(tblView); tw > w {
		w = tw
	}
	y1 := startY + headerOffset
	m.tableRegions = append(m.tableRegions, tableRegion{
		ID: id,
		X1: baseX,
		Y1: y1,
		X2: baseX + w,
		Y2: y1 + dataLines,
	})
}

func (m *ArtemisAppModel) isModalActive() bool {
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
		artemisStateConfirmDeleteTopic,
		artemisStateJMXOpExec,
		artemisStateSearch,
		artemisStateConfirmMultiDelete:
		return true
	}
	if m.activeTab == TabArtemis && m.currentState == artemisStateBrokerDiagram && m.diagramFilterActive {
		return true
	}
	if m.activeTab == TabRuntime && m.runtimeSubTab == runtimeSubSysProps && m.sysPropsFiltering {
		return true
	}
	return false
}

func (m *ArtemisAppModel) tableByRegionID(id string) *table.Model {
	switch id {
	case "queues":
		return &m.queueTable
	case "topics":
		return &m.topicTable
	case "addresses":
		return &m.addressesTable
	case "connections":
		return &m.connectionsTable
	case "sessions":
		return &m.sessionsTable
	case "allProducers":
		return &m.allProducersTable
	case "allConsumers":
		return &m.allConsumersTable
	case "messages":
		return &m.msgTable
	case "queueOps":
		return &m.queueOpsTable
	case "brokerOps":
		return &m.brokerOpsTable
	case "sysProps":
		return &m.sysPropsTable
	case "threads":
		return &m.threadsTable
	case "consumers":
		return &m.consumersTable
	case "producers":
		return &m.queueProducersTable
	case "topicSubs":
		return &m.topicSubscribersTable
	case "topicProds":
		return &m.topicProducersTable
	}
	return nil
}

func (m *ArtemisAppModel) activeTable() *table.Model {
	switch m.activeTab {
	case TabArtemis:
		switch m.currentState {
		case artemisStateList:
			return &m.queueTable
		case artemisStateTopics:
			return &m.topicTable
		case artemisStateAddresses:
			return &m.addressesTable
		case artemisStateConnections:
			return &m.connectionsTable
		case artemisStateSessions:
			return &m.sessionsTable
		case artemisStateProducers:
			return &m.allProducersTable
		case artemisStateConsumers:
			return &m.allConsumersTable
		case artemisStateMessageList:
			return &m.msgTable
		case artemisStateQueueInfo:
			if m.queueDetailTab == 0 {
				return &m.consumersTable
			}
			return &m.queueProducersTable
		case artemisStateTopicDetail:
			if m.topicDetailTab == 0 {
				return &m.topicSubscribersTable
			}
			return &m.topicProducersTable
		}
	case TabArtemisJMX:
		if m.artemisJMXSubTab == jmxSubOperations {
			return &m.queueOpsTable
		}
	case TabJMX:
		if m.brokerJMXSubTab == jmxSubOperations {
			return &m.brokerOpsTable
		}
	case TabRuntime:
		switch m.runtimeSubTab {
		case runtimeSubSysProps:
			return &m.sysPropsTable
		case runtimeSubThreads:
			return &m.threadsTable
		}
	}
	return nil
}

func (m *ArtemisAppModel) handleMouse(msg tea.MouseMsg) (tea.Model, tea.Cmd) {
	if msg.Button == tea.MouseButtonWheelUp || msg.Button == tea.MouseButtonWheelDown {
		if m.isModalActive() {
			return m, nil
		}
		return m.handleMouseWheel(msg)
	}

	if msg.Button != tea.MouseButtonLeft || msg.Action != tea.MouseActionPress {
		return m, nil
	}

	if m.isModalActive() {
		if id, ok := m.mouseZones.Hit(msg.X, msg.Y); ok {
			if id == "shortcut:Esc" || id == "shortcut:Esc/Tab" {
				return m.handleKey(tea.KeyMsg{Type: tea.KeyEsc})
			}
		}
		return m, nil
	}

	if id, ok := m.mouseZones.Hit(msg.X, msg.Y); ok {
		return m.handleMouseZoneClick(id)
	}

	for _, reg := range m.tableRegions {
		if !reg.Contains(msg.X, msg.Y) {
			continue
		}
		tbl := m.tableByRegionID(reg.ID)
		if tbl == nil {
			return m, nil
		}
		row, ok := resolveTableClickedRow(*tbl, msg.Y-reg.Y1)
		if !ok {
			return m, nil
		}
		tbl.SetCursor(row)
		tbl.UpdateViewport()
		m.focusTableRegion(reg.ID)
		if m.lastClick.Record(reg.ID, row, time.Now()) {
			return m.handleKey(tea.KeyMsg{Type: tea.KeyEnter})
		}
		return m, nil
	}

	return m, nil
}

func (m *ArtemisAppModel) focusTableRegion(id string) {
	switch id {
	case "consumers":
		m.queueDetailTab = 0
		m.consumersTable.Focus()
		m.queueProducersTable.Blur()
	case "producers":
		m.queueDetailTab = 1
		m.queueProducersTable.Focus()
		m.consumersTable.Blur()
	case "topicSubs":
		m.topicDetailTab = 0
		m.topicSubscribersTable.Focus()
		m.topicProducersTable.Blur()
	case "topicProds":
		m.topicDetailTab = 1
		m.topicProducersTable.Focus()
		m.topicSubscribersTable.Blur()
	}
}

func (m *ArtemisAppModel) handleMouseWheel(msg tea.MouseMsg) (tea.Model, tea.Cmd) {
	const scrollStep = 3
	isUp := msg.Button == tea.MouseButtonWheelUp

	scrollViewport := func(vp *viewport.Model) {
		if isUp {
			vp.ScrollUp(scrollStep)
		} else {
			vp.ScrollDown(scrollStep)
		}
	}

	if m.jmxOpResultOpen && (m.activeTab == TabArtemisJMX || m.activeTab == TabJMX) {
		scrollViewport(&m.jmxOpResultViewport)
		return m, nil
	}
	if m.threadDetailOpen && m.activeTab == TabRuntime {
		scrollViewport(&m.threadDetailViewport)
		return m, nil
	}
	if m.activeTab == TabArtemis {
		switch m.currentState {
		case artemisStateStatus:
			scrollViewport(&m.statusViewport)
			return m, nil
		case artemisStateBrokerDiagram:
			scrollViewport(&m.diagramViewport)
			return m, nil
		case artemisStateMessageDetail:
			scrollViewport(&m.viewport)
			return m, nil
		}
	}

	var target *table.Model
	for _, reg := range m.tableRegions {
		if reg.Contains(msg.X, msg.Y) {
			target = m.tableByRegionID(reg.ID)
			break
		}
	}
	if target == nil {
		target = m.activeTable()
	}
	if target != nil {
		if isUp {
			target.MoveUp(scrollStep)
		} else {
			target.MoveDown(scrollStep)
		}
	}
	return m, nil
}

func (m *ArtemisAppModel) handleMouseZoneClick(id string) (tea.Model, tea.Cmd) {
	m.lastClick.Reset()

	switch {
	case strings.HasPrefix(id, "topTab:"):
		idx, err := strconv.Atoi(strings.TrimPrefix(id, "topTab:"))
		if err != nil || idx < 0 || idx > 3 {
			return m, nil
		}
		m.jmxOpResultOpen = false
		m.threadDetailOpen = false
		if m.currentState == artemisStateQueueInfo || m.currentState == artemisStateTopicDetail {
			m.currentState = artemisStateList
		}
		return m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{rune('1' + idx)}})

	case strings.HasPrefix(id, "view:"):
		idx, err := strconv.Atoi(strings.TrimPrefix(id, "view:"))
		if err != nil || idx < 0 || idx >= len(artemisMainViews) {
			return m, nil
		}
		m.activeTab = TabArtemis
		return m, m.switchArtemisView(artemisMainViews[idx])

	case strings.HasPrefix(id, "subTab:"):
		idx, err := strconv.Atoi(strings.TrimPrefix(id, "subTab:"))
		if err != nil || idx < 0 || idx > 2 {
			return m, nil
		}
		switch m.activeTab {
		case TabArtemisJMX:
			m.jmxOpResultOpen = false
			m.artemisJMXSubTab = jmxSubTab(idx)
			return m, m.lazyLoadArtemisJMXSubTab()
		case TabJMX:
			m.jmxOpResultOpen = false
			m.brokerJMXSubTab = jmxSubTab(idx)
			return m, m.lazyLoadBrokerJMXSubTab()
		case TabRuntime:
			m.threadDetailOpen = false
			m.runtimeSubTab = runtimeSubTab(idx)
			return m, m.lazyLoadRuntimeSubTab()
		}
		return m, nil

	case id == "status:networkToggle":
		return m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'v'}})
	case id == "diagram:internal":
		return m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'x'}})
	case id == "diagram:queues":
		return m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'d'}})
	case id == "diagram:filter":
		return m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'/'}})
	case id == "diagram:refresh":
		return m.handleKey(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'R'}})

	case strings.HasPrefix(id, "shortcut:"):
		key := strings.TrimPrefix(id, "shortcut:")
		if key == "d/x" {
			key = "x"
		}
		if keyMsg, ok := shortcutKeyToMsg(key); ok {
			return m.handleKey(keyMsg)
		}
	}
	return m, nil
}
