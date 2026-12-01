package ui

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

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
	artemisStateCreateAddress
	artemisStateConfirmDeleteAddress
	artemisStateSendToAddress
	artemisStateConfirmCloseSession
	artemisStateSessionDetail
	artemisStateExpireMessages
	artemisStateConfirmExpireAll
	artemisStateChangePriority
	artemisStateJMXAttrEdit
)

// isGenericPopupState reports whether s is driven by the shared m.popupForm modal.
func isGenericPopupState(s artemisState) bool {
	switch s {
	case artemisStateSendTo,
		artemisStateSendToAddress,
		artemisStateConfirmDelete,
		artemisStateConfirmPurge,
		artemisStateMoveMessage,
		artemisStateCopyMessage,
		artemisStateConfirmRetryAll,
		artemisStateConfirmMoveAll,
		artemisStateConfirmPauseResume,
		artemisStateConfirmResetCounter,
		artemisStateConfirmDisconnect,
		artemisStateConfirmCloseSession,
		artemisStateConfirmPauseResumeAddress,
		artemisStateCreateTopic,
		artemisStateSendToTopic,
		artemisStateConfirmDeleteTopic,
		artemisStateExpireMessages,
		artemisStateConfirmExpireAll,
		artemisStateChangePriority,
		artemisStateJMXOpExec:
		return true
	default:
		return false
	}
}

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
	artemisJMXOpsMsg struct {
		targetType string
		name       string
		ops        []domain.JMXOperation
	}
	brokerJMXOpsMsg        []domain.JMXOperation
	sysPropsMsg            []domain.SystemProperty
	threadsMsg             []domain.ThreadInfo
	artemisBrokerStatusMsg domain.BrokerStatus
	artemisAcceptorsMsg    []domain.Acceptor
	jmxOpResultMsg         struct {
		targetType string
		title      string
		result     string
		err        error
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
	displayedConnIDs []string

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

	width             int
	height            int
	host              string
	lastUpdated       time.Time
	err               error
	connErr           error
	statusNotice      string
	hasConnected      bool
	brokerStatsValid  bool
	jvmStatsValid     bool
	brokerStatusValid bool

	currentState  artemisState
	viewport      viewport.Model
	viewportReady bool
	msgFirstLoad  bool
	defaultTTL    time.Duration
	browseLimit   int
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

	// #9 Connections truncation / partial-failure metadata
	connMetaKnown bool
	connTotal     int
	connTruncated bool
	connWarning   string

	// #4 Per-view inline table filter & column sort
	tableFilters map[artemisState]*artemisTableFilter
	tableSorts   map[artemisState]*artemisSortState

	// #1 / #2 Extended queue & address CRUD forms
	createQueueForm     createQueueForm
	createAddressForm   createAddressForm
	deleteAddressForce  bool
	sendAddrTarget      string
	sendAddrRoutingType string
	auxReturnState      artemisState

	// #3 Sessions close & Consumers/Producers drill-down
	selectedSession       *domain.Session
	closeSessionTarget    domain.Session
	sessionDetailTab      int // 0: Consumers, 1: Producers
	sessionConsumersTable table.Model
	sessionProducersTable table.Model

	// #7 Topology Resources view (Status & Broker Diagram)
	topologyExpanded  bool
	topologyLoaded    bool
	topologyErr       error
	topologyResources []domain.TopologyResource
	topologyTable     table.Model

	// #8 JMX Attribute inline edit & multi-target Artemis JMX / full Broker JMX attributes
	jmxAttrCursor              int
	brokerJMXAttrCursor        int
	jmxEditTargetType          string
	jmxEditAttrName            string
	jmxEditAttrOldVal          string
	jmxEditAttrNewVal          string
	jmxEditConfirmStep         bool
	artemisJMXTargetType       string
	artemisJMXAddress          string
	artemisJMXAcceptor         string
	artemisJMXTargetAttrs      []domain.JMXAttribute
	artemisJMXAttrFilter       string
	artemisJMXAttrFilterActive bool
	brokerJMXAttrs             []domain.JMXAttribute
	brokerJMXAttrFilter        string
	brokerJMXAttrFilterActive  bool
	jmxOpConfirmPending        bool
}

// NewArtemisAppModel constructs a fully independent Artemis TUI stack.
func NewArtemisAppModel(uc usecase.UseCase, interval time.Duration, host string, env string, readOnly bool, opts ...interface{}) *ArtemisAppModel {
	defaultTTL := 30 * time.Second
	browseLimit := config.DefaultBrowseLimit
	for _, opt := range opts {
		switch v := opt.(type) {
		case time.Duration:
			if v > 0 {
				defaultTTL = v
			}
		case int:
			if v > 0 {
				browseLimit = v
			}
		}
	}

	detectedProfile := lipgloss.ColorProfile()
	if detectedProfile == termenv.Ascii && os.Getenv("TERM") != "" {
		lipgloss.SetColorProfile(termenv.ANSI)
	}

	m := &ArtemisAppModel{
		uc:                uc,
		refreshInterval:   interval,
		host:              host,
		env:               strings.ToUpper(env),
		readOnly:          readOnly,
		activeTab:         TabArtemis,
		currentState:      artemisStateList,
		diagramShowQueues: true,
		asciiMode:         lipgloss.ColorProfile() == termenv.Ascii,
		defaultTTL:        defaultTTL,
		browseLimit:       browseLimit,
	}
	m.initArtemisTables()
	m.initArtemisForms()
	return m
}

func (m *ArtemisAppModel) initArtemisTables() {
	tblStyles := DefaultTableStyles()
	m.initArtemisResourceTables(tblStyles)
	m.initArtemisClientAndSubTabTables(tblStyles)
	m.sessionConsumersTable, m.sessionProducersTable = newSessionDetailTables()
	m.topologyTable = newTopologyTable()
}

func (m *ArtemisAppModel) initArtemisResourceTables(tblStyles table.Styles) {
	newTbl := func(cols []table.Column) table.Model {
		t := table.New(table.WithColumns(cols), table.WithFocused(true))
		t.SetStyles(tblStyles)
		return t
	}

	// 9-column Hawtio Artemis Queues Table (admin_queues.jpg)
	m.queueTable = newTbl([]table.Column{
		{Title: "Name", Width: 32},
		{Title: "Address", Width: 28},
		{Title: "Routing Type", Width: 12},
		{Title: "Filter", Width: 8},
		{Title: "Durable", Width: 7},
		{Title: fmt.Sprintf("%13s", "Max Consumers"), Width: 13},
		{Title: "Purge On No Consumers", Width: 21},
		{Title: fmt.Sprintf("%14s", "Consumer Count"), Width: 14},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
	})

	// 7-column Hawtio Artemis Addresses Table (addresses_screen.jpg)
	m.addressesTable = newTbl([]table.Column{
		{Title: "Address", Width: 34},
		{Title: "Routing Types", Width: 18},
		{Title: fmt.Sprintf("%11s", "Queue Count"), Width: 11},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
		{Title: fmt.Sprintf("%22s", "Address Memory Limit %"), Width: 22},
		{Title: "Paging", Width: 7},
		{Title: fmt.Sprintf("%12s", "Address Size"), Width: 12},
	})

	// Message browsing table
	m.msgTable = newTbl([]table.Column{
		{Title: "SEQ", Width: 5},
		{Title: "Message ID", Width: 36},
		{Title: "Correlation ID", Width: 24},
		{Title: "Persistence", Width: 12},
		{Title: "Priority", Width: 8},
		{Title: "Redelivered", Width: 12},
		{Title: "Timestamp", Width: 24},
		{Title: "Action", Width: 10},
	})

	// Topics Table (multicast queues/topics)
	m.topicTable = newTbl([]table.Column{
		{Title: "Name", Width: 46},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
	})

	m.consumersTable = newTbl([]table.Column{
		{Title: "PID", Width: 10},
		{Title: "Remote Address", Width: 22},
		{Title: "Client ID", Width: 46},
		{Title: "Dequeues", Width: 10},
		{Title: "Uptime", Width: 12},
	})

	prodCols := []table.Column{
		{Title: "Producer ID", Width: 46},
		{Title: "Client ID", Width: 40},
		{Title: "Remote Address", Width: 22},
		{Title: "Sent", Width: 10},
		{Title: "User", Width: 12},
	}
	m.queueProducersTable = newTbl(prodCols)
	m.topicProducersTable = newTbl(prodCols)

	m.topicSubscribersTable = newTbl([]table.Column{
		{Title: "Consumer ID", Width: 28},
		{Title: "Client ID", Width: 24},
		{Title: "Remote Address", Width: 22},
		{Title: "Enqueued", Width: 10},
		{Title: "Dequeued", Width: 10},
		{Title: "Filter", Width: 14},
	})
}

func (m *ArtemisAppModel) initArtemisClientAndSubTabTables(tblStyles table.Styles) {
	newTbl := func(cols []table.Column) table.Model {
		t := table.New(table.WithColumns(cols), table.WithFocused(true))
		t.SetStyles(tblStyles)
		return t
	}

	m.connectionsTable = newTbl([]table.Column{
		{Title: "Client ID", Width: 30},
		{Title: "Users", Width: 12},
		{Title: "Protocol", Width: 10},
		{Title: "Session Count", Width: 13},
		{Title: "Remote Address", Width: 22},
		{Title: "Local Address", Width: 20},
		{Title: "Session ID", Width: 14},
		{Title: "Creation Time", Width: 28},
	})

	m.allConsumersTable = newTbl([]table.Column{
		{Title: "Consumer ID", Width: 28},
		{Title: "Queue Name", Width: 24},
		{Title: "Session ID", Width: 32},
		{Title: "Creation Time", Width: 20},
		{Title: "Filter", Width: 18},
		{Title: "Remote Address", Width: 22},
	})

	m.allProducersTable = newTbl([]table.Column{
		{Title: "Producer ID", Width: 28},
		{Title: "Destination", Width: 26},
		{Title: "Remote Address", Width: 22},
		{Title: "Sent", Width: 12},
		{Title: "User", Width: 12},
		{Title: "Connection ID", Width: 28},
	})

	m.sessionsTable = newTbl([]table.Column{
		{Title: "Session ID", Width: 32},
		{Title: "Connection ID", Width: 28},
		{Title: "User", Width: 14},
		{Title: fmt.Sprintf("%10s", "Consumers"), Width: 10},
		{Title: fmt.Sprintf("%10s", "Producers"), Width: 10},
		{Title: "Creation Time", Width: 20},
	})

	opsCols := []table.Column{
		{Title: "Operation", Width: 28},
		{Title: "Parameters", Width: 28},
		{Title: "Return Type", Width: 18},
		{Title: "Description", Width: 40},
	}
	m.queueOpsTable = newTbl(opsCols)
	m.brokerOpsTable = newTbl(opsCols)

	m.sysPropsTable = newTbl([]table.Column{
		{Title: "Key", Width: 36},
		{Title: "Value", Width: 56},
	})

	m.threadsTable = newTbl([]table.Column{
		{Title: fmt.Sprintf("%8s", "ID"), Width: 8},
		{Title: "Name", Width: 36},
		{Title: "State", Width: 15},
		{Title: fmt.Sprintf("%9s", "Blocked"), Width: 9},
		{Title: fmt.Sprintf("%9s", "Waited"), Width: 9},
		{Title: "Lock", Width: 32},
	})
}

func (m *ArtemisAppModel) initArtemisForms() {
	m.tableFilters = make(map[artemisState]*artemisTableFilter)
	m.tableSorts = make(map[artemisState]*artemisSortState)
	m.jmxOpResultViewport = viewport.New(80, 18)
	m.threadDetailViewport = viewport.New(80, 18)
	m.statusViewport = viewport.New(80, 24)
	m.diagramViewport = viewport.New(80, 22)
	m.selectedMessages = make(map[string]bool)
	m.searchForm = NewSearchFormModel()
}

func (m *ArtemisAppModel) markConnected() {
	m.hasConnected = true
	m.connErr = nil
	if m.err != nil && !isTransientUIError(m.err) {
		m.err = nil
	}
	m.lastUpdated = time.Now()
}

func (m *ArtemisAppModel) setNotice(format string, args ...interface{}) {
	m.statusNotice = fmt.Sprintf(format, args...)
	m.err = nil
}

func (m *ArtemisAppModel) setActionErr(err error) {
	m.err = err
	m.statusNotice = ""
}

func formatUptimeMillis(ms int64) string {
	if ms <= 0 {
		return "-"
	}
	d := time.Duration(ms) * time.Millisecond
	days := int(d.Hours()) / 24
	hours := int(d.Hours()) % 24
	mins := int(d.Minutes()) % 60
	if days > 0 {
		return fmt.Sprintf("%d days, %d hours", days, hours)
	}
	if hours > 0 {
		return fmt.Sprintf("%d hours, %d mins", hours, mins)
	}
	secs := int(d.Seconds()) % 60
	if mins > 0 {
		return fmt.Sprintf("%d mins, %d secs", mins, secs)
	}
	return fmt.Sprintf("%d secs", secs)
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

func (m *ArtemisAppModel) selectedConnectionIDAtCursor() (string, bool) {
	cursor := m.connectionsTable.Cursor()
	if cursor < 0 || cursor >= len(m.displayedConnIDs) {
		return "", false
	}
	connID := strings.TrimSpace(m.displayedConnIDs[cursor])
	if connID == "" {
		return "", false
	}
	return connID, true
}

func (m *ArtemisAppModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	if keyMsg, ok := msg.(tea.KeyMsg); ok {
		if keyMsg.String() == "ctrl+c" {
			return m, tea.Quit
		}
	}

	switch msg := msg.(type) {
	case tea.MouseMsg:
		return m.handleMouse(msg)
	case tea.KeyMsg:
		return m.handleKey(msg)
	}

	if model, cmd, handled := m.handleWindowAndTickMsg(msg); handled {
		return model, cmd
	}
	if model, cmd, handled := m.handleActionResultMsg(msg); handled {
		return model, cmd
	}
	if model, cmd, handled := m.handleResourceFetchMsg(msg); handled {
		return model, cmd
	}
	if model, cmd, handled := m.handleDetailFetchMsg(msg); handled {
		return model, cmd
	}
	return m, nil
}

func (m *ArtemisAppModel) handleWindowAndTickMsg(msg tea.Msg) (tea.Model, tea.Cmd, bool) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.handleWindowSizeMsg(msg)
		return m, nil, true
	case tickMsg:
		model, cmd := m.handleTickMsg()
		return model, cmd, true
	}
	return m, nil, false
}

func (m *ArtemisAppModel) handleWindowSizeMsg(msg tea.WindowSizeMsg) {
	m.width = msg.Width
	m.height = msg.Height
	m.recalculateTableWidths()
	m.recalculateTableHeights()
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
}

func (m *ArtemisAppModel) handleTickMsg() (tea.Model, tea.Cmd) {
	nextTickCmd := m.tickRefresh()
	m.statusNotice = ""
	if isTransientUIError(m.err) {
		m.err = nil
	}
	if m.isFetching {
		return m, nextTickCmd
	}

	m.isFetching = true
	switch m.currentState {
	case artemisStateList:
		return m, m.handleTickListState(nextTickCmd)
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
	case artemisStateSessionDetail:
		return m, tea.Batch(m.fetchConsumers(), m.fetchGlobalProducers(), nextTickCmd, m.fetchBrokerStats())
	case artemisStateStatus:
		cmds := []tea.Cmd{m.fetchBrokerStatus(), m.fetchAcceptors(), m.fetchBrokerStats(), nextTickCmd}
		if m.topologyExpanded {
			cmds = append(cmds, m.fetchTopologyResources())
		}
		return m, tea.Batch(cmds...)
	case artemisStateBrokerDiagram:
		cmds := []tea.Cmd{m.fetchAddresses(), m.fetchQueues(), m.fetchBrokerStatus(), m.fetchBrokerStats(), nextTickCmd}
		if m.topologyExpanded {
			cmds = append(cmds, m.fetchTopologyResources())
		}
		return m, tea.Batch(cmds...)
	case artemisStateMessageList:
		return m, tea.Batch(m.fetchMessages(), nextTickCmd, m.fetchBrokerStats())
	case artemisStateQueueInfo:
		return m, tea.Batch(m.fetchQueueDetail(m.selectedQueue), nextTickCmd, m.fetchBrokerStats())
	default:
		m.isFetching = false
		return m, nextTickCmd
	}
}

func (m *ArtemisAppModel) handleTickListState(nextTickCmd tea.Cmd) tea.Cmd {
	switch m.activeTab {
	case TabRuntime:
		switch m.runtimeSubTab {
		case runtimeSubSysProps:
			return tea.Batch(m.fetchSystemProperties(), m.fetchJVMStats(), m.fetchBrokerStats(), nextTickCmd)
		case runtimeSubThreads:
			return tea.Batch(m.fetchThreads(), m.fetchJVMStats(), m.fetchBrokerStats(), nextTickCmd)
		default:
			return tea.Batch(m.fetchJVMStats(), m.fetchBrokerStats(), nextTickCmd)
		}
	case TabArtemisJMX:
		targetType, name, _ := m.currentArtemisJMXTarget()
		cmds := []tea.Cmd{m.fetchBrokerStats(), nextTickCmd}
		switch m.artemisJMXSubTab {
		case jmxSubOperations:
			if name != "" && len(m.queueOps) == 0 {
				cmds = append(cmds, m.fetchArtemisJMXOps())
			}
		case jmxSubChart:
			if targetType == "queue" && name != "" {
				cmds = append(cmds, m.fetchQueueDetail(name))
			}
		default:
			if targetType == "queue" && name != "" {
				cmds = append(cmds, m.fetchQueueDetail(name))
			}
			if targetType == "acceptor" {
				cmds = append(cmds, m.fetchAcceptors())
			}
			if name != "" {
				if attrCmd := m.fetchArtemisJMXAttributes(); attrCmd != nil {
					cmds = append(cmds, attrCmd)
				}
			}
		}
		return tea.Batch(cmds...)
	case TabJMX:
		cmds := []tea.Cmd{m.fetchBrokerStats(), nextTickCmd}
		switch m.brokerJMXSubTab {
		case jmxSubOperations:
			if len(m.brokerOps) == 0 {
				cmds = append(cmds, m.fetchBrokerJMXOps())
			}
		case jmxSubAttributes:
			cmds = append(cmds, m.fetchBrokerJMXAttributes())
		}
		return tea.Batch(cmds...)
	default:
		return tea.Batch(m.fetchQueues(), m.fetchTopics(), nextTickCmd, m.fetchBrokerStats())
	}
}

func (m *ArtemisAppModel) handleActionResultMsg(msg tea.Msg) (tea.Model, tea.Cmd, bool) {
	switch msg := msg.(type) {
	case error:
		m.err = msg
		m.statusNotice = ""
		if !isTransientUIError(msg) {
			m.connErr = msg
		}
		m.isFetching = false
		return m, nil, true // Crucial: Do NOT call tickRefresh() here! tickMsg already manages the tick loop.
	case topologyResourcesErrMsg:
		m.isFetching = false
		m.topologyErr = msg.err
		return m, nil, true
	case jmxOpResultMsg:
		m.isFetching = false
		if msg.err != nil {
			m.setActionErr(msg.err)
			return m, nil, true
		}
		m.err = nil
		m.jmxOpResultOpen = true
		m.jmxOpResultTitle = msg.title
		m.jmxOpResult = msg.result
		m.syncJMXOpResultViewport()
		var refreshCmds []tea.Cmd
		switch msg.targetType {
		case "acceptor":
			refreshCmds = append(refreshCmds, m.fetchAcceptors(), m.fetchArtemisJMXAttributes())
		case "address":
			refreshCmds = append(refreshCmds, m.fetchAddresses(), m.fetchArtemisJMXAttributes())
		}
		if len(refreshCmds) > 0 {
			return m, tea.Batch(refreshCmds...), true
		}
		return m, nil, true
	case snapshotSavedMsg:
		if msg.err != nil {
			m.setActionErr(fmt.Errorf("failed to save snapshot: %v", msg.err))
		} else {
			m.setNotice("snapshot saved to %s", msg.filename)
		}
		return m, nil, true
	}
	return m, nil, false
}

func (m *ArtemisAppModel) handleResourceFetchMsg(msg tea.Msg) (tea.Model, tea.Cmd, bool) {
	if m.handleBrokerStatsFetchMsg(msg) {
		return m, nil, true
	}
	switch msg := msg.(type) {
	case []domain.Queue:
		m.isFetching = false
		m.markConnected()
		m.queues = msg
		m.refreshFilteredSortedTable(artemisStateList)
		return m, nil, true
	case []domain.Topic:
		m.isFetching = false
		m.markConnected()
		m.topics = msg
		m.topicTable.SetRows(m.buildTopicRows(msg))
		if len(msg) > 0 && m.topicTable.Cursor() < 0 {
			m.topicTable.SetCursor(0)
		}
		return m, nil, true
	case []domain.Address:
		m.isFetching = false
		m.markConnected()
		m.addresses = msg
		m.refreshFilteredSortedTable(artemisStateAddresses)
		if m.activeTab == TabArtemisJMX && m.currentArtemisJMXTargetType() == "address" && m.artemisJMXAddress == "" && len(msg) > 0 {
			m.artemisJMXAddress = msg[0].Name
			return m, m.lazyLoadArtemisJMXSubTab(), true
		}
		return m, nil, true
	case connectionsWithMetaMsg:
		m.isFetching = false
		m.markConnected()
		m.connections = msg.connections
		m.connMetaKnown = msg.known
		if msg.known {
			m.connTotal = msg.total
			m.connTruncated = msg.truncated
			m.connWarning = msg.warning
		} else {
			m.connTotal = 0
			m.connTruncated = false
			m.connWarning = ""
		}
		m.refreshFilteredSortedTable(artemisStateConnections)
		return m, nil, true
	case []domain.Connection:
		m.isFetching = false
		m.markConnected()
		m.connections = msg
		m.connMetaKnown = false
		m.connTotal = 0
		m.connTruncated = false
		m.connWarning = ""
		m.refreshFilteredSortedTable(artemisStateConnections)
		return m, nil, true
	case globalConsumersMsg:
		m.applyConsumersMsg(msg)
		return m, nil, true
	case []domain.Consumer:
		m.applyConsumersMsg(msg)
		return m, nil, true
	case []domain.Producer:
		if m.currentState == artemisStateProducers || m.currentState == artemisStateSessionDetail {
			m.isFetching = false
			m.markConnected()
			m.globalProducers = msg
			m.refreshFilteredSortedTable(artemisStateProducers)
			if m.currentState == artemisStateSessionDetail {
				m.refreshSessionDetailTables()
			}
			return m, nil, true
		}
	case []domain.Session:
		if m.currentState == artemisStateSessions {
			m.isFetching = false
			m.markConnected()
			m.sessions = msg
			m.refreshFilteredSortedTable(artemisStateSessions)
			return m, nil, true
		}
	}
	return m, nil, false
}

func (m *ArtemisAppModel) applyConsumersMsg(consumers []domain.Consumer) {
	m.isFetching = false
	m.markConnected()
	m.globalConsumers = consumers
	m.refreshFilteredSortedTable(artemisStateConsumers)
	if m.currentState == artemisStateSessionDetail {
		m.refreshSessionDetailTables()
	}
}

func (m *ArtemisAppModel) handleBrokerStatsFetchMsg(msg tea.Msg) bool {
	switch msg := msg.(type) {
	case brokerInfoMsg:
		if string(msg) != "" {
			m.brokerInfo = string(msg)
			m.markConnected()
		}
		return true
	case brokerStatsMsg:
		m.isFetching = false
		m.markConnected()
		m.brokerStatsValid = true
		stats := domain.BrokerStats(msg)
		m.brokerStats = stats
		m.recordBrokerChartSample(stats)
		return true
	case jvmStatsMsg:
		m.isFetching = false
		m.markConnected()
		m.jvmStatsValid = true
		m.jvmStats = domain.JVMStats(msg)
		return true
	case artemisBrokerStatusMsg:
		m.isFetching = false
		m.markConnected()
		m.brokerStatusValid = true
		m.brokerStatus = domain.BrokerStatus(msg)
		return true
	case artemisAcceptorsMsg:
		m.isFetching = false
		m.markConnected()
		m.acceptors = []domain.Acceptor(msg)
		return true
	case topologyResourcesMsg:
		m.isFetching = false
		m.markConnected()
		m.topologyLoaded = true
		m.topologyErr = nil
		m.topologyResources = []domain.TopologyResource(msg)
		m.topologyTable.SetRows(m.buildTopologyRows(m.topologyResources))
		return true
	}
	return false
}

func (m *ArtemisAppModel) handleDetailFetchMsg(msg tea.Msg) (tea.Model, tea.Cmd, bool) {
	switch msg := msg.(type) {
	case *domain.QueueDetail:
		m.isFetching = false
		m.markConnected()
		m.selectedQueueDetail = msg
		if msg != nil {
			m.recordQueueChartSample(msg)
			m.consumersTable.SetRows(buildQueueDetailConsumerRows(msg.Consumers))
			m.queueProducersTable.SetRows(m.buildProducerRows(msg.Producers))
			syncDetailTabWithSecondary(&m.queueDetailTab, &m.consumersTable, &m.queueProducersTable, len(msg.Producers) > 0)
			m.fitArtemisDetailTableColumns()
		}
		return m, nil, true
	case artemisJMXOpsMsg:
		m.isFetching = false
		m.markConnected()
		tt, name, _ := m.currentArtemisJMXTarget()
		if msg.targetType != tt || msg.name != name {
			return m, nil, true
		}
		m.queueOps = msg.ops
		m.queueOpsTable.SetRows(m.buildJMXOpsRows(msg.ops))
		if len(msg.ops) > 0 && m.queueOpsTable.Cursor() < 0 {
			m.queueOpsTable.SetCursor(0)
		}
		return m, nil, true
	case brokerJMXOpsMsg:
		m.isFetching = false
		m.markConnected()
		m.brokerOps = msg
		m.brokerOpsTable.SetRows(m.buildJMXOpsRows(msg))
		if len(msg) > 0 && m.brokerOpsTable.Cursor() < 0 {
			m.brokerOpsTable.SetCursor(0)
		}
		return m, nil, true
	case artemisJMXAttrsMsg:
		m.isFetching = false
		m.markConnected()
		tt, name, _ := m.currentArtemisJMXTarget()
		if msg.targetType == tt && msg.name == name {
			m.artemisJMXTargetAttrs = msg.attrs
		}
		return m, nil, true
	case brokerJMXAttrsMsg:
		m.isFetching = false
		m.markConnected()
		m.brokerJMXAttrs = msg
		return m, nil, true
	case sysPropsMsg:
		m.isFetching = false
		m.markConnected()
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
		return m, nil, true
	case threadsMsg:
		m.isFetching = false
		m.markConnected()
		m.threads = msg
		m.threadsTable.SetRows(m.buildThreadRows(msg))
		if len(msg) > 0 && m.threadsTable.Cursor() < 0 {
			m.threadsTable.SetCursor(0)
		}
		return m, nil, true
	case *domain.TopicDetail:
		m.isFetching = false
		m.markConnected()
		m.selectedTopicDetail = msg
		if msg != nil {
			m.topicSubscribersTable.SetRows(m.buildTopicSubscriberRows(msg.Subscribers))
			m.topicProducersTable.SetRows(m.buildProducerRows(msg.Producers))
			syncDetailTabWithSecondary(&m.topicDetailTab, &m.topicSubscribersTable, &m.topicProducersTable, len(msg.Producers) > 0)
			m.fitArtemisDetailTableColumns()
		}
		return m, nil, true
	case []domain.Message:
		m.isFetching = false
		m.markConnected()
		m.messages = msg
		m.updateMessageTableRows()
		if m.msgFirstLoad {
			m.msgTable.SetCursor(0)
			m.msgFirstLoad = false
		}
		return m, nil, true
	}
	return m, nil, false
}

func buildQueueDetailConsumerRows(consumers []domain.Consumer) []table.Row {
	rows := make([]table.Row, len(consumers))
	for i, c := range consumers {
		pid := strings.TrimSpace(c.PID)
		if pid == "" {
			pid = "-"
		}
		remoteAddr := stripProtocol(c.RemoteAddress)
		if remoteAddr == "" {
			remoteAddr = "-"
		}
		clientID := strings.TrimSpace(c.ClientID)
		if clientID == "" {
			clientID = "-"
		}
		uptime := strings.TrimSpace(c.Uptime)
		if uptime == "" {
			uptime = "-"
		}
		rows[i] = table.Row{
			pid,
			remoteAddr,
			clientID,
			strconv.FormatInt(c.Dequeues, 10),
			uptime,
		}
	}
	return rows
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
		m.displayedConnIDs = nil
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
		addr := strings.TrimSpace(q.Address)
		if addr == "" {
			addr = "-"
		}
		rt := strings.TrimSpace(q.RoutingType)
		if rt == "" {
			rt = "-"
		}
		filter := strings.TrimSpace(q.Filter)
		if filter == "" {
			filter = "-"
		}
		maxConsStr := fmt.Sprintf("%13s", "-")
		if q.HasMaxConsumers {
			if q.MaxConsumers == -1 {
				maxConsStr = fmt.Sprintf("%13s", "Unlimited")
			} else {
				maxConsStr = fmt.Sprintf("%13d", q.MaxConsumers)
			}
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
			filter,
			fmt.Sprintf("%t", q.Durable),
			maxConsStr,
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
		dest := strings.TrimSpace(p.DestinationName)
		if dest == "" {
			dest = "-"
		}
		addr := strings.TrimSpace(p.RemoteAddress)
		if addr == "" {
			addr = "-"
		}
		user := strings.TrimSpace(p.User)
		if user == "" {
			user = "-"
		}
		connID := strings.TrimSpace(p.ConnectionID)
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
		user := strings.TrimSpace(s.User)
		if user == "" {
			user = "-"
		}
		connID := strings.TrimSpace(s.ConnectionID)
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
		persistStr := strings.TrimSpace(message.Persistence)
		if persistStr == "" {
			persistStr = "-"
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
		tsStr := "-"
		if !message.Timestamp.IsZero() {
			tsStr = message.Timestamp.Format("2006-01-02 15:04:05")
		}
		rows[i] = table.Row{
			seqNum,
			message.MessageID,
			message.CorrelationID,
			persistStr,
			strconv.Itoa(message.Priority),
			redelivStr,
			tsStr,
			"Detail",
		}
	}
	m.msgTable.SetRows(rows)
}

func (m *ArtemisAppModel) buildProducerRows(producers []domain.Producer) []table.Row {
	rows := make([]table.Row, len(producers))
	for i, p := range producers {
		remoteAddr := stripProtocol(p.RemoteAddress)
		if remoteAddr == "" {
			remoteAddr = "-"
		}
		user := strings.TrimSpace(p.User)
		if user == "" {
			user = "-"
		}
		rows[i] = table.Row{
			p.ProducerID,
			p.ClientID,
			remoteAddr,
			strconv.FormatInt(p.SentCount, 10),
			user,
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
	if m.selectedQueueDetail != nil && m.selectedQueueDetail.Name == qName && strings.TrimSpace(m.selectedQueueDetail.RoutingType) != "" {
		return strings.TrimSpace(m.selectedQueueDetail.RoutingType)
	}
	for _, q := range m.queues {
		if q.Name == qName && strings.TrimSpace(q.RoutingType) != "" {
			return strings.TrimSpace(q.RoutingType)
		}
	}
	return ""
}

func (m *ArtemisAppModel) lazyLoadArtemisJMXSubTab() tea.Cmd {
	targetType, name, _ := m.currentArtemisJMXTarget()
	switch m.artemisJMXSubTab {
	case jmxSubOperations:
		if name != "" {
			return m.fetchArtemisJMXOps()
		}
	case jmxSubChart:
		if targetType == "queue" && name != "" {
			return m.fetchQueueDetail(name)
		}
	default:
		if targetType == "queue" && name != "" {
			if attrCmd := m.fetchArtemisJMXAttributes(); attrCmd != nil {
				return tea.Batch(m.fetchQueueDetail(name), attrCmd)
			}
			return m.fetchQueueDetail(name)
		}
		if name != "" {
			return m.fetchArtemisJMXAttributes()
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
		return tea.Batch(m.fetchBrokerStats(), m.fetchBrokerJMXAttributes())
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
	added := qd.MessagesAdded
	if added == 0 && qd.EnqueueCount > 0 {
		added = qd.EnqueueCount
	}
	acked := qd.MessagesAcknowledged
	if acked == 0 && qd.DequeueCount > 0 {
		acked = qd.DequeueCount
	}
	m.queueChartHistory.MessageCount = appendChartSample(m.queueChartHistory.MessageCount, float64(qd.QueueSize))
	m.queueChartHistory.ConsumerCount = appendChartSample(m.queueChartHistory.ConsumerCount, float64(qd.ConsumerCount))
	m.queueChartHistory.MessagesAdded = appendChartSample(m.queueChartHistory.MessagesAdded, float64(added))
	m.queueChartHistory.MessagesAcknowledged = appendChartSample(m.queueChartHistory.MessagesAcknowledged, float64(acked))
	m.queueChartHistory.DeliveringCount = appendChartSample(m.queueChartHistory.DeliveringCount, float64(qd.DeliveringCount))
}

func (m *ArtemisAppModel) recordBrokerChartSample(stats domain.BrokerStats) {
	m.brokerChartHistory.TotalMessageCount = appendChartSample(m.brokerChartHistory.TotalMessageCount, float64(stats.TotalMessageCount))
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
	if errors.Is(err, domain.ErrUnsupported) {
		return true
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
		"routing type",
		"not loaded from broker",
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

func isInternalArtemisName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(lower, "$sys.") || strings.HasPrefix(lower, "activemq.")
}
