package ui

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"
)

type classicState int

const (
	classicStateList classicState = iota
	classicStateCreateQueue
	classicStateSendTo
	classicStateConfirmDelete
	classicStateMessageList
	classicStateMessageDetail
	classicStateQueueInfo
	classicStateConnections
	classicStateConfirmPurge
	classicStateSearch
	classicStateConfirmMultiDelete
	classicStateTimeDeletePopup
	classicStateMoveMessage
	classicStateTopics
	classicStateCreateTopic
	classicStateSendToTopic
	classicStateConfirmDeleteTopic
	classicStateTopicDetail
)

type (
	classicBrokerInfoMsg struct {
		info string
		err  error
	}
	classicBrokerStatsMsg struct {
		stats domain.BrokerStats
		err   error
	}
	classicJVMStatsMsg struct {
		stats domain.JVMStats
		err   error
	}
	classicFetchErrMsg struct {
		err error
	}
	classicActionErrMsg struct {
		err error
	}
	classicMsgActionDoneMsg struct {
		msgs         []domain.Message
		hasMsgs      bool
		queues       []domain.Queue
		hasQueues    bool
		notice       string
		returnToList bool
		err          error
	}
)

// ClassicAppModel is the dedicated TUI model and controller for ActiveMQ Classic.
// It preserves 100% of Classic functionality: flat single-depth command bar,
// 5/7 column queue tables, connections, consumers, usage bar toggling, and full diagnostic snapshots.
type ClassicAppModel struct {
	uc              usecase.UseCase
	env             string
	refreshInterval time.Duration
	viewStats       bool
	readOnly        bool
	browseLimit     int

	queues          []domain.Queue
	topics          []domain.Topic
	messages        []domain.Message
	selectedMessage *domain.Message

	queueTable       table.Model
	topicTable       table.Model
	msgTable         table.Model
	connectionsTable table.Model
	consumersTable   table.Model

	selectedTopicDetail   *domain.TopicDetail
	topicSubscribersTable table.Model
	topicProducersTable   table.Model
	queueProducersTable   table.Model
	topicDetailTab        int // 0: Subscribers, 1: Producers
	queueDetailTab        int // 0: Consumers, 1: Producers

	activeSubTab int // 0: Queue, 1: Topic (htop-style Main/I/O tab switching)

	width            int
	height           int
	host             string
	lastUpdated      time.Time
	hasConnected     bool
	brokerStatsValid bool
	jvmStatsValid    bool
	connErr          error
	statusNotice     string
	err              error
	brokerInfo       string
	brokerStats      domain.BrokerStats
	jvmStats         domain.JVMStats

	currentState  classicState
	popupForm     FormModel
	selectedQueue string
	confirmTarget string
	viewport      viewport.Model
	viewportReady bool
	msgFirstLoad  bool

	selectedQueueDetail *domain.QueueDetail
	connections         []domain.Connection

	defaultTTL            time.Duration
	maxBrowseWindow       int
	snapshotOutputDir     string
	snapshotPreviewLimit  int
	defaultTimeDeleteVal  string
	defaultTimeDeleteUnit string
	dangerEnv             *bool
	asciiMode             bool
	isFetching            bool
	isLoadingMore         bool
	moreExhausted         bool

	searchForm       SearchFormModel
	isFiltered       bool
	filterType       string
	filterKeyword    string
	selectedMessages map[string]bool
	confirmFocus     int
	timeDeleteVal    string
	timeDeleteUnit   string
	timeDeleteFocus  int
	previousState    classicState

	mouseZones   MouseZoneMap
	lastClick    clickTracker
	tableRegions []tableRegion
}

// NewClassicAppModel constructs a fully independent ActiveMQ Classic TUI stack.
func NewClassicAppModel(uc usecase.UseCase, interval time.Duration, host string, env string, readOnly bool, opts ...interface{}) *ClassicAppModel {
	defaultTTL := 30 * time.Second
	viewStats := false
	browseLimit := config.DefaultBrowseLimit
	rt := RuntimeOptions{}
	for _, opt := range opts {
		switch v := opt.(type) {
		case time.Duration:
			if v > 0 {
				defaultTTL = v
			}
		case bool:
			viewStats = v
		case int:
			if v > 0 {
				browseLimit = v
			}
		case RuntimeOptions:
			rt = v
		}
	}

	if rt.WarnPercent > 0 || rt.CritPercent > 0 {
		SetThresholds(rt.WarnPercent, rt.CritPercent)
	}
	asciiMode := DetectTerminalCapabilities(rt.ASCIIMode, rt.NoColor)
	maxWindow := rt.MaxBrowseWindow
	if maxWindow <= 0 {
		maxWindow = config.DefaultMaxBrowseWindow
	}
	previewLimit := rt.SnapshotPreviewLimit
	if previewLimit <= 0 {
		previewLimit = config.DefaultSnapshotPreviewLimit
	}
	tdVal, tdUnit := parseDefaultTimeDelete(rt.DefaultTimeDelete)

	m := &ClassicAppModel{
		uc:                    uc,
		refreshInterval:       interval,
		host:                  host,
		env:                   strings.ToUpper(env),
		viewStats:             viewStats,
		readOnly:              readOnly,
		browseLimit:           browseLimit,
		maxBrowseWindow:       maxWindow,
		snapshotOutputDir:     rt.SnapshotOutputDir,
		snapshotPreviewLimit:  previewLimit,
		defaultTimeDeleteVal:  tdVal,
		defaultTimeDeleteUnit: tdUnit,
		dangerEnv:             rt.DangerEnv,
		asciiMode:             asciiMode,
		currentState:          classicStateList,
		defaultTTL:            defaultTTL,
		selectedMessages:      make(map[string]bool),
		searchForm:            NewSearchFormModel(),
	}
	m.initClassicTables()
	return m
}

func (m *ClassicAppModel) initClassicTables() {
	tblStyles := DefaultTableStyles()
	newTbl := func(cols []table.Column) table.Model {
		t := table.New(table.WithColumns(cols), table.WithFocused(true))
		t.SetStyles(tblStyles)
		return t
	}

	m.queueTable = newTbl([]table.Column{
		{Title: "Name", Width: 46},
		{Title: fmt.Sprintf("%12s", "Pending"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
	})

	m.msgTable = newTbl([]table.Column{
		{Title: "SEQ", Width: 7},
		{Title: "Message ID", Width: 46},
		{Title: "Correlation ID", Width: 32},
		{Title: "Persistence", Width: 12},
		{Title: "Priority", Width: 8},
		{Title: "Redelivered", Width: 12},
		{Title: "Timestamp", Width: 20},
	})

	m.connectionsTable = newTbl([]table.Column{
		{Title: "Name", Width: 46},
		{Title: "Remote Address", Width: 32},
		{Title: "Active", Width: 10},
		{Title: "Slow", Width: 10},
	})

	m.consumersTable = newTbl([]table.Column{
		{Title: "PID", Width: 10},
		{Title: "Remote Address", Width: 22},
		{Title: "Client ID", Width: 46},
		{Title: "Dequeues", Width: 10},
		{Title: "Uptime", Width: 12},
	})

	// Topic Table (htop-style Topic tab)
	m.topicTable = newTbl([]table.Column{
		{Title: "Name", Width: 46},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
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
	if m.viewStats {
		m.resizeClassicQueueTable(110)
		m.resizeClassicTopicAndDetailTables(110)
	}
}

func (m *ClassicAppModel) Init() tea.Cmd {
	m.isFetching = true
	return tea.Batch(
		m.tickRefresh(),
		m.fetchQueues(),
		m.fetchTopics(),
		m.fetchBrokerInfo(),
		m.fetchBrokerStats(),
		m.fetchJVMStats(),
		m.fetchConnections(),
	)
}

// ----------------------------------------------------------------------------
// Classic Commands
// ----------------------------------------------------------------------------

func (m *ClassicAppModel) tickRefresh() tea.Cmd {
	return tea.Tick(m.refreshInterval, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func (m *ClassicAppModel) markPollSuccess() {
	if m.connErr != nil && m.err == m.connErr {
		m.err = nil
	}
	m.connErr = nil
	m.hasConnected = true
	m.lastUpdated = time.Now()
}

func (m *ClassicAppModel) markPollError(err error) {
	if err == nil {
		return
	}
	m.connErr = err
	m.err = err
	m.statusNotice = ""
}

func (m *ClassicAppModel) connectionStatusLabel() string {
	switch {
	case m.connErr != nil:
		return "Disconnected"
	case !m.hasConnected:
		return "Connecting"
	default:
		return "Connected"
	}
}

func (m *ClassicAppModel) hasBrokerStatsData() bool {
	if m.brokerStatsValid {
		return true
	}
	return m.brokerStats.CPUUsage != 0 ||
		m.brokerStats.MemoryPercentUsage != 0 ||
		m.brokerStats.StorePercentUsage != 0 ||
		m.brokerStats.TempPercentUsage != 0 ||
		m.brokerStats.StoreLimit != 0
}

func (m *ClassicAppModel) hasJVMStatsData() bool {
	if m.jvmStatsValid {
		return true
	}
	return m.jvmStats.HeapMemoryUsed != 0 ||
		m.jvmStats.HeapMemoryMax != 0 ||
		m.jvmStats.ThreadCount != 0 ||
		m.jvmStats.PeakThreadCount != 0 ||
		m.jvmStats.OpenFileDescriptorCount != 0 ||
		m.jvmStats.MaxFileDescriptorCount != 0
}

func parseClassicTTLInput(raw string, defaultTTL time.Duration) (time.Duration, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return defaultTTL, nil
	}
	ttlSec, err := strconv.Atoi(trimmed)
	if err != nil || ttlSec < 0 {
		return 0, fmt.Errorf("invalid TTL %q: must be a non-negative integer in seconds", trimmed)
	}
	return time.Duration(ttlSec) * time.Second, nil
}

func (m *ClassicAppModel) fetchQueues() tea.Cmd {
	return func() tea.Msg {
		q, err := m.uc.GetQueues()
		if err != nil {
			return classicFetchErrMsg{err: err}
		}
		return q
	}
}

func (m *ClassicAppModel) fetchTopics() tea.Cmd {
	return func() tea.Msg {
		t, err := m.uc.GetTopics()
		if err != nil {
			return classicFetchErrMsg{err: err}
		}
		return t
	}
}

func (m *ClassicAppModel) fetchBrokerStats() tea.Cmd {
	return func() tea.Msg {
		stats, err := m.uc.GetBrokerStats()
		if err != nil {
			return classicBrokerStatsMsg{err: err}
		}
		return classicBrokerStatsMsg{stats: stats}
	}
}

func (m *ClassicAppModel) fetchJVMStats() tea.Cmd {
	return func() tea.Msg {
		stats, err := m.uc.GetJVMStats()
		if err != nil {
			return classicJVMStatsMsg{err: err}
		}
		return classicJVMStatsMsg{stats: stats}
	}
}

func (m *ClassicAppModel) fetchBrokerInfo() tea.Cmd {
	return func() tea.Msg {
		info, err := m.uc.GetBrokerInfo()
		if err != nil {
			return classicBrokerInfoMsg{err: err}
		}
		return classicBrokerInfoMsg{info: info}
	}
}

func (m *ClassicAppModel) fetchConnections() tea.Cmd {
	return func() tea.Msg {
		c, err := m.uc.GetConnections()
		if err != nil {
			return classicFetchErrMsg{err: err}
		}
		return c
	}
}

func (m *ClassicAppModel) fetchQueueDetail(name string) tea.Cmd {
	return func() tea.Msg {
		qd, err := m.uc.GetQueueDetail(name)
		if err != nil {
			return classicFetchErrMsg{err: err}
		}
		return qd
	}
}

func (m *ClassicAppModel) fetchTopicDetail(name string) tea.Cmd {
	return func() tea.Msg {
		td, err := m.uc.GetTopicDetail(name)
		if err != nil {
			return classicFetchErrMsg{err: err}
		}
		return td
	}
}

const classicMaxBrowseWindow = config.DefaultMaxBrowseWindow

func (m *ClassicAppModel) classicMaxWindow() int {
	maxW := m.maxBrowseWindow
	if maxW <= 0 {
		maxW = classicMaxBrowseWindow
	}
	if m.browseLimit > maxW {
		maxW = m.browseLimit
	}
	return maxW
}

func buildClassicBrowseSelector(isFiltered bool, filterType, filterKeyword string) string {
	if !isFiltered || strings.TrimSpace(filterKeyword) == "" {
		return ""
	}
	target := "JMSCorrelationID"
	if filterType == SearchTypeMessageID {
		target = "JMSMessageID"
	}
	return fmt.Sprintf("%s LIKE '%%%s%%'", target, strings.ReplaceAll(filterKeyword, "'", "''"))
}

func (m *ClassicAppModel) fetchMessages() tea.Cmd {
	queueName := m.selectedQueue
	limit := m.browseLimit
	if limit <= 0 {
		limit = config.DefaultBrowseLimit
	}
	if len(m.messages) > limit {
		limit = len(m.messages)
	}
	if m.moreExhausted && len(m.messages) > 0 && len(m.messages) >= limit {
		// Probe one extra row so a newly arrived message is detected and clears moreExhausted.
		limit = len(m.messages) + 1
	}
	if maxW := m.classicMaxWindow(); limit > maxW {
		limit = maxW
	}
	selector := buildClassicBrowseSelector(m.isFiltered, m.filterType, m.filterKeyword)
	return func() tea.Msg {
		if queueName == "" {
			return nil
		}
		msgs, err := m.uc.BrowseQueueWithPagination(queueName, limit, selector)
		if err != nil {
			return classicFetchErrMsg{err: err}
		}
		return msgs
	}
}

type classicMoreMessagesMsg struct {
	queue string
	msgs  []domain.Message
	err   error
}

func (m *ClassicAppModel) fetchMoreMessages() tea.Cmd {
	queueName := m.selectedQueue
	curLen := len(m.messages)
	step := m.browseLimit
	if step <= 0 {
		step = config.DefaultBrowseLimit
	}
	maxW := m.classicMaxWindow()
	selector := buildClassicBrowseSelector(m.isFiltered, m.filterType, m.filterKeyword)
	uc := m.uc

	return func() tea.Msg {
		if queueName == "" || curLen == 0 || curLen >= maxW {
			return classicMoreMessagesMsg{queue: queueName}
		}
		limit := curLen + step
		if limit > maxW {
			limit = maxW
		}
		msgs, err := uc.BrowseQueueWithPagination(queueName, limit, selector)
		return classicMoreMessagesMsg{queue: queueName, msgs: msgs, err: err}
	}
}

func (m *ClassicAppModel) handleClassicMoreMessages(msg classicMoreMessagesMsg) {
	m.isLoadingMore = false
	if msg.queue != m.selectedQueue {
		return
	}
	if msg.err != nil {
		m.err = msg.err
		return
	}
	if len(msg.msgs) == 0 {
		m.moreExhausted = true
		return
	}
	existing := make(map[string]bool, len(m.messages))
	for _, v := range m.messages {
		if v.MessageID != "" {
			existing[v.MessageID] = true
		}
	}
	added := 0
	for _, v := range msg.msgs {
		if v.MessageID == "" || existing[v.MessageID] {
			continue
		}
		existing[v.MessageID] = true
		m.messages = append(m.messages, v)
		added++
	}
	if added > 0 {
		m.moreExhausted = false
		m.updateMessageTableRows()
	} else {
		m.moreExhausted = true
	}
}

// ----------------------------------------------------------------------------
// Classic Update Loop
// ----------------------------------------------------------------------------

func (m *ClassicAppModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.MouseMsg:
		return m.handleMouse(msg)
	case tea.WindowSizeMsg:
		return m.handleClassicWindowSize(msg)
	case tickMsg:
		return m.handleClassicTick()
	case tea.KeyMsg:
		return m.handleKey(msg)
	}
	if model, cmd, handled := m.handleClassicActionMsg(msg); handled {
		return model, cmd
	}
	if model, cmd, handled := m.handleClassicFetchMsg(msg); handled {
		return model, cmd
	}
	return m, nil
}

func (m *ClassicAppModel) handleClassicWindowSize(msg tea.WindowSizeMsg) (tea.Model, tea.Cmd) {
	m.width = msg.Width
	m.height = msg.Height
	m.recalculateTableWidths()
	m.recalculateTableHeights()
	if !m.viewportReady {
		m.viewport = viewport.New(m.width-4, m.height-14)
		m.viewportReady = true
	} else {
		m.viewport.Width = msg.Width - 4
		m.viewport.Height = msg.Height - 14
	}
	return m, nil
}

func (m *ClassicAppModel) handleClassicTick() (tea.Model, tea.Cmd) {
	nextTickCmd := m.tickRefresh()
	if m.isFetching {
		return m, nextTickCmd
	}

	m.isFetching = true
	switch m.currentState {
	case classicStateList:
		return m, tea.Batch(m.fetchQueues(), m.fetchTopics(), nextTickCmd, m.fetchBrokerStats(), m.fetchJVMStats(), m.fetchConnections())
	case classicStateTopics:
		return m, tea.Batch(m.fetchTopics(), nextTickCmd, m.fetchBrokerStats(), m.fetchJVMStats(), m.fetchConnections())
	case classicStateTopicDetail:
		if m.selectedTopicDetail != nil {
			return m, tea.Batch(m.fetchTopicDetail(m.selectedTopicDetail.Name), nextTickCmd, m.fetchBrokerStats(), m.fetchJVMStats())
		}
		m.isFetching = false
		return m, tea.Batch(nextTickCmd, m.fetchBrokerStats(), m.fetchJVMStats())
	case classicStateMessageList:
		return m, tea.Batch(m.fetchMessages(), m.fetchQueues(), nextTickCmd, m.fetchBrokerStats(), m.fetchJVMStats(), m.fetchConnections())
	case classicStateQueueInfo:
		return m, tea.Batch(m.fetchQueueDetail(m.selectedQueue), nextTickCmd, m.fetchBrokerStats(), m.fetchJVMStats(), m.fetchConnections())
	case classicStateConnections:
		return m, tea.Batch(m.fetchConnections(), nextTickCmd, m.fetchBrokerStats(), m.fetchJVMStats())
	default:
		m.isFetching = false
		return m, tea.Batch(nextTickCmd, m.fetchBrokerStats(), m.fetchJVMStats(), m.fetchConnections())
	}
}

func (m *ClassicAppModel) handleClassicActionMsg(msg tea.Msg) (tea.Model, tea.Cmd, bool) {
	switch msg := msg.(type) {
	case error:
		m.markPollError(msg)
		m.isFetching = false
		return m, nil, true // Crucial: Do NOT call tickRefresh() here! tickMsg already manages the tick loop.
	case classicFetchErrMsg:
		m.markPollError(msg.err)
		m.isFetching = false
		return m, nil, true
	case classicActionErrMsg:
		m.err = msg.err
		m.statusNotice = ""
		m.isFetching = false
		return m, nil, true
	case classicMsgActionDoneMsg:
		m.isFetching = false
		if msg.returnToList {
			m.currentState = classicStateMessageList
			m.selectedMessage = nil
		}
		if msg.hasMsgs {
			m.markPollSuccess()
			m.messages = msg.msgs
			m.updateMessageTableRows()
			if m.msgFirstLoad {
				m.msgTable.SetCursor(0)
				m.msgFirstLoad = false
			}
		}
		if msg.hasQueues {
			m.queues = msg.queues
			m.queueTable.SetRows(m.buildQueueRows(msg.queues))
		}
		if msg.err != nil {
			m.markPollError(msg.err)
		} else {
			m.err = nil
			m.statusNotice = msg.notice
		}
		return m, nil, true
	case snapshotSavedMsg:
		if msg.err != nil {
			m.err = fmt.Errorf("failed to save snapshot: %v", msg.err)
			m.statusNotice = ""
		} else {
			m.err = nil
			m.statusNotice = fmt.Sprintf("snapshot saved to %s", msg.filename)
		}
		return m, nil, true
	}
	return m, nil, false
}

func (m *ClassicAppModel) handleClassicFetchMsg(msg tea.Msg) (tea.Model, tea.Cmd, bool) {
	if handled := m.handleClassicStatsMsg(msg); handled {
		return m, nil, true
	}
	switch msg := msg.(type) {
	case []domain.Queue:
		m.isFetching = false
		m.markPollSuccess()
		m.queues = msg
		if m.width > 0 {
			m.recalculateTableWidths()
		}
		m.queueTable.SetRows(m.buildQueueRows(msg))
		return m, nil, true
	case []domain.Topic:
		m.isFetching = false
		m.markPollSuccess()
		m.topics = msg
		if m.width > 0 {
			m.recalculateTableWidths()
		}
		m.topicTable.SetRows(m.buildTopicRows(msg))
		if len(msg) > 0 && m.topicTable.Cursor() < 0 {
			m.topicTable.SetCursor(0)
		}
		return m, nil, true
	case *domain.QueueDetail:
		m.isFetching = false
		m.markPollSuccess()
		m.selectedQueueDetail = msg
		if msg != nil {
			rows := make([]table.Row, len(msg.Consumers))
			for i, c := range msg.Consumers {
				pid := strings.TrimSpace(c.PID)
				if pid == "" {
					pid = "-"
				}
				uptime := strings.TrimSpace(c.Uptime)
				if uptime == "" {
					uptime = "-"
				}
				rows[i] = table.Row{
					pid,
					stripProtocol(c.RemoteAddress),
					c.ClientID,
					strconv.FormatInt(c.Dequeues, 10),
					uptime,
				}
			}
			m.consumersTable.SetRows(rows)
			m.queueProducersTable.SetRows(m.buildProducerRows(msg.Producers))
			syncDetailTabWithSecondary(&m.queueDetailTab, &m.consumersTable, &m.queueProducersTable, len(msg.Producers) > 0)
			m.fitClassicDetailTableColumns()
		}
		return m, nil, true
	case *domain.TopicDetail:
		m.isFetching = false
		m.markPollSuccess()
		m.selectedTopicDetail = msg
		if msg != nil {
			m.topicSubscribersTable.SetRows(m.buildTopicSubscriberRows(msg.Subscribers))
			m.topicProducersTable.SetRows(m.buildProducerRows(msg.Producers))
			syncDetailTabWithSecondary(&m.topicDetailTab, &m.topicSubscribersTable, &m.topicProducersTable, len(msg.Producers) > 0)
			m.fitClassicDetailTableColumns()
		}
		return m, nil, true
	case []domain.Connection:
		m.isFetching = false
		m.markPollSuccess()
		m.connections = msg
		rows := make([]table.Row, len(msg))
		for i, c := range msg {
			activeStr := "-"
			if c.ActiveSet {
				activeStr = strconv.FormatBool(c.Active)
			}
			slowStr := "-"
			if c.SlowSet {
				slowStr = strconv.FormatBool(c.Slow)
			}
			rows[i] = table.Row{c.Name, stripProtocol(c.RemoteAddress), activeStr, slowStr}
		}
		if m.width > 0 {
			m.recalculateTableWidths()
		}
		m.connectionsTable.SetRows(rows)
		return m, nil, true
	case []domain.Message:
		m.isFetching = false
		m.markPollSuccess()
		if len(msg) > len(m.messages) {
			m.moreExhausted = false
		}
		m.messages = msg
		if m.width > 0 {
			m.recalculateTableWidths()
		}
		m.updateMessageTableRows()
		if m.msgFirstLoad {
			m.msgTable.SetCursor(0)
			m.msgFirstLoad = false
		}
		return m, nil, true
	case classicMoreMessagesMsg:
		m.handleClassicMoreMessages(msg)
		return m, nil, true
	}
	return m, nil, false
}

func (m *ClassicAppModel) handleClassicStatsMsg(msg tea.Msg) bool {
	switch msg := msg.(type) {
	case classicBrokerInfoMsg:
		if msg.err != nil {
			m.markPollError(msg.err)
			return true
		}
		m.markPollSuccess()
		if msg.info != "" {
			m.brokerInfo = msg.info
		}
		return true
	case brokerInfoMsg:
		if string(msg) != "" {
			m.brokerInfo = string(msg)
			m.markPollSuccess()
		}
		return true
	case classicBrokerStatsMsg:
		if msg.err != nil {
			m.markPollError(msg.err)
			return true
		}
		m.markPollSuccess()
		m.brokerStats = msg.stats
		m.brokerStatsValid = true
		return true
	case brokerStatsMsg:
		m.markPollSuccess()
		m.brokerStats = domain.BrokerStats(msg)
		m.brokerStatsValid = true
		return true
	case classicJVMStatsMsg:
		if msg.err != nil {
			m.markPollError(msg.err)
			return true
		}
		m.markPollSuccess()
		m.jvmStats = msg.stats
		m.jvmStatsValid = true
		return true
	case jvmStatsMsg:
		m.markPollSuccess()
		m.jvmStats = domain.JVMStats(msg)
		m.jvmStatsValid = true
		return true
	}
	return false
}

func (m *ClassicAppModel) isModalState() bool {
	switch m.currentState {
	case classicStateCreateQueue,
		classicStateSendTo,
		classicStateConfirmDelete,
		classicStateConfirmPurge,
		classicStateSearch,
		classicStateConfirmMultiDelete,
		classicStateTimeDeletePopup,
		classicStateMoveMessage,
		classicStateCreateTopic,
		classicStateSendToTopic,
		classicStateConfirmDeleteTopic:
		return true
	default:
		return false
	}
}

func (m *ClassicAppModel) handleMouse(msg tea.MouseMsg) (tea.Model, tea.Cmd) {
	if msg.Button == tea.MouseButtonWheelUp || msg.Button == tea.MouseButtonWheelDown {
		if m.isModalState() {
			return m, nil
		}
		const delta = 3
		up := msg.Button == tea.MouseButtonWheelUp
		if m.currentState == classicStateMessageDetail {
			if m.viewportReady {
				if up {
					m.viewport.ScrollUp(delta)
				} else {
					m.viewport.ScrollDown(delta)
				}
			}
			return m, nil
		}
		if tbl := m.resolveWheelTable(msg.X, msg.Y); tbl != nil {
			if up {
				tbl.MoveUp(delta)
			} else {
				tbl.MoveDown(delta)
			}
		}
		return m, nil
	}

	if msg.Button != tea.MouseButtonLeft || msg.Action != tea.MouseActionPress {
		return m, nil
	}

	if m.isModalState() {
		if id, ok := m.mouseZones.Hit(msg.X, msg.Y); ok {
			if id == "shortcut:Esc" || id == "shortcut:Esc/Tab" {
				m.lastClick.Reset()
				return m.handleKey(tea.KeyMsg{Type: tea.KeyEsc})
			}
		}
		return m, nil
	}

	if id, ok := m.mouseZones.Hit(msg.X, msg.Y); ok {
		switch {
		case id == "classicTab:0":
			m.lastClick.Reset()
			if m.currentState != classicStateList {
				m.activeSubTab = 0
				m.currentState = classicStateList
				return m, m.fetchQueues()
			}
			return m, nil
		case id == "classicTab:1":
			m.lastClick.Reset()
			if m.currentState != classicStateTopics {
				m.activeSubTab = 1
				m.currentState = classicStateTopics
				return m, m.fetchTopics()
			}
			return m, nil
		case strings.HasPrefix(id, "shortcut:"):
			key := strings.TrimPrefix(id, "shortcut:")
			if keyMsg, ok := shortcutKeyToMsg(key); ok {
				m.lastClick.Reset()
				return m.handleKey(keyMsg)
			}
			return m, nil
		}
	}

	for _, reg := range m.tableRegions {
		if !reg.Contains(msg.X, msg.Y) {
			continue
		}
		tbl := m.tableForRegionID(reg.ID)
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

func (m *ClassicAppModel) tableForRegionID(id string) *table.Model {
	switch id {
	case "queues":
		return &m.queueTable
	case "topics":
		return &m.topicTable
	case "messages":
		return &m.msgTable
	case "connections":
		return &m.connectionsTable
	case "consumers":
		return &m.consumersTable
	case "producers":
		return &m.queueProducersTable
	case "topicSubs":
		return &m.topicSubscribersTable
	case "topicProds":
		return &m.topicProducersTable
	default:
		return nil
	}
}

func (m *ClassicAppModel) resolveWheelTable(x, y int) *table.Model {
	for _, reg := range m.tableRegions {
		if reg.Contains(x, y) {
			if tbl := m.tableForRegionID(reg.ID); tbl != nil {
				return tbl
			}
		}
	}
	switch m.currentState {
	case classicStateList:
		return &m.queueTable
	case classicStateTopics:
		return &m.topicTable
	case classicStateMessageList:
		return &m.msgTable
	case classicStateConnections:
		return &m.connectionsTable
	case classicStateQueueInfo:
		if m.queueDetailTab == 0 {
			return &m.consumersTable
		}
		return &m.queueProducersTable
	case classicStateTopicDetail:
		if m.topicDetailTab == 0 {
			return &m.topicSubscribersTable
		}
		return &m.topicProducersTable
	default:
		return nil
	}
}

func (m *ClassicAppModel) focusTableRegion(id string) {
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

func (m *ClassicAppModel) recordTableRegion(id, tblView string, baseX, startY, headerOffset, frameW int) {
	dataLines := countLines(tblView) - 1
	if dataLines <= 0 {
		return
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
