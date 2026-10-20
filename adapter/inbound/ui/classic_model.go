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

// ClassicAppModel is the dedicated TUI model and controller for ActiveMQ Classic.
// It preserves 100% of Classic functionality: flat single-depth command bar,
// 5/7 column queue tables, connections, consumers, usage bar toggling, and full diagnostic snapshots.
type ClassicAppModel struct {
	uc              usecase.UseCase
	env             string
	refreshInterval time.Duration
	viewStats       bool
	readOnly        bool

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

	activeSubTab int // 0: Queue, 1: Topic (htop-style Main/I/O tab switching)

	width       int
	height      int
	host        string
	lastUpdated time.Time
	err         error
	brokerInfo  string
	brokerStats domain.BrokerStats
	jvmStats    domain.JVMStats

	currentState  classicState
	popupForm     FormModel
	selectedQueue string
	confirmTarget string
	viewport      viewport.Model
	viewportReady bool
	msgFirstLoad  bool

	selectedQueueDetail *domain.QueueDetail
	connections         []domain.Connection

	defaultTTL time.Duration
	isFetching bool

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
}

// NewClassicAppModel constructs a fully independent ActiveMQ Classic TUI stack.
func NewClassicAppModel(uc usecase.UseCase, interval time.Duration, host string, env string, readOnly bool, opts ...interface{}) *ClassicAppModel {
	defaultTTL := 30 * time.Second
	viewStats := false
	for _, opt := range opts {
		switch v := opt.(type) {
		case time.Duration:
			if v > 0 {
				defaultTTL = v
			}
		case bool:
			viewStats = v
		}
	}

	detectedProfile := lipgloss.ColorProfile()
	if detectedProfile == termenv.Ascii && os.Getenv("TERM") != "" {
		lipgloss.SetColorProfile(termenv.ANSI)
	}

	qCols := []table.Column{
		{Title: "Name", Width: 46},
		{Title: fmt.Sprintf("%12s", "Pending"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
	}
	qTable := table.New(table.WithColumns(qCols), table.WithFocused(true))

	mCols := []table.Column{
		{Title: "SEQ", Width: 7},
		{Title: "Message ID", Width: 46},
		{Title: "Correlation ID", Width: 32},
		{Title: "Persistence", Width: 12},
		{Title: "Priority", Width: 8},
		{Title: "Redelivered", Width: 12},
		{Title: "Timestamp", Width: 20},
	}
	mTable := table.New(table.WithColumns(mCols), table.WithFocused(true))

	cCols := []table.Column{
		{Title: "Name", Width: 46},
		{Title: "Remote Address", Width: 32},
		{Title: "Active", Width: 10},
		{Title: "Slow", Width: 10},
	}
	cTable := table.New(table.WithColumns(cCols), table.WithFocused(true))

	conCols := []table.Column{
		{Title: "PID", Width: 10},
		{Title: "Remote Address", Width: 22},
		{Title: "Client ID", Width: 46},
		{Title: "Dequeues", Width: 10},
		{Title: "Uptime", Width: 12},
	}
	conTable := table.New(table.WithColumns(conCols), table.WithFocused(true))

	// Topic Table (htop-style Topic tab)
	topCols := []table.Column{
		{Title: "Name", Width: 46},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
	}
	topTable := table.New(table.WithColumns(topCols), table.WithFocused(true))

	tblStyles := DefaultTableStyles()
	qTable.SetStyles(tblStyles)
	mTable.SetStyles(tblStyles)
	cTable.SetStyles(tblStyles)
	conTable.SetStyles(tblStyles)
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

	return &ClassicAppModel{
		uc:                    uc,
		refreshInterval:       interval,
		host:                  host,
		env:                   strings.ToUpper(env),
		viewStats:             viewStats,
		readOnly:              readOnly,
		lastUpdated:           time.Now(),
		queueTable:            qTable,
		topicTable:            topTable,
		msgTable:              mTable,
		connectionsTable:      cTable,
		consumersTable:        conTable,
		topicSubscribersTable: tSubTable,
		topicProducersTable:   tProdTable,
		queueProducersTable:   qProdTable,
		currentState:          classicStateList,
		defaultTTL:            defaultTTL,
		selectedMessages: make(map[string]bool),
		searchForm:       NewSearchFormModel(),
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

func (m *ClassicAppModel) fetchQueues() tea.Cmd {
	return func() tea.Msg {
		q, err := m.uc.GetQueues()
		if err != nil {
			return err
		}
		return q
	}
}

func (m *ClassicAppModel) fetchTopics() tea.Cmd {
	return func() tea.Msg {
		t, err := m.uc.GetTopics()
		if err != nil {
			return err
		}
		return t
	}
}

func (m *ClassicAppModel) fetchBrokerStats() tea.Cmd {
	return func() tea.Msg {
		stats, err := m.uc.GetBrokerStats()
		if err != nil {
			return brokerStatsMsg(domain.BrokerStats{})
		}
		return brokerStatsMsg(stats)
	}
}

func (m *ClassicAppModel) fetchJVMStats() tea.Cmd {
	return func() tea.Msg {
		stats, err := m.uc.GetJVMStats()
		if err != nil {
			return jvmStatsMsg(domain.JVMStats{})
		}
		return jvmStatsMsg(stats)
	}
}

func (m *ClassicAppModel) fetchBrokerInfo() tea.Cmd {
	return func() tea.Msg {
		info, err := m.uc.GetBrokerInfo()
		if err != nil {
			return brokerInfoMsg("")
		}
		return brokerInfoMsg(info)
	}
}

func (m *ClassicAppModel) fetchConnections() tea.Cmd {
	return func() tea.Msg {
		c, err := m.uc.GetConnections()
		if err != nil {
			return err
		}
		return c
	}
}

func (m *ClassicAppModel) fetchQueueDetail(name string) tea.Cmd {
	return func() tea.Msg {
		qd, err := m.uc.GetQueueDetail(name)
		if err != nil {
			return err
		}
		return qd
	}
}

func (m *ClassicAppModel) fetchMessages() tea.Cmd {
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

func (m *ClassicAppModel) takeFullSnapshot() tea.Cmd {
	return func() tea.Msg {
		now := time.Now()
		filename := fmt.Sprintf("snapshot_%s.txt", now.Format("20060102_150405"))
		// #nosec G304 -- filename is auto-generated locally
		f, err := os.Create(filename)
		if err != nil {
			return snapshotSavedMsg{err: err}
		}
		defer func() { _ = f.Close() }()

		doubleLine := strings.Repeat("=", 120)
		singleLine := strings.Repeat("-", 120)

		_, _ = fmt.Fprintln(f, doubleLine)
		_, _ = fmt.Fprintf(f, "ActiveMQ Diagnostic Snapshot (Generated: %s)\n", now.Format("2006-01-02 15:04:05"))
		_, _ = fmt.Fprintf(f, "Broker: %s (%s) | Status: Connected\n", m.host, m.brokerInfo)
		_, _ = fmt.Fprintf(f, "Memory: %d%% | Store: %d%% | Temp: %d%%\n",
			m.brokerStats.MemoryPercentUsage, m.brokerStats.StorePercentUsage, m.brokerStats.TempPercentUsage)
		_, _ = fmt.Fprintln(f, doubleLine)
		_, _ = fmt.Fprintln(f, "")

		_, _ = fmt.Fprintf(f, "[ 1. Queues Summary (%d total) ]\n", len(m.queues))
		_, _ = fmt.Fprintln(f, doubleLine)
		_, _ = fmt.Fprintf(f, " %-46s %12s %12s %12s %12s %15s %12s\n",
			"Name", "Pending", "Consumers", "Enqueued", "Dequeued", "Memory Usage", "Store Size")
		_, _ = fmt.Fprintln(f, singleLine)
		for _, q := range m.queues {
			_, _ = fmt.Fprintf(f, " %-46s %12d %12d %12d %12d %14d%% %12s\n",
				truncateStr(q.Name, 46), q.Pending, q.Consumers, q.Enqueued, q.Dequeued,
				q.MemoryPercentUsage, formatBytes(q.StoreMessageSize))
		}
		_, _ = fmt.Fprintln(f, singleLine)
		return snapshotSavedMsg{err: nil, filename: filename}
	}
}

// ----------------------------------------------------------------------------
// Classic Update Loop
// ----------------------------------------------------------------------------

func (m *ClassicAppModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	if keyMsg, ok := msg.(tea.KeyMsg); ok {
		if keyMsg.String() == "ctrl+c" {
			return m, tea.Quit
		}
		if m.err != nil && (strings.Contains(m.err.Error(), "read-only") || strings.Contains(m.err.Error(), "snapshot")) {
			m.err = nil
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

		if m.isFetching {
			return m, nextTickCmd
		}

		m.isFetching = true
		switch m.currentState {
		case classicStateList:
			return m, tea.Batch(m.fetchQueues(), m.fetchTopics(), nextTickCmd, m.fetchBrokerStats(), m.fetchConnections())
		case classicStateTopics:
			return m, tea.Batch(m.fetchTopics(), nextTickCmd, m.fetchBrokerStats(), m.fetchConnections())
		case classicStateTopicDetail:
			if m.selectedTopicDetail != nil {
				return m, tea.Batch(m.fetchTopicDetail(m.selectedTopicDetail.Name), nextTickCmd, m.fetchBrokerStats())
			}
			return m, nextTickCmd
		case classicStateMessageList:
			return m, tea.Batch(m.fetchMessages(), nextTickCmd, m.fetchBrokerStats(), m.fetchConnections())
		case classicStateQueueInfo:
			return m, tea.Batch(m.fetchQueueDetail(m.selectedQueue), nextTickCmd, m.fetchBrokerStats(), m.fetchConnections())
		case classicStateConnections:
			return m, tea.Batch(m.fetchConnections(), nextTickCmd, m.fetchBrokerStats())
		default:
			m.isFetching = false
			return m, tea.Batch(nextTickCmd, m.fetchBrokerStats(), m.fetchConnections())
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

	case []domain.Connection:
		m.isFetching = false
		m.err = nil
		m.lastUpdated = time.Now()
		m.connections = msg
		rows := make([]table.Row, len(msg))
		for i, c := range msg {
			rows[i] = table.Row{
				c.Name,
				stripProtocol(c.RemoteAddress),
				strconv.FormatBool(c.Active),
				strconv.FormatBool(c.Slow),
			}
		}
		m.connectionsTable.SetRows(rows)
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
		switch m.currentState {
		case classicStateList:
			return m.updateList(msg)
		case classicStateTopics:
			return m.updateTopics(msg)
		case classicStateTopicDetail:
			return m.updateTopicDetail(msg)
		case classicStateMessageList:
			return m.updateMessageList(msg)
		case classicStateMessageDetail:
			return m.updateMessageDetail(msg)
		case classicStateQueueInfo:
			return m.updateQueueInfo(msg)
		case classicStateConnections:
			return m.updateConnections(msg)
		case classicStateCreateQueue, classicStateSendTo, classicStateConfirmPurge, classicStateConfirmDelete, classicStateMoveMessage,
			classicStateCreateTopic, classicStateSendToTopic, classicStateConfirmDeleteTopic:
			return m.updatePopup(msg)
		case classicStateSearch:
			return m.updateSearch(msg)
		case classicStateConfirmMultiDelete:
			return m.updateConfirmMultiDelete(msg)
		case classicStateTimeDeletePopup:
			return m.updateTimeDeletePopup(msg)
		}
	}

	return m, nil
}

func (m *ClassicAppModel) updateList(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "tab", "t", "T":
		m.activeSubTab = 1
		m.currentState = classicStateTopics
		return m, m.fetchTopics()
	case "ctrl+c", "q":
		return m, tea.Quit
	case "r", "R":
		return m, tea.Batch(m.fetchQueues(), m.fetchTopics(), m.fetchBrokerStats())
	case "enter":
		if row := m.queueTable.SelectedRow(); row != nil {
			m.selectedQueue = row[0]
			m.currentState = classicStateMessageList
			m.msgFirstLoad = true
			m.messages = []domain.Message{}
			m.selectedMessages = make(map[string]bool)
			m.isFiltered = false
			m.filterKeyword = ""
			m.msgTable.SetRows([]table.Row{})
			return m, m.fetchMessages()
		}
	case "c", "C", "alt+c":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		m.currentState = classicStateCreateQueue
		m.popupForm = NewFormModel("Create Queue", []string{"Queue Name"})
		return m, m.popupForm.Init()
	case "s", "S", "alt+s":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		if row := m.queueTable.SelectedRow(); row != nil {
			m.selectedQueue = row[0]
			m.currentState = classicStateSendTo
			m.popupForm = NewFormModel("Send Message to "+m.selectedQueue, []string{"CorrelationID", "TTL (seconds)", "Message Body"})
			return m, m.popupForm.Init()
		}
	case "p", "P", "alt+p":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		if row := m.queueTable.SelectedRow(); row != nil {
			m.selectedQueue = row[0]
			m.previousState = classicStateList
			m.currentState = classicStateConfirmPurge
			m.popupForm = NewFormModel(fmt.Sprintf("Purge Queue: %s\nType queue name to confirm", m.selectedQueue), []string{"Queue Name"})
			return m, m.popupForm.Init()
		}
	case "d", "D", "alt+d":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		if row := m.queueTable.SelectedRow(); row != nil {
			m.confirmTarget = row[0]
			m.currentState = classicStateConfirmDelete
			m.popupForm = NewFormModel(fmt.Sprintf("Delete Queue: %s\nType queue name to confirm", m.confirmTarget), []string{"Queue Name"})
			return m, m.popupForm.Init()
		}
	case "i", "I":
		if row := m.queueTable.SelectedRow(); row != nil {
			m.selectedQueue = row[0]
			m.currentState = classicStateQueueInfo
			m.selectedQueueDetail = nil
			m.consumersTable.SetCursor(0)
			return m, m.fetchQueueDetail(m.selectedQueue)
		}
	case "u", "U":
		m.viewStats = !m.viewStats
		m.queueTable.SetRows([]table.Row{})
		m.recalculateTableWidths()
		m.queueTable.SetRows(m.buildQueueRows(m.queues))
		if m.viewStats {
			return m, tea.Batch(m.fetchBrokerStats(), m.fetchQueues())
		}
		return m, m.fetchQueues()
	case "o", "O":
		m.err = fmt.Errorf("generating full diagnostic snapshot")
		return m, m.takeFullSnapshot()
	case "n", "N":
		m.currentState = classicStateConnections
		m.connections = nil
		return m, m.fetchConnections()
	}

	var cmd tea.Cmd
	m.queueTable, cmd = m.queueTable.Update(msg)
	return m, cmd
}

func (m *ClassicAppModel) updateTopics(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "tab", "esc":
		m.activeSubTab = 0
		m.currentState = classicStateList
		return m, m.fetchQueues()
	case "enter":
		cursor := m.topicTable.Cursor()
		if cursor < 0 && len(m.topics) > 0 {
			cursor = 0
		}
		if len(m.topics) > 0 && cursor >= 0 && cursor < len(m.topics) {
			topicName := m.topics[cursor].Name
			m.currentState = classicStateTopicDetail
			m.topicDetailTab = 0
			m.selectedTopicDetail = nil
			return m, m.fetchTopicDetail(topicName)
		}
	case "k", "K":
		cursor := m.topicTable.Cursor()
		if cursor < 0 && len(m.topics) > 0 {
			cursor = 0
		}
		if len(m.topics) > 0 && cursor >= 0 && cursor < len(m.topics) {
			topicName := m.topics[cursor].Name
			m.currentState = classicStateTopicDetail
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
			m.currentState = classicStateTopicDetail
			m.topicDetailTab = 1
			m.selectedTopicDetail = nil
			return m, m.fetchTopicDetail(topicName)
		}
	case "c", "C", "alt+c":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		m.currentState = classicStateCreateTopic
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
		m.currentState = classicStateSendToTopic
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
		m.currentState = classicStateConfirmDeleteTopic
		m.popupForm = NewFormModel(fmt.Sprintf("Delete Topic: %s\nType topic name to confirm", m.confirmTarget), []string{"Topic Name"})
		return m, m.popupForm.Init()
	case "r", "R":
		return m, tea.Batch(m.fetchTopics(), m.fetchBrokerStats())
	case "o", "O":
		m.err = fmt.Errorf("generating full diagnostic snapshot")
		return m, m.takeFullSnapshot()
	case "n", "N":
		m.currentState = classicStateConnections
		m.connections = nil
		return m, m.fetchConnections()
	}

	var cmd tea.Cmd
	m.topicTable, cmd = m.topicTable.Update(msg)
	return m, cmd
}

func (m *ClassicAppModel) updateTopicDetail(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		m.currentState = classicStateTopics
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
	}

	var cmd tea.Cmd
	if m.topicDetailTab == 0 {
		m.topicSubscribersTable, cmd = m.topicSubscribersTable.Update(msg)
	} else {
		m.topicProducersTable, cmd = m.topicProducersTable.Update(msg)
	}
	return m, cmd
}

func (m *ClassicAppModel) fetchTopicDetail(name string) tea.Cmd {
	return func() tea.Msg {
		td, err := m.uc.GetTopicDetail(name)
		if err != nil {
			return err
		}
		return td
	}
}

func (m *ClassicAppModel) updateMessageList(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		if m.isFiltered {
			m.isFiltered = false
			m.filterKeyword = ""
			m.updateMessageTableRows()
			return m, m.fetchMessages()
		}
		m.currentState = classicStateList
		m.selectedQueue = ""
		m.selectedMessages = make(map[string]bool)
		return m, m.fetchQueues()
	case "r", "R":
		return m, m.fetchMessages()
	case "f3", "ctrl+f", "/":
		m.currentState = classicStateSearch
		m.searchForm = NewSearchFormModel()
		return m, m.searchForm.Init()
	case " ":
		filtered := m.getFilteredMessages()
		cursor := m.msgTable.Cursor()
		if cursor >= 0 && cursor < len(filtered) {
			msgID := filtered[cursor].MessageID
			if m.selectedMessages == nil {
				m.selectedMessages = make(map[string]bool)
			}
			m.selectedMessages[msgID] = !m.selectedMessages[msgID]
			m.msgTable.MoveDown(1)
			m.updateMessageTableRows()
			return m, nil
		}
	case "enter":
		if row := m.msgTable.SelectedRow(); row != nil {
			filtered := m.getFilteredMessages()
			cursor := m.msgTable.Cursor()
			if cursor >= 0 && cursor < len(filtered) {
				copiedMsg := filtered[cursor]
				if m.uc != nil {
					fullBody, err := m.uc.GetFullMessageBody(m.selectedQueue, copiedMsg.MessageID)
					if err == nil && fullBody != "" {
						copiedMsg.Body = fullBody
					}
				}
				m.selectedMessage = &copiedMsg
				m.currentState = classicStateMessageDetail
				if m.viewportReady {
					m.viewport.SetContent(copiedMsg.Body)
					m.viewport.GotoTop()
				}
				return m, nil
			}
		}
	case "d":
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
			m.confirmFocus = 1
			m.currentState = classicStateConfirmMultiDelete
			return m, nil
		}
		filtered := m.getFilteredMessages()
		cursor := m.msgTable.Cursor()
		if cursor >= 0 && cursor < len(filtered) {
			msgID := filtered[cursor].MessageID
			return m, func() tea.Msg {
				err := m.uc.DeleteMessage(m.selectedQueue, msgID)
				if err != nil {
					return err
				}
				return m.fetchMessages()()
			}
		}
	case "p", "P", "alt+p":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		m.timeDeleteVal = "3"
		m.timeDeleteUnit = "d"
		m.timeDeleteFocus = 0
		m.currentState = classicStateTimeDeletePopup
		return m, nil
	case "D", "alt+d":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		m.previousState = classicStateMessageList
		m.currentState = classicStateConfirmPurge
		m.popupForm = NewFormModel(fmt.Sprintf("Purge Queue: %s\nType queue name to confirm", m.selectedQueue), []string{"Queue Name"})
		return m, m.popupForm.Init()
	}
	var cmd tea.Cmd
	m.msgTable, cmd = m.msgTable.Update(msg)
	return m, cmd
}

func (m *ClassicAppModel) updateMessageDetail(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		m.currentState = classicStateMessageList
		return m, nil
	case "c", "C":
		if m.selectedMessage != nil {
			_ = clipboard.WriteAll(m.selectedMessage.Body)
			m.err = fmt.Errorf("payload copied to clipboard")
		}
		return m, nil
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
				m.currentState = classicStateMessageList
				m.selectedMessage = nil
				return m.fetchMessages()()
			}
		}
	case "m", "M", "alt+m":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		if m.selectedMessage != nil {
			m.currentState = classicStateMoveMessage
			m.popupForm = NewFormModel("Move Message", []string{"Destination Queue Name"})
			return m, m.popupForm.Init()
		}
	case "r", "R", "alt+r":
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
				m.currentState = classicStateMessageList
				m.selectedMessage = nil
				return m.fetchMessages()()
			}
		}
	}
	var cmd tea.Cmd
	m.viewport, cmd = m.viewport.Update(msg)
	return m, cmd
}

func (m *ClassicAppModel) updateQueueInfo(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		m.currentState = classicStateList
		return m, nil
	case "r", "R":
		return m, m.fetchQueueDetail(m.selectedQueue)
	}
	var cmd tea.Cmd
	m.consumersTable, cmd = m.consumersTable.Update(msg)
	return m, cmd
}

func (m *ClassicAppModel) updateConnections(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "esc":
		m.currentState = classicStateList
		m.connections = nil
		return m, nil
	case "r", "R":
		return m, m.fetchConnections()
	}
	var cmd tea.Cmd
	m.connectionsTable, cmd = m.connectionsTable.Update(msg)
	return m, cmd
}

func (m *ClassicAppModel) updatePopup(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	var event string
	m.popupForm, cmd, event = m.popupForm.Update(msg)

	switch event {
	case SubmitOptCancel:
		if m.currentState == classicStateCreateTopic || m.currentState == classicStateSendToTopic || m.currentState == classicStateConfirmDeleteTopic {
			m.currentState = classicStateTopics
			return m, nil
		}
		if m.currentState == classicStateMoveMessage {
			m.currentState = classicStateMessageDetail
			return m, nil
		}
		if m.previousState == classicStateMessageList {
			m.currentState = classicStateMessageList
			return m, nil
		}
		m.currentState = classicStateList
		return m, nil
	case SubmitOptOk:
		vals := m.popupForm.GetValues()
		switch m.currentState {
		case classicStateCreateQueue:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
				err := m.uc.CreateQueue(strings.TrimSpace(vals[0]))
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("queue '%s' created successfully", vals[0])
				}
			}
		case classicStateConfirmPurge:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.selectedQueue {
				err := m.uc.PurgeQueue(m.selectedQueue)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("queue '%s' purged successfully", m.selectedQueue)
				}
			}
			if m.previousState == classicStateMessageList {
				m.currentState = classicStateMessageList
				return m, m.fetchMessages()
			}
			m.currentState = classicStateList
			return m, m.fetchQueues()
		case classicStateConfirmDelete:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.confirmTarget {
				err := m.uc.DeleteQueue(m.confirmTarget)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("queue '%s' deleted successfully", m.confirmTarget)
				}
			}
		case classicStateSendTo:
			if len(vals) >= 3 {
				corrID := vals[0]
				ttl := m.defaultTTL
				if vals[1] != "" {
					if ttlSec, err := strconv.Atoi(vals[1]); err == nil && ttlSec >= 0 {
						ttl = time.Duration(ttlSec) * time.Second
					}
				}
				body := vals[2]
				err := m.uc.SendToQueue(m.selectedQueue, corrID, ttl, body)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("message sent to '%s'", m.selectedQueue)
				}
			}
		case classicStateMoveMessage:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" && m.selectedMessage != nil {
				destQueue := strings.TrimSpace(vals[0])
				msgID := m.selectedMessage.MessageID
				err := m.uc.MoveMessage(m.selectedQueue, msgID, destQueue)
				if err != nil {
					m.err = err
					m.currentState = classicStateMessageDetail
					return m, nil
				}
				m.err = fmt.Errorf("message '%s' moved to '%s'", msgID, destQueue)
				m.currentState = classicStateMessageList
				m.selectedMessage = nil
				return m, m.fetchMessages()
			}
			m.currentState = classicStateMessageDetail
			return m, nil
		case classicStateCreateTopic:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
				topicName := strings.TrimSpace(vals[0])
				err := m.uc.CreateTopic(topicName)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("topic '%s' created successfully", topicName)
				}
			}
			m.currentState = classicStateTopics
			return m, m.fetchTopics()
		case classicStateConfirmDeleteTopic:
			if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.confirmTarget {
				err := m.uc.DeleteTopic(m.confirmTarget)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("topic '%s' deleted successfully", m.confirmTarget)
				}
			}
			m.currentState = classicStateTopics
			return m, m.fetchTopics()
		case classicStateSendToTopic:
			if len(vals) >= 3 {
				corrID := vals[0]
				ttl := m.defaultTTL
				if vals[1] != "" {
					if ttlSec, err := strconv.Atoi(vals[1]); err == nil && ttlSec >= 0 {
						ttl = time.Duration(ttlSec) * time.Second
					}
				}
				body := vals[2]
				selectedTopic := ""
				cursor := m.topicTable.Cursor()
				if cursor < 0 && len(m.topics) > 0 {
					cursor = 0
				}
				if len(m.topics) > 0 && cursor >= 0 && cursor < len(m.topics) {
					selectedTopic = m.topics[cursor].Name
				}
				err := m.uc.SendToTopic(selectedTopic, corrID, ttl, body)
				if err != nil {
					m.err = err
				} else {
					m.err = fmt.Errorf("message sent to topic '%s'", selectedTopic)
				}
			}
			m.currentState = classicStateTopics
			return m, m.fetchTopics()
		}
		m.currentState = classicStateList
		return m, m.fetchQueues()
	}
	return m, cmd
}

func (m *ClassicAppModel) updateSearch(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	var event string
	m.searchForm, _, event = m.searchForm.Update(msg)

	switch event {
	case SubmitOptCancel:
		m.currentState = classicStateMessageList
		return m, nil
	case SubmitOptOk:
		t, k := m.searchForm.GetValues()
		m.filterType = t
		m.filterKeyword = k
		m.isFiltered = (strings.TrimSpace(k) != "")
		m.currentState = classicStateMessageList
		m.updateMessageTableRows()
		m.msgTable.GotoTop()
		return m, nil
	}
	return m, nil
}

func (m *ClassicAppModel) updateConfirmMultiDelete(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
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
			m.currentState = classicStateMessageList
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
		m.currentState = classicStateMessageList
		return m, nil
	case "esc", "n", "N", "q", "ctrl+c":
		m.currentState = classicStateMessageList
		return m, nil
	case "y", "Y":
		m.confirmFocus = 0
		return m.updateConfirmMultiDelete(tea.KeyMsg{Type: tea.KeyEnter})
	}
	return m, nil
}

func (m *ClassicAppModel) updateTimeDeletePopup(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc":
		m.currentState = classicStateMessageList
		return m, nil
	case "enter":
		switch m.timeDeleteFocus {
		case 1:
			timeStr := m.timeDeleteVal + m.timeDeleteUnit
			err := m.uc.DeleteMessagesByTime(m.selectedQueue, timeStr)
			if err != nil {
				m.err = err
				m.currentState = classicStateMessageList
				return m, nil
			}
			m.err = nil
			m.currentState = classicStateMessageList
			return m, m.fetchMessages()
		case 2:
			m.currentState = classicStateMessageList
			return m, nil
		default:
			m.timeDeleteFocus = 1
		}
	case "tab", "right":
		switch m.timeDeleteFocus {
		case 0:
			m.timeDeleteFocus = 1
		case 1:
			m.timeDeleteFocus = 2
		default:
			m.timeDeleteFocus = 0
		}
	case "shift+tab", "left":
		switch m.timeDeleteFocus {
		case 0:
			m.timeDeleteFocus = 2
		case 1:
			m.timeDeleteFocus = 0
		default:
			m.timeDeleteFocus = 1
		}
	case "up":
		m.timeDeleteFocus = 0
	case "down":
		if m.timeDeleteFocus == 0 {
			m.timeDeleteFocus = 1
		}
	case "m", "M":
		if m.timeDeleteFocus == 0 {
			m.timeDeleteUnit = "m"
		}
	case "h", "H":
		if m.timeDeleteFocus == 0 {
			m.timeDeleteUnit = "h"
		}
	case "d", "D":
		if m.timeDeleteFocus == 0 {
			m.timeDeleteUnit = "d"
		}
	case "0", "1", "2", "3", "4", "5", "6", "7", "8", "9":
		if m.timeDeleteFocus == 0 && len(m.timeDeleteVal) < 5 {
			if m.timeDeleteVal == "0" {
				m.timeDeleteVal = msg.String()
			} else {
				m.timeDeleteVal += msg.String()
			}
		}
	case "backspace", "delete":
		if m.timeDeleteFocus == 0 && len(m.timeDeleteVal) > 0 {
			m.timeDeleteVal = m.timeDeleteVal[:len(m.timeDeleteVal)-1]
		}
	}
	return m, nil
}

func (m *ClassicAppModel) getFilteredMessages() []domain.Message {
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

func (m *ClassicAppModel) updateMessageTableRows() {
	filtered := m.getFilteredMessages()
	rows := make([]table.Row, len(filtered))
	for i, message := range filtered {
		persistStr := message.Persistence
		if persistStr == "" {
			persistStr = "Persistent"
		}
		seqStr := strconv.Itoa(i + 1)
		if m.selectedMessages[message.MessageID] {
			seqStr = "v " + seqStr
		} else {
			seqStr = "  " + seqStr
		}
		rows[i] = table.Row{
			seqStr,
			message.MessageID,
			message.CorrelationID,
			persistStr,
			strconv.Itoa(message.Priority),
			strconv.FormatBool(message.Redelivered),
			message.Timestamp.Format("2006-01-02 15:04:05"),
		}
	}
	m.msgTable.SetRows(rows)
}

// ----------------------------------------------------------------------------
// Classic View Rendering
// ----------------------------------------------------------------------------

func (m *ClassicAppModel) View() string {
	contentW := m.width - 6
	if contentW < 20 {
		contentW = 20
	}

	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")
	y := lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render
	g := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render
	cyanStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Info).Render

	// Top usage
	var statsLines []string
	if m.viewStats {
		storeStr := fmt.Sprintf("Store %d%%", m.brokerStats.StorePercentUsage)
		if m.brokerStats.StoreLimit > 0 {
			storeStr = fmt.Sprintf("Store %d%% (%s)", m.brokerStats.StorePercentUsage, formatBytes(m.brokerStats.StoreLimit))
		}
		sysUsageLine := fmt.Sprintf("%s%s%s%s%s%s%s",
			cyanStyle(fmt.Sprintf("System Usage: CPU %.1f%%", m.brokerStats.CPUUsage)),
			dimPipe,
			cyanStyle(fmt.Sprintf("Memory %d%%", m.brokerStats.MemoryPercentUsage)),
			dimPipe,
			cyanStyle(storeStr),
			dimPipe,
			cyanStyle(fmt.Sprintf("Temp %d%%", m.brokerStats.TempPercentUsage)),
		)

		heapStr, threadStr, fdStr := FormatJVMStats(m.jvmStats)
		jvmLine := cyanStyle(fmt.Sprintf("JVM Runtime: %s%s%s%s%s", heapStr, dimPipe, threadStr, dimPipe, fdStr))
		statsLines = append(statsLines, sysUsageLine, jvmLine)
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

	var headerLeft string
	var subHeader string
	switch m.currentState {
	case classicStateList:
		headerLeft = lipgloss.NewStyle().MarginLeft(2).Render(RenderHtopTabs([]string{"Queue", "Topic"}, 0))
		commands := fmt.Sprintf("Command: [%s]reate%s[%s]end to%s[%s]urge%s[%s]elete%s<%s> Browse%s<%s>nfo%sCo<%s>nections%s<%s>sage%s<%s> Snapshot(Full)",
			y("C"), dimPipe, y("S"), dimPipe, y("P"), dimPipe, y("D"), dimPipe,
			y("Enter"), dimPipe, y("I"), dimPipe, y("n"), dimPipe, y("U"), dimPipe, y("o"))
		subHeader = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	case classicStateTopics:
		headerLeft = lipgloss.NewStyle().MarginLeft(2).Render(RenderHtopTabs([]string{"Queue", "Topic"}, 1))
		commands := fmt.Sprintf("Command: [%s] View Sub/Prod | [%s]reate | [%s]end to | [%s]elete | <%s> Back to Queues | <%s>efresh | Co<%s>nections | <%s> Snapshot(Full)",
			y("Enter"), y("C"), y("S"), y("D"), y("Esc/Tab"), y("R"), y("n"), y("o"))
		subHeader = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	case classicStateTopicDetail:
		topicName := ""
		if m.selectedTopicDetail != nil {
			topicName = m.selectedTopicDetail.Name
		}
		headerLeft = lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Topic Details: %s", topicName),
		)
		commands := fmt.Sprintf("Command: <%s> Back to Topics | <%s> Switch Sub/Prod | <%s>efresh",
			y("Esc"), y("Tab"), y("R"))
		subHeader = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	case classicStateMessageList:
		pending := int64(0)
		for _, q := range m.queues {
			if q.Name == m.selectedQueue {
				pending = q.Pending
				break
			}
		}
		filterInfo := ""
		if m.isFiltered && m.filterKeyword != "" {
			filterInfo = lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render(
				fmt.Sprintf(" [Filter: %s (%s)]", m.filterKeyword, m.filterType),
			)
		}
		headerLeft = lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Browsing: %s (%d/%d)%s", m.selectedQueue, len(m.getFilteredMessages()), pending, filterInfo),
		)
		commands := fmt.Sprintf("Command: <%s> Back | <%s> Detail | [%s] Delete | [%s] Purge | [%s]ime Delete | [%s]earch | <%s> Select",
			y("Esc"), y("Enter"), y("d"), y("D"), y("P"), y("/"), y("Space"))
		subHeader = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	case classicStateMessageDetail:
		headerLeft = lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Browsing: %s", m.selectedQueue),
		)
		commands := fmt.Sprintf("Command: <%s> Back | [%s]opy | [%s] Delete | [%s] Move | [%s] Retry",
			y("Esc"), y("C"), y("d"), y("m"), y("r"))
		subHeader = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	case classicStateQueueInfo:
		headerLeft = lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Queue Info: %s", m.selectedQueue),
		)
		commands := fmt.Sprintf("Command: <%s> Back | <%s>efresh",
			y("Esc"), y("R"))
		subHeader = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	case classicStateConnections:
		headerLeft = lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Connections: %d", len(m.connections)),
		)
		commands := fmt.Sprintf("Command: <%s> Back | <%s>efresh",
			y("Esc"), y("R"))
		subHeader = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	default:
		headerLeft = lipgloss.NewStyle().MarginLeft(2).Render(RenderHtopTabs([]string{"Queue", "Topic"}, 0))
	}

	headerSpace := m.width - lipgloss.Width(headerLeft) - lipgloss.Width(logoText) - 2
	if headerSpace < 0 {
		headerSpace = 0
	}
	topHeader := "\n" + lipgloss.JoinHorizontal(lipgloss.Top, headerLeft, strings.Repeat(" ", headerSpace), logoText)

	var body string
	switch m.currentState {
	case classicStateList:
		body = lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.queueTable.View())
	case classicStateTopics:
		body = lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.topicTable.View())
	case classicStateTopicDetail:
		body = lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.renderTopicDetail(contentW))
	case classicStateMessageList:
		body = lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.msgTable.View())
	case classicStateMessageDetail:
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
			body = lipgloss.NewStyle().MarginLeft(2).Padding(1, 2).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(m.viewport.View())
		}
	case classicStateQueueInfo:
		body = lipgloss.NewStyle().MarginLeft(2).Padding(0, 1).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(m.renderQueueInfo(contentW))
	case classicStateConnections:
		body = lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.connectionsTable.View())
	case classicStateCreateQueue, classicStateSendTo, classicStateConfirmPurge, classicStateConfirmDelete, classicStateMoveMessage,
		classicStateCreateTopic, classicStateSendToTopic, classicStateConfirmDeleteTopic:
		body = lipgloss.NewStyle().MarginLeft(2).Render(m.popupForm.View())
	case classicStateSearch:
		body = lipgloss.NewStyle().MarginLeft(2).Render(m.searchForm.View())
	case classicStateConfirmMultiDelete:
		body = lipgloss.NewStyle().MarginLeft(2).Render(m.renderConfirmMultiDelete())
	case classicStateTimeDeletePopup:
		body = lipgloss.NewStyle().MarginLeft(2).Render(m.viewTimeDeletePopup())
	}

	timeStr := m.lastUpdated.Format("2006-01-02 15:04:05")
	lastUpdatedText := g(fmt.Sprintf("Last Updated: %s", timeStr))
	versionStr := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(fmt.Sprintf("amqcli (%s)", config.Version))

	leftBottomBlock := fmt.Sprintf("%s%s", y("q"), g(" : Quit"))
	var rightParts []string
	if connPart != "" {
		rightParts = append(rightParts, connPart)
	}
	rightParts = append(rightParts, lastUpdatedText, versionStr)
	rightBottomBlock := strings.Join(rightParts, dimPipe)

	spaceW := contentW - lipgloss.Width(leftBottomBlock) - lipgloss.Width(rightBottomBlock)
	if spaceW < 0 {
		spaceW = 0
	}

	bottomLine := lipgloss.JoinHorizontal(lipgloss.Top, leftBottomBlock, strings.Repeat(" ", spaceW), rightBottomBlock)

	var footerLines []string
	for _, sl := range statsLines {
		pad := contentW - lipgloss.Width(sl)
		if pad < 0 {
			pad = 0
		}
		footerLines = append(footerLines, strings.Repeat(" ", pad)+sl)
	}
	footerLines = append(footerLines, bottomLine)

	footerOk := lipgloss.NewStyle().MarginLeft(2).Render(strings.Join(footerLines, "\n"))
	if m.err != nil {
		var notice string
		if strings.Contains(m.err.Error(), "snapshot") {
			notice = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Success).Render(fmt.Sprintf("✔ %v", m.err))
		} else {
			notice = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Error).Render(fmt.Sprintf("⚠ %v", m.err))
		}
		footerOk = lipgloss.JoinVertical(lipgloss.Left, footerOk, notice)
	}

	return lipgloss.JoinVertical(lipgloss.Left, topHeader, subHeader, body, footerOk)
}

func (m *ClassicAppModel) renderConfirmMultiDelete() string {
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

func (m *ClassicAppModel) viewTimeDeletePopup() string {
	border := lipgloss.NewStyle().
		Border(lipgloss.NormalBorder()).
		BorderForeground(AppTheme.Secondary).
		Padding(1, 2)

	title := lipgloss.NewStyle().Foreground(AppTheme.Primary).Bold(true).Render("Delete By Time")
	desc := lipgloss.NewStyle().Foreground(AppTheme.Text).Render("Delete messages older than:")

	valColor := AppTheme.Background
	if m.timeDeleteFocus != 0 {
		valColor = AppTheme.MutedText
	}
	valStr := lipgloss.NewStyle().Foreground(valColor).Render(m.timeDeleteVal)
	if m.timeDeleteVal == "" {
		valStr = "_"
	}

	unitStr := "days"
	mStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	hStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	dStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	activeStyle := lipgloss.NewStyle().Foreground(AppTheme.Background).Bold(true)

	switch m.timeDeleteUnit {
	case "m":
		unitStr = "minutes"
		mStyle = activeStyle
	case "h":
		unitStr = "hours"
		hStyle = activeStyle
	default:
		dStyle = activeStyle
	}

	units := fmt.Sprintf("%s / %s / %s",
		mStyle.Render("(m)inutes"),
		hStyle.Render("(h)ours"),
		dStyle.Render("(d)ays"),
	)

	bracketLeft := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("[ ")
	bracketRight := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" ]")
	if m.timeDeleteFocus == 0 {
		bracketLeft = lipgloss.NewStyle().Foreground(AppTheme.Background).Render("[ ")
		bracketRight = lipgloss.NewStyle().Foreground(AppTheme.Background).Render(" ]")
	}

	inputLine := fmt.Sprintf("%s%s%s %s", bracketLeft, valStr, bracketRight, units)
	selectionInfo := lipgloss.NewStyle().Foreground(AppTheme.Warning).Render(fmt.Sprintf("Current selection: %s %s", m.timeDeleteVal, unitStr))
	if m.timeDeleteVal == "" {
		selectionInfo = lipgloss.NewStyle().Foreground(AppTheme.Warning).Render("Current selection: (invalid)")
	}

	btnStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Padding(0, 1)
	focusedBtnStyle := lipgloss.NewStyle().Foreground(AppTheme.Background).Background(AppTheme.Secondary).Bold(true).Padding(0, 1)

	delStyle := btnStyle
	canStyle := btnStyle
	switch m.timeDeleteFocus {
	case 1:
		delStyle = focusedBtnStyle
	case 2:
		canStyle = focusedBtnStyle
	}

	footer := lipgloss.JoinHorizontal(lipgloss.Center, delStyle.Render("[  OK  ]"), "      ", canStyle.Render("[ Cancel ]"))
	content := lipgloss.JoinVertical(
		lipgloss.Center,
		title,
		"---------------------------------------",
		"",
		lipgloss.NewStyle().Align(lipgloss.Left).Render(desc),
		"",
		lipgloss.NewStyle().Align(lipgloss.Left).Render(inputLine),
		"",
		lipgloss.NewStyle().Align(lipgloss.Left).Render(selectionInfo),
		"",
		footer,
	)
	return border.Render(content)
}

func (m *ClassicAppModel) renderQueueInfo(contentW int) string {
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
	fmt.Fprintf(&b, "%s  %s %-20s    %s %.2f ms\n\n", indent, lbl(" Total Dequeued "), formatWithCommas(qd.DequeueCount), lbl(" Avg Blocked Time "), qd.AverageBlockedTime)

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
		prodTableStr = fmt.Sprintf("\n%s  No active producers.\n", indent)
	} else {
		prodTableStr = m.queueProducersTable.View()
	}

	return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr, prodHeader, prodTableStr)
}

func (m *ClassicAppModel) renderTopicDetail(contentW int) string {
	if m.selectedTopicDetail == nil {
		return lipgloss.NewStyle().MarginLeft(2).Render("Loading topic details...")
	}
	td := m.selectedTopicDetail
	var b strings.Builder
	indent := "  "
	lbl := func(s string) string {
		labelStyle := lipgloss.NewStyle().Background(lipgloss.Color("238")).Foreground(lipgloss.Color("255")).Bold(true)
		padded := s
		for len(padded) < 18 {
			padded += " "
		}
		return labelStyle.Render("[" + padded + "]")
	}
	b.WriteString("\n" + indent + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Topic Statistics: "+td.Name+" ] ") + "\n")
	fmt.Fprintf(&b, "%s  %s %-20d    %s %s\n", indent, lbl(" Consumer Count "), td.ConsumerCount, lbl(" Total Enqueued "), formatWithCommas(td.EnqueueCount))
	fmt.Fprintf(&b, "%s  %s %-20s    %s %s\n\n", indent, lbl(" Destination "), "topic://"+td.Name, lbl(" Total Dequeued "), formatWithCommas(td.DequeueCount))

	subCount := len(td.Subscribers)
	prodCount := len(td.Producers)
	subTabTitle := fmt.Sprintf("Active Subscribers (%d)", subCount)
	prodTabTitle := fmt.Sprintf("Active Producers (%d)", prodCount)

	tabBar := RenderHtopTabs([]string{subTabTitle, prodTabTitle}, m.topicDetailTab)
	b.WriteString(indent + tabBar + "\n\n")

	var tableStr string
	if m.topicDetailTab == 0 {
		if subCount == 0 {
			tableStr = fmt.Sprintf("%s  No active subscribers for this topic.\n", indent)
		} else {
			tableStr = m.topicSubscribersTable.View()
		}
	} else {
		if prodCount == 0 {
			tableStr = fmt.Sprintf("%s  No active producers for this topic.\n", indent)
		} else {
			tableStr = m.topicProducersTable.View()
		}
	}

	helpBar := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(fmt.Sprintf("%s<Tab/1/2> Switch View | <R>efresh | <Esc> Back to Topics", indent))
	return lipgloss.JoinVertical(lipgloss.Left, b.String(), tableStr, "\n", helpBar)
}

func (m *ClassicAppModel) buildProducerRows(producers []domain.Producer) []table.Row {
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

func (m *ClassicAppModel) buildTopicSubscriberRows(subs []domain.Consumer) []table.Row {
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

func (m *ClassicAppModel) buildQueueRows(queues []domain.Queue) []table.Row {
	rows := make([]table.Row, len(queues))
	termEnv := strings.ToLower(os.Getenv("TERM"))
	langEnv := strings.ToLower(os.Getenv("LANG"))
	isASCII := (lipgloss.ColorProfile() == termenv.Ascii) ||
		strings.Contains(termEnv, "vt") ||
		strings.Contains(termEnv, "aix") ||
		(langEnv != "" && !strings.Contains(langEnv, "utf-8") && !strings.Contains(langEnv, "utf8"))

	for i, q := range queues {
		row := table.Row{
			q.Name,
			fmt.Sprintf("%12d", q.Pending),
			fmt.Sprintf("%12d", q.Consumers),
			fmt.Sprintf("%12d", q.Enqueued),
			fmt.Sprintf("%12d", q.Dequeued),
		}
		if m.viewStats {
			diskStr := "  -"
			if q.StoreMessageSize > 0 {
				diskStr = fmt.Sprintf("[ %s ]", formatBytes(q.StoreMessageSize))
			}
			memBar := makeUsageBar(float64(q.MemoryPercentUsage), q.MemoryUsageBytes, isASCII)
			row = append(row, memBar, diskStr)
		}
		rows[i] = row
	}
	return rows
}

func (m *ClassicAppModel) buildTopicRows(topics []domain.Topic) []table.Row {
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

func (m *ClassicAppModel) recalculateTableWidths() {
	if m.width <= 0 {
		return
	}
	innerUsableWidth := m.width - 10
	if innerUsableWidth < 40 {
		innerUsableWidth = 40
	}

	if !m.viewStats {
		qNameW := innerUsableWidth - 58 - 2
		if qNameW > 46 {
			qNameW = 46
		}
		if qNameW < 10 {
			qNameW = 10
		}
		m.queueTable.SetColumns([]table.Column{
			{Title: "Name", Width: qNameW},
			{Title: fmt.Sprintf("%12s", "Pending"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
		})
	} else {
		qNameW := innerUsableWidth - 100 - 2
		if qNameW > 46 {
			qNameW = 46
		}
		if qNameW < 10 {
			qNameW = 10
		}
		m.queueTable.SetColumns([]table.Column{
			{Title: "Name", Width: qNameW},
			{Title: fmt.Sprintf("%12s", "Pending"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
			{Title: "Memory", Width: 26},
			{Title: "Disk", Width: 12},
		})
	}

	msgSlack := innerUsableWidth - 87 - 2
	if msgSlack < 20 {
		msgSlack = 20
	}
	mIdW := int(float64(msgSlack) * 0.55)
	mCorrW := msgSlack - mIdW
	if mIdW > 46 {
		mIdW = 46
	}
	if mCorrW > 36 {
		mCorrW = 36
	}
	if mIdW < 10 {
		mIdW = 10
	}
	if mCorrW < 10 {
		mCorrW = 10
	}

	m.msgTable.SetColumns([]table.Column{
		{Title: "SEQ", Width: 5},
		{Title: "Message ID", Width: mIdW},
		{Title: "Correlation ID", Width: mCorrW},
		{Title: "Persistence", Width: 12},
		{Title: "Priority", Width: 8},
		{Title: "Redelivered", Width: 12},
		{Title: "Timestamp", Width: 24},
		{Title: "Action", Width: 10},
	})

	// Topic table resizing: 4 columns (matching Queue table 12s width & names)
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
