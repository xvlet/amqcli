package ui

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"

	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
)

var (
	// titleStyle will be set dynamically in NewAppModel to handle profile-specific colors
	titleStyle        lipgloss.Style
	popupOverlayStyle = lipgloss.NewStyle().Padding(2, 4)
	appBorder         lipgloss.Border
)

func init() {
	lang := strings.ToUpper(os.Getenv("LANG"))
	lcAll := strings.ToUpper(os.Getenv("LC_ALL"))
	term := strings.ToUpper(os.Getenv("TERM"))

	// Determine if the terminal supports UTF-8
	supportsUTF8 := strings.Contains(lang, "UTF-8") || strings.Contains(lcAll, "UTF-8") || strings.Contains(term, "XTERM") || strings.Contains(term, "256COLOR")

	if supportsUTF8 {
		appBorder = lipgloss.RoundedBorder()
	} else {
		appBorder = lipgloss.Border{
			Top:         "-",
			Bottom:      "-",
			Left:        "|",
			Right:       "|",
			TopLeft:     "+",
			TopRight:    "+",
			BottomLeft:  "+",
			BottomRight: "+",
		}
	}
}

type state int

const (
	stateList state = iota
	stateCreateQueue
	stateSendTo
	stateMessageList
	stateMessageDetail
	stateMoveMessage
	stateConfirmDelete
	stateSearch
	stateQueueInfo
	stateConnections
	stateConfirmMultiDelete
	stateConfirmPurge
	stateTimeDeletePopup
	stateAddresses
	stateTopics
)

type AppModel struct {
	uc              usecase.UseCase
	env             string
	refreshInterval time.Duration
	viewStats       bool
	readOnly        bool

	queues          []domain.Queue
	topics          []domain.Topic
	messages        []domain.Message
	selectedMessage *domain.Message

	queueTable table.Model
	topicTable table.Model
	msgTable   table.Model

	width         int
	height        int
	host          string
	startTime     time.Time
	lastUpdated   time.Time
	err           error
	brokerInfo    string
	brokerStats   domain.BrokerStats
	currentState  state
	popupForm     FormModel
	selectedQueue string
	confirmTarget string // queue name pending deletion confirm
	searchForm    SearchFormModel
	isFiltered    bool
	filterType    string
	filterKeyword string
	isLoadingMore bool
	viewport      viewport.Model
	viewportReady bool
	msgFirstLoad  bool // true only on first entry into a queue's message list

	selectedQueueDetail *domain.QueueDetail
	connections         []domain.Connection
	connectionsTable    table.Model
	consumersTable      table.Model

	selectedMessages map[string]bool
	timeDeleteVal    string
	timeDeleteUnit   string
	timeDeleteFocus  int

	renderer       ViewRenderer
	activeTab      ArtemisTab
	jvmStats       domain.JVMStats
	addresses      []domain.Address
	addressesTable table.Model
	confirmFocus   int
	defaultTTL     time.Duration
	isFetching     bool
}

func (m *AppModel) initViewport() {
	if !m.viewportReady {
		m.viewport = viewport.New(m.width-4, m.height-14) // Broad viewport width
		m.viewportReady = true
	}
}

type tickMsg time.Time

func NewAppModel(uc usecase.UseCase, interval time.Duration, host string, env string, readOnly bool, opts ...interface{}) *AppModel {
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
	// Original profile detection for conditional styling
	detectedProfile := lipgloss.ColorProfile()

	// Force at least ANSI profile if TERM is set but detection resulted in Ascii
	if detectedProfile == termenv.Ascii && os.Getenv("TERM") != "" {
		lipgloss.SetColorProfile(termenv.ANSI)
	}

	// Initialize dynamic global styles based on profile
	isHighColor := (detectedProfile == termenv.ANSI256 || detectedProfile == termenv.TrueColor)
	if isHighColor {
		titleStyle = lipgloss.NewStyle().MarginLeft(2).Bold(true).Foreground(AppTheme.Primary)
	} else {
		titleStyle = lipgloss.NewStyle().MarginLeft(2).Bold(true).Foreground(AppTheme.Primary)
	}

	// 1. Queue Table
	qCols := []table.Column{
		{Title: "Name", Width: 46},
		{Title: fmt.Sprintf("%12s", "Pending"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
	}
	qTable := table.New(table.WithColumns(qCols), table.WithFocused(true))

	// 2. Message Browse Table
	mCols := []table.Column{
		{Title: "SEQ", Width: 7},
		{Title: "Message ID", Width: 46},
		{Title: "Correlation ID", Width: 36},
		{Title: "Persistence", Width: 12},
		{Title: "Priority", Width: 8},
		{Title: "Redelivered", Width: 12},
		{Title: "Timestamp", Width: 30},
		{Title: "Action", Width: 15},
	}
	mTable := table.New(table.WithColumns(mCols), table.WithFocused(true))

	// 3. Connections Table
	cCols := []table.Column{
		{Title: "Name", Width: 40},
		{Title: "Remote Address", Width: 30},
		{Title: "Active", Width: 10},
		{Title: "Slow", Width: 10},
	}
	cTable := table.New(table.WithColumns(cCols), table.WithFocused(true))

	// 4. Consumers Table
	conCols := []table.Column{
		{Title: "PID", Width: 10},
		{Title: "Remote Address", Width: 25},
		{Title: "Client ID", Width: 40},
		{Title: "Dequeues", Width: 10},
		{Title: "Uptime", Width: 15},
	}
	conTable := table.New(table.WithColumns(conCols), table.WithFocused(true))

	s := DefaultTableStyles()

	qTable.SetStyles(s)
	mTable.SetStyles(s)
	cTable.SetStyles(s)
	conTable.SetStyles(s)

	addrCols := []table.Column{
		{Title: "Name", Width: 28},
		{Title: "Routing Types", Width: 18},
		{Title: fmt.Sprintf("%11s", "Queue Count"), Width: 11},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
		{Title: fmt.Sprintf("%21s", "Address Limit Percent"), Width: 21},
		{Title: "Paging", Width: 8},
		{Title: fmt.Sprintf("%12s", "Address Size"), Width: 12},
	}
	addrTable := table.New(table.WithColumns(addrCols), table.WithFocused(true))
	addrTable.SetStyles(s)

	topCols := []table.Column{
		{Title: "Name", Width: 46},
		{Title: fmt.Sprintf("%14s", "Consumer Count"), Width: 14},
		{Title: fmt.Sprintf("%14s", "Messages Added"), Width: 14},
		{Title: fmt.Sprintf("%14s", "Messages Acked"), Width: 14},
	}
	topTable := table.New(table.WithColumns(topCols), table.WithFocused(true))
	topTable.SetStyles(s)

	var r ViewRenderer
	if uc != nil && strings.ToLower(uc.BrokerType()) == "artemis" {
		r = &ArtemisRenderer{}
	} else {
		r = &ClassicRenderer{}
	}

	return &AppModel{
		uc:               uc,
		renderer:         r,
		refreshInterval:  interval,
		host:             host,
		env:              strings.ToUpper(env),
		viewStats:        viewStats,
		readOnly:         readOnly,
		startTime:        time.Now(),
		lastUpdated:      time.Now(),
		queueTable:       qTable,
		topicTable:       topTable,
		msgTable:         mTable,
		connectionsTable: cTable,
		consumersTable:   conTable,
		addressesTable:   addrTable,
		currentState:     stateList,
		selectedMessages: make(map[string]bool),
		defaultTTL:       defaultTTL,
	}
}

func (m *AppModel) isModalState() bool {
	switch m.currentState {
	case stateCreateQueue, stateSendTo, stateMoveMessage, stateConfirmDelete, stateSearch, stateConfirmMultiDelete, stateConfirmPurge, stateTimeDeletePopup:
		return true
	default:
		return false
	}
}

func (m *AppModel) ActiveTab() ArtemisTab {
	return m.activeTab
}

func (m *AppModel) SetActiveTab(tab ArtemisTab) {
	m.activeTab = tab
}

func (m *AppModel) JVMStats() domain.JVMStats {
	return m.jvmStats
}

func (m *AppModel) Init() tea.Cmd {
	m.isFetching = true
	initCmds := []tea.Cmd{m.tickRefresh(), m.fetchQueues(), m.fetchTopics(), m.fetchBrokerInfo(), m.fetchBrokerStats(), m.fetchJVMStats(), m.fetchConnections()}
	return tea.Batch(initCmds...)
}

type (
	brokerInfoMsg  string
	brokerStatsMsg domain.BrokerStats
)
