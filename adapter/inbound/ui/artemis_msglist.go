package ui

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

const artemisMaxBrowseWindow = config.DefaultMaxBrowseWindow

type (
	artemisFetchErrMsg struct {
		err error
	}
	artemisActionErrMsg struct {
		err error
	}
	artemisMessagesMsg struct {
		queue string
		msgs  []domain.Message
	}
	artemisMoreMessagesMsg struct {
		queue string
		msgs  []domain.Message
		err   error
	}
	artemisMsgActionDoneMsg struct {
		queue        string
		msgs         []domain.Message
		hasMsgs      bool
		queues       []domain.Queue
		hasQueues    bool
		notice       string
		returnToList bool
		actionErr    error
		fetchErr     error
	}
	artemisQueueDetailMsg struct {
		queue  string
		detail *domain.QueueDetail
	}
	artemisTopicDetailMsg struct {
		topic  string
		detail *domain.TopicDetail
	}
	artemisSessionsMsg struct {
		connectionID string
		sessions     []domain.Session
	}
)

func parseArtemisTTLInput(raw string, defaultTTL time.Duration) (time.Duration, error) {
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

func buildArtemisBrowseSelector(isFiltered bool, filterType, filterKeyword string) string {
	trimmed := strings.TrimSpace(filterKeyword)
	if !isFiltered || trimmed == "" {
		return ""
	}
	target := "JMSCorrelationID"
	if filterType == SearchTypeMessageID {
		target = "JMSMessageID"
	}
	return fmt.Sprintf("%s LIKE '%%%s%%'", target, strings.ReplaceAll(trimmed, "'", "''"))
}

func (m *ArtemisAppModel) effectiveBrowseLimit() int {
	if m.browseLimit > 0 {
		return m.browseLimit
	}
	return config.DefaultBrowseLimit
}

func (m *ArtemisAppModel) artemisMaxWindow() int {
	maxW := m.maxBrowseWindow
	if maxW <= 0 {
		maxW = artemisMaxBrowseWindow
	}
	if m.browseLimit > maxW {
		maxW = m.browseLimit
	}
	return maxW
}

func (m *ArtemisAppModel) resetMessageBrowseWindow() {
	m.currentBrowseLimit = m.effectiveBrowseLimit()
	m.moreExhausted = false
	m.isLoadingMore = false
}

func (m *ArtemisAppModel) currentMessageFetchLimit() int {
	limit := m.currentBrowseLimit
	if limit <= 0 {
		limit = m.effectiveBrowseLimit()
	}
	if len(m.messages) > limit {
		limit = len(m.messages)
	}
	if m.moreExhausted && len(m.messages) > 0 && len(m.messages) >= limit {
		// Probe one extra row so newly arrived messages clear moreExhausted.
		limit = len(m.messages) + 1
	}
	if maxW := m.artemisMaxWindow(); limit > maxW {
		limit = maxW
	}
	return limit
}

func (m *ArtemisAppModel) currentBrowseSelector() string {
	return buildArtemisBrowseSelector(m.isFiltered, m.filterType, m.filterKeyword)
}

func (m *ArtemisAppModel) selectedQueuePendingCount() (int64, bool) {
	if m.selectedQueue == "" {
		return 0, false
	}
	for _, q := range m.queues {
		if q.Name == m.selectedQueue {
			return q.Pending, true
		}
	}
	if m.selectedQueueDetail != nil && m.selectedQueueDetail.Name == m.selectedQueue {
		return m.selectedQueueDetail.QueueSize, true
	}
	return 0, false
}

func (m *ArtemisAppModel) fetchMessages() tea.Cmd {
	queueName := m.selectedQueue
	limit := m.currentMessageFetchLimit()
	selector := m.currentBrowseSelector()
	uc := m.uc
	return func() tea.Msg {
		if queueName == "" {
			return nil
		}
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		msgs, err := uc.BrowseQueueWithPagination(queueName, limit, selector)
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return artemisMessagesMsg{queue: queueName, msgs: msgs}
	}
}

func (m *ArtemisAppModel) fetchMoreMessages() tea.Cmd {
	queueName := m.selectedQueue
	curLen := len(m.messages)
	step := m.effectiveBrowseLimit()
	maxW := m.artemisMaxWindow()
	selector := m.currentBrowseSelector()
	uc := m.uc

	return func() tea.Msg {
		if queueName == "" || curLen == 0 || curLen >= maxW {
			return artemisMoreMessagesMsg{queue: queueName}
		}
		if uc == nil {
			return artemisMoreMessagesMsg{queue: queueName, err: fmt.Errorf("usecase not initialized")}
		}
		limit := curLen + step
		if limit > maxW {
			limit = maxW
		}
		msgs, err := uc.BrowseQueueWithPagination(queueName, limit, selector)
		return artemisMoreMessagesMsg{queue: queueName, msgs: msgs, err: err}
	}
}

func (m *ArtemisAppModel) maybeLoadMoreMessages() tea.Cmd {
	if m.currentState != artemisStateMessageList || m.isLoadingMore || m.moreExhausted || m.selectedQueue == "" || len(m.messages) == 0 {
		return nil
	}
	filtered := m.getFilteredMessages()
	curr := m.msgTable.Cursor()
	if len(filtered) == 0 || curr < 0 || curr >= len(filtered) || curr < len(filtered)-5 {
		return nil
	}
	if pending, ok := m.selectedQueuePendingCount(); ok && int64(len(m.messages)) >= pending {
		return nil
	}
	if len(m.messages) >= m.artemisMaxWindow() {
		return nil
	}
	m.isLoadingMore = true
	return m.fetchMoreMessages()
}

func (m *ArtemisAppModel) applyArtemisMessages(msgs []domain.Message) {
	m.isFetching = false
	m.markConnected()
	if len(msgs) > len(m.messages) {
		m.moreExhausted = false
	}
	if len(msgs) > m.currentBrowseLimit {
		m.currentBrowseLimit = len(msgs)
	}
	m.messages = msgs
	if m.width > 0 {
		m.recalculateTableWidths()
	}
	m.updateMessageTableRows()
	if m.msgFirstLoad {
		m.msgTable.SetCursor(0)
		m.msgFirstLoad = false
	}
}

func (m *ArtemisAppModel) handleArtemisMoreMessages(msg artemisMoreMessagesMsg) {
	m.isLoadingMore = false
	if msg.queue != m.selectedQueue {
		return
	}
	if msg.err != nil {
		m.setActionErr(msg.err)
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
	if len(m.messages) > m.currentBrowseLimit {
		m.currentBrowseLimit = len(m.messages)
	}
	if added > 0 {
		m.moreExhausted = false
		m.updateMessageTableRows()
	} else {
		m.moreExhausted = true
	}
}

func (m *ArtemisAppModel) handleArtemisMsgActionDoneMsg(msg artemisMsgActionDoneMsg) {
	m.isFetching = false
	if msg.returnToList {
		m.currentState = artemisStateMessageList
		m.selectedMessage = nil
	}
	if msg.hasMsgs && (msg.queue == "" || msg.queue == m.selectedQueue) {
		m.applyArtemisMessages(msg.msgs)
	}
	if msg.hasQueues {
		m.queues = msg.queues
		m.refreshFilteredSortedTable(artemisStateList)
	}
	switch {
	case msg.actionErr != nil:
		m.setActionErr(msg.actionErr)
	case msg.fetchErr != nil:
		m.markFetchErr(msg.fetchErr)
	case msg.notice != "":
		m.setNotice("%s", msg.notice)
	}
}

func (m *ArtemisAppModel) updateTimeDeletePopup(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc":
		m.currentState = artemisStateMessageList
		return m, nil
	case "enter":
		return m.submitTimeDeletePopup()
	case "tab", "right":
		m.timeDeleteFocus = (m.timeDeleteFocus + 1) % 3
	case "shift+tab", "left":
		m.timeDeleteFocus = (m.timeDeleteFocus + 2) % 3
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

func (m *ArtemisAppModel) submitTimeDeletePopup() (tea.Model, tea.Cmd) {
	switch m.timeDeleteFocus {
	case 1:
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			m.currentState = artemisStateMessageList
			return m, nil
		}
		if strings.TrimSpace(m.timeDeleteVal) == "" {
			m.setActionErr(fmt.Errorf("please enter a valid duration before confirming"))
			return m, nil
		}
		unit := m.timeDeleteUnit
		if unit == "" {
			unit = "d"
		}
		timeStr := strings.TrimSpace(m.timeDeleteVal) + unit
		if err := m.uc.DeleteMessagesByTime(m.selectedQueue, timeStr); err != nil {
			m.setActionErr(err)
			m.currentState = artemisStateMessageList
			return m, nil
		}
		m.setNotice("deleted messages older than %s", timeStr)
		m.currentState = artemisStateMessageList
		return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
	case 2:
		m.currentState = artemisStateMessageList
		return m, nil
	default:
		m.timeDeleteFocus = 1
		return m, nil
	}
}

func (m *ArtemisAppModel) viewTimeDeletePopup() string {
	border := lipgloss.NewStyle().
		Border(lipgloss.NormalBorder()).
		BorderForeground(AppTheme.Secondary).
		Padding(1, 2)

	title := lipgloss.NewStyle().Foreground(AppTheme.Primary).Bold(true).Render("Delete By Time")
	desc := lipgloss.NewStyle().Foreground(AppTheme.Text).Render("Delete messages older than:")

	valColor := AppTheme.ActiveItem
	if m.timeDeleteFocus != 0 {
		valColor = AppTheme.MutedText
	}
	valSt := lipgloss.NewStyle().Foreground(valColor)
	if m.timeDeleteFocus == 0 {
		valSt = valSt.Bold(true)
	}
	valStr := valSt.Render(m.timeDeleteVal)
	if m.timeDeleteVal == "" {
		valStr = valSt.Render("_")
	}

	unitStr := "days"
	mStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	hStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	dStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	activeStyle := lipgloss.NewStyle().Foreground(AppTheme.Info).Bold(true)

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
		bracketLeft = lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Bold(true).Render("[ ")
		bracketRight = lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Bold(true).Render(" ]")
	}

	inputLine := fmt.Sprintf("%s%s%s %s", bracketLeft, valStr, bracketRight, units)
	selectionInfo := lipgloss.NewStyle().Foreground(AppTheme.Warning).Render(fmt.Sprintf("Current selection: %s %s", m.timeDeleteVal, unitStr))
	if m.timeDeleteVal == "" {
		selectionInfo = lipgloss.NewStyle().Foreground(AppTheme.Warning).Render("Current selection: (invalid)")
	}

	bStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Padding(0, 1)
	fBtnStyle := lipgloss.NewStyle().Foreground(AppTheme.Background).Background(AppTheme.Secondary).Bold(true).Padding(0, 1)

	delStyle := bStyle
	canStyle := bStyle
	switch m.timeDeleteFocus {
	case 1:
		delStyle = fBtnStyle
	case 2:
		canStyle = fBtnStyle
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
