package ui

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/atotto/clipboard"
	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

func (m *ClassicAppModel) handleKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	if msg.String() == "ctrl+c" {
		return m, tea.Quit
	}
	if m.statusNotice != "" {
		m.statusNotice = ""
	}
	if m.err != nil && m.connErr == nil && (strings.Contains(m.err.Error(), "read-only") || strings.Contains(m.err.Error(), "snapshot")) {
		m.err = nil
	}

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
	return m, nil
}

func (m *ClassicAppModel) updateList(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "tab", "t", "T":
		m.activeSubTab = 1
		m.currentState = classicStateTopics
		return m, m.fetchTopics()
	case "q":
		return m, tea.Quit
	case "r", "R", "f5":
		return m, tea.Batch(m.fetchQueues(), m.fetchTopics(), m.fetchBrokerStats(), m.fetchJVMStats(), m.fetchConnections())
	case "enter":
		if row := m.queueTable.SelectedRow(); row != nil {
			m.selectedQueue = row[0]
			m.currentState = classicStateMessageList
			m.msgFirstLoad = true
			m.messages = []domain.Message{}
			m.selectedMessages = make(map[string]bool)
			m.isFiltered = false
			m.filterKeyword = ""
			m.isLoadingMore = false
			m.moreExhausted = false
			m.msgTable.SetRows([]table.Row{})
			return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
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
			m.queueDetailTab = 0
			m.consumersTable.Focus()
			m.queueProducersTable.Blur()
			m.selectedQueueDetail = nil
			m.consumersTable.SetCursor(0)
			m.queueProducersTable.SetCursor(0)
			return m, m.fetchQueueDetail(m.selectedQueue)
		}
	case "u", "U":
		return m, m.toggleClassicUsageStats(false)
	case "o", "O":
		m.err = nil
		m.statusNotice = "generating full diagnostic snapshot"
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
	case "q":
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
			m.topicSubscribersTable.Focus()
			m.topicProducersTable.Blur()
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
			m.topicSubscribersTable.Blur()
			m.topicProducersTable.Focus()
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
	case "r", "R", "f5":
		return m, tea.Batch(m.fetchTopics(), m.fetchBrokerStats(), m.fetchJVMStats())
	case "u", "U":
		return m, m.toggleClassicUsageStats(true)
	case "o", "O":
		m.err = nil
		m.statusNotice = "generating full diagnostic snapshot"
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

func (m *ClassicAppModel) toggleClassicUsageStats(refreshTopics bool) tea.Cmd {
	m.viewStats = !m.viewStats
	m.queueTable.SetRows([]table.Row{})
	m.topicTable.SetRows([]table.Row{})
	if m.width > 0 {
		m.recalculateTableWidths()
	} else {
		m.resizeClassicQueueTable(110)
		m.resizeClassicTopicAndDetailTables(110)
	}
	m.recalculateTableHeights()
	m.queueTable.SetRows(m.buildQueueRows(m.queues))
	m.topicTable.SetRows(m.buildTopicRows(m.topics))

	primaryFetch := m.fetchQueues()
	if refreshTopics {
		primaryFetch = m.fetchTopics()
	}
	if m.viewStats {
		return tea.Batch(m.fetchBrokerStats(), m.fetchJVMStats(), primaryFetch)
	}
	return primaryFetch
}

func (m *ClassicAppModel) updateTopicDetail(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "q":
		return m, tea.Quit
	case "esc":
		m.currentState = classicStateTopics
		return m, nil
	case "tab", "1", "2", "left", "right":
		hasProducers := m.selectedTopicDetail != nil && len(m.selectedTopicDetail.Producers) > 0
		toggleDetailTab(&m.topicDetailTab, &m.topicSubscribersTable, &m.topicProducersTable, hasProducers)
		return m, nil
	case "r", "R", "f5":
		if m.selectedTopicDetail != nil {
			return m, tea.Batch(m.fetchTopicDetail(m.selectedTopicDetail.Name), m.fetchBrokerStats(), m.fetchJVMStats())
		}
		return m, tea.Batch(m.fetchBrokerStats(), m.fetchJVMStats())
	}

	var cmd tea.Cmd
	if m.topicDetailTab == 0 {
		m.topicSubscribersTable, cmd = m.topicSubscribersTable.Update(msg)
	} else {
		m.topicProducersTable, cmd = m.topicProducersTable.Update(msg)
	}
	return m, cmd
}

func (m *ClassicAppModel) updateMessageList(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "q":
		return m, tea.Quit
	case "esc":
		if m.isFiltered {
			m.isFiltered = false
			m.filterKeyword = ""
			m.moreExhausted = false
			m.updateMessageTableRows()
			return m, m.fetchMessages()
		}
		m.currentState = classicStateList
		m.selectedQueue = ""
		m.isLoadingMore = false
		m.moreExhausted = false
		m.selectedMessages = make(map[string]bool)
		return m, m.fetchQueues()
	case "r", "R", "f5":
		m.moreExhausted = false
		return m, tea.Batch(m.fetchMessages(), m.fetchQueues(), m.fetchBrokerStats(), m.fetchJVMStats())
	case "f3", "ctrl+f", "/":
		m.currentState = classicStateSearch
		m.searchForm = NewSearchFormModel()
		return m, m.searchForm.Init()
	case " ":
		if m.toggleSelectedClassicMessage() {
			return m, nil
		}
	case "enter":
		if m.openSelectedClassicMessage() {
			return m, nil
		}
	case "d":
		if cmd, handled := m.deleteSelectedClassicMessage(); handled {
			return m, cmd
		}
	case "p", "P", "alt+p":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		m.timeDeleteVal = m.defaultTimeDeleteVal
		m.timeDeleteUnit = m.defaultTimeDeleteUnit
		if m.timeDeleteVal == "" || m.timeDeleteUnit == "" {
			m.timeDeleteVal, m.timeDeleteUnit = parseDefaultTimeDelete(config.DefaultTimeDelete)
		}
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
	if moreCmd := m.maybeLoadMoreMessages(); moreCmd != nil {
		return m, tea.Batch(cmd, moreCmd)
	}
	return m, cmd
}

func (m *ClassicAppModel) maybeLoadMoreMessages() tea.Cmd {
	if m.currentState != classicStateMessageList || m.isLoadingMore || m.moreExhausted || len(m.messages) == 0 {
		return nil
	}
	filtered := m.getFilteredMessages()
	curr := m.msgTable.Cursor()
	if len(filtered) == 0 || curr < 0 || curr >= len(filtered) || curr < len(filtered)-5 {
		return nil
	}
	var pending int64
	for _, q := range m.queues {
		if q.Name == m.selectedQueue {
			pending = q.Pending
			break
		}
	}
	if int64(len(m.messages)) >= pending || len(m.messages) >= m.classicMaxWindow() {
		return nil
	}
	m.isLoadingMore = true
	return m.fetchMoreMessages()
}

func (m *ClassicAppModel) toggleSelectedClassicMessage() bool {
	filtered := m.getFilteredMessages()
	cursor := m.msgTable.Cursor()
	if cursor < 0 || cursor >= len(filtered) {
		return false
	}
	msgID := filtered[cursor].MessageID
	if m.selectedMessages == nil {
		m.selectedMessages = make(map[string]bool)
	}
	m.selectedMessages[msgID] = !m.selectedMessages[msgID]
	m.msgTable.MoveDown(1)
	m.updateMessageTableRows()
	return true
}

func (m *ClassicAppModel) openSelectedClassicMessage() bool {
	if row := m.msgTable.SelectedRow(); row == nil {
		return false
	}
	filtered := m.getFilteredMessages()
	cursor := m.msgTable.Cursor()
	if cursor < 0 || cursor >= len(filtered) {
		return false
	}
	copiedMsg := filtered[cursor]
	if m.uc != nil {
		fullBody, err := m.uc.GetFullMessageBody(m.selectedQueue, copiedMsg.MessageID)
		if err != nil {
			if fullBody != "" {
				copiedMsg.Body = fullBody
			}
			m.err = fmt.Errorf("failed to fetch full message body (showing preview): %v", err)
			m.statusNotice = ""
		} else if fullBody != "" {
			copiedMsg.Body = fullBody
		}
	}
	m.selectedMessage = &copiedMsg
	m.currentState = classicStateMessageDetail
	if m.viewportReady {
		m.viewport.SetContent(copiedMsg.Body)
		m.viewport.GotoTop()
	}
	return true
}

func (m *ClassicAppModel) deleteSelectedClassicMessage() (tea.Cmd, bool) {
	if m.readOnly {
		m.err = fmt.Errorf("read-only mode is active")
		return nil, true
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
		return nil, true
	}
	filtered := m.getFilteredMessages()
	cursor := m.msgTable.Cursor()
	if cursor < 0 || cursor >= len(filtered) {
		return nil, false
	}
	msgID := filtered[cursor].MessageID
	queueName := m.selectedQueue
	limit := m.browseLimit
	if limit <= 0 {
		limit = config.DefaultBrowseLimit
	}
	return func() tea.Msg {
		if err := m.uc.DeleteMessage(queueName, msgID); err != nil {
			return classicActionErrMsg{err: err}
		}
		res := classicMsgActionDoneMsg{
			notice: fmt.Sprintf("message '%s' deleted", msgID),
		}
		if msgs, err := m.uc.BrowseQueueWithPagination(queueName, limit, ""); err == nil {
			res.msgs = msgs
			res.hasMsgs = true
		} else {
			res.err = err
		}
		if queues, err := m.uc.GetQueues(); err == nil && len(queues) > 0 {
			res.queues = queues
			res.hasQueues = true
		}
		return res
	}, true
}

func (m *ClassicAppModel) updateMessageDetail(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "q":
		return m, tea.Quit
	case "esc":
		m.currentState = classicStateMessageList
		return m, nil
	case "c", "C":
		if m.selectedMessage != nil {
			if err := clipboard.WriteAll(m.selectedMessage.Body); err != nil {
				m.err = fmt.Errorf("failed to copy to clipboard: %v", err)
				m.statusNotice = ""
			} else {
				m.err = nil
				m.statusNotice = "payload copied to clipboard"
			}
		}
		return m, nil
	case "d", "D":
		if m.readOnly {
			m.err = fmt.Errorf("read-only mode is active")
			return m, nil
		}
		if m.selectedMessage != nil {
			msgID := m.selectedMessage.MessageID
			queueName := m.selectedQueue
			limit := m.browseLimit
			if limit <= 0 {
				limit = config.DefaultBrowseLimit
			}
			return m, func() tea.Msg {
				if err := m.uc.DeleteMessage(queueName, msgID); err != nil {
					return classicActionErrMsg{err: err}
				}
				res := classicMsgActionDoneMsg{
					notice:       fmt.Sprintf("message '%s' deleted", msgID),
					returnToList: true,
				}
				if msgs, err := m.uc.BrowseQueueWithPagination(queueName, limit, ""); err == nil {
					res.msgs = msgs
					res.hasMsgs = true
				} else {
					res.err = err
				}
				if queues, err := m.uc.GetQueues(); err == nil && len(queues) > 0 {
					res.queues = queues
					res.hasQueues = true
				}
				return res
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
			queueName := m.selectedQueue
			limit := m.browseLimit
			if limit <= 0 {
				limit = config.DefaultBrowseLimit
			}
			return m, func() tea.Msg {
				if err := m.uc.RetryMessage(queueName, msgID); err != nil {
					return classicActionErrMsg{err: err}
				}
				res := classicMsgActionDoneMsg{
					notice:       fmt.Sprintf("message '%s' retried", msgID),
					returnToList: true,
				}
				if msgs, err := m.uc.BrowseQueueWithPagination(queueName, limit, ""); err == nil {
					res.msgs = msgs
					res.hasMsgs = true
				} else {
					res.err = err
				}
				if queues, err := m.uc.GetQueues(); err == nil && len(queues) > 0 {
					res.queues = queues
					res.hasQueues = true
				}
				return res
			}
		}
	}
	var cmd tea.Cmd
	m.viewport, cmd = m.viewport.Update(msg)
	return m, cmd
}

func (m *ClassicAppModel) updateQueueInfo(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "q":
		return m, tea.Quit
	case "esc":
		m.currentState = classicStateList
		m.queueDetailTab = 0
		return m, nil
	case "tab", "1", "2", "left", "right":
		hasProducers := m.selectedQueueDetail != nil && len(m.selectedQueueDetail.Producers) > 0
		toggleDetailTab(&m.queueDetailTab, &m.consumersTable, &m.queueProducersTable, hasProducers)
		return m, nil
	case "r", "R", "f5":
		return m, tea.Batch(m.fetchQueueDetail(m.selectedQueue), m.fetchBrokerStats(), m.fetchJVMStats())
	case "o", "O":
		m.err = nil
		m.statusNotice = "generating queue diagnostic snapshot"
		return m, m.takeQueueSnapshot()
	}
	var cmd tea.Cmd
	if m.queueDetailTab == 0 {
		m.consumersTable, cmd = m.consumersTable.Update(msg)
	} else {
		m.queueProducersTable, cmd = m.queueProducersTable.Update(msg)
	}
	return m, cmd
}

func (m *ClassicAppModel) updateConnections(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "q":
		return m, tea.Quit
	case "esc":
		m.currentState = classicStateList
		m.connections = nil
		return m, nil
	case "r", "R", "f5":
		return m, tea.Batch(m.fetchConnections(), m.fetchBrokerStats(), m.fetchJVMStats())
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
		return m.cancelClassicPopup()
	case SubmitOptOk:
		vals := m.popupForm.GetValues()
		switch m.currentState {
		case classicStateCreateQueue, classicStateConfirmPurge, classicStateConfirmDelete, classicStateSendTo:
			return m.submitClassicQueuePopup(vals)
		case classicStateMoveMessage:
			return m.submitClassicMoveMessage(vals)
		case classicStateCreateTopic, classicStateConfirmDeleteTopic, classicStateSendToTopic:
			return m.submitClassicTopicPopup(vals)
		}
		m.currentState = classicStateList
		return m, m.fetchQueues()
	}
	return m, cmd
}

func (m *ClassicAppModel) cancelClassicPopup() (tea.Model, tea.Cmd) {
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
}

func (m *ClassicAppModel) submitClassicQueuePopup(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case classicStateCreateQueue:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			queueName := strings.TrimSpace(vals[0])
			if err := m.uc.CreateQueue(queueName); err != nil {
				m.err = err
				m.statusNotice = ""
			} else {
				m.err = nil
				m.statusNotice = fmt.Sprintf("queue '%s' created successfully", queueName)
			}
		}
	case classicStateConfirmPurge:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.selectedQueue {
			if err := m.uc.PurgeQueue(m.selectedQueue); err != nil {
				m.err = err
				m.statusNotice = ""
			} else {
				m.err = nil
				m.statusNotice = fmt.Sprintf("queue '%s' purged successfully", m.selectedQueue)
			}
		}
		if m.previousState == classicStateMessageList {
			m.currentState = classicStateMessageList
			return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
		}
		m.currentState = classicStateList
		return m, m.fetchQueues()
	case classicStateConfirmDelete:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.confirmTarget {
			if err := m.uc.DeleteQueue(m.confirmTarget); err != nil {
				m.err = err
				m.statusNotice = ""
			} else {
				m.err = nil
				m.statusNotice = fmt.Sprintf("queue '%s' deleted successfully", m.confirmTarget)
			}
		}
	case classicStateSendTo:
		if len(vals) >= 3 {
			corrID := vals[0]
			ttl, ttlErr := parseClassicTTLInput(vals[1], m.defaultTTL)
			if ttlErr != nil {
				m.err = ttlErr
				m.statusNotice = ""
				return m, nil
			}
			if err := m.uc.SendToQueue(m.selectedQueue, corrID, ttl, vals[2]); err != nil {
				m.err = err
				m.statusNotice = ""
			} else {
				m.err = nil
				m.statusNotice = fmt.Sprintf("message sent to '%s'", m.selectedQueue)
			}
		}
	}
	m.currentState = classicStateList
	return m, m.fetchQueues()
}

func (m *ClassicAppModel) submitClassicMoveMessage(vals []string) (tea.Model, tea.Cmd) {
	if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" && m.selectedMessage != nil {
		destQueue := strings.TrimSpace(vals[0])
		msgID := m.selectedMessage.MessageID
		if err := m.uc.MoveMessage(m.selectedQueue, msgID, destQueue); err != nil {
			m.err = err
			m.statusNotice = ""
			m.currentState = classicStateMessageDetail
			return m, nil
		}
		m.err = nil
		m.statusNotice = fmt.Sprintf("message '%s' moved to '%s'", msgID, destQueue)
		m.currentState = classicStateMessageList
		m.selectedMessage = nil
		return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
	}
	m.currentState = classicStateMessageDetail
	return m, nil
}

func (m *ClassicAppModel) submitClassicTopicPopup(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case classicStateCreateTopic:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			topicName := strings.TrimSpace(vals[0])
			if err := m.uc.CreateTopic(topicName); err != nil {
				m.err = err
				m.statusNotice = ""
			} else {
				m.err = nil
				m.statusNotice = fmt.Sprintf("topic '%s' created successfully", topicName)
			}
		}
	case classicStateConfirmDeleteTopic:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.confirmTarget {
			if err := m.uc.DeleteTopic(m.confirmTarget); err != nil {
				m.err = err
				m.statusNotice = ""
			} else {
				m.err = nil
				m.statusNotice = fmt.Sprintf("topic '%s' deleted successfully", m.confirmTarget)
			}
		}
	case classicStateSendToTopic:
		if len(vals) >= 3 {
			corrID := vals[0]
			ttl, ttlErr := parseClassicTTLInput(vals[1], m.defaultTTL)
			if ttlErr != nil {
				m.err = ttlErr
				m.statusNotice = ""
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
			if err := m.uc.SendToTopic(selectedTopic, corrID, ttl, vals[2]); err != nil {
				m.err = err
				m.statusNotice = ""
			} else {
				m.err = nil
				m.statusNotice = fmt.Sprintf("message sent to topic '%s'", selectedTopic)
			}
		}
	}
	m.currentState = classicStateTopics
	return m, m.fetchTopics()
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
		m.moreExhausted = false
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

			queueName := m.selectedQueue
			limit := m.browseLimit
			if limit <= 0 {
				limit = config.DefaultBrowseLimit
			}
			return m, func() tea.Msg {
				var errs []error
				for _, id := range targets {
					if err := m.uc.DeleteMessage(queueName, id); err != nil {
						errs = append(errs, err)
					}
				}
				if len(errs) > 0 {
					return classicActionErrMsg{err: fmt.Errorf("failed to delete %d of %d messages: %v", len(errs), len(targets), errs[len(errs)-1])}
				}
				res := classicMsgActionDoneMsg{
					notice: fmt.Sprintf("deleted %d message(s)", len(targets)),
				}
				if msgs, err := m.uc.BrowseQueueWithPagination(queueName, limit, ""); err == nil {
					res.msgs = msgs
					res.hasMsgs = true
				} else {
					res.err = err
				}
				if queues, err := m.uc.GetQueues(); err == nil && len(queues) > 0 {
					res.queues = queues
					res.hasQueues = true
				}
				return res
			}
		}
		m.currentState = classicStateMessageList
		return m, nil
	case "esc", "n", "N", "q":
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
				m.statusNotice = ""
				m.currentState = classicStateMessageList
				return m, nil
			}
			m.err = nil
			m.statusNotice = fmt.Sprintf("deleted messages older than %s", timeStr)
			m.currentState = classicStateMessageList
			return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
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
		persistStr := strings.TrimSpace(message.Persistence)
		if persistStr == "" {
			persistStr = "-"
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
