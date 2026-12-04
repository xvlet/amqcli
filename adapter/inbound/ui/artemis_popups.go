package ui

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

func (m *ArtemisAppModel) updatePopup(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	var event string

	// Destructive "expire ALL messages" and Acceptor control confirmations require explicit y/Y
	// and ignore Enter so trailing Enter keystrokes cannot accidentally trigger them.
	if m.currentState == artemisStateConfirmExpireAll || (m.currentState == artemisStateJMXOpExec && m.jmxOpConfirmPending) {
		switch msg.String() {
		case "y", "Y":
			event = SubmitOptOk
		case "n", "N", "esc":
			event = SubmitOptCancel
		default:
			return m, nil
		}
	} else {
		if m.currentState == artemisStateConfirmDisconnect || m.currentState == artemisStateConfirmCloseSession || m.currentState == artemisStateConfirmPauseResume || m.currentState == artemisStateConfirmResetCounter || m.currentState == artemisStateConfirmPauseResumeAddress || m.currentState == artemisStateConfirmRetryAll {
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
	}

	switch event {
	case SubmitOptCancel:
		return m.handlePopupCancel()
	case SubmitOptOk:
		return m.handlePopupSubmit(m.popupForm.GetValues())
	}
	return m, cmd
}

func (m *ArtemisAppModel) moveOrCopyReturnState() artemisState {
	if m.popupReturnState == artemisStateMessageList {
		m.selectedMessage = nil
		return artemisStateMessageList
	}
	return artemisStateMessageDetail
}

func (m *ArtemisAppModel) handlePopupCancel() (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateMoveMessage, artemisStateCopyMessage:
		m.currentState = m.moveOrCopyReturnState()
	case artemisStateConfirmRetryAll, artemisStateConfirmMoveAll:
		if m.popupReturnState == artemisStateMessageList {
			m.currentState = artemisStateMessageList
		} else {
			m.currentState = artemisStateList
		}
	case artemisStateExpireMessages, artemisStateConfirmExpireAll:
		if m.popupReturnState == artemisStateMessageList || m.auxReturnState == artemisStateMessageList {
			m.currentState = artemisStateMessageList
		} else {
			m.currentState = artemisStateList
		}
	case artemisStateChangePriority:
		if m.popupReturnState == artemisStateMessageDetail || m.auxReturnState == artemisStateMessageDetail {
			m.currentState = artemisStateMessageDetail
		} else {
			m.currentState = artemisStateMessageList
		}
	case artemisStateConfirmCloseSession:
		m.currentState = artemisStateSessions
	case artemisStateSendToAddress, artemisStateConfirmPauseResumeAddress:
		m.currentState = artemisStateAddresses
	case artemisStateConfirmDisconnect:
		if m.disconnectTargetType == "consumer" {
			m.currentState = artemisStateConsumers
		} else {
			m.currentState = artemisStateConnections
		}
	case artemisStateCreateTopic, artemisStateSendToTopic, artemisStateConfirmDeleteTopic:
		m.sendTopicTarget = ""
		m.currentState = artemisStateTopics
	case artemisStateJMXOpExec:
		m.currentState = artemisStateList
		m.jmxOpSelected = nil
		m.jmxOpConfirmPending = false
	default:
		m.currentState = artemisStateList
	}
	return m, nil
}

func (m *ArtemisAppModel) handlePopupSubmit(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateConfirmPurge, artemisStateConfirmDelete, artemisStateSendTo,
		artemisStateConfirmRetryAll, artemisStateConfirmMoveAll, artemisStateConfirmPauseResume, artemisStateConfirmResetCounter:
		return m.handleQueuePopupSubmit(vals)
	case artemisStateMoveMessage, artemisStateCopyMessage, artemisStateExpireMessages, artemisStateConfirmExpireAll, artemisStateChangePriority:
		return m.handleMessagePopupSubmit(vals)
	case artemisStateCreateTopic, artemisStateConfirmDeleteTopic, artemisStateSendToTopic, artemisStateConfirmPauseResumeAddress, artemisStateSendToAddress:
		return m.handleAddressTopicPopupSubmit(vals)
	case artemisStateConfirmDisconnect, artemisStateConfirmCloseSession, artemisStateJMXOpExec:
		return m.handleClientJMXPopupSubmit(vals)
	default:
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	}
}

func (m *ArtemisAppModel) handleQueuePopupSubmit(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateConfirmPurge:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.selectedQueue {
			if err := m.uc.PurgeQueue(m.selectedQueue); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("queue '%s' purged successfully", m.selectedQueue)
			}
		}
	case artemisStateConfirmDelete:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.confirmTarget {
			if err := m.uc.DeleteQueue(m.confirmTarget); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("queue '%s' deleted successfully", m.confirmTarget)
			}
		}
	case artemisStateSendTo:
		if len(vals) >= 3 {
			ttl, ttlErr := parseArtemisTTLInput(vals[1], m.defaultTTL)
			if ttlErr != nil {
				m.setActionErr(ttlErr)
				return m, nil
			}
			corrID, headers, body := ExtractHeadersAndBody(vals[0], vals[2])
			var err error
			if len(headers) > 0 {
				err = m.uc.SendToQueueWithHeaders(m.selectedQueue, corrID, ttl, headers, body)
			} else {
				err = m.uc.SendToQueue(m.selectedQueue, corrID, ttl, body)
			}
			if err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("message sent to '%s'", m.selectedQueue)
			}
		}
	case artemisStateConfirmRetryAll:
		if retried, err := m.uc.RetryAllMessages(m.selectedQueue); err != nil {
			m.setActionErr(err)
		} else {
			m.setNotice("%d message(s) retried in '%s'", retried, m.selectedQueue)
		}
		if m.popupReturnState == artemisStateMessageList {
			m.currentState = artemisStateMessageList
			return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
		}
	case artemisStateConfirmMoveAll:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			destQueue := strings.TrimSpace(vals[0])
			if moved, err := m.uc.MoveAllMessages(m.selectedQueue, destQueue); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("%d message(s) moved from '%s' to '%s'", moved, m.selectedQueue, destQueue)
			}
		}
		if m.popupReturnState == artemisStateMessageList {
			m.currentState = artemisStateMessageList
			return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
		}
	case artemisStateConfirmPauseResume:
		return m.submitQueuePauseResume()
	case artemisStateConfirmResetCounter:
		return m.submitQueueResetCounter()
	}
	m.currentState = artemisStateList
	return m, m.fetchQueues()
}

func (m *ArtemisAppModel) submitQueuePauseResume() (tea.Model, tea.Cmd) {
	isPaused := false
	for _, q := range m.queues {
		if q.Name == m.selectedQueue {
			isPaused = q.Paused
			break
		}
	}
	routingType := m.inspectedQueueRoutingType(m.selectedQueue)
	if routingType == "" {
		m.setActionErr(fmt.Errorf("cannot pause/resume queue '%s': routing type is unknown", m.selectedQueue))
		m.currentState = artemisStateList
		return m, nil
	}
	if isPaused {
		if err := m.uc.ResumeQueue(m.selectedQueue, routingType); err != nil {
			m.setActionErr(err)
		} else {
			m.setNotice("queue '%s' resumed successfully", m.selectedQueue)
		}
	} else {
		if err := m.uc.PauseQueue(m.selectedQueue, routingType); err != nil {
			m.setActionErr(err)
		} else {
			m.setNotice("queue '%s' paused successfully", m.selectedQueue)
		}
	}
	m.currentState = artemisStateList
	cmds := []tea.Cmd{m.fetchQueues()}
	if m.selectedQueue != "" {
		cmds = append(cmds, m.fetchQueueDetail(m.selectedQueue))
	}
	return m, tea.Batch(cmds...)
}

func (m *ArtemisAppModel) submitQueueResetCounter() (tea.Model, tea.Cmd) {
	routingType := m.inspectedQueueRoutingType(m.selectedQueue)
	if routingType == "" {
		m.setActionErr(fmt.Errorf("cannot reset message counter for queue '%s': routing type is unknown", m.selectedQueue))
		m.currentState = artemisStateList
		return m, nil
	}
	if err := m.uc.ResetQueueMessageCounter(m.selectedQueue, routingType); err != nil {
		m.setActionErr(err)
	} else {
		m.setNotice("message counter reset for queue '%s'", m.selectedQueue)
	}
	m.currentState = artemisStateList
	cmds := []tea.Cmd{m.fetchQueues(), m.fetchBrokerStats()}
	if m.selectedQueue != "" {
		cmds = append(cmds, m.fetchQueueDetail(m.selectedQueue))
	}
	return m, tea.Batch(cmds...)
}

func (m *ArtemisAppModel) handleMessagePopupSubmit(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateMoveMessage:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" && m.selectedMessage != nil {
			destQueue := strings.TrimSpace(vals[0])
			msgID := m.selectedMessage.MessageID
			if err := m.uc.MoveMessage(m.selectedQueue, msgID, destQueue); err != nil {
				m.setActionErr(err)
				m.currentState = m.moveOrCopyReturnState()
				return m, nil
			}
			m.setNotice("message '%s' moved to '%s'", msgID, destQueue)
			m.currentState = artemisStateMessageList
			m.selectedMessage = nil
			return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
		}
		m.currentState = m.moveOrCopyReturnState()
		return m, nil
	case artemisStateCopyMessage:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" && m.selectedMessage != nil {
			destQueue := strings.TrimSpace(vals[0])
			msgID := m.selectedMessage.MessageID
			if err := m.uc.CopyMessage(m.selectedQueue, msgID, destQueue); err != nil {
				m.setActionErr(err)
				m.currentState = m.moveOrCopyReturnState()
				return m, nil
			}
			m.setNotice("message '%s' copied to '%s'", msgID, destQueue)
			m.currentState = artemisStateMessageList
			m.selectedMessage = nil
			return m, tea.Batch(m.fetchMessages(), m.fetchQueues())
		}
		m.currentState = m.moveOrCopyReturnState()
		return m, nil
	case artemisStateExpireMessages:
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m.returnFromExpireModal(false)
		}
		filter := ""
		if len(vals) > 0 {
			filter = strings.TrimSpace(vals[0])
		}
		if filter == "" {
			m.currentState = artemisStateConfirmExpireAll
			m.popupForm = NewFormModel(fmt.Sprintf("Confirm: expire ALL messages in '%s'? [y: Confirm / n,Esc: Cancel]", m.selectedQueue), []string{})
			return m, m.popupForm.Init()
		}
		return m.executeExpireMessages(filter)
	case artemisStateConfirmExpireAll:
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m.returnFromExpireModal(false)
		}
		return m.executeExpireMessages("")
	case artemisStateChangePriority:
		return m.submitChangePriority(vals)
	}
	m.currentState = artemisStateList
	return m, m.fetchQueues()
}

func (m *ArtemisAppModel) returnFromExpireModal(refresh bool) (tea.Model, tea.Cmd) {
	if m.auxReturnState == artemisStateMessageList {
		m.currentState = artemisStateMessageList
		if refresh {
			return m, m.fetchMessages()
		}
		return m, nil
	}
	m.currentState = artemisStateList
	if refresh {
		return m, m.fetchQueues()
	}
	return m, nil
}

func (m *ArtemisAppModel) executeExpireMessages(filter string) (tea.Model, tea.Cmd) {
	rt := m.inspectedQueueRoutingType(m.selectedQueue)
	if rt == "" {
		m.setActionErr(fmt.Errorf("cannot expire messages in queue '%s': routing type is unknown", m.selectedQueue))
		return m.returnFromExpireModal(false)
	}
	if expired, err := m.uc.ExpireMessages(m.selectedQueue, rt, filter); err != nil {
		m.setActionErr(err)
	} else {
		m.setNotice("%d message(s) expired in '%s'", expired, m.selectedQueue)
	}
	return m.returnFromExpireModal(true)
}

func (m *ArtemisAppModel) submitChangePriority(vals []string) (tea.Model, tea.Cmd) {
	if m.readOnly {
		m.setActionErr(fmt.Errorf("read-only mode is active"))
		if m.auxReturnState == artemisStateMessageDetail {
			m.currentState = artemisStateMessageDetail
		} else {
			m.currentState = artemisStateMessageList
		}
		return m, nil
	}
	if m.selectedMessage != nil && len(vals) > 0 {
		p, err := strconv.Atoi(strings.TrimSpace(vals[0]))
		if err != nil || p < 0 || p > 9 {
			m.setActionErr(fmt.Errorf("priority must be an integer between 0 and 9"))
		} else {
			rt := m.inspectedQueueRoutingType(m.selectedQueue)
			if rt == "" {
				m.setActionErr(fmt.Errorf("cannot change message priority in queue '%s': routing type is unknown", m.selectedQueue))
			} else if err := m.uc.ChangeMessagePriority(m.selectedQueue, rt, m.selectedMessage.MessageID, p); err != nil {
				m.setActionErr(err)
			} else {
				m.selectedMessage.Priority = p
				m.setNotice("priority changed to %d for '%s'", p, m.selectedMessage.MessageID)
			}
		}
	}
	if m.auxReturnState == artemisStateMessageDetail {
		m.currentState = artemisStateMessageDetail
		return m, m.fetchMessages()
	}
	m.currentState = artemisStateMessageList
	return m, m.fetchMessages()
}

func (m *ArtemisAppModel) handleAddressTopicPopupSubmit(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateCreateTopic, artemisStateConfirmDeleteTopic, artemisStateSendToTopic:
		return m.handleTopicPopupSubmit(vals)
	case artemisStateConfirmPauseResumeAddress, artemisStateSendToAddress:
		return m.handleAddressPopupSubmit(vals)
	}
	m.currentState = artemisStateList
	return m, m.fetchQueues()
}

func (m *ArtemisAppModel) handleTopicPopupSubmit(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateCreateTopic:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			topicName := strings.TrimSpace(vals[0])
			if err := m.uc.CreateTopic(topicName); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("topic '%s' created successfully", topicName)
			}
		}
	case artemisStateConfirmDeleteTopic:
		if len(vals) > 0 && strings.TrimSpace(vals[0]) == m.confirmTarget {
			if err := m.uc.DeleteTopic(m.confirmTarget); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("topic '%s' deleted successfully", m.confirmTarget)
			}
		}
	case artemisStateSendToTopic:
		if len(vals) >= 3 {
			ttl, ttlErr := parseArtemisTTLInput(vals[1], m.defaultTTL)
			if ttlErr != nil {
				m.setActionErr(ttlErr)
				return m, nil
			}
			corrID, headers, body := ExtractHeadersAndBody(vals[0], vals[2])
			selectedTopic := m.sendTopicTarget
			m.sendTopicTarget = ""
			if selectedTopic == "" {
				selectedTopic, _ = m.selectedTopicNameAtCursor()
			}
			if selectedTopic == "" {
				m.setActionErr(fmt.Errorf("no topic selected to send message"))
				m.currentState = artemisStateTopics
				return m, nil
			}
			var err error
			if len(headers) > 0 {
				err = m.uc.SendToTopicWithHeaders(selectedTopic, corrID, ttl, headers, body)
			} else {
				err = m.uc.SendToTopic(selectedTopic, corrID, ttl, body)
			}
			if err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("message sent to topic '%s'", selectedTopic)
			}
		}
	}
	m.currentState = artemisStateTopics
	return m, m.fetchTopics()
}

func (m *ArtemisAppModel) handleAddressPopupSubmit(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateConfirmPauseResumeAddress:
		isPaused := false
		for _, a := range m.addresses {
			if a.Name == m.confirmTarget {
				isPaused = a.Paused
				break
			}
		}
		if isPaused {
			if err := m.uc.ResumeAddress(m.confirmTarget); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("address '%s' resumed successfully", m.confirmTarget)
			}
		} else {
			if err := m.uc.PauseAddress(m.confirmTarget); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("address '%s' paused successfully", m.confirmTarget)
			}
		}
	case artemisStateSendToAddress:
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			m.currentState = artemisStateAddresses
			return m, nil
		}
		if len(vals) >= 3 {
			rt := strings.ToUpper(strings.TrimSpace(vals[0]))
			if rt == "" {
				rt = m.sendAddrRoutingType
			}
			if rt == "" {
				m.setActionErr(fmt.Errorf("cannot send to address '%s': routing type is required (ANYCAST or MULTICAST)", m.sendAddrTarget))
				m.currentState = artemisStateAddresses
				return m, nil
			}
			corrID, headers, body := ExtractHeadersAndBody(vals[1], vals[2])
			for k, v := range headers {
				if strings.EqualFold(strings.TrimSpace(k), "ttl") {
					if _, ttlErr := parseArtemisTTLInput(v, m.defaultTTL); ttlErr != nil {
						m.setActionErr(ttlErr)
						return m, nil
					}
				}
			}
			if corrID != "" {
				if headers == nil {
					headers = make(map[string]string)
				}
				if _, exists := headers["correlation-id"]; !exists {
					headers["correlation-id"] = corrID
				}
			}
			if err := m.uc.SendToAddress(m.sendAddrTarget, rt, body, headers); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("message sent to address '%s' (%s)", m.sendAddrTarget, rt)
			}
		}
	}
	m.currentState = artemisStateAddresses
	return m, m.fetchAddresses()
}

func (m *ArtemisAppModel) handleClientJMXPopupSubmit(vals []string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateConfirmDisconnect:
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			if m.disconnectTargetType == "consumer" {
				m.currentState = artemisStateConsumers
			} else {
				m.currentState = artemisStateConnections
			}
			return m, nil
		}
		if m.disconnectTargetType == "consumer" {
			if err := m.uc.CloseConsumer(m.disconnectTargetID); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("consumer '%s' closed successfully", m.disconnectTargetID)
			}
			m.currentState = artemisStateConsumers
			return m, m.fetchConsumers()
		}
		if err := m.uc.CloseConnection(m.disconnectTargetID); err != nil {
			m.setActionErr(err)
		} else {
			m.setNotice("client '%s' disconnected successfully", m.disconnectTargetID)
		}
		m.currentState = artemisStateConnections
		return m, m.fetchConnections()
	case artemisStateConfirmCloseSession:
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			m.currentState = artemisStateSessions
			return m, nil
		}
		if err := m.uc.CloseSession(m.closeSessionTarget.ConnectionID, m.closeSessionTarget.ID); err != nil {
			m.setActionErr(err)
		} else {
			m.setNotice("session '%s' closed successfully", m.closeSessionTarget.ID)
		}
		m.currentState = artemisStateSessions
		return m, m.fetchSessions()
	case artemisStateJMXOpExec:
		return m.submitJMXOpExec(vals)
	}
	m.currentState = artemisStateList
	return m, m.fetchQueues()
}

func (m *ArtemisAppModel) submitJMXOpExec(vals []string) (tea.Model, tea.Cmd) {
	m.currentState = artemisStateList
	wasConfirm := m.jmxOpConfirmPending
	m.jmxOpConfirmPending = false
	if m.jmxOpSelected == nil {
		return m, nil
	}
	op := *m.jmxOpSelected
	m.jmxOpSelected = nil
	if m.readOnly && !isReadOnlyJMXOperation(op.Name) {
		m.setActionErr(fmt.Errorf("read-only mode: operation '%s' is not allowed", op.Name))
		return m, nil
	}

	var converted []interface{}
	if !wasConfirm {
		converted = make([]interface{}, len(op.Args))
		for i, arg := range op.Args {
			raw := ""
			if i < len(vals) {
				raw = vals[i]
			}
			v, convErr := convertJMXArg(raw, arg.Type)
			if convErr != nil {
				m.setActionErr(fmt.Errorf("invalid argument %s: %v", arg.Name, convErr))
				return m, nil
			}
			converted[i] = v
		}
	}

	targetName, routingType, err := m.resolveJMXOpExecTarget(m.jmxOpTargetType, op.Name)
	if err != nil {
		m.setActionErr(err)
		return m, nil
	}
	return m, m.executeJMXOperationCmd(m.jmxOpTargetType, targetName, routingType, formatJMXOperationSignature(op), converted)
}

func (m *ArtemisAppModel) resolveJMXOpExecTarget(targetType, opName string) (string, string, error) {
	switch targetType {
	case "queue":
		qName := m.inspectedQueueName()
		routingType := m.inspectedQueueRoutingType(qName)
		if routingType == "" {
			return "", "", fmt.Errorf("cannot execute JMX operation '%s' on queue '%s': routing type is unknown", opName, qName)
		}
		return qName, routingType, nil
	case "address":
		addr := m.inspectedAddressName()
		if addr == "" {
			return "", "", fmt.Errorf("no address selected for JMX operation '%s'", opName)
		}
		return addr, "", nil
	case "acceptor":
		acc := m.inspectedAcceptorName()
		if acc == "" {
			return "", "", fmt.Errorf("no acceptor selected for JMX operation '%s'", opName)
		}
		return acc, "", nil
	default:
		return "", "", nil
	}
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
		m.resetMessageBrowseWindow()
		m.currentState = artemisStateMessageList
		m.updateMessageTableRows()
		m.msgTable.GotoTop()
		return m, m.fetchMessages()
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

			queueName := m.selectedQueue
			limit := m.currentMessageFetchLimit()
			selector := m.currentBrowseSelector()
			uc := m.uc
			return m, func() tea.Msg {
				if uc == nil {
					return artemisActionErrMsg{err: fmt.Errorf("usecase not initialized")}
				}
				var errs []error
				for _, id := range targets {
					if err := uc.DeleteMessage(queueName, id); err != nil {
						errs = append(errs, err)
					}
				}
				res := artemisMsgActionDoneMsg{
					queue: queueName,
				}
				if msgs, browseErr := uc.BrowseQueueWithPagination(queueName, limit, selector); browseErr == nil {
					res.msgs = msgs
					res.hasMsgs = true
				} else if len(errs) == 0 {
					res.fetchErr = browseErr
				}
				if queues, qErr := uc.GetQueues(); qErr == nil && len(queues) > 0 {
					res.queues = queues
					res.hasQueues = true
				}
				if len(errs) > 0 {
					res.actionErr = fmt.Errorf("failed to delete %d of %d messages: %v", len(errs), len(targets), errs[len(errs)-1])
				} else {
					res.notice = fmt.Sprintf("deleted %d message(s)", len(targets))
				}
				return res
			}
		}
		m.currentState = artemisStateMessageList
		return m, nil
	case "esc", "n", "N", "q":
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
	case "q":
		return m, tea.Quit
	case "esc":
		m.currentState = artemisStateList
		m.queueDetailTab = 0
		return m, nil
	case "tab", "1", "2", "left", "right":
		hasProducers := m.selectedQueueDetail != nil && len(m.selectedQueueDetail.Producers) > 0
		toggleDetailTab(&m.queueDetailTab, &m.consumersTable, &m.queueProducersTable, hasProducers)
		return m, nil
	case "r", "R":
		return m, m.fetchQueueDetail(m.selectedQueue)
	case "o", "O":
		m.setNotice("generating queue diagnostic snapshot")
		return m, m.takeQueueSnapshot(m.selectedQueue)
	}
	var cmd tea.Cmd
	if m.queueDetailTab == 0 {
		m.consumersTable, cmd = m.consumersTable.Update(msg)
	} else {
		m.queueProducersTable, cmd = m.queueProducersTable.Update(msg)
	}
	return m, cmd
}

func (m *ArtemisAppModel) updateTopicDetail(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "q":
		return m, tea.Quit
	case "esc":
		m.currentState = artemisStateTopics
		m.selectedTopic = ""
		return m, nil
	case "tab", "1", "2", "left", "right":
		hasProducers := m.selectedTopicDetail != nil && len(m.selectedTopicDetail.Producers) > 0
		toggleDetailTab(&m.topicDetailTab, &m.topicSubscribersTable, &m.topicProducersTable, hasProducers)
		return m, nil
	case "r", "R":
		if m.selectedTopicDetail != nil {
			return m, m.fetchTopicDetail(m.selectedTopicDetail.Name)
		}
		if m.selectedTopic != "" {
			return m, m.fetchTopicDetail(m.selectedTopic)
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

func (m *ArtemisAppModel) triggerJMXOperation(targetType string) (tea.Model, tea.Cmd) {
	var ops []domain.JMXOperation
	var cursor int
	if targetType == "broker" {
		ops = m.brokerOps
		cursor = m.brokerOpsTable.Cursor()
	} else {
		ops = m.queueOps
		cursor = m.queueOpsTable.Cursor()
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
		m.setActionErr(fmt.Errorf("read-only mode: operation '%s' is not allowed", op.Name))
		return m, nil
	}

	opCopy := op
	m.jmxOpSelected = &opCopy
	m.jmxOpTargetType = targetType

	if len(op.Args) == 0 {
		targetName, routingType, err := m.resolveJMXOpExecTarget(targetType, op.Name)
		if err != nil {
			m.setActionErr(err)
			return m, nil
		}
		if !isReadOnlyJMXOperation(op.Name) {
			return m.startJMXOpConfirm(targetType, targetName, op)
		}
		return m, m.executeJMXOperationCmd(targetType, targetName, routingType, formatJMXOperationSignature(op), nil)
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

func (m *ArtemisAppModel) isModalActive() bool {
	if isGenericPopupState(m.currentState) {
		return true
	}
	switch m.currentState {
	case artemisStateCreateQueue,
		artemisStateCreateAddress,
		artemisStateConfirmDeleteAddress,
		artemisStateJMXAttrEdit,
		artemisStateSearch,
		artemisStateConfirmMultiDelete,
		artemisStateTimeDeletePopup:
		return true
	}
	if m.activeTab == TabArtemis && m.currentState == artemisStateBrokerDiagram && m.diagramFilterActive {
		return true
	}
	if m.isInlineTableFilterActive() {
		return true
	}
	if m.activeTab == TabRuntime && m.runtimeSubTab == runtimeSubSysProps && m.sysPropsFiltering {
		return true
	}
	if m.activeTab == TabArtemisJMX && m.artemisJMXSubTab == jmxSubAttributes && m.artemisJMXAttrFilterActive {
		return true
	}
	if m.activeTab == TabJMX && m.brokerJMXSubTab == jmxSubAttributes && m.brokerJMXAttrFilterActive {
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
	case "sessionConsumers":
		return &m.sessionConsumersTable
	case "sessionProducers":
		return &m.sessionProducersTable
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
		case artemisStateSessionDetail:
			if m.sessionDetailTab == 0 {
				return &m.sessionConsumersTable
			}
			return &m.sessionProducersTable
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
	case "sessionConsumers":
		m.sessionDetailTab = 0
		m.sessionConsumersTable.Focus()
		m.sessionProducersTable.Blur()
	case "sessionProducers":
		m.sessionDetailTab = 1
		m.sessionProducersTable.Focus()
		m.sessionConsumersTable.Blur()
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
			if target == &m.msgTable && m.activeTab == TabArtemis && m.currentState == artemisStateMessageList {
				return m, m.maybeLoadMoreMessages()
			}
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
		if m.currentState == artemisStateQueueInfo ||
			m.currentState == artemisStateTopicDetail ||
			m.currentState == artemisStateSessionDetail {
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
