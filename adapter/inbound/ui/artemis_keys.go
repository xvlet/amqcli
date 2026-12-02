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

func (m *ArtemisAppModel) handleKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	keyStr := msg.String()
	if keyStr == "ctrl+c" {
		return m, tea.Quit
	}

	if model, cmd, handled := m.handleOverlayKey(msg, keyStr); handled {
		return model, cmd
	}
	if model, cmd, handled := m.handleGlobalNavKey(keyStr); handled {
		return model, cmd
	}

	switch m.activeTab {
	case TabArtemis:
		return m.handleArtemisTabKey(msg, keyStr)
	case TabArtemisJMX, TabJMX, TabRuntime:
		return m.handleJMXAndDiagKey(msg, keyStr)
	}
	return m, nil
}

func (m *ArtemisAppModel) handleOverlayKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd, bool) {
	// 1. Critical Modal Key Guarding:
	// Intercept all interactive modal states BEFORE evaluating global keys
	// so digits '1'..'4', quit 'q', and refresh 'r' do not disrupt form input.
	switch m.currentState {
	case artemisStateCreateQueue:
		model, cmd := m.handleCreateQueueFormKey(msg)
		return model, cmd, true
	case artemisStateCreateAddress:
		model, cmd := m.handleCreateAddressFormKey(msg)
		return model, cmd, true
	case artemisStateConfirmDeleteAddress:
		model, cmd := m.updateConfirmDeleteAddress(msg)
		return model, cmd, true
	case artemisStateSessionDetail:
		model, cmd := m.updateSessionDetail(msg)
		return model, cmd, true
	case artemisStateJMXAttrEdit:
		model, cmd := m.updateJMXAttrEdit(msg)
		return model, cmd, true
	case artemisStateSearch:
		model, cmd := m.updateSearch(msg)
		return model, cmd, true
	case artemisStateConfirmMultiDelete:
		model, cmd := m.updateConfirmMultiDelete(msg)
		return model, cmd, true
	case artemisStateTimeDeletePopup:
		model, cmd := m.updateTimeDeletePopup(msg)
		return model, cmd, true
	case artemisStateQueueInfo:
		model, cmd := m.updateQueueInfo(msg)
		return model, cmd, true
	case artemisStateTopicDetail:
		model, cmd := m.updateTopicDetail(msg)
		return model, cmd, true
	default:
		if isGenericPopupState(m.currentState) {
			model, cmd := m.updatePopup(msg)
			return model, cmd, true
		}
	}

	return m.handleSubTabOverlayKey(msg, keyStr)
}

func (m *ArtemisAppModel) handleCreateQueueFormKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	cmd, event := m.createQueueForm.Update(msg)
	switch event {
	case SubmitOptCancel:
		ret := m.auxReturnState
		if ret != artemisStateAddresses {
			ret = artemisStateList
		}
		m.currentState = ret
		return m, nil
	case SubmitOptOk:
		opts := m.createQueueForm.toOptions()
		if opts.Name != "" {
			if m.readOnly {
				m.setActionErr(fmt.Errorf("read-only mode is active"))
			} else if err := m.uc.CreateQueueWithOptions(opts); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("queue '%s' created successfully", opts.Name)
			}
		}
		ret := m.auxReturnState
		if ret == artemisStateAddresses {
			m.currentState = artemisStateAddresses
			return m, tea.Batch(m.fetchAddresses(), m.fetchQueues())
		}
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	}
	return m, cmd
}

func (m *ArtemisAppModel) handleCreateAddressFormKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	cmd, event := m.createAddressForm.Update(msg)
	switch event {
	case SubmitOptCancel:
		m.currentState = artemisStateAddresses
		return m, nil
	case SubmitOptOk:
		rt := m.createAddressForm.routingTypes()
		if rt == "" {
			m.setActionErr(fmt.Errorf("invalid routing type selection"))
			return m, nil
		}
		addrName := strings.TrimSpace(m.createAddressForm.nameInput.Value())
		if addrName != "" {
			if m.readOnly {
				m.setActionErr(fmt.Errorf("read-only mode is active"))
			} else if err := m.uc.CreateAddress(addrName, rt); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("address '%s' created successfully", addrName)
			}
		}
		m.currentState = artemisStateAddresses
		return m, m.fetchAddresses()
	}
	return m, cmd
}

func (m *ArtemisAppModel) handleSubTabOverlayKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd, bool) {
	if m.jmxOpResultOpen && (m.activeTab == TabArtemisJMX || m.activeTab == TabJMX) {
		switch keyStr {
		case "q":
			return m, tea.Quit, true
		case "esc":
			m.jmxOpResultOpen = false
			return m, nil, true
		}
		var cmd tea.Cmd
		m.jmxOpResultViewport, cmd = m.jmxOpResultViewport.Update(msg)
		return m, cmd, true
	}

	if m.threadDetailOpen && m.activeTab == TabRuntime {
		switch keyStr {
		case "q":
			return m, tea.Quit, true
		case "esc":
			m.threadDetailOpen = false
			return m, nil, true
		}
		var cmd tea.Cmd
		m.threadDetailViewport, cmd = m.threadDetailViewport.Update(msg)
		return m, cmd, true
	}

	if m.activeTab == TabArtemis && m.currentState == artemisStateBrokerDiagram && m.diagramFilterActive {
		model, cmd := m.handleDiagramFilterKey(msg)
		return model, cmd, true
	}

	if m.isInlineTableFilterActive() {
		model, cmd := m.handleInlineTableFilterKey(msg)
		return model, cmd, true
	}

	if m.activeTab == TabRuntime && m.runtimeSubTab == runtimeSubSysProps && m.sysPropsFiltering {
		model, cmd := m.handleSysPropsFilterKey(msg)
		return model, cmd, true
	}

	if model, cmd, handled := m.handleJMXAttrFilterKey(msg); handled {
		return model, cmd, true
	}

	return m, nil, false
}

func (m *ArtemisAppModel) handleDiagramFilterKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	prev := m.diagramFilter
	m.diagramFilter, m.diagramFilterActive = applyInlineFilterKey(msg, m.diagramFilter)
	if m.diagramFilter != prev {
		m.diagramViewport.GotoTop()
	}
	return m, nil
}

func (m *ArtemisAppModel) handleSysPropsFilterKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	prev := m.sysPropsFilter
	m.sysPropsFilter, m.sysPropsFiltering = applyInlineFilterKey(msg, m.sysPropsFilter)
	if m.sysPropsFilter != prev {
		m.updateSysPropsTableRows()
		m.sysPropsTable.GotoTop()
	}
	return m, nil
}

func (m *ArtemisAppModel) handleGlobalNavKey(keyStr string) (tea.Model, tea.Cmd, bool) {
	switch keyStr {
	case "1":
		m.activeTab = TabArtemis
		m.currentState = artemisStateList
		return m, m.fetchQueues(), true
	case "2":
		model, cmd := m.switchToArtemisJMXTab()
		return model, cmd, true
	case "3":
		m.activeTab = TabJMX
		m.currentState = artemisStateList
		cmds := []tea.Cmd{m.fetchBrokerStats(), m.fetchBrokerJMXAttributes()}
		if m.brokerJMXSubTab == jmxSubOperations {
			cmds = append(cmds, m.fetchBrokerJMXOps())
		}
		return m, tea.Batch(cmds...), true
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
		return m, tea.Batch(cmds...), true
	case "q":
		return m, tea.Quit, true
	case "esc":
		model, cmd := m.handleGlobalEscKey()
		return model, cmd, true
	case "r", "R":
		if m.currentState == artemisStateMessageDetail {
			return m, nil, false // Allow message detail to process RetryMessage
		}
		if keyStr == "R" && m.activeTab == TabArtemis && m.currentState == artemisStateList {
			return m, nil, false // Allow artemisStateList to process ResetQueueMessageCounter
		}
		model, cmd := m.handleGlobalRefreshKey()
		return model, cmd, true
	case "o", "O":
		if m.activeTab == TabArtemis && artemisMainViewIndex(m.currentState) >= 0 {
			return m, m.switchArtemisView(artemisStateProducers), true
		}
		m.setNotice("generating diagnostic snapshot")
		return m, m.takeSnapshot(), true
	case "W", "ctrl+s":
		m.setNotice("generating diagnostic snapshot")
		return m, m.takeFullSnapshot(), true
	}
	return m, nil, false
}

func (m *ArtemisAppModel) switchToArtemisJMXTab() (tea.Model, tea.Cmd) {
	prevQueue := m.selectedQueue
	prevAddr := m.artemisJMXAddress
	prevType := m.currentArtemisJMXTargetType()
	comingFromQueueList := m.activeTab == TabArtemis && m.currentState == artemisStateList
	comingFromAddressList := m.activeTab == TabArtemis && m.currentState == artemisStateAddresses

	m.activeTab = TabArtemisJMX
	m.currentState = artemisStateList

	if comingFromAddressList {
		m.artemisJMXTargetType = "address"
		if addr, ok := m.selectedAddressAtCursor(); ok && strings.TrimSpace(addr.Name) != "" {
			m.artemisJMXAddress = addr.Name
		} else if m.artemisJMXAddress == "" && len(m.addresses) > 0 {
			m.artemisJMXAddress = m.addresses[0].Name
		}
	} else if comingFromQueueList {
		m.artemisJMXTargetType = "queue"
	}

	if m.currentArtemisJMXTargetType() == "queue" {
		m.syncInspectedQueueOnJMXEnter(comingFromQueueList)
	}

	if m.currentArtemisJMXTargetType() != prevType || m.selectedQueue != prevQueue || m.artemisJMXAddress != prevAddr {
		m.resetArtemisJMXTargetCache()
		if m.selectedQueue != prevQueue {
			m.selectedQueueDetail = nil
		}
	}

	cmds := []tea.Cmd{m.fetchBrokerStats()}
	if m.currentArtemisJMXTargetType() == "acceptor" && len(m.acceptors) == 0 {
		cmds = append(cmds, m.fetchAcceptors())
	}
	if cmd := m.lazyLoadArtemisJMXSubTab(); cmd != nil {
		cmds = append(cmds, cmd)
	}
	return m, tea.Batch(cmds...)
}

func (m *ArtemisAppModel) syncInspectedQueueOnJMXEnter(comingFromQueueList bool) {
	if comingFromQueueList && len(m.queues) > 0 {
		if row := m.queueTable.SelectedRow(); len(row) > 0 {
			m.selectedQueue = cleanQueueDisplayName(row[0])
			return
		}
	} else if m.selectedQueue != "" || len(m.queues) == 0 {
		return
	}
	cursor := m.queueTable.Cursor()
	if cursor >= 0 && cursor < len(m.queues) {
		m.selectedQueue = m.queues[cursor].Name
	} else {
		m.selectedQueue = m.queues[0].Name
	}
}

func (m *ArtemisAppModel) handleGlobalEscKey() (tea.Model, tea.Cmd) {
	if m.activeTab == TabArtemis && isFilterableArtemisTableState(m.currentState) {
		if f := m.getTableFilter(m.currentState); strings.TrimSpace(f.keyword) != "" {
			f.active = false
			f.keyword = ""
			m.refreshFilteredSortedTable(m.currentState)
			if tbl := m.tableForFilterableState(m.currentState); tbl != nil {
				tbl.GotoTop()
			}
			return m, nil
		}
	}
	if m.activeTab == TabArtemisJMX && m.artemisJMXSubTab == jmxSubAttributes && m.artemisJMXAttrFilter != "" {
		m.artemisJMXAttrFilter = ""
		m.jmxAttrCursor = 0
		return m, nil
	}
	if m.activeTab == TabJMX && m.brokerJMXSubTab == jmxSubAttributes && m.brokerJMXAttrFilter != "" {
		m.brokerJMXAttrFilter = ""
		m.brokerJMXAttrCursor = 0
		return m, nil
	}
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
			m.resetMessageBrowseWindow()
			m.updateMessageTableRows()
			return m, m.fetchMessages()
		}
		m.currentState = artemisStateList
		m.selectedQueue = ""
		m.selectedMessages = make(map[string]bool)
		m.resetMessageBrowseWindow()
		return m, m.fetchQueues()
	}
	if m.currentState == artemisStateSessions && m.selectedConnectionID != "" {
		m.currentState = artemisStateConnections
		return m, m.fetchConnections()
	}
	switch m.currentState {
	case artemisStateAddresses, artemisStateConnections, artemisStateConsumers,
		artemisStateTopics, artemisStateProducers, artemisStateSessions,
		artemisStateStatus, artemisStateBrokerDiagram:
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	}
	if m.activeTab != TabArtemis {
		m.activeTab = TabArtemis
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	}
	return m, nil
}

func (m *ArtemisAppModel) handleGlobalRefreshKey() (tea.Model, tea.Cmd) {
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
		if m.currentArtemisJMXTargetType() == "acceptor" {
			cmds = append(cmds, m.fetchAcceptors())
		}
		if cmd := m.lazyLoadArtemisJMXSubTab(); cmd != nil {
			cmds = append(cmds, cmd)
		}
		return m, tea.Batch(cmds...)
	case TabJMX:
		cmds := []tea.Cmd{m.fetchBrokerStats(), m.fetchBrokerJMXAttributes()}
		if m.brokerJMXSubTab == jmxSubOperations {
			cmds = append(cmds, m.fetchBrokerJMXOps())
		}
		return m, tea.Batch(cmds...)
	default:
		return m, m.refreshArtemisMainStateCmd()
	}
}

func (m *ArtemisAppModel) refreshArtemisMainStateCmd() tea.Cmd {
	switch m.currentState {
	case artemisStateAddresses:
		return m.fetchAddresses()
	case artemisStateConnections:
		return m.fetchConnections()
	case artemisStateConsumers:
		return m.fetchConsumers()
	case artemisStateProducers:
		return m.fetchGlobalProducers()
	case artemisStateSessions:
		return m.fetchSessions()
	case artemisStateTopics:
		return m.fetchTopics()
	case artemisStateMessageList:
		m.resetMessageBrowseWindow()
		return tea.Batch(m.fetchMessages(), m.fetchQueues())
	case artemisStateStatus:
		cmds := []tea.Cmd{m.fetchBrokerStatus(), m.fetchAcceptors(), m.fetchBrokerStats()}
		if m.topologyExpanded {
			cmds = append(cmds, m.fetchTopologyResources())
		}
		return tea.Batch(cmds...)
	case artemisStateBrokerDiagram:
		cmds := []tea.Cmd{m.fetchAddresses(), m.fetchQueues(), m.fetchBrokerStatus(), m.fetchBrokerStats()}
		if m.topologyExpanded {
			cmds = append(cmds, m.fetchTopologyResources())
		}
		return tea.Batch(cmds...)
	default:
		return tea.Batch(m.fetchQueues(), m.fetchTopics(), m.fetchBrokerStats())
	}
}

func (m *ArtemisAppModel) handleArtemisTabKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	if idx := artemisMainViewIndex(m.currentState); idx >= 0 {
		if model, cmd, handled := m.handleArtemisMainViewShortcut(idx, keyStr); handled {
			return model, cmd
		}
	}

	switch m.currentState {
	case artemisStateStatus, artemisStateBrokerDiagram:
		return m.handleStatusOrDiagramKey(msg, keyStr)
	case artemisStateList:
		return m.handleQueueListKey(msg, keyStr)
	case artemisStateTopics:
		return m.handleTopicListKey(msg, keyStr)
	case artemisStateAddresses:
		return m.handleAddressListKey(msg, keyStr)
	case artemisStateConnections, artemisStateConsumers, artemisStateProducers, artemisStateSessions:
		return m.handleClientTabKey(msg, keyStr)
	case artemisStateMessageList:
		return m.handleMessageListKey(msg, keyStr)
	case artemisStateMessageDetail:
		return m.handleMessageDetailKey(msg, keyStr)
	}
	return m, nil
}

func (m *ArtemisAppModel) handleArtemisMainViewShortcut(idx int, keyStr string) (tea.Model, tea.Cmd, bool) {
	switch keyStr {
	case "tab":
		next := artemisMainViews[(idx+1)%len(artemisMainViews)]
		return m, m.switchArtemisView(next), true
	case "shift+tab":
		prev := artemisMainViews[(idx-1+len(artemisMainViews))%len(artemisMainViews)]
		return m, m.switchArtemisView(prev), true
	case "h", "H":
		return m, m.switchArtemisView(artemisStateStatus), true
	case "b", "B":
		return m, m.switchArtemisView(artemisStateBrokerDiagram), true
	case "t":
		if m.currentState == artemisStateStatus || m.currentState == artemisStateBrokerDiagram {
			return m, nil, false // Allow Status and Broker Diagram to toggle Topology Resources
		}
		return m, m.switchArtemisView(artemisStateTopics), true
	case "T":
		return m, m.switchArtemisView(artemisStateTopics), true
	case "a", "A":
		return m, m.switchArtemisView(artemisStateAddresses), true
	case "n", "N":
		return m, m.switchArtemisView(artemisStateConnections), true
	case "e":
		return m, m.switchArtemisView(artemisStateSessions), true
	case "E":
		if m.currentState == artemisStateList {
			return m, nil, false // Allow Queues list to trigger Expire Messages
		}
		return m, m.switchArtemisView(artemisStateSessions), true
	case "o", "O":
		return m, m.switchArtemisView(artemisStateProducers), true
	case "u", "U":
		return m, m.switchArtemisView(artemisStateConsumers), true
	}
	return m, nil, false
}

func (m *ArtemisAppModel) handleStatusOrDiagramKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	if m.currentState == artemisStateStatus {
		switch keyStr {
		case "v", "V":
			m.statusNetworkExpanded = !m.statusNetworkExpanded
			return m, nil
		case "t":
			m.topologyExpanded = !m.topologyExpanded
			if m.topologyExpanded {
				m.topologyErr = nil
				return m, m.fetchTopologyResources()
			}
			return m, nil
		}
		var cmd tea.Cmd
		m.statusViewport, cmd = m.statusViewport.Update(msg)
		return m, cmd
	}

	switch keyStr {
	case "x", "X":
		m.diagramShowInternal = !m.diagramShowInternal
		m.diagramViewport.GotoTop()
		return m, nil
	case "d", "D":
		m.diagramShowQueues = !m.diagramShowQueues
		m.diagramViewport.GotoTop()
		return m, nil
	case "t":
		m.topologyExpanded = !m.topologyExpanded
		m.diagramViewport.GotoTop()
		if m.topologyExpanded {
			m.topologyErr = nil
			return m, m.fetchTopologyResources()
		}
		return m, nil
	case "/":
		m.diagramFilterActive = true
		return m, nil
	}
	var cmd tea.Cmd
	m.diagramViewport, cmd = m.diagramViewport.Update(msg)
	return m, cmd
}

func (m *ArtemisAppModel) handleQueueListKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "/":
		m.getTableFilter(artemisStateList).active = true
		return m, nil
	case "s":
		m.cycleTableSort(artemisStateList)
		return m, nil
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
			m.resetMessageBrowseWindow()
			return m, m.fetchMessages()
		}
	case "c", "C", "S", "E", "Y", "M", "p", "P", "R", "d", "D":
		if model, cmd, handled := m.handleQueueListWriteKey(keyStr); handled {
			return model, cmd
		}
	}
	var cmd tea.Cmd
	m.queueTable, cmd = m.queueTable.Update(msg)
	return m, cmd
}

func (m *ArtemisAppModel) handleQueueListWriteKey(keyStr string) (tea.Model, tea.Cmd, bool) {
	if m.readOnly {
		m.setActionErr(fmt.Errorf("read-only mode is active"))
		return m, nil, true
	}
	if keyStr == "c" || keyStr == "C" {
		m.auxReturnState = artemisStateList
		m.currentState = artemisStateCreateQueue
		m.createQueueForm = newCreateQueueForm("")
		return m, m.createQueueForm.syncFocus(), true
	}
	row := m.queueTable.SelectedRow()
	if row == nil {
		return m, nil, false
	}
	qName := cleanQueueDisplayName(row[0])
	switch keyStr {
	case "S":
		m.selectedQueue = qName
		m.currentState = artemisStateSendTo
		m.popupForm = NewFormModel("Send Message to "+m.selectedQueue, []string{"CorrelationID", "TTL (seconds)", "Message Body"})
		return m, m.popupForm.Init(), true
	case "E":
		m.selectedQueue = qName
		m.auxReturnState = artemisStateList
		m.popupReturnState = artemisStateList
		m.currentState = artemisStateExpireMessages
		m.popupForm = NewFormModel(fmt.Sprintf("Expire Messages in '%s'", m.selectedQueue), []string{"Filter (optional, blank = all)"})
		return m, m.popupForm.Init(), true
	case "Y":
		m.selectedQueue = qName
		m.popupReturnState = artemisStateList
		m.currentState = artemisStateConfirmRetryAll
		m.popupForm = NewFormModel(fmt.Sprintf("Retry ALL messages in '%s' back to original queues? (y/n)", m.selectedQueue), []string{})
		return m, m.popupForm.Init(), true
	case "M":
		m.selectedQueue = qName
		m.popupReturnState = artemisStateList
		m.currentState = artemisStateConfirmMoveAll
		m.popupForm = NewFormModel(fmt.Sprintf("Move ALL Messages from [%s]", m.selectedQueue), []string{"Destination Queue Name"})
		return m, m.popupForm.Init(), true
	case "p":
		m.selectedQueue = qName
		m.currentState = artemisStateConfirmPurge
		m.popupForm = NewFormModel(fmt.Sprintf("Purge Queue: %s\nType queue name to confirm", m.selectedQueue), []string{"Queue Name"})
		return m, m.popupForm.Init(), true
	case "P":
		m.selectedQueue = qName
		isPaused := false
		for _, q := range m.queues {
			if q.Name == qName {
				isPaused = q.Paused
				break
			}
		}
		prompt := fmt.Sprintf("Pause queue %s?", qName)
		if isPaused {
			prompt = fmt.Sprintf("Resume queue %s?", qName)
		}
		m.currentState = artemisStateConfirmPauseResume
		m.popupForm = NewFormModel(prompt, []string{})
		return m, m.popupForm.Init(), true
	case "R":
		m.selectedQueue = qName
		m.currentState = artemisStateConfirmResetCounter
		m.popupForm = NewFormModel(fmt.Sprintf("Reset message counter for queue %s?", qName), []string{})
		return m, m.popupForm.Init(), true
	case "d", "D":
		m.confirmTarget = qName
		m.currentState = artemisStateConfirmDelete
		m.popupForm = NewFormModel(fmt.Sprintf("Delete Queue: %s\nType queue name to confirm", m.confirmTarget), []string{"Queue Name"})
		return m, m.popupForm.Init(), true
	}
	return m, nil, false
}

func (m *ArtemisAppModel) selectedTopicNameAtCursor() (string, bool) {
	if row := m.topicTable.SelectedRow(); len(row) > 0 && strings.TrimSpace(row[0]) != "" {
		return strings.TrimSpace(row[0]), true
	}
	cursor := m.topicTable.Cursor()
	if cursor < 0 && len(m.topics) > 0 {
		cursor = 0
	}
	if len(m.topics) > 0 && cursor >= 0 && cursor < len(m.topics) {
		return m.topics[cursor].Name, true
	}
	return "", false
}

func (m *ArtemisAppModel) handleTopicListKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "/":
		m.getTableFilter(artemisStateTopics).active = true
		return m, nil
	case "s":
		m.cycleTableSort(artemisStateTopics)
		return m, nil
	case "enter", "p", "P":
		if topicName, ok := m.selectedTopicNameAtCursor(); ok {
			m.selectedTopic = topicName
			m.currentState = artemisStateTopicDetail
			if keyStr == "enter" {
				m.topicDetailTab = 0
			} else {
				m.topicDetailTab = 1
			}
			m.selectedTopicDetail = nil
			return m, m.fetchTopicDetail(topicName)
		}
	case "c", "C", "alt+c":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		m.currentState = artemisStateCreateTopic
		m.popupForm = NewFormModel("Create Topic", []string{"Topic Name"})
		return m, m.popupForm.Init()
	case "S", "alt+s":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		selectedTopic, ok := m.selectedTopicNameAtCursor()
		if !ok || selectedTopic == "" {
			m.setActionErr(fmt.Errorf("no topic selected to send message"))
			return m, nil
		}
		m.sendTopicTarget = selectedTopic
		m.currentState = artemisStateSendToTopic
		m.popupForm = NewFormModel("Send Message to "+selectedTopic, []string{"CorrelationID", "TTL (seconds)", "Message Body"})
		return m, m.popupForm.Init()
	case "d", "D", "alt+d":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		topicName, ok := m.selectedTopicNameAtCursor()
		if !ok || topicName == "" {
			return m, nil
		}
		m.confirmTarget = topicName
		m.currentState = artemisStateConfirmDeleteTopic
		m.popupForm = NewFormModel(fmt.Sprintf("Delete Topic: %s\nType topic name to confirm", m.confirmTarget), []string{"Topic Name"})
		return m, m.popupForm.Init()
	case "r", "R":
		return m, m.fetchTopics()
	}
	var cmd tea.Cmd
	m.topicTable, cmd = m.topicTable.Update(msg)
	return m, cmd
}

func (m *ArtemisAppModel) handleAddressListKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "esc":
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	case "r", "R":
		return m, m.fetchAddresses()
	case "/":
		m.getTableFilter(artemisStateAddresses).active = true
		return m, nil
	case "s":
		m.cycleTableSort(artemisStateAddresses)
		return m, nil
	case "c", "C", "d", "D", "Q", "S", "p", "P", " ":
		if model, cmd, handled := m.handleAddressListWriteKey(keyStr); handled {
			return model, cmd
		}
	}
	var cmd tea.Cmd
	m.addressesTable, cmd = m.addressesTable.Update(msg)
	return m, cmd
}

func (m *ArtemisAppModel) handleAddressListWriteKey(keyStr string) (tea.Model, tea.Cmd, bool) {
	if m.readOnly {
		m.setActionErr(fmt.Errorf("read-only mode is active"))
		return m, nil, true
	}
	switch keyStr {
	case "c", "C":
		m.currentState = artemisStateCreateAddress
		m.createAddressForm = newCreateAddressForm()
		return m, m.createAddressForm.syncFocus(), true
	case "d", "D":
		if addr, ok := m.selectedAddressAtCursor(); ok {
			m.confirmTarget = addr.Name
			m.deleteAddressForce = false
			m.currentState = artemisStateConfirmDeleteAddress
			return m, nil, true
		}
	case "Q":
		if addr, ok := m.selectedAddressAtCursor(); ok {
			m.auxReturnState = artemisStateAddresses
			m.currentState = artemisStateCreateQueue
			m.createQueueForm = newCreateQueueForm(addr.Name)
			return m, m.createQueueForm.syncFocus(), true
		}
	case "S":
		if addr, ok := m.selectedAddressAtCursor(); ok {
			rt := ""
			if len(addr.RoutingTypes) > 0 {
				rt = strings.ToUpper(strings.TrimSpace(addr.RoutingTypes[0]))
			}
			titleRT := rt
			if titleRT == "" {
				titleRT = "unspecified"
			}
			m.sendAddrTarget = addr.Name
			m.sendAddrRoutingType = rt
			m.currentState = artemisStateSendToAddress
			m.popupForm = NewFormModel(
				fmt.Sprintf("Send Message to Address '%s' (%s)", addr.Name, titleRT),
				[]string{"Routing Type (ANYCAST/MULTICAST)", "CorrelationID / Headers", "Message Body"},
			)
			if len(m.popupForm.inputs) > 0 && rt != "" {
				m.popupForm.inputs[0].SetValue(rt)
			}
			return m, m.popupForm.Init(), true
		}
	case "p", "P", " ":
		if row := m.addressesTable.SelectedRow(); len(row) > 0 {
			addrName := strings.TrimPrefix(row[0], "[PAUSED] ")
			isPaused := false
			for _, a := range m.addresses {
				if a.Name == addrName {
					isPaused = a.Paused
					break
				}
			}
			prompt := fmt.Sprintf("Pause address %s?", addrName)
			if isPaused {
				prompt = fmt.Sprintf("Resume address %s?", addrName)
			}
			m.confirmTarget = addrName
			m.currentState = artemisStateConfirmPauseResumeAddress
			m.popupForm = NewFormModel(prompt, []string{})
			return m, m.popupForm.Init(), true
		}
	}
	return m, nil, false
}

func (m *ArtemisAppModel) handleClientTabKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch m.currentState {
	case artemisStateConnections:
		return m.handleConnectionsKey(msg, keyStr)
	case artemisStateConsumers:
		return m.handleConsumersKey(msg, keyStr)
	case artemisStateProducers:
		return m.handleProducersKey(msg, keyStr)
	case artemisStateSessions:
		return m.handleSessionsKey(msg, keyStr)
	}
	return m, nil
}

func (m *ArtemisAppModel) handleConnectionsKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "esc":
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	case "r", "R":
		return m, m.fetchConnections()
	case "/":
		m.getTableFilter(artemisStateConnections).active = true
		return m, nil
	case "s":
		m.cycleTableSort(artemisStateConnections)
		return m, nil
	case "enter":
		if connID, ok := m.selectedConnectionIDAtCursor(); ok {
			m.selectedConnectionID = connID
			m.currentState = artemisStateSessions
			m.sessions = nil
			m.sessionsTable.SetRows([]table.Row{})
			m.sessionsTable.SetCursor(0)
			return m, m.fetchSessions()
		}
	case "x", "X", "d", "D":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		if connID, ok := m.selectedConnectionIDAtCursor(); ok {
			m.disconnectTargetID = connID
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
}

func (m *ArtemisAppModel) handleConsumersKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "esc":
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	case "r", "R":
		return m, m.fetchConsumers()
	case "/":
		m.getTableFilter(artemisStateConsumers).active = true
		return m, nil
	case "s":
		m.cycleTableSort(artemisStateConsumers)
		return m, nil
	case "x", "X", "d", "D":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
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
}

func (m *ArtemisAppModel) handleProducersKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "esc":
		m.currentState = artemisStateList
		return m, m.fetchQueues()
	case "r", "R":
		return m, m.fetchGlobalProducers()
	case "/":
		m.getTableFilter(artemisStateProducers).active = true
		return m, nil
	case "s":
		m.cycleTableSort(artemisStateProducers)
		return m, nil
	}
	var cmd tea.Cmd
	m.allProducersTable, cmd = m.allProducersTable.Update(msg)
	return m, cmd
}

func (m *ArtemisAppModel) handleSessionsKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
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
	case "/":
		m.getTableFilter(artemisStateSessions).active = true
		return m, nil
	case "s":
		m.cycleTableSort(artemisStateSessions)
		return m, nil
	case "enter":
		if sess, ok := m.selectedSessionAtCursor(); ok {
			copied := sess
			m.selectedSession = &copied
			m.sessionDetailTab = 0
			m.sessionConsumersTable.Focus()
			m.sessionProducersTable.Blur()
			m.sessionConsumersTable.SetCursor(0)
			m.sessionProducersTable.SetCursor(0)
			m.currentState = artemisStateSessionDetail
			m.refreshSessionDetailTables()
			return m, tea.Batch(m.fetchConsumers(), m.fetchGlobalProducers())
		}
	case "d", "D", "x", "X":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		if sess, ok := m.selectedSessionAtCursor(); ok {
			m.closeSessionTarget = sess
			prompt := fmt.Sprintf("Close session %s (connection %s)? (y/n)", sess.ID, sess.ConnectionID)
			m.currentState = artemisStateConfirmCloseSession
			m.popupForm = NewFormModel(prompt, []string{})
			return m, m.popupForm.Init()
		}
	}
	var cmd tea.Cmd
	m.sessionsTable, cmd = m.sessionsTable.Update(msg)
	return m, cmd
}

func (m *ArtemisAppModel) handleMessageListKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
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
		return m, nil
	case "d", "D", "c", "C", "m", "M", "Y", "E", "H", "p", "P":
		if model, cmd, handled := m.handleMessageListWriteKey(keyStr); handled {
			return model, cmd
		}
	}
	var cmd tea.Cmd
	m.msgTable, cmd = m.msgTable.Update(msg)
	if loadMoreCmd := m.maybeLoadMoreMessages(); loadMoreCmd != nil {
		return m, tea.Batch(cmd, loadMoreCmd)
	}
	return m, cmd
}

func (m *ArtemisAppModel) singleMessageActionCmd(msgID string, retry bool, returnToList bool) tea.Cmd {
	queueName := m.selectedQueue
	limit := m.currentMessageFetchLimit()
	selector := m.currentBrowseSelector()
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisActionErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		var err error
		var notice string
		if retry {
			err = uc.RetryMessage(queueName, msgID)
			notice = fmt.Sprintf("message '%s' retried", msgID)
		} else {
			err = uc.DeleteMessage(queueName, msgID)
			notice = fmt.Sprintf("message '%s' deleted", msgID)
		}
		if err != nil {
			return artemisActionErrMsg{err: err}
		}
		res := artemisMsgActionDoneMsg{
			queue:        queueName,
			notice:       notice,
			returnToList: returnToList,
		}
		if msgs, browseErr := uc.BrowseQueueWithPagination(queueName, limit, selector); browseErr == nil {
			res.msgs = msgs
			res.hasMsgs = true
		} else {
			res.fetchErr = browseErr
		}
		if queues, qErr := uc.GetQueues(); qErr == nil && len(queues) > 0 {
			res.queues = queues
			res.hasQueues = true
		}
		return res
	}
}

func (m *ArtemisAppModel) handleMessageListWriteKey(keyStr string) (tea.Model, tea.Cmd, bool) {
	if m.readOnly {
		m.setActionErr(fmt.Errorf("read-only mode is active"))
		return m, nil, true
	}
	switch keyStr {
	case "d", "D":
		selectedCount := 0
		for _, sel := range m.selectedMessages {
			if sel {
				selectedCount++
			}
		}
		if selectedCount > 0 {
			m.confirmFocus = 1 // Default to Cancel for safety
			m.currentState = artemisStateConfirmMultiDelete
			return m, nil, true
		}
		dispMsgs := m.getFilteredMessages()
		if row := m.msgTable.SelectedRow(); row != nil && len(dispMsgs) > 0 {
			cursor := m.msgTable.Cursor()
			if cursor >= 0 && cursor < len(dispMsgs) {
				msgID := dispMsgs[cursor].MessageID
				return m, m.singleMessageActionCmd(msgID, false, false), true
			}
		}
	case "c", "C", "m":
		dispMsgs := m.getFilteredMessages()
		if row := m.msgTable.SelectedRow(); row != nil && len(dispMsgs) > 0 {
			cursor := m.msgTable.Cursor()
			if cursor >= 0 && cursor < len(dispMsgs) {
				copied := dispMsgs[cursor]
				m.selectedMessage = &copied
				m.popupReturnState = artemisStateMessageList
				if keyStr == "m" {
					m.currentState = artemisStateMoveMessage
					m.popupForm = NewFormModel("Move Message", []string{"Destination Queue Name"})
				} else {
					m.currentState = artemisStateCopyMessage
					m.popupForm = NewFormModel("Copy Message", []string{"Destination Queue Name"})
				}
				return m, m.popupForm.Init(), true
			}
		}
	case "M":
		if m.selectedQueue != "" {
			m.popupReturnState = artemisStateMessageList
			m.currentState = artemisStateConfirmMoveAll
			m.popupForm = NewFormModel(fmt.Sprintf("Move ALL Messages from [%s]", m.selectedQueue), []string{"Destination Queue Name"})
			return m, m.popupForm.Init(), true
		}
	case "Y":
		if m.selectedQueue != "" {
			m.popupReturnState = artemisStateMessageList
			m.currentState = artemisStateConfirmRetryAll
			m.popupForm = NewFormModel(fmt.Sprintf("Retry ALL messages in '%s' back to original queues? (y/n)", m.selectedQueue), []string{})
			return m, m.popupForm.Init(), true
		}
	case "E":
		if m.selectedQueue != "" {
			m.auxReturnState = artemisStateMessageList
			m.popupReturnState = artemisStateMessageList
			m.currentState = artemisStateExpireMessages
			m.popupForm = NewFormModel(fmt.Sprintf("Expire Messages in '%s'", m.selectedQueue), []string{"Filter (optional, blank = all)"})
			return m, m.popupForm.Init(), true
		}
	case "H":
		dispMsgs := m.getFilteredMessages()
		if row := m.msgTable.SelectedRow(); row != nil && len(dispMsgs) > 0 {
			cursor := m.msgTable.Cursor()
			if cursor >= 0 && cursor < len(dispMsgs) {
				copied := dispMsgs[cursor]
				m.selectedMessage = &copied
				m.auxReturnState = artemisStateMessageList
				m.popupReturnState = artemisStateMessageList
				m.currentState = artemisStateChangePriority
				m.popupForm = NewFormModel(fmt.Sprintf("Change Priority for '%s'", copied.MessageID), []string{"New Priority (0-9)"})
				if len(m.popupForm.inputs) > 0 {
					m.popupForm.inputs[0].SetValue(strconv.Itoa(copied.Priority))
				}
				return m, m.popupForm.Init(), true
			}
		}
	case "p", "P":
		if m.selectedQueue != "" {
			m.timeDeleteVal = m.defaultTimeDeleteVal
			m.timeDeleteUnit = m.defaultTimeDeleteUnit
			if m.timeDeleteVal == "" || m.timeDeleteUnit == "" {
				m.timeDeleteVal, m.timeDeleteUnit = parseDefaultTimeDelete(config.DefaultTimeDelete)
			}
			m.timeDeleteFocus = 0
			m.currentState = artemisStateTimeDeletePopup
			return m, nil, true
		}
	}
	return m, nil, false
}

func (m *ArtemisAppModel) handleMessageDetailKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "H":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		if m.selectedMessage != nil {
			m.auxReturnState = artemisStateMessageDetail
			m.popupReturnState = artemisStateMessageDetail
			m.currentState = artemisStateChangePriority
			m.popupForm = NewFormModel(fmt.Sprintf("Change Priority for '%s'", m.selectedMessage.MessageID), []string{"New Priority (0-9)"})
			if len(m.popupForm.inputs) > 0 {
				m.popupForm.inputs[0].SetValue(strconv.Itoa(m.selectedMessage.Priority))
			}
			return m, m.popupForm.Init()
		}
	case "c":
		if m.selectedMessage != nil {
			if err := clipboard.WriteAll(m.selectedMessage.Body); err != nil {
				m.setActionErr(fmt.Errorf("failed to copy to clipboard: %v", err))
			} else {
				m.setNotice("payload copied to clipboard")
			}
		}
		return m, nil
	case "C":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		if m.selectedMessage != nil {
			m.popupReturnState = artemisStateMessageDetail
			m.currentState = artemisStateCopyMessage
			m.popupForm = NewFormModel("Copy Message", []string{"Destination Queue Name"})
			return m, m.popupForm.Init()
		}
	case "d", "D":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		if m.selectedMessage != nil {
			return m, m.singleMessageActionCmd(m.selectedMessage.MessageID, false, true)
		}
	case "m", "M":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		if m.selectedMessage != nil {
			m.popupReturnState = artemisStateMessageDetail
			m.currentState = artemisStateMoveMessage
			m.popupForm = NewFormModel("Move Message", []string{"Destination Queue Name"})
			return m, m.popupForm.Init()
		}
	case "r", "R":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			return m, nil
		}
		if m.selectedMessage != nil {
			return m, m.singleMessageActionCmd(m.selectedMessage.MessageID, true, true)
		}
	}
	var cmd tea.Cmd
	m.viewport, cmd = m.viewport.Update(msg)
	return m, cmd
}

func (m *ArtemisAppModel) handleJMXAndDiagKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch m.activeTab {
	case TabArtemisJMX:
		return m.handleArtemisJMXTabKey(msg, keyStr)
	case TabJMX:
		return m.handleBrokerJMXTabKey(msg, keyStr)
	case TabRuntime:
		return m.handleRuntimeTabKey(msg, keyStr)
	}
	return m, nil
}

func (m *ArtemisAppModel) handleArtemisJMXTabKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "tab", "right":
		m.artemisJMXSubTab = (m.artemisJMXSubTab + 1) % 3
		return m, m.lazyLoadArtemisJMXSubTab()
	case "shift+tab", "left":
		m.artemisJMXSubTab = (m.artemisJMXSubTab + 2) % 3
		return m, m.lazyLoadArtemisJMXSubTab()
	case "t", "T":
		return m, m.cycleArtemisJMXTargetType()
	case "[":
		return m, m.cycleArtemisJMXTargetItem(-1)
	case "]":
		return m, m.cycleArtemisJMXTargetItem(1)
	}
	switch m.artemisJMXSubTab {
	case jmxSubAttributes:
		_, _, attrRows, _ := m.buildActiveArtemisJMXAttributeRows()
		switch keyStr {
		case "/":
			m.artemisJMXAttrFilterActive = true
			return m, nil
		case "up", "k":
			if m.jmxAttrCursor > 0 {
				m.jmxAttrCursor--
			}
			return m, nil
		case "down", "j":
			if m.jmxAttrCursor < len(attrRows)-1 {
				m.jmxAttrCursor++
			}
			return m, nil
		case "pgup":
			m.jmxAttrCursor = max(0, m.jmxAttrCursor-m.jmxAttrPageSize())
			return m, nil
		case "pgdown":
			if len(attrRows) > 0 {
				m.jmxAttrCursor = min(len(attrRows)-1, m.jmxAttrCursor+m.jmxAttrPageSize())
			}
			return m, nil
		case "e":
			return m.startJMXAttrEdit()
		}
	case jmxSubOperations:
		if keyStr == "enter" {
			return m.triggerJMXOperation(m.currentArtemisJMXTargetType())
		}
		var cmd tea.Cmd
		m.queueOpsTable, cmd = m.queueOpsTable.Update(msg)
		return m, cmd
	case jmxSubChart:
		if keyStr == "c" || keyStr == "C" {
			m.queueChartHistory = queueChartHistory{}
			m.setNotice("queue chart history cleared")
			return m, nil
		}
	}
	return m, nil
}

func (m *ArtemisAppModel) handleBrokerJMXTabKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
	switch keyStr {
	case "tab", "right":
		m.brokerJMXSubTab = (m.brokerJMXSubTab + 1) % 3
		return m, m.lazyLoadBrokerJMXSubTab()
	case "shift+tab", "left":
		m.brokerJMXSubTab = (m.brokerJMXSubTab + 2) % 3
		return m, m.lazyLoadBrokerJMXSubTab()
	}
	switch m.brokerJMXSubTab {
	case jmxSubAttributes:
		_, attrRows, _ := m.buildFilteredBrokerJMXAttributeRows()
		switch keyStr {
		case "/":
			m.brokerJMXAttrFilterActive = true
			return m, nil
		case "up", "k":
			if m.brokerJMXAttrCursor > 0 {
				m.brokerJMXAttrCursor--
			}
			return m, nil
		case "down", "j":
			if m.brokerJMXAttrCursor < len(attrRows)-1 {
				m.brokerJMXAttrCursor++
			}
			return m, nil
		case "pgup":
			m.brokerJMXAttrCursor = max(0, m.brokerJMXAttrCursor-m.jmxAttrPageSize())
			return m, nil
		case "pgdown":
			if len(attrRows) > 0 {
				m.brokerJMXAttrCursor = min(len(attrRows)-1, m.brokerJMXAttrCursor+m.jmxAttrPageSize())
			}
			return m, nil
		case "e":
			return m.startBrokerJMXAttrEdit()
		}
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
			m.setNotice("broker chart history cleared")
			return m, nil
		}
	}
	return m, nil
}

func (m *ArtemisAppModel) handleRuntimeTabKey(msg tea.KeyMsg, keyStr string) (tea.Model, tea.Cmd) {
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
	return m, nil
}
