package ui

import (
	"fmt"
	"sort"
	"strings"

	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/config"
)

func (m *ArtemisAppModel) View() string {
	m.mouseZones.Reset()
	m.tableRegions = m.tableRegions[:0]

	frameW := m.width - 4
	if frameW < 40 {
		frameW = 40
	}

	envStyle := lipgloss.NewStyle().Bold(true)
	if isDangerEnvName(m.env, m.dangerEnv) {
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
	if m.isDisconnected() {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Error).Render(fmt.Sprintf("%s Disconnected", m.host))
	} else if !m.hasConnected {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Warning).Render(fmt.Sprintf("%s Connecting...", m.host))
	} else {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success).Render(fmt.Sprintf("%s Connected%s", m.host, brokerInfoStr))
	}

	logoText := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#8bd5ca")).Render("A M Q C L I")

	const baseX = 2
	topLeft := m.renderTopNav(baseX, 1)
	if m.readOnly {
		topLeft += "  " + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Warning).Render("[READ-ONLY]")
	}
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
		tt, name, _ := m.currentArtemisJMXTarget()
		label := "Queue Inspection"
		switch tt {
		case "address":
			label = "Address Inspection"
		case "acceptor":
			label = "Acceptor Inspection"
		}
		if name != "" {
			return titleStyleLocal.Render(fmt.Sprintf("%s: %s", label, name))
		}
		return titleStyleLocal.Render(label)
	case TabJMX:
		return titleStyleLocal.Render("Broker Diagnostics")
	case TabArtemis:
		fallthrough
	default:
		switch m.currentState {
		case artemisStateTopicDetail:
			topicName := m.selectedTopic
			if m.selectedTopicDetail != nil && m.selectedTopicDetail.Name != "" {
				topicName = m.selectedTopicDetail.Name
			}
			return titleStyleLocal.Render(fmt.Sprintf("Topic Info: %s", topicName))
		case artemisStateSessions:
			if m.selectedConnectionID != "" {
				return titleStyleLocal.Render(fmt.Sprintf("Sessions (Connection: %s)", m.selectedConnectionID))
			}
		case artemisStateSessionDetail:
			if m.selectedSession != nil {
				return titleStyleLocal.Render(fmt.Sprintf("Session Detail: %s", m.selectedSession.ID))
			}
			return titleStyleLocal.Render("Session Detail")
		case artemisStateMessageList:
			filterInfo := ""
			if m.isFiltered && m.filterKeyword != "" {
				filterInfo = lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render(
					fmt.Sprintf(" [Filter: %s (%s)]", m.filterKeyword, m.filterType),
				)
			}
			if pending, found := m.selectedQueuePendingCount(); found && pending > 0 {
				return titleStyleLocal.Render(fmt.Sprintf("Browsing Messages: %s (%d / %d pending)", m.selectedQueue, len(m.getFilteredMessages()), pending)) + filterInfo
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
			{Key: "e", Label: "Sessions"},
			{Key: "O", Label: "Producers"},
			{Key: "U", Label: "Consumers"},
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
		return m.renderArtemisTabBody(frameW, baseX, bodyStartY, margin, topDiv)
	case TabArtemisJMX:
		return m.renderJMXTabBody(frameW, baseX, bodyStartY, margin, topDiv, true)
	case TabJMX:
		return m.renderJMXTabBody(frameW, baseX, bodyStartY, margin, topDiv, false)
	case TabRuntime:
		return m.renderRuntimeTabBody(frameW, baseX, bodyStartY, margin, topDiv)
	}
	return ""
}

func (m *ArtemisAppModel) renderArtemisTabBody(frameW, baseX, bodyStartY int, margin lipgloss.Style, topDiv string) string {
	renderTableWithExtras := func(regionID, tblView string, extras ...string) string {
		var prefixLines []string
		for _, ex := range extras {
			if ex != "" {
				prefixLines = append(prefixLines, ex)
			}
		}
		if len(prefixLines) == 0 {
			m.recordTableRegion(regionID, tblView, baseX, bodyStartY, frameW, true)
			return margin.Render(RenderTableBand(tblView, frameW))
		}
		prefix := strings.Join(prefixLines, "\n")
		prefixH := countLines(prefix)
		m.recordTableRegion(regionID, tblView, baseX, bodyStartY+prefixH, frameW, true)
		return margin.Render(prefix + "\n" + RenderTableBand(tblView, frameW))
	}

	switch m.currentState {
	case artemisStateStatus:
		return margin.Render(topDiv + "\n" + m.renderStatusView(frameW, baseX, bodyStartY+1))
	case artemisStateBrokerDiagram:
		return margin.Render(topDiv + "\n" + m.renderBrokerDiagramView(frameW, baseX, bodyStartY+1))
	case artemisStateList:
		tblView := RenderStyledTable(m.queueTable, styleArtemisQueueCell)
		return renderTableWithExtras("queues", tblView, m.renderInlineTableFilterBar(artemisStateList, frameW))
	case artemisStateTopics:
		tblView := RenderStyledTable(m.topicTable, styleTopicCell)
		return renderTableWithExtras("topics", tblView, m.renderInlineTableFilterBar(artemisStateTopics, frameW))
	case artemisStateTopicDetail:
		return margin.Render(topDiv + "\n" + m.renderTopicDetail(frameW, baseX, bodyStartY+1))
	case artemisStateAddresses:
		tblView := RenderStyledTable(m.addressesTable, styleArtemisAddressCell)
		return renderTableWithExtras("addresses", tblView, m.renderInlineTableFilterBar(artemisStateAddresses, frameW))
	case artemisStateConnections:
		tblView := RenderStyledTable(m.connectionsTable, styleArtemisConnectionCell)
		return renderTableWithExtras("connections", tblView, m.renderConnectionsWarningBadge(frameW), m.renderInlineTableFilterBar(artemisStateConnections, frameW))
	case artemisStateConsumers:
		tblView := RenderStyledTable(m.allConsumersTable, styleConsumerCell)
		return renderTableWithExtras("allConsumers", tblView, m.renderInlineTableFilterBar(artemisStateConsumers, frameW))
	case artemisStateProducers:
		tblView := RenderStyledTable(m.allProducersTable, styleProducerCell)
		return renderTableWithExtras("allProducers", tblView, m.renderInlineTableFilterBar(artemisStateProducers, frameW))
	case artemisStateSessions:
		tblView := RenderStyledTable(m.sessionsTable, styleSessionCell)
		return renderTableWithExtras("sessions", tblView, m.renderInlineTableFilterBar(artemisStateSessions, frameW))
	case artemisStateSessionDetail:
		return margin.Render(topDiv + "\n" + m.renderSessionDetail(frameW, baseX, bodyStartY+1))
	case artemisStateMessageList:
		tblView := RenderStyledTable(m.msgTable, styleMessageCell)
		m.recordTableRegion("messages", tblView, baseX, bodyStartY, frameW, true)
		return margin.Render(RenderTableBand(tblView, frameW))
	case artemisStateMessageDetail:
		return m.renderArtemisMessageDetailBody(frameW, margin, topDiv)
	case artemisStateCreateQueue:
		return margin.Render(topDiv + "\n" + m.createQueueForm.View())
	case artemisStateCreateAddress:
		return margin.Render(topDiv + "\n" + m.createAddressForm.View())
	case artemisStateConfirmDeleteAddress:
		return margin.Render(topDiv + "\n" + m.renderConfirmDeleteAddress())
	case artemisStateSearch:
		return margin.Render(topDiv + "\n" + m.searchForm.View())
	case artemisStateConfirmMultiDelete:
		return margin.Render(topDiv + "\n" + m.renderConfirmMultiDelete())
	case artemisStateTimeDeletePopup:
		return margin.Render(topDiv + "\n" + m.viewTimeDeletePopup())
	case artemisStateQueueInfo:
		return margin.Render(topDiv + "\n" + m.renderQueueInfoAt(frameW, baseX, bodyStartY+1))
	default:
		if isGenericPopupState(m.currentState) {
			return margin.Render(topDiv + "\n" + m.popupForm.View())
		}
		return ""
	}
}

func (m *ArtemisAppModel) renderArtemisMessageDetailBody(frameW int, margin lipgloss.Style, topDiv string) string {
	if m.selectedMessage == nil {
		return margin.Render(topDiv)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Destination:   queue://%s\n", m.selectedQueue)
	fmt.Fprintf(&b, "Message ID:    %s\n", m.selectedMessage.MessageID)
	fmt.Fprintf(&b, "Correlation:   %s\n", m.selectedMessage.CorrelationID)
	fmt.Fprintf(&b, "Priority:      %d\n", m.selectedMessage.Priority)
	fmt.Fprintf(&b, "Timestamp:     %s\n\n", m.selectedMessage.Timestamp.String())
	fmt.Fprintf(&b, "--- Properties ---\n")
	propKeys := make([]string, 0, len(m.selectedMessage.Properties))
	for k := range m.selectedMessage.Properties {
		propKeys = append(propKeys, k)
	}
	sort.Strings(propKeys)
	for _, k := range propKeys {
		fmt.Fprintf(&b, "%s: %s\n", k, m.selectedMessage.Properties[k])
	}
	fmt.Fprintf(&b, "\n--- Payload ---\n%s\n", m.selectedMessage.Body)
	m.viewport.SetContent(wrapText(b.String(), frameW-4))
	return margin.Render(topDiv + "\n" + lipgloss.NewStyle().Padding(1, 1).Render(m.viewport.View()))
}

func (m *ArtemisAppModel) renderJMXTabBody(frameW, baseX, bodyStartY int, margin lipgloss.Style, topDiv string, isQueue bool) string {
	if m.currentState == artemisStateJMXOpExec {
		if m.jmxOpConfirmPending {
			return margin.Render(topDiv + "\n" + m.renderJMXOpConfirm())
		}
		return margin.Render(topDiv + "\n" + m.popupForm.View())
	}
	if m.currentState == artemisStateJMXAttrEdit {
		return margin.Render(topDiv + "\n" + m.renderJMXAttrEdit())
	}
	if m.jmxOpResultOpen {
		return margin.Render(topDiv + "\n" + m.renderJMXOpResult(frameW))
	}
	if isQueue {
		switch m.artemisJMXSubTab {
		case jmxSubOperations:
			return margin.Render(m.renderJMXOperationsView(m.currentArtemisJMXTargetType(), frameW, baseX, bodyStartY))
		case jmxSubChart:
			return margin.Render(topDiv + "\n" + m.renderQueueChartView(frameW))
		default:
			return margin.Render(topDiv) + "\n" + m.renderArtemisJMXAttributes(frameW)
		}
	}
	switch m.brokerJMXSubTab {
	case jmxSubOperations:
		return margin.Render(m.renderJMXOperationsView("broker", frameW, baseX, bodyStartY))
	case jmxSubChart:
		return margin.Render(topDiv + "\n" + m.renderBrokerChartView(frameW))
	default:
		return margin.Render(topDiv) + "\n" + m.renderJMXDiagnosticsAttributes(frameW)
	}
}

func (m *ArtemisAppModel) renderRuntimeTabBody(frameW, baseX, bodyStartY int, margin lipgloss.Style, topDiv string) string {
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

func (m *ArtemisAppModel) renderArtemisJMXAttributes(contentW int) string {
	title, subtitle, rows, total := m.buildActiveArtemisJMXAttributeRows()
	if title == "" {
		tt := m.currentArtemisJMXTargetType()
		return lipgloss.NewStyle().MarginLeft(2).Render(
			m.renderArtemisJMXTargetBanner() + fmt.Sprintf("\n\n  No %s selected for inspection.", tt),
		)
	}
	filterBar := m.renderArtemisJMXTargetBanner() + "   " + m.renderJMXAttrFilterBar(m.artemisJMXAttrFilterActive, m.artemisJMXAttrFilter, len(rows), total)
	return m.renderWindowedAttributeTable(title, subtitle, rows, contentW, m.jmxAttrCursor, filterBar)
}

func (m *ArtemisAppModel) renderJMXDiagnosticsAttributes(contentW int) string {
	mbeanTitle, rows, total := m.buildFilteredBrokerJMXAttributeRows()
	filterBar := m.renderJMXAttrFilterBar(m.brokerJMXAttrFilterActive, m.brokerJMXAttrFilter, len(rows), total)
	return m.renderWindowedAttributeTable(mbeanTitle, "Broker Diagnostics ([↑/↓] Select, [e] Edit Writable)", rows, contentW, m.brokerJMXAttrCursor, filterBar)
}

func (m *ArtemisAppModel) renderShortcuts(contentW, baseX, baseY int) string {
	return FormatShortcutBarWithZones(m.shortcutGroupsForState(), contentW, baseX, baseY, &m.mouseZones)
}

func (m *ArtemisAppModel) shortcutGroupsForState() []ShortcutItem {
	switch m.activeTab {
	case TabRuntime:
		return m.runtimeShortcutItems()
	case TabArtemisJMX:
		return m.artemisJMXShortcutItems()
	case TabJMX:
		return m.brokerJMXShortcutItems()
	case TabArtemis:
		fallthrough
	default:
		return m.artemisMainShortcutItems()
	}
}

func (m *ArtemisAppModel) runtimeShortcutItems() []ShortcutItem {
	if m.threadDetailOpen {
		return []ShortcutItem{
			{Key: "↑/↓", Label: "Scroll"},
			{Key: "Esc", Label: "Close"},
			{Key: "q", Label: "Quit"},
		}
	}
	switch m.runtimeSubTab {
	case runtimeSubSysProps:
		return []ShortcutItem{
			{Key: "/", Label: "Filter"},
			{Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	case runtimeSubThreads:
		return []ShortcutItem{
			{Key: "Enter", Label: "Stack Trace"},
			{Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	default:
		return []ShortcutItem{
			{Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	}
}

func (m *ArtemisAppModel) artemisJMXShortcutItems() []ShortcutItem {
	if m.currentState == artemisStateJMXOpExec {
		if m.jmxOpConfirmPending {
			return []ShortcutItem{
				{Key: "y", Label: "Confirm"},
				{Key: "n/Esc", Label: "Cancel"},
			}
		}
		return []ShortcutItem{
			{Key: "Enter", Label: "Execute"},
			{Key: "Tab", Label: "Next Field"},
			{Key: "Esc", Label: "Cancel"},
		}
	}
	if m.currentState == artemisStateJMXAttrEdit {
		if m.jmxEditConfirmStep {
			return []ShortcutItem{
				{Key: "y/Enter", Label: "Confirm"},
				{Key: "n/Esc", Label: "Cancel"},
			}
		}
		return []ShortcutItem{
			{Key: "Enter", Label: "Submit"},
			{Key: "Tab", Label: "Next Field"},
			{Key: "Esc", Label: "Cancel"},
		}
	}
	if m.jmxOpResultOpen {
		return []ShortcutItem{
			{Key: "↑/↓", Label: "Scroll"},
			{Key: "Esc", Label: "Close"},
			{Key: "q", Label: "Quit"},
		}
	}
	switch m.artemisJMXSubTab {
	case jmxSubOperations:
		return []ShortcutItem{
			{Key: "t", Label: "Target"},
			{Key: "[/]", Label: "Item"},
			{Key: "Enter", Label: "Execute"},
			{Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	case jmxSubChart:
		return []ShortcutItem{
			{Key: "t", Label: "Target"},
			{Key: "[/]", Label: "Item"},
			{Key: "c", Label: "Clear"},
			{Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	default:
		items := []ShortcutItem{
			{Key: "t", Label: "Target"},
			{Key: "[/]", Label: "Item"},
			{Key: "/", Label: "Filter"},
			{Key: "↑/↓", Label: "Select"},
			{Key: "e", Label: "Edit"},
			{Key: "R", Label: "Refresh"},
		}
		if m.currentArtemisJMXTargetType() == "queue" && m.inspectedQueueName() != "" {
			items = append(items, ShortcutItem{Key: "o", Label: "Snapshot(Queue)"})
		} else {
			items = append(items, ShortcutItem{Key: "o", Label: "Snapshot(Full)"})
		}
		return append(items, ShortcutItem{Key: "Esc", Label: "Back"}, ShortcutItem{Key: "q", Label: "Quit"})
	}
}

func (m *ArtemisAppModel) brokerJMXShortcutItems() []ShortcutItem {
	if m.currentState == artemisStateJMXOpExec {
		if m.jmxOpConfirmPending {
			return []ShortcutItem{
				{Key: "y", Label: "Confirm"},
				{Key: "n/Esc", Label: "Cancel"},
			}
		}
		return []ShortcutItem{
			{Key: "Enter", Label: "Execute"},
			{Key: "Tab", Label: "Next Field"},
			{Key: "Esc", Label: "Cancel"},
		}
	}
	if m.currentState == artemisStateJMXAttrEdit {
		if m.jmxEditConfirmStep {
			return []ShortcutItem{
				{Key: "y/Enter", Label: "Confirm"},
				{Key: "n/Esc", Label: "Cancel"},
			}
		}
		return []ShortcutItem{
			{Key: "Enter", Label: "Submit"},
			{Key: "Tab", Label: "Next Field"},
			{Key: "Esc", Label: "Cancel"},
		}
	}
	if m.jmxOpResultOpen {
		return []ShortcutItem{
			{Key: "↑/↓", Label: "Scroll"},
			{Key: "Esc", Label: "Close"},
			{Key: "q", Label: "Quit"},
		}
	}
	switch m.brokerJMXSubTab {
	case jmxSubOperations:
		return []ShortcutItem{
			{Key: "Enter", Label: "Execute"},
			{Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	case jmxSubChart:
		return []ShortcutItem{
			{Key: "c", Label: "Clear"},
			{Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	default:
		return []ShortcutItem{
			{Key: "/", Label: "Filter"},
			{Key: "↑/↓", Label: "Select"},
			{Key: "e", Label: "Edit"},
			{Key: "o", Label: "Snapshot(Full)"},
			{Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	}
}

func (m *ArtemisAppModel) artemisMainShortcutItems() []ShortcutItem {
	switch m.currentState {
	case artemisStateStatus:
		return []ShortcutItem{
			{Key: "↑/↓", Label: "Scroll"}, {Key: "v", Label: "Toggle Network"}, {Key: "t", Label: "Topology"},
			{Key: "W", Label: "Snapshot"}, {Key: "R", Label: "Refresh"}, {Key: "Esc", Label: "Queues"},
			{Key: "q", Label: "Quit"},
		}
	case artemisStateBrokerDiagram:
		return []ShortcutItem{
			{Key: "x", Label: "Internal"}, {Key: "d", Label: "Queues"}, {Key: "t", Label: "Topology"},
			{Key: "/", Label: "Filter"}, {Key: "↑/↓", Label: "Scroll"}, {Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Queues"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateList:
		return []ShortcutItem{
			{Key: "Enter", Label: "Browse"}, {Key: "I", Label: "Info"}, {Key: "C", Label: "Create"},
			{Key: "S", Label: "Send"}, {Key: "D", Label: "Delete"}, {Key: "p", Label: "Purge"},
			{Key: "P", Label: "Pause"}, {Key: "E", Label: "Expire"}, {Key: "R", Label: "Reset"},
			{Key: "M", Label: "MoveAll"}, {Key: "Y", Label: "RetryAll"}, {Key: "/", Label: "Filter"},
			{Key: "s", Label: "Sort"}, {Key: "W", Label: "Snapshot"}, {Key: "r", Label: "Refresh"},
			{Key: "q", Label: "Quit"},
		}
	case artemisStateTopics:
		return []ShortcutItem{
			{Key: "Enter", Label: "View Sub/Prod"}, {Key: "C", Label: "Create"}, {Key: "S", Label: "Send"},
			{Key: "D", Label: "Delete"}, {Key: "/", Label: "Filter"}, {Key: "s", Label: "Sort"},
			{Key: "Esc", Label: "Queues"}, {Key: "R", Label: "Refresh"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateTopicDetail:
		return []ShortcutItem{
			{Key: "Esc", Label: "Back"}, {Key: "Tab", Label: "Switch Sub/Prod"},
			{Key: "R", Label: "Refresh"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateAddresses:
		return []ShortcutItem{
			{Key: "C", Label: "Create"}, {Key: "D", Label: "Delete"}, {Key: "Q", Label: "NewQueue"},
			{Key: "S", Label: "Send"}, {Key: "P", Label: "Pause"}, {Key: "/", Label: "Filter"},
			{Key: "s", Label: "Sort"}, {Key: "R", Label: "Refresh"}, {Key: "Esc", Label: "Back"},
			{Key: "q", Label: "Quit"},
		}
	default:
		return m.artemisClientAndMsgShortcutItems()
	}
}

func (m *ArtemisAppModel) artemisClientAndMsgShortcutItems() []ShortcutItem {
	switch m.currentState {
	case artemisStateConnections:
		return []ShortcutItem{
			{Key: "Enter", Label: "Sessions"}, {Key: "d/x", Label: "Disconnect"}, {Key: "/", Label: "Filter"},
			{Key: "s", Label: "Sort"}, {Key: "R", Label: "Refresh"}, {Key: "Esc", Label: "Back"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateProducers:
		return []ShortcutItem{
			{Key: "/", Label: "Filter"}, {Key: "s", Label: "Sort"}, {Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateSessions:
		return []ShortcutItem{
			{Key: "Enter", Label: "Detail"}, {Key: "d/x", Label: "Close"}, {Key: "/", Label: "Filter"},
			{Key: "s", Label: "Sort"}, {Key: "R", Label: "Refresh"}, {Key: "Esc", Label: "Back"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateSessionDetail:
		return []ShortcutItem{
			{Key: "Tab", Label: "Switch Con/Prod"}, {Key: "R", Label: "Refresh"},
			{Key: "Esc", Label: "Back"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateConsumers:
		return []ShortcutItem{
			{Key: "d/x", Label: "Close Consumer"}, {Key: "/", Label: "Filter"}, {Key: "s", Label: "Sort"},
			{Key: "R", Label: "Refresh"}, {Key: "Esc", Label: "Back"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateMessageList:
		return []ShortcutItem{
			{Key: "Esc", Label: "Back"}, {Key: "Enter", Label: "Detail"}, {Key: "C", Label: "Copy"},
			{Key: "m", Label: "Move"}, {Key: "M", Label: "MoveAll"}, {Key: "Y", Label: "RetryAll"},
			{Key: "E", Label: "Expire"}, {Key: "H", Label: "Priority"}, {Key: "D", Label: "Delete"},
			{Key: "P", Label: "TimeDelete"}, {Key: "/", Label: "Search"}, {Key: "Space", Label: "Select"},
			{Key: "R", Label: "Refresh"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateMessageDetail:
		return []ShortcutItem{
			{Key: "Esc", Label: "Back"}, {Key: "c", Label: "Clip"}, {Key: "C", Label: "Copy Queue"},
			{Key: "H", Label: "Priority"}, {Key: "D", Label: "Delete"}, {Key: "M", Label: "Move"},
			{Key: "R", Label: "Retry"}, {Key: "q", Label: "Quit"},
		}
	case artemisStateQueueInfo:
		return []ShortcutItem{
			{Key: "Esc", Label: "Back"}, {Key: "Tab", Label: "Switch Con/Prod"},
			{Key: "O", Label: "Snapshot"}, {Key: "R", Label: "Refresh"}, {Key: "q", Label: "Quit"},
		}
	default:
		return []ShortcutItem{{Key: "Esc", Label: "Cancel"}}
	}
}

func (m *ArtemisAppModel) renderFooter(frameW int, connPart string, baseX, startY int) string {
	g := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render
	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")

	timeStr := "-"
	if !m.lastUpdated.IsZero() {
		timeStr = m.lastUpdated.Format("2006-01-02 15:04:05")
	}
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
	} else if m.statusNotice != "" {
		notice := lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Success).Render(fmt.Sprintf("✔ %s", m.statusNotice))
		footerOk = lipgloss.JoinVertical(lipgloss.Left, footerOk, notice)
	}

	return footerOk
}

func (m *ArtemisAppModel) recalculateTableWidths() {
	if m.width <= 0 {
		return
	}
	innerUsableWidth := m.width - 10
	if innerUsableWidth < 40 {
		innerUsableWidth = 40
	}
	m.resizeResourceTables(innerUsableWidth)
	m.resizeClientTables(innerUsableWidth)
	m.resizeDetailTables(innerUsableWidth)
	m.resizeSubTabTables(innerUsableWidth)
}

func (m *ArtemisAppModel) resizeResourceTables(innerUsableWidth int) {
	fixedW := 12 + 8 + 7 + 13 + 21 + 14 + 13 + 9*2 // 7 fixed cols + 9*2 padding
	slack := innerUsableWidth - fixedW
	if slack < 24 {
		slack = 24
	}
	qNames := make([]string, len(m.queues))
	qAddrs := make([]string, len(m.queues))
	for i, q := range m.queues {
		name := q.Name
		if q.Paging {
			name = "[PAGING] " + name
		} else if q.Paused {
			name = "[PAUSED] " + name
		}
		qNames[i] = name
		qAddrs[i] = q.Address
	}
	qNameW, addrW := distributeTwoFlexColumns(slack, 32, 28, 12, 12, qNames, qAddrs)

	m.queueTable.SetColumns([]table.Column{
		{Title: "Name", Width: qNameW},
		{Title: "Address", Width: addrW},
		{Title: "Routing Type", Width: 12},
		{Title: "Filter", Width: 8},
		{Title: "Durable", Width: 7},
		{Title: fmt.Sprintf("%13s", "Max Consumers"), Width: 13},
		{Title: "Purge On No Consumers", Width: 21},
		{Title: fmt.Sprintf("%14s", "Consumer Count"), Width: 14},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
	})

	rtW := 18
	addrNames := make([]string, len(m.addresses))
	for i, a := range m.addresses {
		name := a.Name
		if a.Paused {
			name += " [PAUSED]"
		}
		addrNames[i] = name
		if w := len(strings.Join(a.RoutingTypes, ", ")) + 2; w > rtW && w <= 26 {
			rtW = w
		}
	}
	addrFixed := rtW + 11 + 13 + 22 + 7 + 12 + 7*2
	addrSlack := computeDynamicColumnWidth(innerUsableWidth, addrFixed, 46, 10, addrNames)
	m.addressesTable.SetColumns([]table.Column{
		{Title: "Address", Width: addrSlack},
		{Title: "Routing Types", Width: rtW},
		{Title: fmt.Sprintf("%11s", "Queue Count"), Width: 11},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
		{Title: fmt.Sprintf("%22s", "Address Memory Limit %"), Width: 22},
		{Title: "Paging", Width: 7},
		{Title: fmt.Sprintf("%12s", "Address Size"), Width: 12},
	})

	topicNames := make([]string, len(m.topics))
	for i, t := range m.topics {
		topicNames[i] = t.Name
	}
	topNameW := computeDynamicNameWidth(innerUsableWidth, 44, topicNames)
	m.topicTable.SetColumns([]table.Column{
		{Title: "Name", Width: topNameW},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
	})

	seqW := computeSeqColWidth(len(m.messages), 7)
	msgSlack := innerUsableWidth - (seqW + 12 + 8 + 12 + 24 + 10 + 8*2)
	msgIDs := make([]string, len(m.messages))
	corrIDs := make([]string, len(m.messages))
	for i, msg := range m.messages {
		msgIDs[i] = msg.MessageID
		corrIDs[i] = msg.CorrelationID
	}
	msgIDW, msgCorrW := distributeTwoFlexColumns(msgSlack, 46, 36, 12, 14, msgIDs, corrIDs)
	m.msgTable.SetColumns([]table.Column{
		{Title: "SEQ", Width: seqW},
		{Title: "Message ID", Width: msgIDW},
		{Title: "Correlation ID", Width: msgCorrW},
		{Title: "Persistence", Width: 12},
		{Title: "Priority", Width: 8},
		{Title: "Redelivered", Width: 12},
		{Title: "Timestamp", Width: 24},
		{Title: "Action", Width: 10},
	})
}

func (m *ArtemisAppModel) resizeClientTables(innerUsableWidth int) {
	connClientIDs := make([]string, len(m.connections))
	for i, c := range m.connections {
		cid := strings.TrimSpace(c.ClientID)
		if cid == "" {
			cid = c.Name
		}
		connClientIDs[i] = cid
	}
	if innerUsableWidth < 150 {
		// Compact 8-column layout so standard 120-column terminals fit without right-edge clipping.
		frameW := m.width - 4
		if frameW < 40 {
			frameW = 40
		}
		const fixedCompact = 6 + 8 + 13 + 15 + 14 + 10 + 19 + 8*2 // 101
		connSlack := computeDynamicColumnWidth(frameW, fixedCompact, 28, 12, connClientIDs)
		m.connectionsTable.SetColumns([]table.Column{
			{Title: "Client ID", Width: connSlack},
			{Title: "Users", Width: 6},
			{Title: "Protocol", Width: 8},
			{Title: "Session Count", Width: 13},
			{Title: "Remote Address", Width: 15},
			{Title: "Local Address", Width: 14},
			{Title: "Session ID", Width: 10},
			{Title: "Creation Time", Width: 19},
		})
	} else {
		const fixedWide = 12 + 10 + 13 + 22 + 20 + 14 + 28 + 8*2
		connSlack := computeDynamicColumnWidth(innerUsableWidth, fixedWide, 36, 12, connClientIDs)
		m.connectionsTable.SetColumns([]table.Column{
			{Title: "Client ID", Width: connSlack},
			{Title: "Users", Width: 12},
			{Title: "Protocol", Width: 10},
			{Title: "Session Count", Width: 13},
			{Title: "Remote Address", Width: 22},
			{Title: "Local Address", Width: 20},
			{Title: "Session ID", Width: 14},
			{Title: "Creation Time", Width: 28},
		})
	}

	consIDs := make([]string, len(m.globalConsumers))
	consQueues := make([]string, len(m.globalConsumers))
	consSessions := make([]string, len(m.globalConsumers))
	consFilters := make([]string, len(m.globalConsumers))
	consAddrs := make([]string, len(m.globalConsumers))
	for i, c := range m.globalConsumers {
		consIDs[i] = c.ConsumerID
		consQueues[i] = c.DestinationName
		consSessions[i] = c.SessionID
		consFilters[i] = c.Filter
		consAddrs[i] = c.RemoteAddress
	}
	consQueueW := fitSecondaryColWidth(consQueues, 12, 32)
	consSessW := fitSecondaryColWidth(consSessions, 12, 32)
	consFilterW := fitSecondaryColWidth(consFilters, 8, 24)
	consAddrW := fitSecondaryColWidth(consAddrs, 16, 26)
	allConSlack := computeDynamicColumnWidth(innerUsableWidth, consQueueW+consSessW+20+consFilterW+consAddrW+6*2, 36, 13, consIDs)
	m.allConsumersTable.SetColumns([]table.Column{
		{Title: "Consumer ID", Width: allConSlack},
		{Title: "Queue Name", Width: consQueueW},
		{Title: "Session ID", Width: consSessW},
		{Title: "Creation Time", Width: 20},
		{Title: "Filter", Width: consFilterW},
		{Title: "Remote Address", Width: consAddrW},
	})

	prodIDs := make([]string, len(m.globalProducers))
	prodDests := make([]string, len(m.globalProducers))
	prodAddrs := make([]string, len(m.globalProducers))
	prodConns := make([]string, len(m.globalProducers))
	for i, p := range m.globalProducers {
		prodIDs[i] = p.ProducerID
		prodDests[i] = p.DestinationName
		prodAddrs[i] = p.RemoteAddress
		prodConns[i] = p.ConnectionID
	}
	prodDestW := fitSecondaryColWidth(prodDests, 13, 32)
	prodAddrW := fitSecondaryColWidth(prodAddrs, 16, 26)
	prodConnW := fitSecondaryColWidth(prodConns, 15, 32)
	allProdSlack := computeDynamicColumnWidth(innerUsableWidth, prodDestW+prodAddrW+12+12+prodConnW+6*2, 36, 13, prodIDs)
	m.allProducersTable.SetColumns([]table.Column{
		{Title: "Producer ID", Width: allProdSlack},
		{Title: "Destination", Width: prodDestW},
		{Title: "Remote Address", Width: prodAddrW},
		{Title: "Sent", Width: 12},
		{Title: "User", Width: 12},
		{Title: "Connection ID", Width: prodConnW},
	})

	sessIDs := make([]string, len(m.sessions))
	sessConns := make([]string, len(m.sessions))
	sessUsers := make([]string, len(m.sessions))
	for i, s := range m.sessions {
		sessIDs[i] = s.ID
		sessConns[i] = s.ConnectionID
		sessUsers[i] = s.User
	}
	sessConnW := fitSecondaryColWidth(sessConns, 15, 32)
	sessUserW := fitSecondaryColWidth(sessUsers, 8, 20)
	sessSlack := computeDynamicColumnWidth(innerUsableWidth, sessConnW+sessUserW+10+10+20+6*2, 36, 12, sessIDs)
	m.sessionsTable.SetColumns([]table.Column{
		{Title: "Session ID", Width: sessSlack},
		{Title: "Connection ID", Width: sessConnW},
		{Title: "User", Width: sessUserW},
		{Title: fmt.Sprintf("%10s", "Consumers"), Width: 10},
		{Title: fmt.Sprintf("%10s", "Producers"), Width: 10},
		{Title: "Creation Time", Width: 20},
	})
}

func (m *ArtemisAppModel) resizeDetailTables(innerUsableWidth int) {
	m.fitArtemisDetailTableColumns()

	sessConSlack := innerUsableWidth - (20 + 22 + 20) - 12
	if sessConSlack < 28 {
		sessConSlack = 28
	}
	scIDW := sessConSlack / 2
	scQueueW := sessConSlack - scIDW
	if scIDW > 32 {
		scIDW = 32
	}
	if scQueueW > 32 {
		scQueueW = 32
	}
	if scIDW < 14 {
		scIDW = 14
	}
	if scQueueW < 14 {
		scQueueW = 14
	}
	m.sessionConsumersTable.SetColumns([]table.Column{
		{Title: "Consumer ID", Width: scIDW},
		{Title: "Queue Name", Width: scQueueW},
		{Title: "Filter", Width: 20},
		{Title: "Remote Address", Width: 22},
		{Title: "Creation Time", Width: 20},
	})

	sessProdSlack := innerUsableWidth - (22 + 10 + 16) - 12
	if sessProdSlack < 28 {
		sessProdSlack = 28
	}
	spIDW := sessProdSlack / 2
	spDestW := sessProdSlack - spIDW
	if spIDW > 32 {
		spIDW = 32
	}
	if spDestW > 32 {
		spDestW = 32
	}
	if spIDW < 14 {
		spIDW = 14
	}
	if spDestW < 14 {
		spDestW = 14
	}
	m.sessionProducersTable.SetColumns([]table.Column{
		{Title: "Producer ID", Width: spIDW},
		{Title: "Destination", Width: spDestW},
		{Title: "Remote Address", Width: 22},
		{Title: fmt.Sprintf("%10s", "Sent"), Width: 10},
		{Title: "User", Width: 16},
	})
}

func (m *ArtemisAppModel) fitArtemisDetailTableColumns() {
	maxW := detailTableMaxWidth(m.width)
	m.consumersTable.SetColumns(fitDetailConsumerColumns(m.consumersTable.Rows(), maxW))
	m.queueProducersTable.SetColumns(fitDetailProducerColumns(m.queueProducersTable.Rows(), maxW))
	m.topicProducersTable.SetColumns(fitDetailProducerColumns(m.topicProducersTable.Rows(), maxW))
	m.topicSubscribersTable.SetColumns(fitDetailSubscriberColumns(m.topicSubscribersTable.Rows(), maxW))
}

func (m *ArtemisAppModel) resizeSubTabTables(innerUsableWidth int) {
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

func (m *ArtemisAppModel) recalculateTableHeights() {
	if m.height <= 0 {
		return
	}
	mainH := m.height - 12
	if mainH < 8 {
		mainH = 8
	}
	subH := m.height - 14
	if subH < 8 {
		subH = 8
	}
	dualH := (m.height - 24) / 2
	if dualH < 6 {
		dualH = 6
	}

	m.queueTable.SetHeight(mainH)
	m.topicTable.SetHeight(mainH)
	m.addressesTable.SetHeight(mainH)
	m.connectionsTable.SetHeight(mainH)
	m.sessionsTable.SetHeight(mainH)
	m.allProducersTable.SetHeight(mainH)
	m.allConsumersTable.SetHeight(mainH)
	m.msgTable.SetHeight(mainH)

	m.queueOpsTable.SetHeight(subH)
	m.brokerOpsTable.SetHeight(subH)
	m.sysPropsTable.SetHeight(subH)
	m.threadsTable.SetHeight(subH)

	m.consumersTable.SetHeight(dualH)
	m.queueProducersTable.SetHeight(dualH)
	m.topicSubscribersTable.SetHeight(dualH)
	m.topicProducersTable.SetHeight(dualH)
	m.sessionConsumersTable.SetHeight(dualH)
	m.sessionProducersTable.SetHeight(dualH)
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
	focusedBtnStyleLocal := lipgloss.NewStyle().Foreground(AppTheme.Background).Background(AppTheme.Secondary).Bold(true).Padding(0, 1)

	if m.confirmFocus == 0 {
		okStyle = focusedBtnStyleLocal
	} else {
		cancelStyle = focusedBtnStyleLocal
	}

	buttons := lipgloss.JoinHorizontal(lipgloss.Center, okStyle.Render("[  OK  ]"), "      ", cancelStyle.Render("[ Cancel ]"))
	content := lipgloss.JoinVertical(lipgloss.Left, title, "", body, "", buttons)
	return lipgloss.NewStyle().
		Border(appBorder).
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
	if qd.Paging {
		pagingStatus = "ACTIVE (PAGING)"
	}
	fmt.Fprintf(&b, "%s  %s %-20s    %s %s\n", indent, lbl(" Paging Status "), pagingStatus, lbl(" Scheduled Count "), formatWithCommas(qd.ScheduledCount))
	fmt.Fprintf(&b, "%s  %s %-20s    %s %s\n", indent, lbl(" Messages Added "), formatWithCommas(qd.MessagesAdded), lbl(" Messages Acked "), formatWithCommas(qd.MessagesAcknowledged))
	fmt.Fprintf(&b, "%s  %s %-20d    %s %d\n", indent, lbl(" Delivering Count "), qd.DeliveringCount, lbl(" Messages Expired "), qd.MessagesExpired)
	fmt.Fprintf(&b, "%s  %s %-20d\n\n", indent, lbl(" Messages Killed "), qd.MessagesKilled)

	fmt.Fprintf(&b, "%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Consumers ] "))
	statsStr := b.String()

	consY := startY + countLines(statsStr)
	var tableStr string
	if len(qd.Consumers) == 0 {
		tableStr = fmt.Sprintf("\n%s  No active consumers.\n", indent)
	} else {
		rawTbl := RenderStyledTable(m.consumersTable, styleDetailConsumerCell)
		var tableW int
		tableStr, tableW = RenderIndentedTableBand(rawTbl, contentW, detailTableIndent)
		m.recordTableRegion("consumers", rawTbl, baseX+detailTableIndent, consY, tableW, true)
	}

	if len(qd.Producers) == 0 {
		return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr)
	}

	prodHeader := fmt.Sprintf("\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Producers ] "))
	prodY := consY + countLines(tableStr) + countLines(prodHeader)
	rawProdTbl := RenderStyledTable(m.queueProducersTable, styleDetailProducerCell)
	prodTableStr, prodTableW := RenderIndentedTableBand(rawProdTbl, contentW, detailTableIndent)
	m.recordTableRegion("producers", rawProdTbl, baseX+detailTableIndent, prodY, prodTableW, true)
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
		rawTbl := RenderStyledTable(m.topicSubscribersTable, styleDetailSubscriberCell)
		var tableW int
		tableStr, tableW = RenderIndentedTableBand(rawTbl, contentW, detailTableIndent)
		m.recordTableRegion("topicSubs", rawTbl, baseX+detailTableIndent, subsY, tableW, true)
	}

	if len(td.Producers) == 0 {
		return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr)
	}

	prodHeader := fmt.Sprintf("\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Producers ] "))
	prodsY := subsY + countLines(tableStr) + countLines(prodHeader)
	rawProdTbl := RenderStyledTable(m.topicProducersTable, styleDetailProducerCell)
	prodTableStr, prodTableW := RenderIndentedTableBand(rawProdTbl, contentW, detailTableIndent)
	m.recordTableRegion("topicProds", rawProdTbl, baseX+detailTableIndent, prodsY, prodTableW, true)

	return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr, prodHeader, prodTableStr)
}

func (m *ArtemisAppModel) renderJMXOperationsView(targetType string, frameW, baseX, startY int) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	warnSt := lipgloss.NewStyle().Foreground(AppTheme.Warning)

	var headerLeft string
	var tblView string
	var opCount int
	var regionID string

	switch targetType {
	case "queue":
		qName := m.inspectedQueueName()
		if qName == "" {
			return RenderDivider(frameW, AppTheme.Primary) + "\n" + m.renderArtemisJMXTargetBanner() + "\n\n  No queue selected for inspection."
		}
		opCount = len(m.queueOps)
		headerLeft = titleSt.Render(fmt.Sprintf("Queue Operations: %s", qName)) + mutedSt.Render(fmt.Sprintf(" (%d)  ", opCount)) + m.renderArtemisJMXTargetBanner()
		tblView = RenderStyledTable(m.queueOpsTable, styleJMXOpCell)
		regionID = "queueOps"
	case "address":
		addrName := m.inspectedAddressName()
		if addrName == "" {
			return RenderDivider(frameW, AppTheme.Primary) + "\n" + m.renderArtemisJMXTargetBanner() + "\n\n  No address selected for inspection."
		}
		opCount = len(m.queueOps)
		headerLeft = titleSt.Render(fmt.Sprintf("Address Operations: %s", addrName)) + mutedSt.Render(fmt.Sprintf(" (%d)  ", opCount)) + m.renderArtemisJMXTargetBanner()
		tblView = RenderStyledTable(m.queueOpsTable, styleJMXOpCell)
		regionID = "queueOps"
	case "acceptor":
		accName := m.inspectedAcceptorName()
		if accName == "" {
			return RenderDivider(frameW, AppTheme.Primary) + "\n" + m.renderArtemisJMXTargetBanner() + "\n\n  No acceptor selected for inspection."
		}
		opCount = len(m.queueOps)
		headerLeft = titleSt.Render(fmt.Sprintf("Acceptor Operations: %s", accName)) + mutedSt.Render(fmt.Sprintf(" (%d)  ", opCount)) + m.renderArtemisJMXTargetBanner()
		tblView = RenderStyledTable(m.queueOpsTable, styleJMXOpCell)
		regionID = "queueOps"
	default:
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
