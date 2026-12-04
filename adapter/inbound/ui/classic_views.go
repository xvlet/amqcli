package ui

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"

	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/lipgloss"
	"github.com/mattn/go-runewidth"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

// ----------------------------------------------------------------------------
// Classic View Rendering
// ----------------------------------------------------------------------------

func (m *ClassicAppModel) View() string {
	m.mouseZones.Reset()
	m.tableRegions = m.tableRegions[:0]

	const baseX = 2
	frameW := m.width - 4
	if frameW < 40 {
		frameW = 40
	}

	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")
	g := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render
	headerTitleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)
	logoText := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#8bd5ca")).Render("A M Q C L I")

	margin := lipgloss.NewStyle().MarginLeft(baseX)
	topHeader := "\n" + margin.Render(JoinLeftRight(m.renderClassicHeaderLeft(headerTitleStyle), logoText, frameW))
	topDiv := RenderDivider(frameW, AppTheme.Primary)
	bodyStartY := countLines(topHeader)
	body := m.renderClassicMainView(frameW, baseX, bodyStartY, topDiv, margin)

	timeStr := "-"
	if !m.lastUpdated.IsZero() {
		timeStr = m.lastUpdated.Format("2006-01-02 15:04:05")
	}
	lastUpdatedText := g(fmt.Sprintf("Last Updated: %s", timeStr))
	versionStr := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(fmt.Sprintf("amqcli (%s)", config.Version))

	footerStartY := bodyStartY + countLines(body)
	div := RenderDivider(frameW, AppTheme.Border)
	tabsStartY := footerStartY + 1
	bottomTabs := m.renderBottomTabs(frameW, baseX, tabsStartY)
	footerLines := []string{div, bottomTabs, div}
	shortcutStartY := tabsStartY + countLines(bottomTabs) + 1
	if shortcutBar := m.renderShortcuts(frameW, baseX, shortcutStartY); shortcutBar != "" {
		footerLines = append(footerLines, shortcutBar)
	}
	footerLines = append(footerLines, div)
	for _, sl := range m.renderClassicUsageStats(dimPipe) {
		pad := frameW - lipgloss.Width(sl)
		if pad < 0 {
			pad = 0
		}
		footerLines = append(footerLines, strings.Repeat(" ", pad)+sl)
	}
	footerLines = append(footerLines, FormatRightStatusLines(m.renderClassicConnStatus(), lastUpdatedText, versionStr, dimPipe, frameW)...)

	footerOk := margin.Render(strings.Join(footerLines, "\n"))
	if m.err != nil {
		notice := lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Error).Render(fmt.Sprintf("⚠ %v", m.err))
		footerOk = lipgloss.JoinVertical(lipgloss.Left, footerOk, notice)
	} else if m.statusNotice != "" {
		notice := lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Success).Render(fmt.Sprintf("✔ %s", m.statusNotice))
		footerOk = lipgloss.JoinVertical(lipgloss.Left, footerOk, notice)
	}

	return lipgloss.JoinVertical(lipgloss.Left, topHeader, body, footerOk)
}

func (m *ClassicAppModel) renderClassicUsageStats(dimPipe string) []string {
	if !m.viewStats {
		return nil
	}
	cyanStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Info).Render
	var sysUsageLine string
	if !m.hasBrokerStatsData() {
		sysUsageLine = fmt.Sprintf("%s%s%s%s%s%s%s",
			cyanStyle("System Usage: CPU -"), dimPipe,
			cyanStyle("Memory -"), dimPipe,
			cyanStyle("Store -"), dimPipe,
			cyanStyle("Temp -"),
		)
	} else {
		storeStr := fmt.Sprintf("Store %d%%", m.brokerStats.StorePercentUsage)
		if m.brokerStats.StoreLimit > 0 {
			storeStr = fmt.Sprintf("Store %d%% (%s)", m.brokerStats.StorePercentUsage, formatBytes(m.brokerStats.StoreLimit))
		}
		cpuStr := "System Usage: CPU -"
		if !math.IsNaN(m.brokerStats.CPUUsage) && !math.IsInf(m.brokerStats.CPUUsage, 0) && m.brokerStats.CPUUsage >= 0 {
			cpuStr = fmt.Sprintf("System Usage: CPU %.1f%%", m.brokerStats.CPUUsage)
		}
		sysUsageLine = fmt.Sprintf("%s%s%s%s%s%s%s",
			cyanStyle(cpuStr), dimPipe,
			cyanStyle(fmt.Sprintf("Memory %d%%", m.brokerStats.MemoryPercentUsage)), dimPipe,
			cyanStyle(storeStr), dimPipe,
			cyanStyle(fmt.Sprintf("Temp %d%%", m.brokerStats.TempPercentUsage)),
		)
	}

	var jvmLine string
	if !m.hasJVMStatsData() {
		jvmLine = cyanStyle(fmt.Sprintf("JVM Runtime: Heap: -%sThreads: -%sFDs: -", dimPipe, dimPipe))
	} else {
		heapStr, threadStr, fdStr := FormatJVMStats(m.jvmStats)
		jvmLine = cyanStyle(fmt.Sprintf("JVM Runtime: %s%s%s%s%s", heapStr, dimPipe, threadStr, dimPipe, fdStr))
	}
	return []string{sysUsageLine, jvmLine}
}

func (m *ClassicAppModel) renderClassicConnStatus() string {
	envStyle := lipgloss.NewStyle().Bold(true)
	if isDangerEnvName(m.env, m.dangerEnv) {
		envStyle = envStyle.Foreground(AppTheme.Error)
	} else {
		envStyle = envStyle.Foreground(AppTheme.Success)
	}
	envStr := envStyle.Render(fmt.Sprintf("[%s] ", m.env))
	brokerInfoStr := ""
	if m.brokerInfo != "" {
		brokerInfoStr = fmt.Sprintf(" [%s]", m.brokerInfo)
	}
	switch {
	case m.connErr != nil:
		return envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Error).Render(fmt.Sprintf("%s Disconnected", m.host))
	case !m.hasConnected:
		return envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Warning).Render(fmt.Sprintf("%s Connecting%s", m.host, brokerInfoStr))
	default:
		return envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success).Render(fmt.Sprintf("%s Connected%s", m.host, brokerInfoStr))
	}
}

func (m *ClassicAppModel) renderClassicHeaderLeft(headerTitleStyle lipgloss.Style) string {
	switch m.currentState {
	case classicStateList, classicStateTopics:
		return headerTitleStyle.Render("ActiveMQ Classic")
	case classicStateTopicDetail:
		topicName := ""
		if m.selectedTopicDetail != nil {
			topicName = m.selectedTopicDetail.Name
		}
		return headerTitleStyle.Render(fmt.Sprintf("Topic Info: %s", topicName))
	case classicStateMessageList:
		pending := int64(0)
		foundQueue := false
		for _, q := range m.queues {
			if q.Name == m.selectedQueue {
				pending = q.Pending
				foundQueue = true
				break
			}
		}
		filterInfo := ""
		if m.isFiltered && m.filterKeyword != "" {
			filterInfo = lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render(
				fmt.Sprintf(" [Filter: %s (%s)]", m.filterKeyword, m.filterType),
			)
		}
		if foundQueue {
			return headerTitleStyle.Render(fmt.Sprintf("Browsing: %s (%d/%d)", m.selectedQueue, len(m.getFilteredMessages()), pending)) + filterInfo
		}
		return headerTitleStyle.Render(fmt.Sprintf("Browsing: %s (%d)", m.selectedQueue, len(m.getFilteredMessages()))) + filterInfo
	case classicStateMessageDetail:
		return headerTitleStyle.Render(fmt.Sprintf("Browsing: %s", m.selectedQueue))
	case classicStateQueueInfo:
		return headerTitleStyle.Render(fmt.Sprintf("Queue Info: %s", m.selectedQueue))
	case classicStateConnections:
		return headerTitleStyle.Render(fmt.Sprintf("Connections: %d", len(m.connections)))
	default:
		return headerTitleStyle.Render("ActiveMQ Classic")
	}
}

func (m *ClassicAppModel) renderClassicMainView(frameW, baseX, bodyStartY int, topDiv string, margin lipgloss.Style) string {
	if overlay, ok := m.renderClassicOverlay(topDiv, margin); ok {
		return overlay
	}
	switch m.currentState {
	case classicStateList:
		tblView := RenderStyledTableWithRichCells(m.queueTable, styleClassicQueueCell, renderClassicQueueRichCell)
		m.recordTableRegion("queues", tblView, baseX, bodyStartY, 3, frameW)
		return margin.Render(RenderTableBand(tblView, frameW))
	case classicStateTopics:
		tblView := RenderStyledTableWithRichCells(m.topicTable, styleClassicTopicCell, renderClassicTopicRichCell)
		m.recordTableRegion("topics", tblView, baseX, bodyStartY, 3, frameW)
		return margin.Render(RenderTableBand(tblView, frameW))
	case classicStateTopicDetail:
		return margin.Render(topDiv + "\n" + m.renderTopicDetail(frameW, baseX, bodyStartY+1))
	case classicStateMessageList:
		tblView := RenderStyledTable(m.msgTable, styleMessageCell)
		m.recordTableRegion("messages", tblView, baseX, bodyStartY, 3, frameW)
		return margin.Render(RenderTableBand(tblView, frameW))
	case classicStateMessageDetail:
		return m.renderClassicMessageDetail(frameW, topDiv, margin)
	case classicStateQueueInfo:
		return margin.Render(topDiv + "\n" + m.renderQueueInfo(frameW, baseX, bodyStartY+1))
	case classicStateConnections:
		tblView := RenderStyledTable(m.connectionsTable, styleClassicConnectionCell)
		m.recordTableRegion("connections", tblView, baseX, bodyStartY, 3, frameW)
		return margin.Render(RenderTableBand(tblView, frameW))
	default:
		return ""
	}
}

func (m *ClassicAppModel) renderClassicOverlay(topDiv string, margin lipgloss.Style) (string, bool) {
	switch m.currentState {
	case classicStateCreateQueue, classicStateSendTo, classicStateConfirmPurge, classicStateConfirmDelete, classicStateMoveMessage,
		classicStateCreateTopic, classicStateSendToTopic, classicStateConfirmDeleteTopic:
		return margin.Render(topDiv + "\n" + m.popupForm.View()), true
	case classicStateSearch:
		return margin.Render(topDiv + "\n" + m.searchForm.View()), true
	case classicStateConfirmMultiDelete:
		return margin.Render(topDiv + "\n" + m.renderConfirmMultiDelete()), true
	case classicStateTimeDeletePopup:
		return margin.Render(topDiv + "\n" + m.viewTimeDeletePopup()), true
	default:
		return "", false
	}
}

func (m *ClassicAppModel) renderClassicMessageDetail(frameW int, topDiv string, margin lipgloss.Style) string {
	if m.selectedMessage == nil {
		return margin.Render(topDiv)
	}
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

func (m *ClassicAppModel) renderBottomTabs(frameW, baseX, baseY int) string {
	mutedStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	accentStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Info)

	tabs := []ShortcutItem{
		{Key: "", Label: "Queue"},
		{Key: "", Label: "Topic"},
	}
	switch m.currentState {
	case classicStateList:
		return RenderViewTabsWithZones("Tabs [Tab]:", tabs, 0, frameW, baseX, baseY, "classicTab:", &m.mouseZones)
	case classicStateTopics:
		return RenderViewTabsWithZones("Tabs [Tab]:", tabs, 1, frameW, baseX, baseY, "classicTab:", &m.mouseZones)
	case classicStateTopicDetail:
		topicName := ""
		if m.selectedTopicDetail != nil {
			topicName = m.selectedTopicDetail.Name
		}
		return mutedStyle.Render("Topic: ") + accentStyle.Render(topicName)
	case classicStateMessageList, classicStateMessageDetail, classicStateQueueInfo:
		return mutedStyle.Render("Queue: ") + accentStyle.Render(m.selectedQueue)
	case classicStateConnections:
		return mutedStyle.Render("View: ") + accentStyle.Render("Connections")
	default:
		return RenderViewTabsWithZones("Tabs [Tab]:", tabs, 0, frameW, baseX, baseY, "classicTab:", nil)
	}
}

func (m *ClassicAppModel) renderShortcuts(contentW, baseX, baseY int) string {
	var items []ShortcutItem
	switch m.currentState {
	case classicStateList:
		items = []ShortcutItem{
			{Key: "C", Label: "Create"},
			{Key: "S", Label: "Send"},
			{Key: "P", Label: "Purge"},
			{Key: "D", Label: "Delete"},
			{Key: "Enter", Label: "Browse"},
			{Key: "I", Label: "Info"},
			{Key: "n", Label: "Connections"},
			{Key: "U", Label: "Usage"},
			{Key: "o", Label: "Snapshot(Full)"},
			{Key: "q", Label: "Quit"},
		}
	case classicStateTopics:
		items = []ShortcutItem{
			{Key: "Enter", Label: "View Sub/Prod"},
			{Key: "C", Label: "Create"},
			{Key: "S", Label: "Send"},
			{Key: "D", Label: "Delete"},
			{Key: "Esc/Tab", Label: "Queues"},
			{Key: "R", Label: "Refresh"},
			{Key: "n", Label: "Connections"},
			{Key: "U", Label: "Usage"},
			{Key: "o", Label: "Snapshot(Full)"},
			{Key: "q", Label: "Quit"},
		}
	case classicStateTopicDetail:
		items = []ShortcutItem{
			{Key: "Esc", Label: "Back"},
			{Key: "R", Label: "Refresh"},
			{Key: "q", Label: "Quit"},
		}
	case classicStateMessageList:
		items = []ShortcutItem{
			{Key: "Esc", Label: "Back"},
			{Key: "Enter", Label: "Detail"},
			{Key: "d", Label: "Delete"},
			{Key: "D", Label: "Purge"},
			{Key: "P", Label: "Time Delete"},
			{Key: "/", Label: "Search"},
			{Key: "Space", Label: "Select"},
			{Key: "q", Label: "Quit"},
		}
	case classicStateMessageDetail:
		items = []ShortcutItem{
			{Key: "Esc", Label: "Back"},
			{Key: "C", Label: "Copy"},
			{Key: "d", Label: "Delete"},
			{Key: "m", Label: "Move"},
			{Key: "r", Label: "Retry"},
			{Key: "q", Label: "Quit"},
		}
	case classicStateQueueInfo:
		items = []ShortcutItem{
			{Key: "Esc", Label: "Back"},
			{Key: "Tab", Label: "Switch Con/Prod"},
			{Key: "O", Label: "Snapshot"},
			{Key: "R", Label: "Refresh"},
			{Key: "q", Label: "Quit"},
		}
	case classicStateConnections:
		items = []ShortcutItem{
			{Key: "Esc", Label: "Back"},
			{Key: "R", Label: "Refresh"},
			{Key: "q", Label: "Quit"},
		}
	default:
		items = []ShortcutItem{
			{Key: "Esc", Label: "Cancel"},
		}
	}
	return FormatShortcutBarWithZones(items, contentW, baseX, baseY, &m.mouseZones)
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
		Border(appBorder).
		BorderForeground(AppTheme.Secondary).
		Padding(1, 3).
		Width(50).
		Render(content)
}

func (m *ClassicAppModel) viewTimeDeletePopup() string {
	border := lipgloss.NewStyle().
		Border(appBorder).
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

func (m *ClassicAppModel) renderQueueInfo(contentW, baseX, startY int) string {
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

	conTableStartY := startY + countLines(statsStr)
	var tableStr string
	if len(qd.Consumers) == 0 {
		tableStr = fmt.Sprintf("\n%s  No active consumers.\n", indent)
	} else {
		rawTbl := RenderStyledTable(m.consumersTable, styleDetailConsumerCell)
		var tableW int
		tableStr, tableW = RenderIndentedTableBand(rawTbl, contentW, detailTableIndent)
		m.recordTableRegion("consumers", rawTbl, baseX+detailTableIndent, conTableStartY, 3, tableW)
	}

	if len(qd.Producers) == 0 {
		return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr)
	}

	prodHeader := fmt.Sprintf("\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Producers ] "))
	prodTableStartY := conTableStartY + countLines(tableStr) + countLines(prodHeader)
	rawProdTbl := RenderStyledTable(m.queueProducersTable, styleDetailProducerCell)
	prodTableStr, prodTableW := RenderIndentedTableBand(rawProdTbl, contentW, detailTableIndent)
	m.recordTableRegion("producers", rawProdTbl, baseX+detailTableIndent, prodTableStartY, 3, prodTableW)

	return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr, prodHeader, prodTableStr)
}

func (m *ClassicAppModel) renderTopicDetail(contentW, baseX, startY int) string {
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
	fmt.Fprintf(&b, "%s  %s %-*d    %s %s\n", indent, lbl(" Producer Count "), col1W, len(td.Producers), lbl(" Total Dequeued "), formatWithCommas(td.DequeueCount))
	fmt.Fprintf(&b, "%s  %s %-*s    %s %d%%\n", indent, lbl(" Memory Usage "), col1W, formatBytes(td.MemoryUsageBytes), lbl(" Memory Percent "), td.MemoryPercentUsage)
	fmt.Fprintf(&b, "%s  %s %-*s\n\n", indent, lbl(" Store Size "), col1W, formatBytes(td.StoreMessageSize))

	fmt.Fprintf(&b, "%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Subscribers ] "))
	statsStr := b.String()

	subTableStartY := startY + countLines(statsStr)
	var tableStr string
	if len(td.Subscribers) == 0 {
		tableStr = fmt.Sprintf("\n%s  No active subscribers.\n", indent)
	} else {
		rawTbl := RenderStyledTable(m.topicSubscribersTable, styleDetailSubscriberCell)
		var tableW int
		tableStr, tableW = RenderIndentedTableBand(rawTbl, contentW, detailTableIndent)
		m.recordTableRegion("topicSubs", rawTbl, baseX+detailTableIndent, subTableStartY, 3, tableW)
	}

	if len(td.Producers) == 0 {
		return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr)
	}

	prodHeader := fmt.Sprintf("\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Producers ] "))
	prodTableStartY := subTableStartY + countLines(tableStr) + countLines(prodHeader)
	rawProdTbl := RenderStyledTable(m.topicProducersTable, styleDetailProducerCell)
	prodTableStr, prodTableW := RenderIndentedTableBand(rawProdTbl, contentW, detailTableIndent)
	m.recordTableRegion("topicProds", rawProdTbl, baseX+detailTableIndent, prodTableStartY, 3, prodTableW)

	return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr, prodHeader, prodTableStr)
}

func (m *ClassicAppModel) buildProducerRows(producers []domain.Producer) []table.Row {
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

func isClassicASCIITerminal() bool {
	if isASCIIOutput() {
		return true
	}
	termEnv := strings.ToLower(os.Getenv("TERM"))
	langEnv := strings.ToLower(os.Getenv("LANG"))
	return termEnv == "dumb" ||
		strings.Contains(termEnv, "vt") ||
		strings.Contains(termEnv, "aix") ||
		(langEnv != "" && !strings.Contains(langEnv, "utf-8") && !strings.Contains(langEnv, "utf8"))
}

func formatClassicDiskCell(storeBytes int64) string {
	if storeBytes > 0 {
		return fmt.Sprintf("[ %s ]", formatBytes(storeBytes))
	}
	return "  -"
}

func (m *ClassicAppModel) buildQueueRows(queues []domain.Queue) []table.Row {
	rows := make([]table.Row, len(queues))
	isASCII := m.asciiMode || isClassicASCIITerminal()

	for i, q := range queues {
		row := table.Row{
			q.Name,
			fmt.Sprintf("%12d", q.Pending),
			fmt.Sprintf("%12d", q.Consumers),
			fmt.Sprintf("%12d", q.Enqueued),
			fmt.Sprintf("%12d", q.Dequeued),
		}
		if m.viewStats {
			memBar := makeUsageBar(float64(q.MemoryPercentUsage), q.MemoryUsageBytes, isASCII)
			row = append(row, memBar, formatClassicDiskCell(q.StoreMessageSize))
		}
		rows[i] = row
	}
	return rows
}

func (m *ClassicAppModel) buildTopicRows(topics []domain.Topic) []table.Row {
	rows := make([]table.Row, len(topics))
	isASCII := m.asciiMode || isClassicASCIITerminal()

	for i, t := range topics {
		row := table.Row{
			t.Name,
			fmt.Sprintf("%12d", t.ConsumerCount),
			fmt.Sprintf("%12d", t.EnqueueCount),
			fmt.Sprintf("%12d", t.DequeueCount),
		}
		if m.viewStats {
			memBar := makeUsageBar(float64(t.MemoryPercentUsage), t.MemoryUsageBytes, isASCII)
			row = append(row, memBar, formatClassicDiskCell(t.StoreMessageSize))
		}
		rows[i] = row
	}
	return rows
}

func computeDynamicColumnWidth(innerUsableWidth, fixedColsWidth, baseline, minW int, values []string) int {
	maxW := innerUsableWidth - fixedColsWidth
	if maxW < minW {
		maxW = minW
	}
	desired := baseline
	if len(values) > 0 {
		desired = minW
		for _, val := range values {
			if w := runewidth.StringWidth(val) + 2; w > desired {
				desired = w
			}
		}
	}
	if desired > maxW {
		desired = maxW
	}
	if desired < minW {
		desired = minW
	}
	return desired
}

func computeDynamicNameWidth(innerUsableWidth, fixedColsWidth int, names []string) int {
	return computeDynamicColumnWidth(innerUsableWidth, fixedColsWidth, 46, 10, names)
}

func computeClassicUsageColWidths(memBars, diskCells []string) (int, int) {
	memW := 8 // "Memory" (6) + 2
	for _, s := range memBars {
		if w := runewidth.StringWidth(s) + 2; w > memW {
			memW = w
		}
	}
	diskW := 8 // "Disk" (4) + 2 + buffer
	for _, s := range diskCells {
		if w := runewidth.StringWidth(s) + 2; w > diskW {
			diskW = w
		}
	}
	return memW, diskW
}

func computeClassicUsageWidths(count int, isASCII bool, metricsAt func(int) (int, int64, int64)) (int, int) {
	memBars := make([]string, count)
	diskCells := make([]string, count)
	for i := 0; i < count; i++ {
		pct, memBytes, storeBytes := metricsAt(i)
		memBars[i] = makeUsageBar(float64(pct), memBytes, isASCII)
		diskCells[i] = formatClassicDiskCell(storeBytes)
	}
	return computeClassicUsageColWidths(memBars, diskCells)
}

func fitSecondaryColWidth(values []string, minW, maxW int) int {
	w := minW
	for _, v := range values {
		if cw := runewidth.StringWidth(v) + 2; cw > w {
			w = cw
		}
	}
	if w > maxW {
		w = maxW
	}
	if w < minW {
		w = minW
	}
	return w
}

func distributeTwoFlexColumns(slack, baseA, baseB, minA, minB int, valsA, valsB []string) (int, int) {
	if slack < minA+minB {
		return minA, minB
	}
	desA := baseA
	if len(valsA) > 0 {
		desA = minA
		for _, v := range valsA {
			if w := runewidth.StringWidth(v) + 2; w > desA {
				desA = w
			}
		}
	}
	desB := baseB
	if len(valsB) > 0 {
		desB = minB
		for _, v := range valsB {
			if w := runewidth.StringWidth(v) + 2; w > desB {
				desB = w
			}
		}
	}
	if desA+desB <= slack {
		return desA, desB
	}
	wA := int(float64(slack) * float64(desA) / float64(desA+desB))
	wB := slack - wA
	if wA < minA {
		wA = minA
		wB = slack - wA
	}
	if wB < minB {
		wB = minB
		wA = slack - wB
	}
	if wA < minA {
		wA = minA
	}
	return wA, wB
}

func computeSeqColWidth(rowCount, minW int) int {
	w := len(strconv.Itoa(rowCount)) + 3
	if w < minW {
		return minW
	}
	return w
}

func (m *ClassicAppModel) recalculateTableWidths() {
	if m.width <= 0 {
		return
	}
	innerUsableWidth := m.width - 10
	if innerUsableWidth < 40 {
		innerUsableWidth = 40
	}
	m.resizeClassicQueueTable(innerUsableWidth)
	m.resizeClassicMessageTable(innerUsableWidth)
	m.resizeClassicConnectionsTable(innerUsableWidth)
	m.resizeClassicTopicAndDetailTables(innerUsableWidth)
}

func (m *ClassicAppModel) resizeClassicQueueTable(innerUsableWidth int) {
	queueNames := make([]string, len(m.queues))
	for i, q := range m.queues {
		queueNames[i] = q.Name
	}
	if !m.viewStats {
		qNameW := computeDynamicNameWidth(innerUsableWidth, 58, queueNames)
		m.queueTable.SetColumns([]table.Column{
			{Title: "Name", Width: qNameW},
			{Title: fmt.Sprintf("%12s", "Pending"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
		})
		return
	}
	isASCII := m.asciiMode || isClassicASCIITerminal()
	memW, diskW := computeClassicUsageWidths(len(m.queues), isASCII, func(i int) (int, int64, int64) {
		q := m.queues[i]
		return q.MemoryPercentUsage, q.MemoryUsageBytes, q.StoreMessageSize
	})
	fixedW := 4*12 + memW + diskW + 7*2
	qNameW := computeDynamicNameWidth(innerUsableWidth, fixedW, queueNames)
	m.queueTable.SetColumns([]table.Column{
		{Title: "Name", Width: qNameW},
		{Title: fmt.Sprintf("%12s", "Pending"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
		{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
		{Title: "Memory", Width: memW},
		{Title: "Disk", Width: diskW},
	})
}

func (m *ClassicAppModel) resizeClassicMessageTable(innerUsableWidth int) {
	seqW := computeSeqColWidth(len(m.messages), 7)
	fixedW := seqW + 12 + 8 + 12 + 20 + 7*2 // 7 columns * 2 cell padding
	msgSlack := innerUsableWidth - fixedW
	msgIDs := make([]string, len(m.messages))
	corrIDs := make([]string, len(m.messages))
	for i, msg := range m.messages {
		msgIDs[i] = msg.MessageID
		corrIDs[i] = msg.CorrelationID
	}
	mIdW, mCorrW := distributeTwoFlexColumns(msgSlack, 46, 32, 12, 14, msgIDs, corrIDs)
	m.msgTable.SetColumns([]table.Column{
		{Title: "SEQ", Width: seqW},
		{Title: "Message ID", Width: mIdW},
		{Title: "Correlation ID", Width: mCorrW},
		{Title: "Persistence", Width: 12},
		{Title: "Priority", Width: 8},
		{Title: "Redelivered", Width: 12},
		{Title: "Timestamp", Width: 20},
	})
}

func (m *ClassicAppModel) resizeClassicConnectionsTable(innerUsableWidth int) {
	fixedW := 10 + 10 + 4*2 // Active(10) + Slow(10) + 4 columns * 2 cell padding
	connSlack := innerUsableWidth - fixedW
	if connSlack < 30 {
		connSlack = 30
	}
	names := make([]string, len(m.connections))
	addrs := make([]string, len(m.connections))
	for i, c := range m.connections {
		names[i] = c.Name
		addrs[i] = stripProtocol(c.RemoteAddress)
	}
	nameW, addrW := distributeTwoFlexColumns(connSlack, 46, 32, 14, 16, names, addrs)
	m.connectionsTable.SetColumns([]table.Column{
		{Title: "Name", Width: nameW},
		{Title: "Remote Address", Width: addrW},
		{Title: "Active", Width: 10},
		{Title: "Slow", Width: 10},
	})
}

func (m *ClassicAppModel) resizeClassicTopicAndDetailTables(innerUsableWidth int) {
	topicNames := make([]string, len(m.topics))
	for i, t := range m.topics {
		topicNames[i] = t.Name
	}
	if !m.viewStats {
		topNameW := computeDynamicNameWidth(innerUsableWidth, 44, topicNames)
		m.topicTable.SetColumns([]table.Column{
			{Title: "Name", Width: topNameW},
			{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
		})
	} else {
		isASCII := m.asciiMode || isClassicASCIITerminal()
		memW, diskW := computeClassicUsageWidths(len(m.topics), isASCII, func(i int) (int, int64, int64) {
			t := m.topics[i]
			return t.MemoryPercentUsage, t.MemoryUsageBytes, t.StoreMessageSize
		})
		fixedW := 3*12 + memW + diskW + 6*2
		topNameW := computeDynamicNameWidth(innerUsableWidth, fixedW, topicNames)
		m.topicTable.SetColumns([]table.Column{
			{Title: "Name", Width: topNameW},
			{Title: fmt.Sprintf("%12s", "Consumers"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Enqueued"), Width: 12},
			{Title: fmt.Sprintf("%12s", "Dequeued"), Width: 12},
			{Title: "Memory", Width: memW},
			{Title: "Disk", Width: diskW},
		})
	}

	m.fitClassicDetailTableColumns()
}

func (m *ClassicAppModel) fitClassicDetailTableColumns() {
	maxW := detailTableMaxWidth(m.width)
	m.consumersTable.SetColumns(fitDetailConsumerColumns(m.consumersTable.Rows(), maxW))
	m.queueProducersTable.SetColumns(fitDetailProducerColumns(m.queueProducersTable.Rows(), maxW))
	m.topicProducersTable.SetColumns(fitDetailProducerColumns(m.topicProducersTable.Rows(), maxW))
	m.topicSubscribersTable.SetColumns(fitDetailSubscriberColumns(m.topicSubscribersTable.Rows(), maxW))
}

func (m *ClassicAppModel) recalculateTableHeights() {
	if m.height <= 0 {
		return
	}
	chrome := 12
	if m.viewStats {
		chrome += 2
	}
	mainH := m.height - chrome
	if mainH < 8 {
		mainH = 8
	}
	dualH := (m.height - chrome - 12) / 2
	if dualH < 6 {
		dualH = 6
	}

	m.queueTable.SetHeight(mainH)
	m.topicTable.SetHeight(mainH)
	m.msgTable.SetHeight(mainH)
	m.connectionsTable.SetHeight(mainH)

	m.consumersTable.SetHeight(dualH)
	m.queueProducersTable.SetHeight(dualH)
	m.topicSubscribersTable.SetHeight(dualH)
	m.topicProducersTable.SetHeight(dualH)
}
