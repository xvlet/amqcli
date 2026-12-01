package ui

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

func (m *ArtemisAppModel) renderRuntimeDashboard(contentW int) string {
	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	cardTitleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	lblStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	titleStyleLocal := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)

	renderKV := func(lbl, val string) string {
		const lblW = 22
		paddedLbl := lbl
		for len([]rune(paddedLbl)) < lblW {
			paddedLbl += " "
		}
		return fmt.Sprintf("%s  %s", lblStyle.Render(paddedLbl), val)
	}

	var cardW int
	if contentW >= 60 {
		cardW = (contentW - 4) / 2
	} else {
		cardW = contentW - 2
	}
	if cardW < 28 {
		cardW = 28
	}
	innerW := cardW - 4

	runtimeHdr := titleStyleLocal.Render("Runtime Metrics") + "\n\n"
	sysCard := m.renderRuntimeOverviewRow(innerW, renderKV, cardTitleStyle)
	jvmCard := m.renderRuntimeMemorySection(innerW, renderKV, cardTitleStyle) +
		m.renderRuntimeThreadSection(renderKV, cardTitleStyle)

	boxStyle := lipgloss.NewStyle().
		Border(appBorder).
		BorderForeground(AppTheme.Border).
		Padding(1, 2).
		Width(cardW)

	var cards string
	if contentW >= 60 {
		cards = lipgloss.JoinHorizontal(lipgloss.Top, boxStyle.Render(sysCard), "  ", boxStyle.Render(jvmCard))
	} else {
		singleColW := contentW - 2
		if singleColW < 20 {
			singleColW = 20
		}
		narrowBoxStyle := boxStyle.Width(singleColW)
		cards = lipgloss.JoinVertical(lipgloss.Left, narrowBoxStyle.Render(sysCard), narrowBoxStyle.Render(jvmCard))
	}

	return lipgloss.NewStyle().MarginLeft(2).Render(runtimeHdr + cards)
}

func (m *ArtemisAppModel) renderRuntimeOverviewRow(innerW int, renderKV func(string, string) string, cardTitleStyle lipgloss.Style) string {
	stats := m.jvmStats
	fdPct := safePercent(stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	var fdMaxStr string
	switch {
	case stats.MaxFileDescriptorCount < 0:
		fdMaxStr = "No Limit"
	case stats.MaxFileDescriptorCount == 0:
		fdMaxStr = "-"
	default:
		fdMaxStr = formatWithCommas(stats.MaxFileDescriptorCount)
	}

	var bSys strings.Builder
	bSys.WriteString(cardTitleStyle.Render("System & Broker") + "\n\n")
	availProcs := "-"
	if stats.AvailableProcessors > 0 {
		availProcs = fmt.Sprintf("%d", stats.AvailableProcessors)
	}
	bSys.WriteString(renderKV("Available Processors", availProcs) + "\n")

	validCPU := func(v float64, loaded bool) bool {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return false
		}
		return loaded || v > 0
	}
	procCPUStr := "-"
	procCPUOk := validCPU(m.brokerStats.CPUUsage, m.brokerStatsValid)
	if procCPUOk {
		procCPUStr = fmt.Sprintf("%.1f%%", m.brokerStats.CPUUsage)
	}
	sysCPUStr := "-"
	if validCPU(stats.SystemCPUUsage, m.jvmStatsValid) {
		sysCPUStr = fmt.Sprintf("%.1f%%", stats.SystemCPUUsage)
	}
	bSys.WriteString(renderKV("CPU Usage", procCPUStr) + "\n")
	bSys.WriteString(renderKV("System CPU", sysCPUStr) + "\n")
	if procCPUOk {
		if bar := renderProgressBar(m.brokerStats.CPUUsage, innerW); bar != "" {
			bSys.WriteString(bar + "\n\n")
		} else {
			bSys.WriteString("\n")
		}
	} else {
		bSys.WriteString("\n")
	}

	loadAvgStr := "-"
	if !math.IsNaN(stats.SystemLoadAverage) && !math.IsInf(stats.SystemLoadAverage, 0) && stats.SystemLoadAverage > 0 {
		loadAvgStr = fmt.Sprintf("%.2f", stats.SystemLoadAverage)
	}
	bSys.WriteString(renderKV("Load Average", loadAvgStr) + "\n")

	sysMemStr := "-"
	if stats.SystemMemoryTotal > 0 {
		sysMemStr = fmt.Sprintf("%s of %s", formatBytes(stats.SystemMemoryUsed), formatBytes(stats.SystemMemoryTotal))
	} else if stats.SystemMemoryUsed > 0 {
		sysMemStr = formatBytes(stats.SystemMemoryUsed)
	}
	bSys.WriteString(renderKV("System Memory", sysMemStr) + "\n")

	brokerMemStr := "-"
	if m.brokerStatsValid || m.brokerStats.MemoryPercentUsage > 0 {
		brokerMemStr = fmt.Sprintf("%d%%", m.brokerStats.MemoryPercentUsage)
	}
	storeUsageStr := "-"
	if m.brokerStatsValid || m.brokerStats.StorePercentUsage > 0 {
		storeUsageStr = fmt.Sprintf("%d%%", m.brokerStats.StorePercentUsage)
	}
	bSys.WriteString(renderKV("Broker Memory", brokerMemStr) + "\n")
	bSys.WriteString(renderKV("Store Usage", storeUsageStr) + "\n\n")

	bSys.WriteString(cardTitleStyle.Render("File Descriptors") + "\n\n")
	openFDStr := "-"
	if m.jvmStatsValid || stats.OpenFileDescriptorCount > 0 {
		openFDStr = formatWithCommas(stats.OpenFileDescriptorCount)
	}
	bSys.WriteString(renderKV("Open FDs", openFDStr) + "\n")
	bSys.WriteString(renderKV("Max FDs", fdMaxStr) + "\n")
	if stats.MaxFileDescriptorCount > 0 {
		if bar := renderProgressBar(fdPct, innerW); bar != "" {
			bSys.WriteString(bar + "\n")
		}
	}
	return bSys.String()
}

func (m *ArtemisAppModel) renderRuntimeMemorySection(innerW int, renderKV func(string, string) string, cardTitleStyle lipgloss.Style) string {
	stats := m.jvmStats
	heapPct := safePercent(stats.HeapMemoryUsed, stats.HeapMemoryMax)
	var heapMaxStr, heapPctStr string
	switch {
	case stats.HeapMemoryMax < 0:
		heapMaxStr = "No Limit"
		heapPctStr = "-"
	case stats.HeapMemoryMax == 0:
		heapMaxStr = "-"
		heapPctStr = "-"
	default:
		heapMaxStr = formatBytes(stats.HeapMemoryMax)
		heapPctStr = fmt.Sprintf("%.1f%%", heapPct)
	}

	var bJVM strings.Builder
	bJVM.WriteString(cardTitleStyle.Render("Memory Metrics") + "\n\n")
	heapUsedStr := "-"
	if m.jvmStatsValid || stats.HeapMemoryUsed > 0 {
		heapUsedStr = formatBytes(stats.HeapMemoryUsed)
	}
	bJVM.WriteString(renderKV("Heap Used", heapUsedStr) + "\n")
	bJVM.WriteString(renderKV("Heap Max", heapMaxStr) + "\n")
	bJVM.WriteString(renderKV("Heap Usage", heapPctStr) + "\n")
	if stats.HeapMemoryMax > 0 {
		if bar := renderProgressBar(heapPct, innerW); bar != "" {
			bJVM.WriteString(bar + "\n\n")
		} else {
			bJVM.WriteString("\n")
		}
	} else {
		bJVM.WriteString("\n")
	}
	nonHeapStr := "-"
	if m.jvmStatsValid || stats.NonHeapMemoryUsed > 0 {
		nonHeapStr = formatBytes(stats.NonHeapMemoryUsed)
	}
	bJVM.WriteString(renderKV("Non-Heap Used", nonHeapStr) + "\n\n")
	return bJVM.String()
}

func (m *ArtemisAppModel) renderRuntimeThreadSection(renderKV func(string, string) string, cardTitleStyle lipgloss.Style) string {
	stats := m.jvmStats
	var bJVM strings.Builder
	bJVM.WriteString(cardTitleStyle.Render("Thread Activity") + "\n\n")
	threadCountStr := "-"
	if m.jvmStatsValid || stats.ThreadCount > 0 {
		threadCountStr = fmt.Sprintf("%d", stats.ThreadCount)
	}
	peakStr := "-"
	if stats.PeakThreadCount > 0 {
		peakStr = fmt.Sprintf("%d", stats.PeakThreadCount)
	}
	bJVM.WriteString(renderKV("Thread Count", threadCountStr) + "\n")
	bJVM.WriteString(renderKV("Peak Threads", peakStr) + "\n\n")

	startTimeStr := "-"
	if stats.StartTime > 0 {
		startTimeStr = time.UnixMilli(stats.StartTime).Format("2006-01-02 15:04:05")
	}
	bJVM.WriteString(renderKV("Start time", startTimeStr) + "\n")

	uptimeStr := "-"
	if stats.UptimeMillis > 0 {
		uptimeStr = formatUptimeMillis(stats.UptimeMillis)
	} else if strings.TrimSpace(m.brokerStats.Uptime) != "" {
		uptimeStr = strings.TrimSpace(m.brokerStats.Uptime)
	}
	bJVM.WriteString(renderKV("Uptime", uptimeStr) + "\n")

	loadedClassesStr := "-"
	if stats.LoadedClassCount > 0 {
		loadedClassesStr = fmt.Sprintf("%d", stats.LoadedClassCount)
	}
	bJVM.WriteString(renderKV("Classes Loaded", loadedClassesStr))
	return bJVM.String()
}

func (m *ArtemisAppModel) renderCardGrid(cards []string, frameW int) string {
	if len(cards) == 0 {
		return ""
	}
	if frameW < 64 {
		return lipgloss.JoinVertical(lipgloss.Left, cards...)
	}
	var rows []string
	for i := 0; i < len(cards); i += 2 {
		if i+1 < len(cards) {
			rows = append(rows, lipgloss.JoinHorizontal(lipgloss.Top, cards[i], "  ", cards[i+1]))
		} else {
			rows = append(rows, cards[i])
		}
	}
	return lipgloss.JoinVertical(lipgloss.Left, rows...)
}

func (m *ArtemisAppModel) renderQueueChartView(frameW int) string {
	if tt := m.currentArtemisJMXTargetType(); tt != "queue" {
		return "\n  " + m.renderArtemisJMXTargetBanner() + fmt.Sprintf("\n\n  No chartable time-series data for %s MBean.", tt)
	}
	qName := m.inspectedQueueName()
	if qName == "" {
		return "\n  No queue selected for inspection."
	}

	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	hist := m.queueChartHistory
	if m.queueChartTarget != "" && m.queueChartTarget != qName {
		hist = queueChartHistory{}
	}

	sampleCount := len(hist.MessageCount)
	hdr := JoinLeftRight(
		titleSt.Render(fmt.Sprintf("Queue Metrics Chart: %s", qName)),
		mutedSt.Render(fmt.Sprintf("Samples: %d/%d  [c] Clear history  [R] Refresh", sampleCount, chartHistoryMax)),
		frameW,
	)

	cardW := frameW
	if frameW >= 64 {
		cardW = (frameW - 2) / 2
	}
	cards := []string{
		RenderMetricSeriesCard("MessageCount", "", hist.MessageCount, cardW),
		RenderMetricSeriesCard("ConsumerCount", "", hist.ConsumerCount, cardW),
		RenderMetricSeriesCard("MessagesAdded", "", hist.MessagesAdded, cardW),
		RenderMetricSeriesCard("MessagesAcknowledged", "", hist.MessagesAcknowledged, cardW),
		RenderMetricSeriesCard("DeliveringCount", "", hist.DeliveringCount, cardW),
	}

	return hdr + "\n" + m.renderCardGrid(cards, frameW)
}

func (m *ArtemisAppModel) renderBrokerChartView(frameW int) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	sampleCount := len(m.brokerChartHistory.TotalMessageCount)
	hdr := JoinLeftRight(
		titleSt.Render("Broker Metrics Chart"),
		mutedSt.Render(fmt.Sprintf("Samples: %d/%d  [c] Clear history  [R] Refresh", sampleCount, chartHistoryMax)),
		frameW,
	)

	cardW := frameW
	if frameW >= 64 {
		cardW = (frameW - 2) / 2
	}
	cards := []string{
		RenderMetricSeriesCard("TotalMessageCount", "", m.brokerChartHistory.TotalMessageCount, cardW),
		RenderMetricSeriesCard("TotalMessagesAdded", "", m.brokerChartHistory.TotalMessagesAdded, cardW),
		RenderMetricSeriesCard("TotalMessagesAcknowledged", "", m.brokerChartHistory.TotalMessagesAcknowledged, cardW),
		RenderMetricSeriesCard("TotalConsumerCount", "", m.brokerChartHistory.TotalConsumerCount, cardW),
		RenderMetricSeriesCard("CPUUsage", "%", m.brokerChartHistory.CPUUsage, cardW),
		RenderMetricSeriesCard("MemoryPercentUsage", "%", m.brokerChartHistory.MemoryPercentUsage, cardW),
	}

	return hdr + "\n" + m.renderCardGrid(cards, frameW)
}

func distributeColumnWidths(frameW, cols, gap int) []int {
	if cols <= 1 {
		w := frameW
		if w < 20 {
			w = 20
		}
		return []int{w}
	}
	usable := frameW - gap*(cols-1)
	if usable < cols*20 {
		usable = cols * 20
	}
	base := usable / cols
	rem := usable % cols
	widths := make([]int, cols)
	for i := 0; i < cols; i++ {
		widths[i] = base
		if i < rem {
			widths[i]++
		}
	}
	return widths
}

func renderEqualizedCardGrid(contents []string, cols, frameW, gap int, border lipgloss.Border) string {
	if len(contents) == 0 {
		return ""
	}
	colWidths := distributeColumnWidths(frameW, cols, gap)
	baseBox := lipgloss.NewStyle().
		Border(border).
		BorderForeground(AppTheme.Border).
		Padding(0, 1)

	if cols <= 1 {
		w := colWidths[0] - 2
		if w < 1 {
			w = 1
		}
		box := baseBox.Width(w)
		rendered := make([]string, len(contents))
		for i, c := range contents {
			rendered[i] = box.Render(c)
		}
		return lipgloss.JoinVertical(lipgloss.Left, rendered...)
	}

	spacer := strings.Repeat(" ", gap)
	var rows []string
	for i := 0; i < len(contents); i += cols {
		end := i + cols
		if end > len(contents) {
			end = len(contents)
		}
		// Measure each card in this row after width wrapping to find uniform row height.
		maxInnerH := 1
		for offset := 0; offset < end-i; offset++ {
			w := colWidths[offset] - 2
			if w < 1 {
				w = 1
			}
			measured := baseBox.Width(w).Render(contents[i+offset])
			if innerH := lipgloss.Height(measured) - 2; innerH > maxInnerH {
				maxInnerH = innerH
			}
		}

		rowParts := make([]string, 0, (end-i)*2-1)
		for offset := 0; offset < end-i; offset++ {
			if offset > 0 {
				rowParts = append(rowParts, spacer)
			}
			w := colWidths[offset] - 2
			if w < 1 {
				w = 1
			}
			rowParts = append(rowParts, baseBox.Width(w).Height(maxInnerH).Render(contents[i+offset]))
		}
		rows = append(rows, lipgloss.JoinHorizontal(lipgloss.Top, rowParts...))
	}
	return lipgloss.JoinVertical(lipgloss.Left, rows...)
}

func (m *ArtemisAppModel) renderStatusView(frameW, baseX, startY int) string {
	isASCII := m.asciiMode || lipgloss.ColorProfile() == termenv.Ascii
	cardBorder := lipgloss.NormalBorder()
	if isASCII {
		cardBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	cols := 1
	if frameW >= 108 {
		cols = 3
	} else if frameW >= 72 {
		cols = 2
	}
	const gap = 2
	colWidths := distributeColumnWidths(frameW, cols, gap)
	// Use the narrowest column width for inner content sizing so every column fits without wrapping drift.
	minColW := colWidths[len(colWidths)-1]
	innerW := minColW - 4
	if innerW < 14 {
		innerW = 14
	}

	brokerCard := m.renderStatusBrokerCard(innerW)
	addrMemDonut, diskDonut := m.renderStatusMetricsCards(innerW, isASCII)
	topGrid := renderEqualizedCardGrid([]string{brokerCard, addrMemDonut, diskDonut}, cols, frameW, gap, cardBorder)
	accSection := m.renderStatusAcceptorsSection(cols, frameW, gap, innerW, cardBorder, isASCII)
	netSection := m.renderStatusNetworkSection(frameW, innerW, cardBorder, isASCII)
	topoSection := m.renderTopologySection(frameW)

	fullContent := strings.Join([]string{topGrid, "", accSection, "", netSection, "", topoSection}, "\n")

	vpH := m.height - 11
	if m.height <= 0 {
		vpH = 24
	} else if vpH < 10 {
		vpH = 10
	}
	m.statusViewport.Width = frameW
	m.statusViewport.Height = vpH
	m.statusViewport.SetContent(fullContent)

	netHeaderLine := countLines(topGrid) + 1 + countLines(accSection) + 1
	relY := netHeaderLine - m.statusViewport.YOffset
	if relY >= 0 && relY < m.statusViewport.Height {
		m.mouseZones.Add("status:networkToggle", baseX, startY+relY, frameW, 1)
	}

	return m.statusViewport.View()
}

func formatStatusKV(innerW int, k, v string, st lipgloss.Style) string {
	lblW := 16
	if innerW < 28 {
		lblW = 12
	}
	valW := innerW - lblW - 2
	if valW < 6 {
		valW = 6
	}
	lblSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	padded := k
	for len([]rune(padded)) < lblW {
		padded += " "
	}
	return lblSt.Render(safeTruncateRunes(padded, lblW)) + "  " + st.Render(safeTruncateRunes(v, valW))
}

func (m *ArtemisAppModel) renderStatusBrokerCard(innerW int) string {
	st := m.brokerStatus
	version := strings.TrimSpace(st.Version)
	if version == "" {
		version = strings.TrimSpace(m.brokerInfo)
	}
	if version == "" {
		version = "-"
	}
	uptime := strings.TrimSpace(st.Uptime)
	if uptime == "" {
		uptime = strings.TrimSpace(m.brokerStats.Uptime)
	}
	if uptime == "" {
		uptime = "-"
	}
	haPolicy := strings.TrimSpace(st.HAPolicy)
	if haPolicy == "" {
		haPolicy = "-"
	}

	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	lblSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	valSt := lipgloss.NewStyle().Foreground(AppTheme.Text)
	infoSt := lipgloss.NewStyle().Foreground(AppTheme.Info)
	warnSt := lipgloss.NewStyle().Foreground(AppTheme.Warning)
	succSt := lipgloss.NewStyle().Foreground(AppTheme.Success)
	okSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success)
	errSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Error)

	versionSt := infoSt
	if version == "-" {
		versionSt = lblSt
	}
	startedSt := errSt
	if st.Started {
		startedSt = okSt
	}
	backupSt := lblSt
	if st.Backup {
		backupSt = warnSt
	}
	clusteredSt := lblSt
	if st.Clustered {
		clusteredSt = succSt
	}
	replicaSyncSt := lblSt
	if st.ReplicaSync {
		replicaSyncSt = succSt
	}
	connCountSt := lblSt
	if st.ConnectionCount > 0 {
		connCountSt = succSt
	}

	brokerInfoLines := []string{
		titleSt.Render("Broker Info"),
		"",
		formatStatusKV(innerW, "Version", version, versionSt),
		formatStatusKV(innerW, "Uptime", uptime, valSt),
		formatStatusKV(innerW, "Started", strconv.FormatBool(st.Started), startedSt),
		formatStatusKV(innerW, "HA Policy", haPolicy, valSt),
		formatStatusKV(innerW, "Is backup", strconv.FormatBool(st.Backup), backupSt),
		formatStatusKV(innerW, "Clustered", strconv.FormatBool(st.Clustered), clusteredSt),
		formatStatusKV(innerW, "Replica synced", strconv.FormatBool(st.ReplicaSync), replicaSyncSt),
		formatStatusKV(innerW, "Connection count", formatWithCommas(st.ConnectionCount), connCountSt),
	}
	return strings.Join(brokerInfoLines, "\n")
}

func (m *ArtemisAppModel) renderStatusMetricsCards(innerW int, isASCII bool) (string, string) {
	st := m.brokerStatus
	memMiB := float64(st.AddressMemoryUsageBytes) / (1024.0 * 1024.0)
	addrMemDonut := RenderDonutChart(
		"Address Memory Used",
		float64(st.AddressMemoryUsagePercent),
		fmt.Sprintf("%.2f MiB", memMiB),
		"Used",
		innerW,
		isASCII,
	)
	diskDonut := RenderDonutChart(
		"Disk Used",
		st.DiskStoreUsagePercent,
		fmt.Sprintf("%.2f%%", st.DiskStoreUsagePercent),
		"Disk Used",
		innerW,
		isASCII,
	)
	return addrMemDonut, diskDonut
}

func (m *ArtemisAppModel) renderStatusAcceptorsSection(cols, frameW, gap, innerW int, cardBorder lipgloss.Border, isASCII bool) string {
	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	sectionSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	lblSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	valSt := lipgloss.NewStyle().Foreground(AppTheme.Text)
	okSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success)
	errSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Error)

	var accSection strings.Builder
	accSection.WriteString(sectionSt.Render(fmt.Sprintf("Acceptors (%d)", len(m.acceptors))) + "\n")
	if len(m.acceptors) == 0 {
		accSection.WriteString(lblSt.Render("  No acceptors reported."))
		return accSection.String()
	}

	accContents := make([]string, 0, len(m.acceptors))
	for _, acc := range m.acceptors {
		scheme := strings.ToUpper(strings.TrimSpace(acc.Scheme))
		if scheme == "" {
			scheme = "-"
		}
		statusMark := okSt.Render("✔")
		if isASCII {
			statusMark = okSt.Render("OK")
		}
		if !acc.Started {
			statusMark = errSt.Render("✖")
			if isASCII {
				statusMark = errSt.Render("X")
			}
		}
		hdr := titleSt.Render(fmt.Sprintf("%s (%s):", acc.Name, scheme)) + " " + statusMark
		cardLines := []string{hdr}

		if strings.TrimSpace(acc.Protocols) != "" {
			rawProtos := strings.Split(acc.Protocols, ",")
			badges := make([]string, 0, len(rawProtos))
			for _, p := range rawProtos {
				if b := FormatProtocolBadge(p); b != "" {
					badges = append(badges, b)
				}
			}
			if len(badges) > 0 {
				cardLines = append(cardLines, strings.Join(badges, " "))
			}
		}

		if len(acc.Parameters) > 0 {
			keys := make([]string, 0, len(acc.Parameters))
			for k := range acc.Parameters {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			kColW := innerW / 2
			if kColW < 10 {
				kColW = 10
			}
			vColW := innerW - kColW - 3
			if vColW < 6 {
				vColW = 6
			}
			for _, k := range keys {
				kStr := safeTruncateRunes(k, kColW)
				for len([]rune(kStr)) < kColW {
					kStr += " "
				}
				vStr := safeTruncateRunes(acc.Parameters[k], vColW)
				cardLines = append(cardLines, lblSt.Render(kStr)+" | "+valSt.Render(vStr))
			}
		}
		accContents = append(accContents, strings.Join(cardLines, "\n"))
	}
	accSection.WriteString(renderEqualizedCardGrid(accContents, cols, frameW, gap, cardBorder))
	return accSection.String()
}

func (m *ArtemisAppModel) renderStatusNetworkSection(frameW, innerW int, cardBorder lipgloss.Border, isASCII bool) string {
	st := m.brokerStatus
	haPolicy := strings.TrimSpace(st.HAPolicy)
	if haPolicy == "" {
		haPolicy = "-"
	}

	sectionSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	lblSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	valSt := lipgloss.NewStyle().Foreground(AppTheme.Text)
	infoSt := lipgloss.NewStyle().Foreground(AppTheme.Info)
	warnSt := lipgloss.NewStyle().Foreground(AppTheme.Warning)
	succSt := lipgloss.NewStyle().Foreground(AppTheme.Success)

	arrow := "›"
	if m.statusNetworkExpanded {
		arrow = "⌄"
	}
	if isASCII {
		if m.statusNetworkExpanded {
			arrow = "v"
		} else {
			arrow = ">"
		}
	}
	var netSection strings.Builder
	netSection.WriteString(sectionSt.Render(fmt.Sprintf("%s Broker Network", arrow)) + "  " + lblSt.Render("[v] Toggle"))
	if m.statusNetworkExpanded {
		brokerName := strings.TrimSpace(m.brokerStats.BrokerName)
		if brokerName == "" {
			brokerName = "-"
		}
		backupSt := lblSt
		if st.Backup {
			backupSt = warnSt
		}
		clusteredSt := lblSt
		if st.Clustered {
			clusteredSt = succSt
		}
		replicaSyncSt := lblSt
		if st.ReplicaSync {
			replicaSyncSt = succSt
		}
		netLines := []string{
			formatStatusKV(innerW, "Broker Name", brokerName, infoSt),
			formatStatusKV(innerW, "Clustered", strconv.FormatBool(st.Clustered), clusteredSt),
			formatStatusKV(innerW, "HA Policy", haPolicy, valSt),
			formatStatusKV(innerW, "Backup", strconv.FormatBool(st.Backup), backupSt),
			formatStatusKV(innerW, "Replica synced", strconv.FormatBool(st.ReplicaSync), replicaSyncSt),
		}
		if !st.Clustered {
			netLines = append(netLines, "", lblSt.Render("Standalone broker (clustering is disabled)."))
		}
		netBox := lipgloss.NewStyle().
			Border(cardBorder).
			BorderForeground(AppTheme.Border).
			Padding(0, 1).
			Width(frameW - 2)
		netSection.WriteString("\n" + netBox.Render(strings.Join(netLines, "\n")))
	}
	return netSection.String()
}

func (m *ArtemisAppModel) renderBrokerDiagramView(frameW, baseX, startY int) string {
	isASCII := m.asciiMode || lipgloss.ColorProfile() == termenv.Ascii
	toolbar := m.renderDiagramToolbar(frameW, baseX, startY)

	lines := m.renderDiagramNodes(isASCII)
	lines = append(lines, "", m.renderTopologySection(frameW))

	vpH := m.height - 14
	if m.height <= 0 {
		vpH = 22
	} else if vpH < 10 {
		vpH = 10
	}
	m.diagramViewport.Width = frameW
	m.diagramViewport.Height = vpH
	m.diagramViewport.SetContent(strings.Join(lines, "\n"))

	return toolbar + "\n" + RenderDivider(frameW, AppTheme.Border) + "\n" + m.diagramViewport.View()
}

func (m *ArtemisAppModel) renderDiagramToolbar(frameW, baseX, startY int) string {
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	activeSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	onSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success)
	offSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	internalState := offSt.Render("OFF")
	if m.diagramShowInternal {
		internalState = onSt.Render("ON")
	}
	queuesState := offSt.Render("OFF")
	if m.diagramShowQueues {
		queuesState = onSt.Render("ON")
	}

	toolInternal := activeSt.Render("[x]") + " " + mutedSt.Render("Internal:") + " " + internalState
	toolQueues := activeSt.Render("[d]") + " " + mutedSt.Render("Queues:") + " " + queuesState
	toolRefresh := activeSt.Render("[R]") + " " + mutedSt.Render("Refresh")
	const toolSep = "   "
	const toolSepW = 3
	leftTools := toolInternal + toolSep + toolQueues + toolSep + toolRefresh

	wInternal := lipgloss.Width(toolInternal)
	wQueues := lipgloss.Width(toolQueues)
	wRefresh := lipgloss.Width(toolRefresh)
	m.mouseZones.Add("diagram:internal", baseX, startY, wInternal, 1)
	m.mouseZones.Add("diagram:queues", baseX+wInternal+toolSepW, startY, wQueues, 1)
	m.mouseZones.Add("diagram:refresh", baseX+wInternal+toolSepW+wQueues+toolSepW, startY, wRefresh, 1)

	var rightFilter string
	if m.diagramFilterActive {
		rightFilter = activeSt.Render(fmt.Sprintf("[/] Address Filter: %s_", m.diagramFilter)) + mutedSt.Render("  [Enter] Lock  [Esc] Clear")
	} else if m.diagramFilter != "" {
		rightFilter = activeSt.Render(fmt.Sprintf("[/] Address Filter: %s", m.diagramFilter)) + mutedSt.Render("  [Esc] Clear")
	} else {
		rightFilter = mutedSt.Render("[/] Address Filter")
	}
	leftW := lipgloss.Width(leftTools)
	rightW := lipgloss.Width(rightFilter)
	if leftW+2+rightW <= frameW {
		m.mouseZones.Add("diagram:filter", baseX+frameW-rightW, startY, rightW, 1)
	} else {
		pad := frameW - rightW
		if pad < 0 {
			pad = 0
		}
		m.mouseZones.Add("diagram:filter", baseX+pad, startY+1, rightW, 1)
	}
	return JoinLeftRight(leftTools, rightFilter, frameW)
}

func (m *ArtemisAppModel) renderDiagramNodes(isASCII bool) []string {
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	brokerBadge := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#FFFFFF")).Background(lipgloss.Color("#9333EA")).Padding(0, 1).Render("Broker")
	nameSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)

	brokerName := strings.TrimSpace(m.brokerStats.BrokerName)
	if brokerName == "" {
		brokerName = "-"
	}
	ver := strings.TrimSpace(m.brokerStatus.Version)
	if ver == "" {
		ver = strings.TrimSpace(m.brokerInfo)
	}
	var rootMeta []string
	if ver != "" {
		rootMeta = append(rootMeta, ver)
	}
	rootMeta = append(rootMeta, fmt.Sprintf("connections: %d", m.brokerStatus.ConnectionCount))
	rootMeta = append(rootMeta, fmt.Sprintf("addresses: %d", len(m.addresses)))
	rootMeta = append(rootMeta, fmt.Sprintf("queues: %d", len(m.queues)))

	lines := []string{brokerBadge + " " + nameSt.Render(brokerName) + "  " + mutedSt.Render("("+strings.Join(rootMeta, " | ")+")")}

	// Map queues by their real broker-reported address only
	queuesByAddr := make(map[string][]domain.Queue)
	for _, q := range m.queues {
		aName := strings.TrimSpace(q.Address)
		if aName == "" {
			continue
		}
		queuesByAddr[aName] = append(queuesByAddr[aName], q)
	}

	// Render actual broker-reported addresses only (never synthesize fake addresses from queues)
	addrList := make([]domain.Address, len(m.addresses))
	copy(addrList, m.addresses)
	sort.Slice(addrList, func(i, j int) bool {
		return strings.ToLower(addrList[i].Name) < strings.ToLower(addrList[j].Name)
	})

	filterLower := strings.ToLower(strings.TrimSpace(m.diagramFilter))
	filteredAddrs := make([]domain.Address, 0, len(addrList))
	for _, a := range addrList {
		if !m.diagramShowInternal && isInternalArtemisName(a.Name) {
			continue
		}
		if filterLower != "" && !strings.Contains(strings.ToLower(a.Name), filterLower) {
			continue
		}
		filteredAddrs = append(filteredAddrs, a)
	}

	if len(filteredAddrs) == 0 {
		lines = append(lines, "")
		if filterLower != "" {
			lines = append(lines, mutedSt.Render(fmt.Sprintf("  No addresses match filter %q.", m.diagramFilter)))
		} else {
			lines = append(lines, mutedSt.Render("  No addresses available."))
		}
		return lines
	}

	return append(lines, m.renderDiagramConnections(filteredAddrs, queuesByAddr, isASCII)...)
}

func (m *ArtemisAppModel) renderDiagramConnections(filteredAddrs []domain.Address, queuesByAddr map[string][]domain.Queue, isASCII bool) []string {
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	addrBadge := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#FFFFFF")).Background(lipgloss.Color("#3B82F6")).Padding(0, 1).Render("Address")
	queueBadge := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#0F172A")).Background(lipgloss.Color("#84CC16")).Padding(0, 1).Render("Queue")
	nameSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)
	edgeSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	pausedSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Warning)

	branchMid := "├──▶ "
	branchEnd := "└──▶ "
	vertPipe := "│   "
	if isASCII {
		branchMid = "|--> "
		branchEnd = "\\--> "
		vertPipe = "|   "
	}

	var lines []string
	for ai, a := range filteredAddrs {
		isLastAddr := ai == len(filteredAddrs)-1
		conn := branchMid
		childPrefix := vertPipe
		if isLastAddr {
			conn = branchEnd
			childPrefix = "    "
		}

		rtSummary := ""
		if len(a.RoutingTypes) > 0 {
			rtSummary = "[" + strings.Join(a.RoutingTypes, ", ") + "] "
		}
		addrMeta := fmt.Sprintf("%squeues: %d, msgs: %d", rtSummary, a.BoundQueues, a.Messages)
		addrLine := edgeSt.Render(conn) + addrBadge + " " + nameSt.Render(a.Name) + "  " + mutedSt.Render(addrMeta)
		if a.Paused {
			addrLine += " " + pausedSt.Render("[PAUSED]")
		}
		lines = append(lines, addrLine)

		if m.diagramShowQueues {
			rawQueues := queuesByAddr[a.Name]
			boundQs := make([]domain.Queue, 0, len(rawQueues))
			for _, q := range rawQueues {
				if !m.diagramShowInternal && isInternalArtemisName(q.Name) {
					continue
				}
				boundQs = append(boundQs, q)
			}
			sort.Slice(boundQs, func(i, j int) bool {
				return strings.ToLower(boundQs[i].Name) < strings.ToLower(boundQs[j].Name)
			})
			for qi, q := range boundQs {
				qConn := branchMid
				if qi == len(boundQs)-1 {
					qConn = branchEnd
				}
				qMeta := fmt.Sprintf("msgs: %d, consumers: %d", q.Pending, q.Consumers)
				qLine := edgeSt.Render(childPrefix+qConn) + queueBadge + " " + nameSt.Render(q.Name) + "  " + mutedSt.Render(qMeta)
				if q.Paused {
					qLine += " " + pausedSt.Render("[PAUSED]")
				}
				lines = append(lines, qLine)
			}
		}
	}
	return lines
}
