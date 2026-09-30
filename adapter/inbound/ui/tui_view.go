package ui

import (
	"fmt"
	"sort"
	"strings"

	"github.com/xvlet/amqcli/config"

	"github.com/charmbracelet/lipgloss"
)

func (m *AppModel) View() string {
	// no headerOk anymore
	// Dynamic colors based on profile

	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")

	var brokerInfoStr string
	var topUsageLeft, topUsageRight string
	if m.brokerInfo != "" {
		brokerInfoStr = fmt.Sprintf(" [%s]", m.brokerInfo)

		if m.viewStats {
			cyanStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Info).Render

			storeStr := fmt.Sprintf("Store %d%%", m.brokerStats.StorePercentUsage)
			if m.brokerStats.StoreLimit > 0 {
				var exactStoreUsed int64
				for _, q := range m.queues {
					exactStoreUsed += q.StoreMessageSize
				}
				actualPercent := float64(exactStoreUsed) / float64(m.brokerStats.StoreLimit) * 100.0
				storeStr = fmt.Sprintf("Store %.2f%% (%s / %s)", actualPercent, formatBytes(exactStoreUsed), formatBytes(m.brokerStats.StoreLimit))
			}

			topUsageLeft = cyanStyle(fmt.Sprintf("System Usage: CPU %.1f%%", m.brokerStats.CPUUsage))
			topUsageRight = fmt.Sprintf("%s%s%s%s%s%s",
				dimPipe,
				cyanStyle(fmt.Sprintf("Memory %d%%", m.brokerStats.MemoryPercentUsage)),
				dimPipe,
				cyanStyle(storeStr),
				dimPipe,
				cyanStyle(fmt.Sprintf("Temp %d%%", m.brokerStats.TempPercentUsage)))

			heapStr, threadStr, fdStr := FormatJVMStats(m.jvmStats)
			jvmLine := cyanStyle(fmt.Sprintf("JVM Runtime: %s%s%s%s%s", heapStr, dimPipe, threadStr, dimPipe, fdStr))
			topUsageLeft = lipgloss.JoinVertical(lipgloss.Right, topUsageLeft, jvmLine)
		}
	}

	envStyle := lipgloss.NewStyle().Bold(true)
	if strings.Contains(strings.ToLower(m.env), "prod") {
		envStyle = envStyle.Foreground(AppTheme.Error) // Red for PROD
	} else {
		envStyle = envStyle.Foreground(AppTheme.Success) // Green for DEV/others
	}
	envStr := envStyle.Render(fmt.Sprintf("[%s] ", m.env))

	var connPart string
	if m.err != nil && !strings.Contains(m.err.Error(), "read-only") && !strings.Contains(m.err.Error(), "snapshot saved") && !strings.HasPrefix(m.err.Error(), "success: ") && !strings.Contains(m.err.Error(), "snapshot") {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Error).Render(fmt.Sprintf("%s Disconnected", m.host))
	} else {
		connPart = envStr + lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Success).Render(fmt.Sprintf("%s Connected%s", m.host, brokerInfoStr))
	}

	colors := []string{"#a6da95", "#9cdec4", "#91e1d3", "#87e5e2", "#8bd5ca", "#81c8be"}
	letters := []string{"A", "M", "Q", "C", "L", "I"}
	var logoText string
	for i, l := range letters {
		logoText += lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color(colors[i])).Render(l + " ")
	}

	topNav := ""
	if m.renderer != nil {
		topNav = m.renderer.RenderTopNav(m)
	}

	wrapHeader := func(left string) string {
		leftWidth := lipgloss.Width(left)
		logoWidth := lipgloss.Width(logoText)
		space := m.width - leftWidth - logoWidth - 2
		if space < 0 {
			space = 0
		}
		headerLine := lipgloss.JoinHorizontal(lipgloss.Top, left, strings.Repeat(" ", space), logoText)
		if topNav != "" {
			return "\n" + topNav + "\n\n" + headerLine
		}
		return "\n" + headerLine
	}

	// Determine universal box scaling widths and footer alignment
	contentW := m.width - 6
	if contentW < 20 {
		contentW = 20
	}

	// Create cohesive Box Footer with Left & Right text perfectly spanning box
	y := lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render
	g := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render

	timeStr := m.lastUpdated.Format("2006-01-02 15:04:05")
	lastUpdatedText := g(fmt.Sprintf("Last Updated: %s", timeStr))

	bottomLeftCol := connPart
	bottomRightBase := fmt.Sprintf("%s%s", dimPipe, lastUpdatedText)

	versionStr := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(fmt.Sprintf("amqcli (%s)", config.Version))
	topRightWidth := lipgloss.Width(topUsageRight)

	padLen := topRightWidth - lipgloss.Width(bottomRightBase) - lipgloss.Width(versionStr)
	var bottomRightCol string
	if padLen > 0 {
		bottomRightCol = bottomRightBase + strings.Repeat(" ", padLen) + versionStr
	} else {
		bottomRightCol = bottomRightBase + "  " + versionStr
	}

	leftCol := lipgloss.JoinVertical(lipgloss.Right, topUsageLeft, bottomLeftCol)
	rightCol := lipgloss.JoinVertical(lipgloss.Left, topUsageRight, bottomRightCol)

	rightBottomBlock := lipgloss.JoinHorizontal(lipgloss.Top, leftCol, rightCol)
	leftBottomBlock := fmt.Sprintf("%s%s", y("q"), g(" : Quit"))

	footerW := contentW + 2 // Box inner content (contentW) + 2 horizontal borders
	spaceW := footerW - lipgloss.Width(leftBottomBlock) - lipgloss.Width(rightBottomBlock)
	if spaceW < 0 {
		spaceW = 0
	}

	// Since leftCol/rightCol already have 2 lines, we join the bottom row logic
	// The left side "q : Quit" should align with the bottom line of the right block.
	// We can do this by prepending a blank line to the left side.
	leftBlock := lipgloss.JoinVertical(lipgloss.Left, "", leftBottomBlock)

	footerOk := lipgloss.NewStyle().MarginLeft(2).Render(lipgloss.JoinHorizontal(lipgloss.Top, leftBlock, lipgloss.NewStyle().Width(spaceW).Render(""), rightBottomBlock))

	if m.err != nil {
		var notice string
		if strings.Contains(m.err.Error(), "snapshot") {
			// Capitalize snapshot to Snapshot
			msg := strings.Replace(m.err.Error(), "snapshot", "Snapshot", 1)
			notice = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Success).Render(fmt.Sprintf("✔ %v", msg))
		} else if strings.HasPrefix(m.err.Error(), "success: ") {
			msg := strings.TrimPrefix(m.err.Error(), "success: ")
			notice = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Success).Render(fmt.Sprintf("✔ %v", msg))
		} else {
			notice = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.Error).Render(fmt.Sprintf("⚠ %v", m.err))
		}
		footerOk = lipgloss.JoinVertical(lipgloss.Left, footerOk, notice)
	}

	if m.currentState == stateList {
		var subHeader string
		var tableBox string

		if m.renderer != nil {
			subHeader = m.renderer.RenderSubMenu(m)
			tableBox = m.renderer.RenderBody(m, contentW)
		} else {
			subHeader = lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(fmt.Sprintf("Command: [%s]reate%s[%s]end to%s[%s]urge%s[%s]elete%s<%s> Browse%s<%s>nfo%sCo<%s>nections%s<%s>sage%s<%s> Snapshot(Full)",
				y("C"), dimPipe, y("S"), dimPipe, y("P"), dimPipe, y("D"), dimPipe, y("Enter"), dimPipe, y("I"), dimPipe, y("n"), dimPipe, y("U"), dimPipe, y("o")))
			tableBox = lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.queueTable.View())
		}

		return lipgloss.JoinVertical(lipgloss.Left, wrapHeader(subHeader), tableBox, footerOk)
	}

	if m.currentState == stateMessageList {
		pending := int64(0)
		for _, q := range m.queues {
			if q.Name == m.selectedQueue {
				pending = q.Pending
				break
			}
		}
		searchHint := fmt.Sprintf("[%s] Search", y("F3|Ctrl+F"))
		if m.isFiltered && m.filterKeyword != "" {
			searchHint += lipgloss.NewStyle().Foreground(AppTheme.Text).Render(fmt.Sprintf(" (%s)", m.filterKeyword))
		}
		sub := lipgloss.NewStyle().MarginLeft(2).Render(fmt.Sprintf("Browsing: %s (%d/%d) | Command: <%s> Back | <%s> Detail | <%s> Select | %s | [%s] Delete | [%s] Delete By Time", m.selectedQueue, len(m.messages), pending, y("Esc"), y("Enter"), y("Space"), searchHint, y("d"), y("p")))

		// Use global contentW dimension
		tableBox := lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.msgTable.View())

		return lipgloss.JoinVertical(lipgloss.Left, wrapHeader(sub), tableBox, footerOk)
	}

	if m.currentState == stateMessageDetail && m.selectedMessage != nil {
		sub := lipgloss.NewStyle().MarginLeft(2).Render(fmt.Sprintf("Browsing: %s | Command: <%s> Back | [%s]opy | [%s]elete | [%s]etry | [%s]ove", m.selectedQueue, y("Esc"), y("C"), y("D"), y("R"), y("M")))

		// Fixed-width bracketed label for uniform alignment, rendered in gray
		// ' Correlation ID ' = 16 runes → const w = 16 so all labels align
		labelStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)
		lbl := func(s string) string {
			const w = 16
			padded := s
			for len([]rune(padded)) < w {
				padded += " "
			}
			return labelStyle.Render("[" + padded + "]")
		}

		var b strings.Builder
		fmt.Fprintf(&b, "%s queue://%s\n", lbl(" Destination "), m.selectedQueue)
		fmt.Fprintf(&b, "%s %s\n", lbl(" Message ID "), m.selectedMessage.MessageID)
		fmt.Fprintf(&b, "%s %s\n", lbl(" Correlation ID "), m.selectedMessage.CorrelationID)
		fmt.Fprintf(&b, "%s %s\n", lbl(" Timestamp "), m.selectedMessage.Timestamp.String())
		fmt.Fprintf(&b, "\n%s\n", lbl(" Properties "))

		keys := make([]string, 0, len(m.selectedMessage.Properties))
		for k := range m.selectedMessage.Properties {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		for _, k := range keys {
			v := m.selectedMessage.Properties[k]
			fmt.Fprintf(&b, "%s: %s\n", k, v)
		}
		fmt.Fprintf(&b, "\n%s\n", lbl(" Payload "))
		fmt.Fprintln(&b, m.selectedMessage.Body)

		// Use global contentW dimension for the box boundary
		innerWidth := contentW - 4 // Remove padding offsets for string wrapper
		if innerWidth < 20 {
			innerWidth = 20
		}

		wrappedText := wrapText(b.String(), innerWidth)
		m.viewport.SetContent(wrappedText)

		detailBox := lipgloss.NewStyle().MarginLeft(2).Padding(1, 2).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(m.viewport.View())

		return lipgloss.JoinVertical(lipgloss.Left, wrapHeader(sub), detailBox, footerOk)
	}

	if m.currentState == stateQueueInfo {
		sub := lipgloss.NewStyle().MarginLeft(2).Render(fmt.Sprintf("Queue Info: %s | Command: <%s> Back | <%s> Snapshot(Queue)", m.selectedQueue, y("Esc"), y("o")))

		if m.selectedQueueDetail == nil {
			var b strings.Builder
			b.WriteString("\n  Loading queue details...")
			infoBox := lipgloss.NewStyle().MarginLeft(2).Padding(1, 2).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(b.String())
			return lipgloss.JoinVertical(lipgloss.Left, wrapHeader(sub), infoBox, footerOk)
		}

		qd := m.selectedQueueDetail
		// Label helper for alignment
		labelStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)
		lbl := func(s string) string {
			const w = 20
			padded := s
			for len([]rune(padded)) < w {
				padded += " "
			}
			return labelStyle.Render("[" + padded + "]")
		}

		// Indentation and Style definitions
		indent := "   "
		var b strings.Builder
		fmt.Fprintf(&b, "\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Queue Statistics ] "))

		// Stat rows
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
			rawTableStr := m.consumersTable.View()
			lines := strings.Split(rawTableStr, "\n")
			if len(lines) > 0 {
				// Top long separator line
				longLine := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(strings.Repeat("-", contentW-4))
				newLines := append([]string{longLine}, lines...)
				tableStr = strings.Join(newLines, "\n")
			} else {
				tableStr = rawTableStr
			}
		}

		combined := lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr)
		infoBox := lipgloss.NewStyle().MarginLeft(2).Padding(0, 1).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(combined)

		return lipgloss.JoinVertical(lipgloss.Left, wrapHeader(sub), infoBox, footerOk)
	}

	if m.currentState == stateConnections {
		sub := lipgloss.NewStyle().MarginLeft(2).Render(fmt.Sprintf("Connections: %d | Command: <%s> Back", len(m.connections), y("Esc")))

		tableBox := lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.connectionsTable.View())

		return lipgloss.JoinVertical(lipgloss.Left, wrapHeader(sub), tableBox, footerOk)
	}

	// Confirm Delete Popup
	if m.currentState == stateConfirmDelete || m.currentState == stateConfirmMultiDelete {
		var title, body string
		if m.currentState == stateConfirmMultiDelete {
			title = lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render("Delete Multiple Messages")
			selectedCount := 0
			for _, sel := range m.selectedMessages {
				if sel {
					selectedCount++
				}
			}
			body = fmt.Sprintf("Are you sure you want to delete %d selected message(s)?", selectedCount)
		} else {
			title = lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render("Delete Queue")
			body = fmt.Sprintf("Are you sure you want to delete:\n\n  %s",
				lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Highlight).Render(m.confirmTarget))
		}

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
		popup := lipgloss.NewStyle().
			Border(appBorder).
			BorderForeground(AppTheme.Secondary).
			Padding(1, 3).
			Width(50).
			Render(content)
		return lipgloss.Place(m.width, m.height, lipgloss.Center, lipgloss.Center, popup)
	}

	// Search Popup
	if m.currentState == stateSearch {
		popup := m.searchForm.View()
		return lipgloss.Place(m.width, m.height, lipgloss.Center, lipgloss.Center, popup)
	}

	// Time Delete Popup
	if m.currentState == stateTimeDeletePopup {
		return lipgloss.Place(m.width, m.height, lipgloss.Center, lipgloss.Center, m.viewTimeDeletePopup())
	}

	// Other Form Popups (Create Queue, Send, Move)
	formToRender := m.popupForm
	popup := popupOverlayStyle.Render(formToRender.View())
	return lipgloss.Place(m.width, m.height, lipgloss.Center, lipgloss.Center, popup)
}
