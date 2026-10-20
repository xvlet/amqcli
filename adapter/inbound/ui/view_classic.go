package ui

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

type ClassicRenderer struct{}

func (r *ClassicRenderer) SetQueueTableColumns(m *AppModel, innerUsableWidth int) {
	if !m.viewStats {
		// 5 columns: Name + 4 fixed metrics (12 chars each = 48) + 5*2 cell padding (10) = 58 fixed overhead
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
		// 7 columns: Name + 4 metrics (48) + Memory (26) + Disk (12) = 86 + 7*2 padding (14) = 100 fixed overhead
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
}

func (r *ClassicRenderer) BuildQueueRows(m *AppModel, queues []domain.Queue) []table.Row {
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

func (r *ClassicRenderer) RenderQueueInfo(m *AppModel, contentW int) string {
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
		rawTableStr := m.consumersTable.View()
		lines := strings.Split(rawTableStr, "\n")
		if len(lines) > 0 {
			longLine := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(strings.Repeat("-", contentW-4))
			newLines := append([]string{longLine}, lines...)
			tableStr = strings.Join(newLines, "\n")
		} else {
			tableStr = rawTableStr
		}
	}

	return lipgloss.JoinVertical(lipgloss.Left, statsStr, tableStr)
}

// RenderTopNav in Classic mode strictly returns empty string (no top tabs).
func (r *ClassicRenderer) RenderTopNav(m *AppModel) string {
	return ""
}

// RenderSubMenu renders the traditional flat 1-depth command bar for Classic mode.
// Hotkeys: [C]reate, [S]end to, [P]urge, [D]elete, <Enter> Browse, <I>nfo,
// Co<n>nections, <U>sage, <o> Snapshot(Full). Strictly omits <A>ddresses and top tabs.
func (r *ClassicRenderer) RenderSubMenu(m *AppModel) string {
	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")
	y := lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render

	switch m.currentState {
	case stateList:
		tabBar := RenderHtopTabs([]string{"Queue", "Topic"}, 0)
		commands := fmt.Sprintf("Command: [%s]reate%s[%s]end to%s[%s]urge%s[%s]elete%s<%s> Browse%s<%s>nfo%sCo<%s>nections%s<%s>sage%s<%s> Snapshot(Full)",
			y("C"), dimPipe, y("S"), dimPipe, y("P"), dimPipe, y("D"), dimPipe,
			y("Enter"), dimPipe, y("I"), dimPipe, y("n"), dimPipe,
			y("U"), dimPipe, y("o"))
		return lipgloss.NewStyle().MarginLeft(2).Render(tabBar) + "\n" + lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	case stateTopics:
		tabBar := RenderHtopTabs([]string{"Queue", "Topic"}, 1)
		commands := fmt.Sprintf("Command: <%s> Back to Queues | <%s>efresh | Co<%s>nections | <%s> Snapshot(Full)",
			y("Esc/Tab"), y("R"), y("n"), y("o"))
		return lipgloss.NewStyle().MarginLeft(2).Render(tabBar) + "\n" + lipgloss.NewStyle().MarginLeft(2).Foreground(AppTheme.MutedText).Render(commands)
	case stateMessageList:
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
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Browsing: %s (%d/%d) | Command: <%s> Back | <%s> Detail | <%s> Select | %s | [%s] Delete | [%s] Delete By Time",
				m.selectedQueue, len(m.messages), pending, y("Esc"), y("Enter"), y("Space"), searchHint, y("d"), y("p")),
		)
	case stateMessageDetail:
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Browsing: %s | Command: <%s> Back | [%s]opy | [%s]elete | [%s]etry | [%s]ove",
				m.selectedQueue, y("Esc"), y("C"), y("D"), y("R"), y("M")),
		)
	case stateQueueInfo:
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Queue Info: %s | Command: <%s> Back | <%s>efresh | <%s> Snapshot(Queue)",
				m.selectedQueue, y("Esc"), y("R"), y("o")),
		)
	case stateConnections:
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Connections: %d | Command: <%s> Back | <%s>efresh",
				len(m.connections), y("Esc"), y("R")),
		)
	default:
		return ""
	}
}

// RenderBody renders the main content body according to current state.
func (r *ClassicRenderer) RenderBody(m *AppModel, contentW int) string {
	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	switch m.currentState {
	case stateList:
		return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.queueTable.View())
	case stateTopics:
		return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.topicTable.View())
	case stateMessageList:
		return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.msgTable.View())
	case stateMessageDetail:
		if m.selectedMessage != nil {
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

			innerWidth := contentW - 4
			if innerWidth < 20 {
				innerWidth = 20
			}

			wrappedText := wrapText(b.String(), innerWidth)
			m.viewport.SetContent(wrappedText)
			return lipgloss.NewStyle().MarginLeft(2).Padding(1, 2).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(m.viewport.View())
		}
		return ""
	case stateQueueInfo:
		renderedInfo := r.RenderQueueInfo(m, contentW)
		return lipgloss.NewStyle().MarginLeft(2).Padding(0, 1).Border(appBorder).BorderForeground(AppTheme.Border).Width(contentW).Render(renderedInfo)
	case stateConnections:
		return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.connectionsTable.View())
	case stateAddresses:
		return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.addressesTable.View())
	default:
		return ""
	}
}

// HandleNavigationKey handles numeric navigation keys in Classic mode (1..4 treated as no-op).
func (r *ClassicRenderer) HandleNavigationKey(m *AppModel, key string) (tea.Cmd, bool) {
	if m.isModalState() {
		return nil, false
	}

	switch key {
	case "1", "2", "3", "4":
		return nil, true
	default:
		return nil, false
	}
}

func formatFDStats(openFD, maxFD int64) string {
	if maxFD <= 0 {
		if openFD > 0 {
			return fmt.Sprintf("FDs: %s (No OS limit)", formatWithCommas(openFD))
		}
		return "FDs: -"
	}
	pct := safePercent(openFD, maxFD)
	return fmt.Sprintf("FDs: %s / %s (%.1f%%)", formatWithCommas(openFD), formatWithCommas(maxFD), pct)
}

func formatHeapStats(used, max int64) string {
	if max <= 0 {
		if used > 0 {
			return fmt.Sprintf("Heap: %s", formatBytes(used))
		}
		return "Heap: -"
	}
	pct := safePercent(used, max)
	return fmt.Sprintf("Heap: %s / %s (%.1f%%)", formatBytes(used), formatBytes(max), pct)
}

func formatThreadStats(current, peak int) string {
	if current <= 0 && peak <= 0 {
		return "Threads: -"
	}
	if peak > 0 {
		return fmt.Sprintf("Threads: %d / %d (peak)", current, peak)
	}
	return fmt.Sprintf("Threads: %d", current)
}

// FormatJVMStats formats Heap, Threads, and File Descriptors safely for the Classic usage view.
func FormatJVMStats(stats domain.JVMStats) (heapStr, threadStr, fdStr string) {
	heapStr = formatHeapStats(stats.HeapMemoryUsed, stats.HeapMemoryMax)
	threadStr = formatThreadStats(stats.ThreadCount, stats.PeakThreadCount)
	fdStr = formatFDStats(stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	return heapStr, threadStr, fdStr
}
