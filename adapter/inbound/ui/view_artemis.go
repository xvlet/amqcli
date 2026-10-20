package ui

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

type ArtemisRenderer struct{}

func (r *ArtemisRenderer) SetQueueTableColumns(m *AppModel, innerUsableWidth int) {
	// 9 Hawtio Artemis columns matching admin_queues.jpg:
	// Name | Address | Routing Type | Filter | Durable | Max Consumers | Purge On No Consumers | Consumer Count | Message Count
	fixedW := 12 + 8 + 7 + 13 + 19 + 14 + 13 // 86
	slack := innerUsableWidth - fixedW - 20
	if slack < 24 {
		slack = 24
	}
	qNameW := int(float64(slack) * 0.45)
	addrW := slack - qNameW
	if qNameW < 12 {
		qNameW = 12
	}
	if addrW < 12 {
		addrW = 12
	}

	m.queueTable.SetColumns([]table.Column{
		{Title: "Name", Width: qNameW},
		{Title: "Address", Width: addrW},
		{Title: "Routing Type", Width: 12},
		{Title: "Filter", Width: 8},
		{Title: "Durable", Width: 7},
		{Title: fmt.Sprintf("%13s", "Max Consumers"), Width: 13},
		{Title: "Purge On No Consu...", Width: 19},
		{Title: fmt.Sprintf("%14s", "Consumer Count"), Width: 14},
		{Title: fmt.Sprintf("%13s", "Message Count"), Width: 13},
	})
}

func (r *ArtemisRenderer) BuildQueueRows(m *AppModel, queues []domain.Queue) []table.Row {
	rows := make([]table.Row, len(queues))

	for i, q := range queues {
		durableStr := "false"
		if q.Durable {
			durableStr = "true"
		}
		purgeStr := "false"
		if q.PurgeOnNoConsumers {
			purgeStr = "true"
		}
		maxConsStr := fmt.Sprintf("%13d", q.MaxConsumers)
		if q.MaxConsumers == 0 {
			maxConsStr = fmt.Sprintf("%13d", -1)
		}
		filterStr := q.Filter

		rows[i] = table.Row{
			q.Name,
			q.Address,
			q.RoutingType,
			filterStr,
			durableStr,
			maxConsStr,
			purgeStr,
			fmt.Sprintf("%14d", q.Consumers),
			fmt.Sprintf("%13d", q.Pending),
		}
	}
	return rows
}

func (r *ArtemisRenderer) RenderQueueInfo(m *AppModel, contentW int) string {
	qd := m.selectedQueueDetail
	if qd == nil {
		return "\n  Loading queue details..."
	}

	// Fallback to queue list if detail fields are empty
	address := qd.Address
	routingType := qd.RoutingType
	durable := qd.Durable
	if address == "" || routingType == "" {
		for _, q := range m.queues {
			if q.Name == qd.Name {
				if address == "" {
					address = q.Address
				}
				if routingType == "" {
					routingType = q.RoutingType
				}
				durable = q.Durable
				break
			}
		}
	}
	if address == "" {
		address = qd.Name
	}
	if routingType == "" {
		routingType = "ANYCAST"
	}

	innerW := contentW - 2
	if innerW < 56 {
		innerW = 56
	}
	leftW := (innerW - 2) / 2
	rightW := innerW - 2 - leftW

	leftInnerW := leftW - 4
	rightInnerW := rightW - 4
	if leftInnerW < 25 {
		leftInnerW = 25
	}
	if rightInnerW < 25 {
		rightInnerW = 25
	}

	lblStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)
	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)

	renderKV := func(label string, val string, maxValW int) string {
		const lblW = 19
		paddedLbl := label
		for len([]rune(paddedLbl)) < lblW {
			paddedLbl += " "
		}
		renderedLbl := lblStyle.Render("[" + paddedLbl + "]")
		if maxValW < 4 {
			maxValW = 4
		}
		return fmt.Sprintf("%s %s", renderedLbl, truncateStr(val, maxValW))
	}

	boolStr := func(b bool) string {
		if b {
			return "true"
		}
		return "false"
	}

	// 1. General Block
	filterStr := qd.Filter
	if filterStr == "" {
		filterStr = "-"
	}
	userStr := qd.User
	if userStr == "" {
		userStr = "-"
	}
	var generalB strings.Builder
	generalB.WriteString(titleStyle.Render(" [ General ] ") + "\n")
	generalB.WriteString(renderKV(" Name ", qd.Name, leftInnerW-22) + "\n")
	generalB.WriteString(renderKV(" Address ", address, leftInnerW-22) + "\n")
	generalB.WriteString(renderKV(" Routing Type ", routingType, leftInnerW-22) + "\n")
	generalB.WriteString(renderKV(" Durable ", boolStr(durable), leftInnerW-22) + "\n")
	generalB.WriteString(renderKV(" Temporary ", boolStr(qd.Temporary), leftInnerW-22) + "\n")
	generalB.WriteString(renderKV(" User / Owner ", userStr, leftInnerW-22) + "\n")
	generalB.WriteString(renderKV(" Filter ", filterStr, leftInnerW-22))

	// 2. Message Stats Block
	var msgStatsB strings.Builder
	msgStatsB.WriteString(titleStyle.Render(" [ Message Stats ] ") + "\n")
	msgStatsB.WriteString(renderKV(" Message Count ", formatWithCommas(qd.QueueSize), rightInnerW-22) + "\n")
	msgStatsB.WriteString(renderKV(" Consumer Count ", formatWithCommas(qd.ConsumerCount), rightInnerW-22) + "\n")
	msgStatsB.WriteString(renderKV(" Messages Added ", formatWithCommas(qd.EnqueueCount), rightInnerW-22) + "\n")
	msgStatsB.WriteString(renderKV(" Messages Acked ", formatWithCommas(qd.DequeueCount), rightInnerW-22) + "\n")
	msgStatsB.WriteString(renderKV(" In-Flight ", formatWithCommas(qd.InFlightCount), rightInnerW-22) + "\n")
	msgStatsB.WriteString(renderKV(" Expired/Killed ", formatWithCommas(qd.ExpiredCount), rightInnerW-22) + "\n")
	msgStatsB.WriteString(renderKV(" Persistent Size ", formatBytes(qd.StoreMessageSize), rightInnerW-22))

	// 3. Policy Block
	maxConsStr := "-1 (unlimited)"
	if qd.MaxConsumers > 0 {
		maxConsStr = fmt.Sprintf("%d", qd.MaxConsumers)
	}
	ringSizeStr := "-1 (unlimited)"
	if qd.RingSize > 0 {
		ringSizeStr = formatWithCommas(qd.RingSize)
	}
	var policyB strings.Builder
	policyB.WriteString(titleStyle.Render(" [ Policy ] ") + "\n")
	policyB.WriteString(renderKV(" Max Consumers ", maxConsStr, leftInnerW-22) + "\n")
	policyB.WriteString(renderKV(" Purge On No Cons ", boolStr(qd.PurgeOnNoConsumers), leftInnerW-22) + "\n")
	policyB.WriteString(renderKV(" Exclusive ", boolStr(qd.Exclusive), leftInnerW-22) + "\n")
	policyB.WriteString(renderKV(" Non-Destructive ", boolStr(qd.NonDestructive), leftInnerW-22) + "\n")
	policyB.WriteString(renderKV(" Group Rebalance ", boolStr(qd.GroupRebalance), leftInnerW-22) + "\n")
	policyB.WriteString(renderKV(" Ring Size ", ringSizeStr, leftInnerW-22))

	// 4. Routing Targets Block
	fwdAddrStr := qd.ForwardingAddress
	if fwdAddrStr == "" {
		fwdAddrStr = "-"
	}
	dlaStr := qd.DeadLetterAddress
	if dlaStr == "" {
		dlaStr = "-"
	}
	expAddrStr := qd.ExpiryAddress
	if expAddrStr == "" {
		expAddrStr = "-"
	}
	var routingB strings.Builder
	routingB.WriteString(titleStyle.Render(" [ Routing Targets ] ") + "\n")
	routingB.WriteString(renderKV(" Fwd Address ", fwdAddrStr, rightInnerW-22) + "\n")
	routingB.WriteString(renderKV(" DLQ Address ", dlaStr, rightInnerW-22) + "\n")
	routingB.WriteString(renderKV(" Expiry Address ", expAddrStr, rightInnerW-22) + "\n")
	routingB.WriteString(renderKV(" Scheduled Count ", formatWithCommas(qd.ScheduledCount), rightInnerW-22) + "\n")
	routingB.WriteString(renderKV(" Dispatched ", formatWithCommas(qd.DispatchCount), rightInnerW-22) + "\n")
	routingB.WriteString(renderKV(" Memory Usage ", formatBytes(qd.MemoryUsageBytes), rightInnerW-22))

	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	boxStyleLeft := lipgloss.NewStyle().
		Border(appBorder).
		BorderForeground(AppTheme.Border).
		Padding(0, 1).
		Width(leftInnerW)

	boxStyleRight := lipgloss.NewStyle().
		Border(appBorder).
		BorderForeground(AppTheme.Border).
		Padding(0, 1).
		Width(rightInnerW)

	topRow := lipgloss.JoinHorizontal(lipgloss.Top, boxStyleLeft.Render(generalB.String()), "  ", boxStyleRight.Render(msgStatsB.String()))
	bottomRow := lipgloss.JoinHorizontal(lipgloss.Top, boxStyleLeft.Render(policyB.String()), "  ", boxStyleRight.Render(routingB.String()))
	grid := lipgloss.JoinVertical(lipgloss.Left, topRow, bottomRow)

	indent := "   "
	var consumerHeader strings.Builder
	fmt.Fprintf(&consumerHeader, "\n%s%s\n", indent, lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary).Render(" [ Active Consumers ] "))

	var tableStr string
	if len(qd.Consumers) == 0 {
		tableStr = fmt.Sprintf("%s  No active consumers.\n", indent)
	} else {
		rawTableStr := m.consumersTable.View()
		lines := strings.Split(rawTableStr, "\n")
		if len(lines) > 0 {
			dividerW := contentW - 4
			if dividerW < 10 {
				dividerW = 10
			}
			longLine := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(strings.Repeat("-", dividerW))
			newLines := append([]string{longLine}, lines...)
			tableStr = strings.Join(newLines, "\n")
		} else {
			tableStr = rawTableStr
		}
	}

	return lipgloss.JoinVertical(lipgloss.Left, grid, consumerHeader.String(), tableStr)
}

// RenderTopNav renders the top-level navigation tabs.
func (r *ArtemisRenderer) RenderTopNav(m *AppModel) string {
	if m.isModalState() {
		return ""
	}

	tabs := []string{"[1] Artemis", "[2] Artemis JMX", "[3] JMX", "[4] Runtime"}
	dimPipe := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | ")

	renderedTabs := make([]string, len(tabs))
	for i, name := range tabs {
		if ArtemisTab(i) == m.activeTab {
			renderedTabs[i] = lipgloss.NewStyle().
				Bold(true).
				Foreground(AppTheme.ActiveItem).
				Render(name)
		} else {
			renderedTabs[i] = lipgloss.NewStyle().
				Foreground(AppTheme.MutedText).
				Render(name)
		}
	}
	return lipgloss.NewStyle().MarginLeft(2).Render(strings.Join(renderedTabs, dimPipe))
}

// RenderSubMenu renders contextual command bar / subheader for Artemis mode.
func (r *ArtemisRenderer) RenderSubMenu(m *AppModel) string {
	if m.isModalState() {
		return ""
	}

	y := lipgloss.NewStyle().Foreground(AppTheme.ActiveItem).Render

	switch m.activeTab {
	case TabRuntime:
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Runtime: JVM & System Metrics | Sub-tabs: System properties | [%s] | Threads | Action: <%s>efresh | <%s> Back",
				y("Metrics"), y("R"), y("Esc")),
		)
	case TabArtemisJMX:
		qName := m.selectedQueue
		if qName == "" && len(m.queues) > 0 {
			qName = m.queues[0].Name
		}
		if qName != "" {
			return lipgloss.NewStyle().MarginLeft(2).Render(
				fmt.Sprintf("Queue Inspection: %s | Sub-tabs: [%s] | Operations | Chart | Browse Messages | Delete Queue | Send Message | Action: <%s> Back | <%s>efresh | <%s> Snapshot(Queue)",
					qName, y("Attributes"), y("Esc"), y("R"), y("o")),
			)
		}
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Queue Inspection | Sub-tabs: [%s] | Operations | Chart | Action: <%s> Back | <%s>efresh",
				y("Attributes"), y("Esc"), y("R")),
		)
	case TabJMX:
		return lipgloss.NewStyle().MarginLeft(2).Render(
			fmt.Sprintf("Broker Diagnostics | Sub-tabs: [%s] | Operations | Chart | Action: <%s> Back | <%s> Snapshot(Full) | <%s>efresh",
				y("Attributes"), y("Esc"), y("o"), y("R")),
		)
	case TabArtemis:
		fallthrough
	default:
		switch m.currentState {
		case stateList:
			tabBar := RenderHtopTabs([]string{"Queue", "Topic"}, 0)
			subTabs := fmt.Sprintf("Sub-tabs: Status | Connections | Sessions | Producers | Consumers | <%s>ddresses | [%s] | <%s>opics | Broker Diagram",
				y("A"), y("Queues"), y("T"))
			action := fmt.Sprintf("Action: <%s> Browse Messages | <%s> Addresses | <%s> Topics | <%s>efresh",
				y("Enter"), y("A"), y("T"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(tabBar) + "\n" + lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
		case stateTopics:
			tabBar := RenderHtopTabs([]string{"Queue", "Topic"}, 1)
			subTabs := fmt.Sprintf("Sub-tabs: Status | Connections | Sessions | Producers | Consumers | <%s>ddresses | <%s>ueues | [%s] | Broker Diagram",
				y("A"), y("Esc/Tab"), y("Topics"))
			action := fmt.Sprintf("Action: <%s> Back to Queues | <%s> Addresses | <%s>efresh",
				y("Esc/Tab"), y("A"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(tabBar) + "\n" + lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
		case stateAddresses:
			subTabs := fmt.Sprintf("Sub-tabs: Status | Connections | Sessions | Producers | Consumers | [%s] | <%s>ueues | Broker Diagram",
				y("Addresses"), y("Esc"))
			action := fmt.Sprintf("Action: <%s> Back to Queues | <%s>efresh", y("Esc"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
		case stateConnections:
			subTabs := fmt.Sprintf("Sub-tabs: Status | [%s] | Sessions | Producers | Consumers | <%s>ddresses | <%s>ueues | Broker Diagram",
				y("Connections"), y("A"), y("Esc"))
			action := fmt.Sprintf("Action: <%s> Back to Queues | <%s>efresh", y("Esc"), y("R"))
			return lipgloss.NewStyle().MarginLeft(2).Render(subTabs + " | " + action)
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
				fmt.Sprintf("Queue Inspection: %s | Command: <%s> Back | <%s>efresh | <%s> Snapshot(Queue)",
					m.selectedQueue, y("Esc"), y("R"), y("o")),
			)
		default:
			return ""
		}
	}
}

// RenderBody renders the main content body according to active tab and current state.
func (r *ArtemisRenderer) RenderBody(m *AppModel, contentW int) string {
	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	switch m.activeTab {
	case TabRuntime:
		return r.RenderRuntimeDashboard(m, contentW)
	case TabArtemisJMX:
		return r.renderArtemisJMXAttributes(m, contentW, appBorder)
	case TabJMX:
		return r.renderJMXAttributes(m, contentW, appBorder)
	case TabArtemis:
		fallthrough
	default:
		switch m.currentState {
		case stateList:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.queueTable.View())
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
			return r.renderArtemisJMXAttributes(m, contentW, appBorder)
		case stateConnections:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.connectionsTable.View())
		case stateAddresses:
			return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(m.addressesTable.View())
		default:
			return ""
		}
	}
}

func (r *ArtemisRenderer) renderArtemisJMXAttributes(m *AppModel, contentW int, appBorder lipgloss.Border) string {
	qName := m.selectedQueue
	if qName == "" && len(m.queues) > 0 {
		cursor := m.queueTable.Cursor()
		if cursor >= 0 && cursor < len(m.queues) {
			qName = m.queues[cursor].Name
		} else {
			qName = m.queues[0].Name
		}
	}
	if qName == "" {
		return lipgloss.NewStyle().MarginLeft(2).Render("\n  No queue selected.")
	}

	qd := m.selectedQueueDetail
	address := qName
	routingType := "ANYCAST"
	durable := false
	filterStr := "null"
	userStr := "null"
	dlaStr := "DLQ"
	expAddrStr := "ExpiryQueue"
	maxConsStr := "-1"
	ringSizeStr := "-1"

	if qd != nil {
		address = qd.Address
		routingType = qd.RoutingType
		durable = qd.Durable
		if qd.Filter != "" {
			filterStr = qd.Filter
		}
		if qd.User != "" {
			userStr = qd.User
		}
		if qd.DeadLetterAddress != "" {
			dlaStr = qd.DeadLetterAddress
		}
		if qd.ExpiryAddress != "" {
			expAddrStr = qd.ExpiryAddress
		}
		if qd.MaxConsumers > 0 {
			maxConsStr = fmt.Sprintf("%d", qd.MaxConsumers)
		}
		if qd.RingSize > 0 {
			ringSizeStr = fmt.Sprintf("%d", qd.RingSize)
		}
	}
	if address == "" {
		for _, q := range m.queues {
			if q.Name == qName {
				address = q.Address
				routingType = q.RoutingType
				durable = q.Durable
				if q.Filter != "" {
					filterStr = q.Filter
				}
				break
			}
		}
	}
	if address == "" {
		address = qName
	}
	if routingType == "" {
		routingType = "ANYCAST"
	}

	boolStr := func(b bool) string {
		if b {
			return "true"
		}
		return "false"
	}

	type attrItem struct {
		Name  string
		Value string
	}

	qSizeStr := "0"
	consStr := "0"
	enqStr := "0"
	deqStr := "0"
	inFlightStr := "0"
	expStr := "0"
	schedStr := "0"
	storeSizeStr := "0 B"
	idStr := "-"
	killedStr := "0"
	if qd != nil {
		qSizeStr = fmt.Sprintf("%d", qd.QueueSize)
		consStr = fmt.Sprintf("%d", qd.ConsumerCount)
		enqStr = fmt.Sprintf("%d", qd.EnqueueCount)
		deqStr = fmt.Sprintf("%d", qd.DequeueCount)
		inFlightStr = fmt.Sprintf("%d", qd.InFlightCount)
		expStr = fmt.Sprintf("%d", qd.ExpiredCount)
		schedStr = fmt.Sprintf("%d", qd.ScheduledCount)
		storeSizeStr = formatBytes(qd.StoreMessageSize)
		if qd.ID != "" {
			idStr = qd.ID
		}
		killedStr = fmt.Sprintf("%d", qd.MessagesKilled)
	}

	attrs := []attrItem{
		{"AcknowledgeAttempts", "0"},
		{"Address", address},
		{"AutoDelete", "false"},
		{"ConfigurationManaged", "false"},
		{"ConsumerCount", consStr},
		{"ConsumersBeforeDispatch", "0"},
		{"DeadLetterAddress", dlaStr},
		{"DelayBeforeDispatch", "-1"},
		{"DeliveringCount", inFlightStr},
		{"DeliveringSize", "0"},
		{"Durable", boolStr(durable)},
		{"DurableDeliveringCount", "0"},
		{"DurableDeliveringSize", "0"},
		{"DurableMessageCount", "0"},
		{"DurablePersistentSize", storeSizeStr},
		{"DurableScheduledCount", "0"},
		{"DurableScheduledSize", "0"},
		{"Enabled", "true"},
		{"Exclusive", boolStr(qd != nil && qd.Exclusive)},
		{"ExpiryAddress", expAddrStr},
		{"Filter", filterStr},
		{"FirstMessageAge", "null"},
		{"FirstMessageAsJSON", "[{}]"},
		{"FirstMessageTimestamp", "null"},
		{"GroupBuckets", "-1"},
		{"GroupFirstKey", "null"},
		{"GroupRebalance", boolStr(qd != nil && qd.GroupRebalance)},
		{"GroupRebalancePauseDispatch", "false"},
		{"ID", idStr},
		{"InternalQueue", "false"},
		{"LastValue", "false"},
		{"LastValueKey", "null"},
		{"MaxConsumers", maxConsStr},
		{"MessageCount", qSizeStr},
		{"MessagesAcknowledged", deqStr},
		{"MessagesAdded", enqStr},
		{"MessagesExpired", expStr},
		{"MessagesKilled", killedStr},
		{"NonDestructive", boolStr(qd != nil && qd.NonDestructive)},
		{"PurgeOnNoConsumers", boolStr(qd != nil && qd.PurgeOnNoConsumers)},
		{"QueueSize", qSizeStr},
		{"RingSize", ringSizeStr},
		{"RoutingType", routingType},
		{"ScheduledCount", schedStr},
		{"Temporary", boolStr(qd != nil && qd.Temporary)},
		{"User", userStr},
	}

	sort.Slice(attrs, func(i, j int) bool {
		return attrs[i].Name < attrs[j].Name
	})

	var b strings.Builder
	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	mbeanStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	headerStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	subTabActive := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem).Render("[Attributes]")
	subTabs := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("  Operations  Chart  Browse Messages  Delete Queue  Send Message")

	brokerName := m.brokerStats.BrokerName
	if brokerName == "" {
		brokerName = "default"
	}

	mbeanStr := fmt.Sprintf("org.apache.activemq.artemis:broker=%q,component=addresses,address=%q,subcomponent=queues,routing-type=%q,queue=%q",
		brokerName, address, strings.ToLower(routingType), qName)

	b.WriteString(titleStyle.Render(qName) + "\n")
	b.WriteString(mbeanStyle.Render(mbeanStr) + "\n\n")
	b.WriteString(subTabActive + subTabs + "\n")

	tableW := contentW - 4
	if tableW < 40 {
		tableW = 40
	}
	divLine := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(strings.Repeat("-", tableW))
	b.WriteString(divLine + "\n")

	nameColW := 32
	valColW := tableW - nameColW - 2
	if valColW < 12 {
		valColW = 12
	}

	headerRow := fmt.Sprintf("%-*s  %s", nameColW, "Attribute", "Value")
	b.WriteString(headerStyle.Render(headerRow) + "\n")
	b.WriteString(divLine + "\n")

	attrNameStyle := lipgloss.NewStyle().Foreground(AppTheme.Primary)
	attrValStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)

	for _, a := range attrs {
		rowStr := fmt.Sprintf("%s  %s\n",
			attrNameStyle.Render(fmt.Sprintf("%-*s", nameColW, truncateStr(a.Name, nameColW))),
			attrValStyle.Render(truncateStr(a.Value, valColW)),
		)
		b.WriteString(rowStr)
	}

	return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(b.String())
}

func (r *ArtemisRenderer) renderJMXAttributes(m *AppModel, contentW int, appBorder lipgloss.Border) string {
	var b strings.Builder
	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	headerStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	subTabActive := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem).Render("[Attributes]")
	subTabs := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("  Operations  Chart")

	brokerName := m.brokerStats.BrokerName
	if brokerName == "" {
		brokerName = "default"
	}
	mbeanStr := fmt.Sprintf("org.apache.activemq.artemis:broker=%q", brokerName)
	b.WriteString(titleStyle.Render(mbeanStr) + "\n\n")
	b.WriteString(subTabActive + subTabs + "\n")

	tableW := contentW - 4
	if tableW < 40 {
		tableW = 40
	}
	divLine := lipgloss.NewStyle().Foreground(AppTheme.Border).Render(strings.Repeat("-", tableW))
	b.WriteString(divLine + "\n")

	nameColW := 32
	valColW := tableW - nameColW - 2
	if valColW < 12 {
		valColW = 12
	}

	headerRow := fmt.Sprintf("%-*s  %s", nameColW, "Attribute", "Value")
	b.WriteString(headerStyle.Render(headerRow) + "\n")
	b.WriteString(divLine + "\n")

	totalConsumers := int64(0)
	totalPending := int64(0)
	totalEnqueued := int64(0)
	totalDequeued := int64(0)
	for _, q := range m.queues {
		totalConsumers += q.Consumers
		totalPending += q.Pending
		totalEnqueued += q.Enqueued
		totalDequeued += q.Dequeued
	}
	uptimeStr := "Active"
	if m.brokerStats.Uptime != "" {
		uptimeStr = m.brokerStats.Uptime
	}
	brokerVer := m.brokerInfo
	if brokerVer == "" {
		brokerVer = "2.55.0"
	}

	stats := m.JVMStats()
	type attrItem struct {
		Name  string
		Value string
	}
	jmxAttrs := []attrItem{
		{"Active", "true"},
		{"AddressMemoryUsage", formatBytes(stats.HeapMemoryUsed)},
		{"AddressMemoryUsagePercentage", fmt.Sprintf("%d%%", m.brokerStats.MemoryPercentUsage)},
		{"BrokerVersion", brokerVer},
		{"DiskStoreUsage", fmt.Sprintf("%d%%", m.brokerStats.StorePercentUsage)},
		{"GlobalMaxSize", "No Limit"},
		{"NodeID", "broker-node-0"},
		{"TotalActiveMQServerControl", "Active"},
		{"TotalConnectionCount", fmt.Sprintf("%d", len(m.connections))},
		{"TotalConsumerCount", fmt.Sprintf("%d", totalConsumers)},
		{"TotalMessageCount", fmt.Sprintf("%d", totalPending)},
		{"TotalMessagesAcknowledged", fmt.Sprintf("%d", totalDequeued)},
		{"TotalMessagesAdded", fmt.Sprintf("%d", totalEnqueued)},
		{"Uptime", uptimeStr},
		{"Version", brokerVer},
	}

	sort.Slice(jmxAttrs, func(i, j int) bool {
		return jmxAttrs[i].Name < jmxAttrs[j].Name
	})

	attrNameStyle := lipgloss.NewStyle().Foreground(AppTheme.Primary)
	attrValStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)

	for _, a := range jmxAttrs {
		rowStr := fmt.Sprintf("%s  %s\n",
			attrNameStyle.Render(fmt.Sprintf("%-*s", nameColW, truncateStr(a.Name, nameColW))),
			attrValStyle.Render(truncateStr(a.Value, valColW)),
		)
		b.WriteString(rowStr)
	}

	return lipgloss.NewStyle().MarginLeft(2).Border(appBorder).BorderForeground(AppTheme.Border).Padding(0, 1).Width(contentW).Render(b.String())
}

// renderProgressBar renders an adaptive text progress bar with Lipgloss styling.
// barW specifies the total visual width including bracket delimiters '[' and ']'.
func renderProgressBar(pct float64, barW int) string {
	if barW < 4 {
		return ""
	}
	if math.IsNaN(pct) || math.IsInf(pct, 0) || pct < 0 {
		pct = 0
	}
	if pct > 100 {
		pct = 100
	}

	innerW := barW - 2 // Space inside '[' and ']'
	if innerW < 1 {
		innerW = 1
	}

	filled := int(math.Round((pct / 100.0) * float64(innerW)))
	if filled > innerW {
		filled = innerW
	}
	if filled < 0 {
		filled = 0
	}
	empty := innerW - filled

	isASCII := lipgloss.ColorProfile() == termenv.Ascii
	fillChar := "█"
	emptyChar := "░"
	if isASCII {
		fillChar = "#"
		emptyChar = "-"
	}

	// Dynamic coloring based on utilization threshold:
	// < 75%: Green (Success)
	// 75% - 89.9%: Orange/Yellow (Warning)
	// >= 90%: Red (Error)
	var fillStyle lipgloss.Style
	if pct >= 90.0 {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Error)
	} else if pct >= 75.0 {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Warning)
	} else {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Success)
	}

	emptyStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	bracketStyle := lipgloss.NewStyle().Foreground(AppTheme.Border)

	fillStr := fillStyle.Render(strings.Repeat(fillChar, filled))
	emptyStr := emptyStyle.Render(strings.Repeat(emptyChar, empty))

	return bracketStyle.Render("[") + fillStr + emptyStr + bracketStyle.Render("]")
}

// RenderRuntimeDashboard renders the 2-card dedicated JVM & OS dashboard matching runtime_metrics.jpg.
func (r *ArtemisRenderer) RenderRuntimeDashboard(m *AppModel, contentW int) string {
	appBorder := lipgloss.NormalBorder()
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	cardTitleStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	lblStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)

	renderKV := func(label, val string) string {
		const lblW = 20
		paddedLbl := label
		for len([]rune(paddedLbl)) < lblW {
			paddedLbl += " "
		}
		renderedLbl := lblStyle.Render(paddedLbl)
		return fmt.Sprintf("%s  %s", renderedLbl, val)
	}

	stats := m.JVMStats()

	// Safe calculations
	heapPct := safePercent(stats.HeapMemoryUsed, stats.HeapMemoryMax)
	var heapMaxStr, heapPctStr string
	if stats.HeapMemoryMax <= 0 {
		heapMaxStr = "No Limit"
		heapPctStr = "-"
	} else {
		heapMaxStr = formatBytes(stats.HeapMemoryMax)
		heapPctStr = fmt.Sprintf("%.1f%%", heapPct)
	}

	fdPct := safePercent(stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	var fdMaxStr string
	if stats.MaxFileDescriptorCount <= 0 {
		fdMaxStr = "No OS Limit"
	} else {
		fdMaxStr = formatWithCommas(stats.MaxFileDescriptorCount)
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

	// Sub-tabs header for Runtime
	subTabActive := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem).Render("[Metrics]")
	subTabs := lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("System properties | ") + subTabActive + lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(" | Threads")
	runtimeHdr := titleStyle.Render("Runtime") + "\n" + subTabs + "\n\n"

	// Card 1: System (System & Broker + File Descriptors)
	var bSys strings.Builder
	bSys.WriteString(cardTitleStyle.Render("System & Broker") + "\n\n")
	availProcs := "-"
	if stats.AvailableProcessors > 0 {
		availProcs = fmt.Sprintf("%d", stats.AvailableProcessors)
	}
	bSys.WriteString(renderKV("Available Processors", availProcs) + "\n")
	bSys.WriteString(renderKV("CPU Usage", fmt.Sprintf("%.1f%%", m.brokerStats.CPUUsage)) + "\n")
	bSys.WriteString(renderKV("CPU Load", fmt.Sprintf("%.1f%% of 100%%", m.brokerStats.CPUUsage)) + "\n")
	if bar := renderProgressBar(m.brokerStats.CPUUsage, innerW); bar != "" {
		bSys.WriteString(bar + "\n\n")
	} else {
		bSys.WriteString("\n")
	}

	loadAvgStr := "-"
	if stats.SystemLoadAverage > 0 {
		loadAvgStr = fmt.Sprintf("%.2f", stats.SystemLoadAverage)
	}
	bSys.WriteString(renderKV("Load Average", loadAvgStr) + "\n")
	bSys.WriteString(renderKV("Memory Used", fmt.Sprintf("%s of %s", formatBytes(stats.HeapMemoryUsed), heapMaxStr)) + "\n")
	bSys.WriteString(renderKV("Broker Memory", fmt.Sprintf("%d%%", m.brokerStats.MemoryPercentUsage)) + "\n")
	bSys.WriteString(renderKV("Store Usage", fmt.Sprintf("%d%%", m.brokerStats.StorePercentUsage)) + "\n\n")

	bSys.WriteString(cardTitleStyle.Render("File Descriptors") + "\n\n")
	bSys.WriteString(renderKV("Open FDs", formatWithCommas(stats.OpenFileDescriptorCount)) + "\n")
	bSys.WriteString(renderKV("Max FDs", fdMaxStr) + "\n")
	if bar := renderProgressBar(fdPct, innerW); bar != "" {
		bSys.WriteString(bar + "\n")
	}

	// Card 2: JVM (Memory Metrics + Thread Activity)
	var bJVM strings.Builder
	bJVM.WriteString(cardTitleStyle.Render("Memory Metrics") + "\n\n")
	bJVM.WriteString(renderKV("Heap Used", formatBytes(stats.HeapMemoryUsed)) + "\n")
	bJVM.WriteString(renderKV("Heap Max", heapMaxStr) + "\n")
	bJVM.WriteString(renderKV("Heap Usage", heapPctStr) + "\n")
	if bar := renderProgressBar(heapPct, innerW); bar != "" {
		bJVM.WriteString(bar + "\n\n")
	} else {
		bJVM.WriteString("\n")
	}
	bJVM.WriteString(renderKV("Non-Heap Used", formatBytes(stats.NonHeapMemoryUsed)) + "\n\n")

	bJVM.WriteString(cardTitleStyle.Render("Thread Activity") + "\n\n")
	peakStr := "-"
	if stats.PeakThreadCount > 0 {
		peakStr = fmt.Sprintf("%d", stats.PeakThreadCount)
	}
	bJVM.WriteString(renderKV("Thread Count", fmt.Sprintf("%d", stats.ThreadCount)) + "\n")
	bJVM.WriteString(renderKV("Peak Threads", peakStr) + "\n\n")

	startTimeStr := m.startTime.Format("2006-01-02 15:04:05")
	if m.startTime.IsZero() {
		startTimeStr = time.Now().Format("2006-01-02 15:04:05")
	}
	bJVM.WriteString(renderKV("Start time", startTimeStr) + "\n")

	uptimeStr := "0 days, 0 hours"
	if m.brokerStats.Uptime != "" {
		uptimeStr = m.brokerStats.Uptime
	} else if !m.startTime.IsZero() {
		d := time.Since(m.startTime)
		days := int(d.Hours()) / 24
		hours := int(d.Hours()) % 24
		uptimeStr = fmt.Sprintf("%d days, %d hours", days, hours)
	}
	bJVM.WriteString(renderKV("Uptime", uptimeStr) + "\n")

	loadedClassesStr := "-"
	if stats.LoadedClassCount > 0 {
		loadedClassesStr = fmt.Sprintf("%d", stats.LoadedClassCount)
	}
	bJVM.WriteString(renderKV("Classes Loaded", loadedClassesStr))

	boxStyle := lipgloss.NewStyle().
		Border(appBorder).
		BorderForeground(AppTheme.Border).
		Padding(1, 2).
		Width(cardW)

	var cards string
	if contentW >= 60 {
		cards = lipgloss.JoinHorizontal(lipgloss.Top, boxStyle.Render(bSys.String()), "  ", boxStyle.Render(bJVM.String()))
	} else {
		singleColW := contentW - 2
		if singleColW < 20 {
			singleColW = 20
		}
		narrowBoxStyle := boxStyle.Width(singleColW)
		cards = lipgloss.JoinVertical(lipgloss.Left, narrowBoxStyle.Render(bSys.String()), narrowBoxStyle.Render(bJVM.String()))
	}

	return lipgloss.NewStyle().MarginLeft(2).Render(runtimeHdr + cards)
}

// HandleNavigationKey switches active tabs via numeric keys 1..4.
func (r *ArtemisRenderer) HandleNavigationKey(m *AppModel, key string) (tea.Cmd, bool) {
	if m.isModalState() {
		return nil, false
	}

	switch key {
	case "1":
		m.activeTab = TabArtemis
		m.currentState = stateList
		return m.fetchQueues(), true
	case "2":
		m.activeTab = TabArtemisJMX
		m.currentState = stateList
		if m.selectedQueue == "" && len(m.queues) > 0 {
			cursor := m.queueTable.Cursor()
			if cursor >= 0 && cursor < len(m.queues) {
				m.selectedQueue = m.queues[cursor].Name
			} else {
				m.selectedQueue = m.queues[0].Name
			}
		}
		if m.selectedQueue != "" {
			return tea.Batch(m.fetchQueueDetail(m.selectedQueue), m.fetchBrokerStats()), true
		}
		return m.fetchBrokerStats(), true
	case "3":
		m.activeTab = TabJMX
		m.currentState = stateList
		return m.fetchBrokerStats(), true
	case "4":
		m.activeTab = TabRuntime
		m.currentState = stateList
		return tea.Batch(m.fetchJVMStats(), m.fetchBrokerStats()), true
	default:
		return nil, false
	}
}
