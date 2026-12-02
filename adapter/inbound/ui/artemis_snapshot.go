package ui

import (
	"fmt"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"
)

const (
	artemisSnapshotWidth           = 120
	artemisSnapshotBoxInner        = 118
	artemisSnapshotMsgPreviewLimit = 20
)

type artemisSnapshotCtx struct {
	uc           usecase.UseCase
	host         string
	env          string
	brokerInfo   string
	connStatus   string
	queueName    string
	outputDir    string
	previewLimit int
}

func (m *ArtemisAppModel) connectionStatusLabel() string {
	switch {
	case m.isDisconnected():
		return "Disconnected"
	case !m.hasConnected:
		return "Connecting..."
	default:
		return "Connected"
	}
}

func (m *ArtemisAppModel) newArtemisSnapshotCtx(queueName string) artemisSnapshotCtx {
	previewLimit := m.snapshotPreviewLimit
	if previewLimit <= 0 {
		previewLimit = artemisSnapshotMsgPreviewLimit
	}
	return artemisSnapshotCtx{
		uc:           m.uc,
		host:         m.host,
		env:          m.env,
		brokerInfo:   strings.TrimSpace(m.brokerInfo),
		connStatus:   m.connectionStatusLabel(),
		queueName:    strings.TrimSpace(queueName),
		outputDir:    m.snapshotOutputDir,
		previewLimit: previewLimit,
	}
}

func (m *ArtemisAppModel) takeSnapshot() tea.Cmd {
	if m.activeTab == TabArtemis && m.currentState == artemisStateQueueInfo && strings.TrimSpace(m.selectedQueue) != "" {
		return m.takeQueueSnapshot(m.selectedQueue)
	}
	if m.activeTab == TabArtemisJMX && m.currentArtemisJMXTargetType() == "queue" {
		if qName := strings.TrimSpace(m.inspectedQueueName()); qName != "" {
			return m.takeQueueSnapshot(qName)
		}
	}
	return m.takeFullSnapshot()
}

func (m *ArtemisAppModel) takeFullSnapshot() tea.Cmd {
	ctx := m.newArtemisSnapshotCtx("")
	return func() tea.Msg {
		now := time.Now()
		filename := resolveSnapshotPath(ctx.outputDir, fmt.Sprintf("artemis_snapshot_%s.txt", now.Format("20060102_150405")))
		if ctx.uc == nil {
			return snapshotSavedMsg{err: fmt.Errorf("usecase not initialized"), filename: filename}
		}

		jvmStats, jvmErr := ctx.uc.GetJVMStats()
		brokerStats, brokerErr := ctx.uc.GetBrokerStats()
		brokerStatus, statusErr := ctx.uc.GetBrokerStatus()
		brokerInfo, infoErr := ctx.uc.GetBrokerInfo()
		if infoErr != nil || strings.TrimSpace(brokerInfo) == "" {
			brokerInfo = ctx.brokerInfo
		}
		acceptors, accErr := ctx.uc.GetAcceptors()
		queues, queuesErr := ctx.uc.GetQueues()
		addresses, addrsErr := ctx.uc.GetAddresses()
		topics, topicsErr := ctx.uc.GetTopics()
		connections, connErr := ctx.uc.GetConnections()
		sessions, sessErr := ctx.uc.GetSessions()
		consumers, consErr := ctx.uc.GetAllConsumers()
		producers, prodErr := ctx.uc.GetAllProducers()
		topoResources, topoErr := ctx.uc.GetTopologyResources()

		sortByLowerKey(acceptors, func(a domain.Acceptor) string { return a.Name })
		sortByLowerKey(queues, func(q domain.Queue) string { return q.Name })
		sortByLowerKey(addresses, func(a domain.Address) string { return a.Name })
		sortByLowerKey(topics, func(t domain.Topic) string { return t.Name })
		sortByLowerKey(connections, func(c domain.Connection) string { return c.Name })
		sortByLowerKey(sessions, func(s domain.Session) string { return s.ID })
		sortByLowerKey(consumers, func(c domain.Consumer) string { return c.ConsumerID })
		sortByLowerKey(producers, func(p domain.Producer) string { return p.ProducerID })
		sortByLowerKey(topoResources, func(r domain.TopologyResource) string { return r.Kind + ":" + r.Name })

		uptime := resolveArtemisSnapshotUptime(jvmStats, jvmErr, brokerStats, brokerErr)

		return writeSnapshotFile(filename, func(writef func(string, ...interface{})) {
			writeArtemisSnapshotBoxHeader(writef, "A M Q C L I   A R T E M I S   D I A G N O S T I C   S N A P S H O T", ctx, brokerInfo, uptime, now)
			writeArtemisJVMHealthSection(writef, jvmStats, jvmErr, brokerStats, brokerErr)
			writeArtemisBrokerStatusSection(writef, brokerStatus, statusErr, brokerStats, brokerErr)
			writeArtemisAcceptorsSection(writef, acceptors, accErr)
			writeArtemisQueuesSection(writef, queues, queuesErr)
			writeArtemisAddressesSection(writef, addresses, addrsErr)
			writeArtemisTopicsSection(writef, topics, topicsErr)
			writeArtemisConnectionsSection(writef, connections, connErr)
			writeArtemisSessionsSection(writef, sessions, sessErr)
			writeArtemisConsumersSection(writef, consumers, consErr)
			writeArtemisProducersSection(writef, producers, prodErr)
			writeArtemisTopologySection(writef, topoResources, topoErr)
		})
	}
}

func (m *ArtemisAppModel) takeQueueSnapshot(queueName string) tea.Cmd {
	ctx := m.newArtemisSnapshotCtx(queueName)
	return func() tea.Msg {
		if ctx.queueName == "" {
			return snapshotSavedMsg{err: fmt.Errorf("no queue selected for snapshot")}
		}
		now := time.Now()
		safeQueue := sanitizeSnapshotFileToken(ctx.queueName)
		filename := resolveSnapshotPath(ctx.outputDir, fmt.Sprintf("artemis_snapshot_%s_%s.txt", safeQueue, now.Format("20060102_150405")))
		if ctx.uc == nil {
			return snapshotSavedMsg{err: fmt.Errorf("usecase not initialized"), filename: filename}
		}

		jvmStats, jvmErr := ctx.uc.GetJVMStats()
		brokerStats, brokerErr := ctx.uc.GetBrokerStats()
		brokerInfo, infoErr := ctx.uc.GetBrokerInfo()
		if infoErr != nil || strings.TrimSpace(brokerInfo) == "" {
			brokerInfo = ctx.brokerInfo
		}
		qd, qdErr := ctx.uc.GetQueueDetail(ctx.queueName)
		msgs, msgErr := ctx.uc.BrowseQueueWithPagination(ctx.queueName, ctx.previewLimit, "")

		uptime := resolveArtemisSnapshotUptime(jvmStats, jvmErr, brokerStats, brokerErr)
		title := fmt.Sprintf("A R T E M I S   Q U E U E   S N A P S H O T : %s", truncateStr(ctx.queueName, 40))

		return writeSnapshotFile(filename, func(writef func(string, ...interface{})) {
			writeArtemisSnapshotBoxHeader(writef, title, ctx, brokerInfo, uptime, now)
			writeArtemisJVMHealthSection(writef, jvmStats, jvmErr, brokerStats, brokerErr)
			writeArtemisQueueMetricsSection(writef, qd, qdErr)
			writeArtemisQueueConsumersSection(writef, qd, qdErr)
			writeArtemisQueueProducersSection(writef, qd, qdErr)
			writeArtemisQueueMessagesSection(writef, msgs, msgErr)
		})
	}
}

func resolveArtemisSnapshotUptime(jvmStats domain.JVMStats, jvmErr error, brokerStats domain.BrokerStats, brokerErr error) string {
	if brokerErr == nil && strings.TrimSpace(brokerStats.Uptime) != "" {
		return strings.TrimSpace(brokerStats.Uptime)
	}
	if jvmErr == nil && jvmStats.UptimeMillis > 0 {
		return formatUptimeMillis(jvmStats.UptimeMillis)
	}
	return "-"
}

func writeArtemisSnapshotBoxHeader(writef func(string, ...interface{}), title string, ctx artemisSnapshotCtx, brokerInfo, uptime string, now time.Time) {
	boxLine := strings.Repeat("─", artemisSnapshotBoxInner)
	padLeft := (artemisSnapshotBoxInner - len([]rune(title))) / 2
	if padLeft < 0 {
		padLeft = 0
	}
	padRight := artemisSnapshotBoxInner - len([]rune(title)) - padLeft
	if padRight < 0 {
		padRight = 0
	}
	writef("╭%s╮\n", boxLine)
	writef("│%s%s%s│\n", strings.Repeat(" ", padLeft), title, strings.Repeat(" ", padRight))
	writef("├%s┤\n", boxLine)
	writef("│ Date & Time     : %-98s │\n", now.Format("2006-01-02 15:04:05 MST"))
	writef("│ amqcli Version  : %-98s │\n", snapshotDash(config.Version))
	writef("│ Environment     : %-98s │\n", snapshotDash(ctx.env))
	writef("│ Target Broker   : %-98s │\n", snapshotDash(ctx.host))
	writef("│ Broker Info     : %-98s │\n", snapshotDash(brokerInfo))
	writef("│ Broker Uptime   : %-98s │\n", snapshotDash(uptime))
	writef("│ Status          : %-98s │\n", snapshotDash(ctx.connStatus))
	writef("╰%s╯\n\n", boxLine)
}

func writeArtemisJVMHealthSection(writef func(string, ...interface{}), jvmStats domain.JVMStats, jvmErr error, brokerStats domain.BrokerStats, brokerErr error) {
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 1. JVM Health ]\n%s\n", singleLine)
	if jvmErr != nil {
		writef("  (unavailable: %v)\n\n", jvmErr)
		return
	}
	heapPercent := 0.0
	heapMaxStr := "-"
	if jvmStats.HeapMemoryMax < 0 {
		heapMaxStr = "No Limit"
	} else if jvmStats.HeapMemoryMax > 0 {
		heapMaxStr = formatBytes(jvmStats.HeapMemoryMax)
		heapPercent = (float64(jvmStats.HeapMemoryUsed) / float64(jvmStats.HeapMemoryMax)) * 100.0
	}
	writef("Heap Memory     : %s %s / %s (%.1f%%)\n",
		renderPlainProgressBar(heapPercent, 20),
		formatBytes(jvmStats.HeapMemoryUsed), heapMaxStr, heapPercent)
	writef("Non-Heap Memory : %s\n", formatBytes(jvmStats.NonHeapMemoryUsed))
	if jvmStats.SystemMemoryTotal > 0 {
		writef("System Memory   : %s / %s\n", formatBytes(jvmStats.SystemMemoryUsed), formatBytes(jvmStats.SystemMemoryTotal))
	}
	writef("Arch / CPUs     : %s / %d\n", snapshotDash(jvmStats.Arch), jvmStats.AvailableProcessors)
	writef("Active Threads  : %s (Peak: %s)\n",
		formatWithCommas(int64(jvmStats.ThreadCount)), formatWithCommas(int64(jvmStats.PeakThreadCount)))
	if brokerErr == nil {
		writef("CPU Usage       : Process %.1f%% | System %.1f%% | Load Avg: %.2f\n",
			brokerStats.CPUUsage, jvmStats.SystemCPUUsage, jvmStats.SystemLoadAverage)
	} else {
		writef("CPU Usage       : System %.1f%% | Load Avg: %.2f (process CPU unavailable: %v)\n",
			jvmStats.SystemCPUUsage, jvmStats.SystemLoadAverage, brokerErr)
	}
	if jvmStats.MaxFileDescriptorCount > 0 || jvmStats.OpenFileDescriptorCount > 0 {
		writef("File Descriptors: %s\n", formatFDStats(jvmStats.OpenFileDescriptorCount, jvmStats.MaxFileDescriptorCount))
	}
	writef("\n")
}

func writeArtemisBrokerStatusSection(writef func(string, ...interface{}), st domain.BrokerStatus, stErr error, stats domain.BrokerStats, statsErr error) {
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 2. Broker Status & Global Metrics ]\n%s\n", singleLine)
	if stErr != nil {
		writef("  Broker Status   : (unavailable: %v)\n", stErr)
	} else {
		writef("  Version         : %s | Started: %t | HA Policy: %s | Backup: %t | Clustered: %t\n",
			snapshotDash(st.Version), st.Started, snapshotDash(st.HAPolicy), st.Backup, st.Clustered)
		writef("  Address Memory  : %s %d%% (%s)\n",
			renderPlainProgressBar(float64(st.AddressMemoryUsagePercent), 20),
			st.AddressMemoryUsagePercent, formatBytes(st.AddressMemoryUsageBytes))
		writef("  Disk Store Used : %s %.2f%%\n",
			renderPlainProgressBar(st.DiskStoreUsagePercent, 20), st.DiskStoreUsagePercent)
		writef("  Connections     : %s\n", formatWithCommas(st.ConnectionCount))
	}
	if statsErr != nil {
		writef("  Global Metrics  : (unavailable: %v)\n\n", statsErr)
		return
	}
	writef("  Broker / NodeID : %s / %s (Active: %t)\n", snapshotDash(stats.BrokerName), snapshotDash(stats.NodeID), stats.Active)
	writef("  Total Messages  : %s | Added: %s | Acked: %s\n",
		formatWithCommas(stats.TotalMessageCount),
		formatWithCommas(stats.TotalEnqueueCount),
		formatWithCommas(stats.TotalDequeueCount))
	writef("  Total Consumers : %s | Total Connections: %s\n\n",
		formatWithCommas(stats.TotalConsumerCount),
		formatWithCommas(stats.TotalConnectionCount))
}

func writeArtemisAcceptorsSection(writef func(string, ...interface{}), acceptors []domain.Acceptor, accErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 3. Acceptors (%d total) ]\n%s\n", len(acceptors), doubleLine)
	if accErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", accErr, singleLine)
		return
	}
	writef(" %-24s %-10s %-36s %-44s\n", "Name", "Started", "Factory", "Parameters")
	writef("%s\n", singleLine)
	for _, a := range acceptors {
		writef(" %-24s %-10t %-36s %-44s\n",
			truncateStr(snapshotDash(a.Name), 24),
			a.Started,
			truncateStr(snapshotDash(a.FactoryClassName), 36),
			truncateStr(formatAcceptorParamsSummary(a.Parameters), 44))
	}
	if len(acceptors) == 0 {
		writef(" (No acceptors found)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisQueuesSection(writef func(string, ...interface{}), queues []domain.Queue, queuesErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 4. Queues (%d total) ]\n%s\n", len(queues), doubleLine)
	if queuesErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", queuesErr, singleLine)
		return
	}
	writef(" %-30s %-24s %-10s %10s %10s %10s %-7s %-7s\n",
		"Name", "Address", "Routing", "Messages", "Consumers", "Delivering", "Paused", "Paging")
	writef("%s\n", singleLine)
	for _, q := range queues {
		writef(" %-30s %-24s %-10s %10s %10s %10s %-7t %-7t\n",
			truncateStr(snapshotDash(q.Name), 30),
			truncateStr(snapshotDash(q.Address), 24),
			truncateStr(snapshotDash(q.RoutingType), 10),
			formatWithCommas(q.Pending),
			formatWithCommas(q.Consumers),
			formatWithCommas(q.DeliveringCount),
			q.Paused,
			q.Paging)
	}
	if len(queues) == 0 {
		writef(" (No queues found)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisAddressesSection(writef func(string, ...interface{}), addresses []domain.Address, addrsErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 5. Addresses (%d total) ]\n%s\n", len(addresses), doubleLine)
	if addrsErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", addrsErr, singleLine)
		return
	}
	writef(" %-36s %-22s %8s %12s %12s %-7s %-7s\n",
		"Address", "Routing Types", "Queues", "Messages", "Size", "Paused", "Paging")
	writef("%s\n", singleLine)
	for _, a := range addresses {
		rt := strings.Join(a.RoutingTypes, ",")
		writef(" %-36s %-22s %8s %12s %12s %-7t %-7t\n",
			truncateStr(snapshotDash(a.Name), 36),
			truncateStr(snapshotDash(rt), 22),
			formatWithCommas(int64(a.BoundQueues)),
			formatWithCommas(a.Messages),
			formatBytes(a.AddressSize),
			a.Paused,
			a.Paging)
	}
	if len(addresses) == 0 {
		writef(" (No addresses found)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisTopicsSection(writef func(string, ...interface{}), topics []domain.Topic, topicsErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 6. Topics (%d total) ]\n%s\n", len(topics), doubleLine)
	if topicsErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", topicsErr, singleLine)
		return
	}
	writef(" %-72s %10s %15s %15s\n", "Name", "Consumers", "Enqueued", "Dequeued")
	writef("%s\n", singleLine)
	for _, t := range topics {
		writef(" %-72s %10s %15s %15s\n",
			truncateStr(snapshotDash(t.Name), 72),
			formatWithCommas(t.ConsumerCount),
			formatWithCommas(t.EnqueueCount),
			formatWithCommas(t.DequeueCount))
	}
	if len(topics) == 0 {
		writef(" (No topics found)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisConnectionsSection(writef func(string, ...interface{}), connections []domain.Connection, connErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 7. Connections (%d total) ]\n%s\n", len(connections), doubleLine)
	if connErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", connErr, singleLine)
		return
	}
	writef(" %-28s %-14s %-12s %8s %-24s %-24s\n",
		"Client / Name", "Users", "Protocol", "Sessions", "Remote Address", "Local Address")
	writef("%s\n", singleLine)
	for _, c := range connections {
		id := strings.TrimSpace(c.ClientID)
		if id == "" {
			id = c.Name
		}
		writef(" %-28s %-14s %-12s %8s %-24s %-24s\n",
			truncateStr(snapshotDash(id), 28),
			truncateStr(snapshotDash(c.Users), 14),
			truncateStr(snapshotDash(c.Protocol), 12),
			formatWithCommas(int64(c.SessionCount)),
			truncateStr(snapshotDash(stripProtocol(c.RemoteAddress)), 24),
			truncateStr(snapshotDash(stripProtocol(c.LocalAddress)), 24))
	}
	if len(connections) == 0 {
		writef(" (No active connections)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisSessionsSection(writef func(string, ...interface{}), sessions []domain.Session, sessErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 8. Sessions (%d total) ]\n%s\n", len(sessions), doubleLine)
	if sessErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", sessErr, singleLine)
		return
	}
	writef(" %-32s %-28s %-16s %10s %10s\n", "Session ID", "Connection ID", "User", "Consumers", "Producers")
	writef("%s\n", singleLine)
	for _, s := range sessions {
		writef(" %-32s %-28s %-16s %10s %10s\n",
			truncateStr(snapshotDash(s.ID), 32),
			truncateStr(snapshotDash(s.ConnectionID), 28),
			truncateStr(snapshotDash(s.User), 16),
			formatWithCommas(int64(s.ConsumerCount)),
			formatWithCommas(int64(s.ProducerCount)))
	}
	if len(sessions) == 0 {
		writef(" (No active sessions)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisConsumersSection(writef func(string, ...interface{}), consumers []domain.Consumer, consErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 9. Consumers (%d total) ]\n%s\n", len(consumers), doubleLine)
	if consErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", consErr, singleLine)
		return
	}
	writef(" %-24s %-24s %-24s %-22s %-18s\n", "Consumer ID", "Queue", "Session ID", "Remote Address", "Filter")
	writef("%s\n", singleLine)
	for _, c := range consumers {
		writef(" %-24s %-24s %-24s %-22s %-18s\n",
			truncateStr(snapshotDash(c.ConsumerID), 24),
			truncateStr(snapshotDash(c.DestinationName), 24),
			truncateStr(snapshotDash(c.SessionID), 24),
			truncateStr(snapshotDash(stripProtocol(c.RemoteAddress)), 22),
			truncateStr(snapshotDash(c.Filter), 18))
	}
	if len(consumers) == 0 {
		writef(" (No active consumers)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisProducersSection(writef func(string, ...interface{}), producers []domain.Producer, prodErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 10. Producers (%d total) ]\n%s\n", len(producers), doubleLine)
	if prodErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", prodErr, singleLine)
		return
	}
	writef(" %-28s %-26s %-22s %12s %-12s %-14s\n", "Producer ID", "Destination", "Remote Address", "Sent", "User", "Connection")
	writef("%s\n", singleLine)
	for _, p := range producers {
		writef(" %-28s %-26s %-22s %12s %-12s %-14s\n",
			truncateStr(snapshotDash(p.ProducerID), 28),
			truncateStr(snapshotDash(p.DestinationName), 26),
			truncateStr(snapshotDash(stripProtocol(p.RemoteAddress)), 22),
			formatWithCommas(p.SentCount),
			truncateStr(snapshotDash(p.User), 12),
			truncateStr(snapshotDash(p.ConnectionID), 14))
	}
	if len(producers) == 0 {
		writef(" (No active producers)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisTopologySection(writef func(string, ...interface{}), resources []domain.TopologyResource, topoErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 11. Topology Resources (%d total) ]\n%s\n", len(resources), doubleLine)
	if topoErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", topoErr, singleLine)
		return
	}
	writef(" %-20s %-24s %-10s %-28s %-30s\n", "Kind", "Name", "State", "Address / Target", "Details")
	writef("%s\n", singleLine)
	for _, r := range resources {
		state := "Active"
		if r.Started != nil {
			if *r.Started {
				state = "Started"
			} else {
				state = "Stopped"
			}
		}
		target := r.Address
		if r.ForwardingAddress != "" {
			if target != "" {
				target += " -> " + r.ForwardingAddress
			} else {
				target = "-> " + r.ForwardingAddress
			}
		}
		writef(" %-20s %-24s %-10s %-28s %-30s\n",
			truncateStr(snapshotDash(r.Kind), 20),
			truncateStr(snapshotDash(r.Name), 24),
			state,
			truncateStr(snapshotDash(target), 28),
			truncateStr(formatTopologyDetails(r.Details), 30))
	}
	if len(resources) == 0 {
		writef(" (No topology resources configured)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisQueueMetricsSection(writef func(string, ...interface{}), qd *domain.QueueDetail, qdErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 2. Target Queue Metrics ]\n%s\n", doubleLine)
	if qdErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", qdErr, singleLine)
		return
	}
	if qd == nil {
		writef("  (unavailable: queue detail not returned)\n%s\n\n", singleLine)
		return
	}
	pagingStr := "Inactive"
	if qd.Paging {
		pagingStr = "ACTIVE (PAGING)"
	}
	writef("  Name            : %s (Address: %s, Routing: %s)\n",
		snapshotDash(qd.Name), snapshotDash(qd.Address), snapshotDash(qd.RoutingType))
	writef("  Queue Size      : %s | Consumers: %s | Producers: %s | Delivering: %s\n",
		formatWithCommas(qd.QueueSize), formatWithCommas(qd.ConsumerCount),
		formatWithCommas(qd.ProducerCount), formatWithCommas(qd.DeliveringCount))
	writef("  Messages Added  : %s | Messages Acked: %s | Scheduled: %s\n",
		formatWithCommas(qd.MessagesAdded), formatWithCommas(qd.MessagesAcknowledged),
		formatWithCommas(qd.ScheduledCount))
	writef("  Expired / Killed: %s / %s | Paging: %s | Paused: %t\n",
		formatWithCommas(qd.MessagesExpired), formatWithCommas(qd.MessagesKilled),
		pagingStr, qd.Paused)
	writef("  Memory Usage    : %s %d%% (%s) | Store Size: %s\n%s\n\n",
		renderPlainProgressBar(float64(qd.MemoryPercentUsage), 20),
		qd.MemoryPercentUsage, formatBytes(qd.MemoryUsageBytes),
		formatBytes(qd.StoreMessageSize), singleLine)
}

func writeArtemisQueueConsumersSection(writef func(string, ...interface{}), qd *domain.QueueDetail, qdErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	if qdErr != nil || qd == nil {
		writef("[ 3. Connected Consumers ]\n%s\n", doubleLine)
		if qdErr != nil {
			writef("  (unavailable: %v)\n%s\n\n", qdErr, singleLine)
		} else {
			writef("  (unavailable: queue detail not returned)\n%s\n\n", singleLine)
		}
		return
	}
	consumers := append([]domain.Consumer(nil), qd.Consumers...)
	sortByLowerKey(consumers, func(c domain.Consumer) string { return c.ConsumerID })
	writef("[ 3. Connected Consumers (%d total) ]\n%s\n", len(consumers), doubleLine)
	writef(" %-24s %-28s %-24s %-22s %12s\n", "Consumer ID", "Client ID", "Session ID", "Remote Address", "Dequeues")
	writef("%s\n", singleLine)
	for _, c := range consumers {
		writef(" %-24s %-28s %-24s %-22s %12s\n",
			truncateStr(snapshotDash(c.ConsumerID), 24),
			truncateStr(snapshotDash(c.ClientID), 28),
			truncateStr(snapshotDash(c.SessionID), 24),
			truncateStr(snapshotDash(stripProtocol(c.RemoteAddress)), 22),
			formatWithCommas(c.Dequeues))
	}
	if len(consumers) == 0 {
		writef(" (No active consumers connected to this queue)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisQueueProducersSection(writef func(string, ...interface{}), qd *domain.QueueDetail, qdErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	if qdErr != nil || qd == nil {
		writef("[ 4. Active Producers ]\n%s\n", doubleLine)
		if qdErr != nil {
			writef("  (unavailable: %v)\n%s\n\n", qdErr, singleLine)
		} else {
			writef("  (unavailable: queue detail not returned)\n%s\n\n", singleLine)
		}
		return
	}
	producers := append([]domain.Producer(nil), qd.Producers...)
	sortByLowerKey(producers, func(p domain.Producer) string { return p.ProducerID })
	writef("[ 4. Active Producers (%d total) ]\n%s\n", len(producers), doubleLine)
	writef(" %-36s %-32s %-22s %10s %-12s\n", "Producer ID", "Client ID", "Remote Address", "Sent", "User")
	writef("%s\n", singleLine)
	for _, p := range producers {
		writef(" %-36s %-32s %-22s %10s %-12s\n",
			truncateStr(snapshotDash(p.ProducerID), 36),
			truncateStr(snapshotDash(p.ClientID), 32),
			truncateStr(snapshotDash(stripProtocol(p.RemoteAddress)), 22),
			formatWithCommas(p.SentCount),
			truncateStr(snapshotDash(p.User), 12))
	}
	if len(producers) == 0 {
		writef(" (No active producers connected to this queue)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeArtemisQueueMessagesSection(writef func(string, ...interface{}), msgs []domain.Message, msgErr error) {
	doubleLine := strings.Repeat("═", artemisSnapshotWidth)
	singleLine := strings.Repeat("─", artemisSnapshotWidth)
	writef("[ 5. Messages Preview (Top %d) ]\n%s\n", artemisSnapshotMsgPreviewLimit, doubleLine)
	if msgErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", msgErr, singleLine)
		return
	}
	writef(" %-44s %-32s %8s %-26s\n", "Message ID", "Correlation ID", "Priority", "Timestamp")
	writef("%s\n", singleLine)
	limit := len(msgs)
	if limit > artemisSnapshotMsgPreviewLimit {
		limit = artemisSnapshotMsgPreviewLimit
	}
	for i := 0; i < limit; i++ {
		msg := msgs[i]
		tsStr := "-"
		if !msg.Timestamp.IsZero() {
			tsStr = msg.Timestamp.Format("2006-01-02 15:04:05")
		}
		writef(" %-44s %-32s %8d %-26s\n",
			truncateStr(snapshotDash(msg.MessageID), 44),
			truncateStr(snapshotDash(msg.CorrelationID), 32),
			msg.Priority,
			truncateStr(tsStr, 26))
	}
	if len(msgs) == 0 {
		writef(" (Queue is empty)\n")
	} else if len(msgs) > artemisSnapshotMsgPreviewLimit {
		writef(" ... (showing %d of %d messages)\n", artemisSnapshotMsgPreviewLimit, len(msgs))
	}
	writef("%s\n\n", singleLine)
}
