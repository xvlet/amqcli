package ui

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"
)

const (
	classicSnapshotWidth           = 120
	classicSnapshotBoxInner        = 118
	classicSnapshotMsgPreviewLimit = 20
)

type classicSnapshotCtx struct {
	uc           usecase.UseCase
	host         string
	brokerInfo   string
	status       string
	queueName    string
	outputDir    string
	previewLimit int
	cachedQD     *domain.QueueDetail
}

func (m *ClassicAppModel) newClassicSnapshotCtx() classicSnapshotCtx {
	var cachedCopy *domain.QueueDetail
	if m.selectedQueueDetail != nil {
		cp := *m.selectedQueueDetail
		cp.Consumers = append([]domain.Consumer(nil), m.selectedQueueDetail.Consumers...)
		cp.Producers = append([]domain.Producer(nil), m.selectedQueueDetail.Producers...)
		cachedCopy = &cp
	}
	previewLimit := m.snapshotPreviewLimit
	if previewLimit <= 0 {
		previewLimit = classicSnapshotMsgPreviewLimit
	}
	return classicSnapshotCtx{
		uc:           m.uc,
		host:         m.host,
		brokerInfo:   m.brokerInfo,
		status:       m.connectionStatusLabel(),
		queueName:    m.selectedQueue,
		outputDir:    m.snapshotOutputDir,
		previewLimit: previewLimit,
		cachedQD:     cachedCopy,
	}
}

func renderPlainProgressBar(percent float64, width int) string {
	if width <= 0 {
		return "[]"
	}
	pct := percent
	if pct < 0 {
		pct = 0
	} else if pct > 100 {
		pct = 100
	}
	filled := int((pct / 100.0) * float64(width))
	if filled > width {
		filled = width
	}
	return "[" + strings.Repeat("█", filled) + strings.Repeat("░", width-filled) + "]"
}

func snapshotDash(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return "-"
	}
	return trimmed
}

func sanitizeSnapshotFileToken(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "queue"
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for _, r := range trimmed {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	clean := b.String()
	for strings.Contains(clean, "..") {
		clean = strings.ReplaceAll(clean, "..", "_")
	}
	clean = strings.TrimLeft(clean, ".")
	if clean == "" || strings.Trim(clean, "_.") == "" {
		return "queue"
	}
	return clean
}

func sortByLowerKey[T any](items []T, keyFn func(T) string) {
	sort.Slice(items, func(i, j int) bool {
		return strings.ToLower(keyFn(items[i])) < strings.ToLower(keyFn(items[j]))
	})
}

func resolveSnapshotPath(outputDir, filename string) string {
	dir := strings.TrimSpace(outputDir)
	if dir == "" || dir == "." {
		return filename
	}
	return filepath.Join(filepath.Clean(dir), filename)
}

func writeSnapshotFile(filename string, writeFn func(writef func(string, ...interface{}))) snapshotSavedMsg {
	if dir := filepath.Dir(filename); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return snapshotSavedMsg{err: err, filename: filename}
		}
	}
	// #nosec G304 -- filename is auto-generated locally under configured snapshot output directory
	f, err := os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return snapshotSavedMsg{err: err, filename: filename}
	}
	var writeErr error
	writef := func(format string, args ...interface{}) {
		if writeErr != nil {
			return
		}
		_, writeErr = fmt.Fprintf(f, format, args...)
	}
	writeFn(writef)
	if closeErr := f.Close(); closeErr != nil && writeErr == nil {
		writeErr = closeErr
	}
	if writeErr != nil {
		return snapshotSavedMsg{err: writeErr, filename: filename}
	}
	return snapshotSavedMsg{err: nil, filename: filename}
}

func writeClassicSnapshotBoxHeader(writef func(string, ...interface{}), title, host, brokerInfo, uptime, status string, now time.Time) {
	boxLine := strings.Repeat("─", classicSnapshotBoxInner)
	padLeft := (classicSnapshotBoxInner - len([]rune(title))) / 2
	if padLeft < 0 {
		padLeft = 0
	}
	padRight := classicSnapshotBoxInner - len([]rune(title)) - padLeft
	if padRight < 0 {
		padRight = 0
	}
	writef("╭%s╮\n", boxLine)
	writef("│%s%s%s│\n", strings.Repeat(" ", padLeft), title, strings.Repeat(" ", padRight))
	writef("├%s┤\n", boxLine)
	writef("│ Date & Time     : %-98s │\n", now.Format("2006-01-02 15:04:05 MST"))
	writef("│ amqcli Version  : %-98s │\n", snapshotDash(config.Version))
	writef("│ Target Broker   : %-98s │\n", snapshotDash(host))
	writef("│ AMQ Version     : %-98s │\n", snapshotDash(brokerInfo))
	writef("│ Broker Uptime   : %-98s │\n", snapshotDash(uptime))
	writef("│ Status          : %-98s │\n", snapshotDash(status))
	writef("╰%s╯\n\n", boxLine)
}

func writeClassicJVMHealthSection(writef func(string, ...interface{}), jvmStats domain.JVMStats, jvmErr error, brokerStats domain.BrokerStats, brokerErr error) {
	singleLine := strings.Repeat("─", classicSnapshotWidth)
	writef("[ 1. System & JVM Health ]\n%s\n", singleLine)
	if jvmErr != nil {
		writef("  (unavailable: %v)\n\n", jvmErr)
		return
	}
	heapPercent := 0.0
	if jvmStats.HeapMemoryMax > 0 {
		heapPercent = (float64(jvmStats.HeapMemoryUsed) / float64(jvmStats.HeapMemoryMax)) * 100.0
	}
	writef("Heap Memory     : %s %s / %s (%.1f%%)\n",
		renderPlainProgressBar(heapPercent, 20),
		formatBytes(jvmStats.HeapMemoryUsed),
		formatBytes(jvmStats.HeapMemoryMax),
		heapPercent)
	writef("Non-Heap Memory : %s\n", formatBytes(jvmStats.NonHeapMemoryUsed))
	writef("Active Threads  : %s (Peak: %s)\n",
		formatWithCommas(int64(jvmStats.ThreadCount)),
		formatWithCommas(int64(jvmStats.PeakThreadCount)))
	if brokerErr == nil {
		writef("CPU Usage       : Process %.1f%% | System %.1f%% | Load Avg: %.2f\n",
			brokerStats.CPUUsage, jvmStats.SystemCPUUsage, jvmStats.SystemLoadAverage)
	}
	if jvmStats.MaxFileDescriptorCount > 0 || jvmStats.OpenFileDescriptorCount > 0 {
		writef("File Descriptors: %s\n", formatFDStats(jvmStats.OpenFileDescriptorCount, jvmStats.MaxFileDescriptorCount))
	}
	writef("\n")
}

func writeClassicBrokerMetricsSection(writef func(string, ...interface{}), brokerStats domain.BrokerStats, brokerErr error) {
	singleLine := strings.Repeat("─", classicSnapshotWidth)
	writef("[ 2. Broker Usage & Global Metrics ]\n%s\n", singleLine)
	if brokerErr != nil {
		writef("  (unavailable: %v)\n\n", brokerErr)
		return
	}
	writef("Store Limit     : %s %d%%\n", renderPlainProgressBar(float64(brokerStats.StorePercentUsage), 20), brokerStats.StorePercentUsage)
	writef("Memory Limit    : %s %d%%\n", renderPlainProgressBar(float64(brokerStats.MemoryPercentUsage), 20), brokerStats.MemoryPercentUsage)
	writef("Temp Limit      : %s %d%%\n", renderPlainProgressBar(float64(brokerStats.TempPercentUsage), 20), brokerStats.TempPercentUsage)
	writef("Total Enqueues  : %s\n", formatWithCommas(brokerStats.TotalEnqueueCount))
	writef("Total Dequeues  : %s\n", formatWithCommas(brokerStats.TotalDequeueCount))
	writef("Total Consumers : %s\n", formatWithCommas(brokerStats.TotalConsumerCount))
	writef("Total Producers : %s\n\n", formatWithCommas(brokerStats.TotalProducerCount))
}

func writeClassicQueuesSection(writef func(string, ...interface{}), queues []domain.Queue, queuesErr error) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)
	writef("[ 3. Queues Statistics (%d total) ]\n%s\n", len(queues), doubleLine)
	if queuesErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", queuesErr, singleLine)
		return
	}
	writef(" %-36s %9s %9s %11s %11s %9s %9s %7s %10s\n",
		"Name", "Pending", "Consumers", "Enqueued", "Dequeued", "InFlight", "Expired", "Memory", "Store")
	writef("%s\n", singleLine)
	for _, q := range queues {
		writef(" %-36s %9s %9s %11s %11s %9s %9s %6d%% %10s\n",
			truncateStr(q.Name, 36),
			formatWithCommas(q.Pending),
			formatWithCommas(q.Consumers),
			formatWithCommas(q.Enqueued),
			formatWithCommas(q.Dequeued),
			formatWithCommas(q.InFlightCount),
			formatWithCommas(q.ExpiredCount),
			q.MemoryPercentUsage,
			formatBytes(q.StoreMessageSize))
	}
	if len(queues) == 0 {
		writef(" (No queues found)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeClassicTopicsSection(writef func(string, ...interface{}), topics []domain.Topic, topicsErr error) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)
	writef("[ 4. Topics Statistics (%d total) ]\n%s\n", len(topics), doubleLine)
	if topicsErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", topicsErr, singleLine)
		return
	}
	writef(" %-72s %10s %15s %15s\n", "Name", "Consumers", "Enqueued", "Dequeued")
	writef("%s\n", singleLine)
	for _, t := range topics {
		writef(" %-72s %10s %15s %15s\n",
			truncateStr(t.Name, 72),
			formatWithCommas(t.ConsumerCount),
			formatWithCommas(t.EnqueueCount),
			formatWithCommas(t.DequeueCount))
	}
	if len(topics) == 0 {
		writef(" (No topics found)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeClassicConsumersSection(writef func(string, ...interface{}), consumers []domain.Consumer, consErr error) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)
	writef("[ 5. Consumers (All Queues & Topics: %d total) ]\n%s\n", len(consumers), doubleLine)
	if consErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", consErr, singleLine)
		return
	}
	writef(" %-32s %-20s %-18s %8s %8s %10s %8s %8s\n",
		"Client ID", "Destination", "Remote Address", "PID", "Uptime", "Dispatched", "Pending", "Prefetch")
	writef("%s\n", singleLine)
	for _, c := range consumers {
		writef(" %-32s %-20s %-18s %8s %8s %10s %8s %8s\n",
			truncateStr(snapshotDash(c.ClientID), 32),
			truncateStr(snapshotDash(c.DestinationName), 20),
			truncateStr(snapshotDash(stripProtocol(c.RemoteAddress)), 18),
			truncateStr(snapshotDash(c.PID), 8),
			truncateStr(snapshotDash(c.Uptime), 8),
			formatWithCommas(c.DispatchedQueueSize),
			formatWithCommas(c.PendingQueueSize),
			formatWithCommas(int64(c.PrefetchSize)))
	}
	if len(consumers) == 0 {
		writef(" (No active consumers)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeClassicProducersSection(writef func(string, ...interface{}), producers []domain.Producer, prodErr error) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)
	active := make([]domain.Producer, 0, len(producers))
	for _, p := range producers {
		if strings.TrimSpace(p.DestinationName) != "" {
			active = append(active, p)
		}
	}
	writef("[ 6. Active Producers (%d active) ]\n%s\n", len(active), doubleLine)
	if prodErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", prodErr, singleLine)
		return
	}
	writef(" %-36s %-28s %-20s %-18s %10s\n",
		"Producer ID", "Client ID", "Destination", "Remote Address", "Sent")
	writef("%s\n", singleLine)
	for _, p := range active {
		writef(" %-36s %-28s %-20s %-18s %10s\n",
			truncateStr(snapshotDash(p.ProducerID), 36),
			truncateStr(snapshotDash(p.ClientID), 28),
			truncateStr(snapshotDash(p.DestinationName), 20),
			truncateStr(snapshotDash(stripProtocol(p.RemoteAddress)), 18),
			formatWithCommas(p.SentCount))
	}
	if len(active) == 0 {
		writef(" (No active producers)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeClassicConnectionsSection(writef func(string, ...interface{}), connections []domain.Connection, connErr error) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)
	writef("[ 7. Active Connections (%d total) ]\n%s\n", len(connections), doubleLine)
	if connErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", connErr, singleLine)
		return
	}
	writef(" %-62s %-32s %-10s %-10s\n", "Name", "Remote Address", "Active", "Slow")
	writef("%s\n", singleLine)
	for _, c := range connections {
		activeStr := "-"
		if c.ActiveSet {
			activeStr = fmt.Sprintf("%t", c.Active)
		}
		slowStr := "-"
		if c.SlowSet {
			slowStr = fmt.Sprintf("%t", c.Slow)
		}
		writef(" %-62s %-32s %-10s %-10s\n",
			truncateStr(c.Name, 62),
			truncateStr(snapshotDash(stripProtocol(c.RemoteAddress)), 32),
			activeStr,
			slowStr)
	}
	if len(connections) == 0 {
		writef(" (No active connections)\n")
	}
	writef("%s\n\n", singleLine)
}

func (m *ClassicAppModel) takeFullSnapshot() tea.Cmd {
	ctx := m.newClassicSnapshotCtx()
	return func() tea.Msg {
		now := time.Now()
		filename := resolveSnapshotPath(ctx.outputDir, fmt.Sprintf("amqcli_full_snapshot_%s.txt", now.Format("20060102_150405")))

		jvmStats, jvmErr := ctx.uc.GetJVMStats()
		brokerStats, brokerErr := ctx.uc.GetBrokerStats()
		brokerInfo, infoErr := ctx.uc.GetBrokerInfo()
		if infoErr != nil || strings.TrimSpace(brokerInfo) == "" {
			brokerInfo = ctx.brokerInfo
		}
		queues, queuesErr := ctx.uc.GetQueues()
		topics, topicsErr := ctx.uc.GetTopics()
		allConsumers, consErr := ctx.uc.GetAllConsumers()
		allProducers, prodErr := ctx.uc.GetAllProducers()
		connections, connErr := ctx.uc.GetConnections()

		sortByLowerKey(queues, func(q domain.Queue) string { return q.Name })
		sortByLowerKey(topics, func(t domain.Topic) string { return t.Name })
		sortByLowerKey(allConsumers, func(c domain.Consumer) string { return c.ClientID })
		sortByLowerKey(allProducers, func(p domain.Producer) string { return p.ProducerID })
		sortByLowerKey(connections, func(c domain.Connection) string { return c.Name })

		uptime := ""
		if brokerErr == nil {
			uptime = brokerStats.Uptime
		}
		return writeSnapshotFile(filename, func(writef func(string, ...interface{})) {
			writeClassicSnapshotBoxHeader(writef, "A M Q C L I   D I A G N O S T I C   S N A P S H O T", ctx.host, brokerInfo, uptime, ctx.status, now)
			writeClassicJVMHealthSection(writef, jvmStats, jvmErr, brokerStats, brokerErr)
			writeClassicBrokerMetricsSection(writef, brokerStats, brokerErr)
			writeClassicQueuesSection(writef, queues, queuesErr)
			writeClassicTopicsSection(writef, topics, topicsErr)
			writeClassicConsumersSection(writef, allConsumers, consErr)
			writeClassicProducersSection(writef, allProducers, prodErr)
			writeClassicConnectionsSection(writef, connections, connErr)
		})
	}
}

func writeClassicQueueMetricsSection(writef func(string, ...interface{}), qd *domain.QueueDetail) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)

	writef("[ 2. Target Queue Metrics ]\n%s\n", doubleLine)
	writef(" %-34s %9s %9s %9s %11s %11s %9s %9s %10s\n",
		"Name", "Pending", "Consumers", "Producers", "Enqueued", "Dequeued", "InFlight", "Expired", "Store")
	writef("%s\n", singleLine)
	writef(" %-34s %9s %9s %9s %11s %11s %9s %9s %10s\n",
		truncateStr(qd.Name, 34),
		formatWithCommas(qd.QueueSize),
		formatWithCommas(qd.ConsumerCount),
		formatWithCommas(qd.ProducerCount),
		formatWithCommas(qd.EnqueueCount),
		formatWithCommas(qd.DequeueCount),
		formatWithCommas(qd.InFlightCount),
		formatWithCommas(qd.ExpiredCount),
		formatBytes(qd.StoreMessageSize))
	writef("%s\n", singleLine)
	writef(" Memory Usage    : %s %d%% (%s)\n\n",
		renderPlainProgressBar(float64(qd.MemoryPercentUsage), 20),
		qd.MemoryPercentUsage,
		formatBytes(qd.MemoryUsageBytes))
}

func writeClassicQueueConsumersSection(writef func(string, ...interface{}), rawConsumers []domain.Consumer) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)

	consumers := append([]domain.Consumer(nil), rawConsumers...)
	sortByLowerKey(consumers, func(c domain.Consumer) string { return c.ClientID })
	writef("[ 3. Connected Consumers (%d total) ]\n%s\n", len(consumers), doubleLine)
	writef(" %-44s %-20s %8s %9s %10s %10s %9s\n",
		"Client ID", "Remote Address", "PID", "Uptime", "Dequeues", "Dispatched", "Pending")
	writef("%s\n", singleLine)
	for _, c := range consumers {
		writef(" %-44s %-20s %8s %9s %10s %10s %9s\n",
			truncateStr(snapshotDash(c.ClientID), 44),
			truncateStr(snapshotDash(stripProtocol(c.RemoteAddress)), 20),
			truncateStr(snapshotDash(c.PID), 8),
			truncateStr(snapshotDash(c.Uptime), 9),
			formatWithCommas(c.Dequeues),
			formatWithCommas(c.DispatchedQueueSize),
			formatWithCommas(c.PendingQueueSize))
	}
	if len(consumers) == 0 {
		writef(" (No active consumers connected to this queue)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeClassicQueueProducersSection(writef func(string, ...interface{}), rawProducers []domain.Producer) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)

	producers := append([]domain.Producer(nil), rawProducers...)
	sortByLowerKey(producers, func(p domain.Producer) string { return p.ProducerID })
	writef("[ 4. Active Producers (%d total) ]\n%s\n", len(producers), doubleLine)
	writef(" %-44s %-36s %-18s %8s %-8s\n", "Producer ID", "Client ID", "Remote Address", "Sent", "User")
	writef("%s\n", singleLine)
	for _, p := range producers {
		writef(" %-44s %-36s %-18s %8s %-8s\n",
			truncateStr(snapshotDash(p.ProducerID), 44),
			truncateStr(snapshotDash(p.ClientID), 36),
			truncateStr(snapshotDash(stripProtocol(p.RemoteAddress)), 18),
			formatWithCommas(p.SentCount),
			truncateStr(snapshotDash(p.User), 8))
	}
	if len(producers) == 0 {
		writef(" (No active producers connected to this queue)\n")
	}
	writef("%s\n\n", singleLine)
}

func writeClassicQueueMessagesSection(writef func(string, ...interface{}), msgs []domain.Message, msgErr error) {
	doubleLine := strings.Repeat("═", classicSnapshotWidth)
	singleLine := strings.Repeat("─", classicSnapshotWidth)

	writef("[ 5. Messages Preview (Top %d) ]\n%s\n", classicSnapshotMsgPreviewLimit, doubleLine)
	if msgErr != nil {
		writef("  (unavailable: %v)\n%s\n\n", msgErr, singleLine)
		return
	}
	writef(" %-46s %-36s %-32s\n", "Message ID", "Correlation ID", "Timestamp")
	writef("%s\n", singleLine)
	limit := len(msgs)
	if limit > classicSnapshotMsgPreviewLimit {
		limit = classicSnapshotMsgPreviewLimit
	}
	for i := 0; i < limit; i++ {
		msg := msgs[i]
		tsStr := "-"
		if !msg.Timestamp.IsZero() {
			tsStr = msg.Timestamp.Format("2006-01-02 15:04:05")
		}
		writef(" %-46s %-36s %-32s\n",
			truncateStr(snapshotDash(msg.MessageID), 46),
			truncateStr(snapshotDash(msg.CorrelationID), 36),
			truncateStr(tsStr, 32))
	}
	if len(msgs) == 0 {
		writef(" (Queue is empty)\n")
	} else if len(msgs) > classicSnapshotMsgPreviewLimit {
		writef(" ... (showing %d of %d messages)\n", classicSnapshotMsgPreviewLimit, len(msgs))
	}
	writef("%s\n\n", singleLine)
}

func (m *ClassicAppModel) takeQueueSnapshot() tea.Cmd {
	ctx := m.newClassicSnapshotCtx()
	return func() tea.Msg {
		if strings.TrimSpace(ctx.queueName) == "" {
			return snapshotSavedMsg{err: fmt.Errorf("no queue selected for snapshot")}
		}
		now := time.Now()
		safeQueueName := sanitizeSnapshotFileToken(ctx.queueName)
		filename := resolveSnapshotPath(ctx.outputDir, fmt.Sprintf("amqcli_snapshot_%s_%s.txt", safeQueueName, now.Format("20060102_150405")))

		qd, qdErr := ctx.uc.GetQueueDetail(ctx.queueName)
		if qdErr != nil || qd == nil {
			if ctx.cachedQD != nil {
				qd = ctx.cachedQD
			} else if qdErr != nil {
				return snapshotSavedMsg{err: qdErr, filename: filename}
			} else {
				return snapshotSavedMsg{err: fmt.Errorf("queue details not loaded"), filename: filename}
			}
		}

		jvmStats, jvmErr := ctx.uc.GetJVMStats()
		brokerStats, brokerErr := ctx.uc.GetBrokerStats()
		brokerInfo, infoErr := ctx.uc.GetBrokerInfo()
		if infoErr != nil || strings.TrimSpace(brokerInfo) == "" {
			brokerInfo = ctx.brokerInfo
		}
		queueMsgs, msgErr := ctx.uc.BrowseQueueWithPagination(ctx.queueName, ctx.previewLimit, "")

		uptime := ""
		if brokerErr == nil {
			uptime = brokerStats.Uptime
		}
		title := fmt.Sprintf("Q U E U E   S N A P S H O T : %s", truncateStr(ctx.queueName, 40))
		return writeSnapshotFile(filename, func(writef func(string, ...interface{})) {
			writeClassicSnapshotBoxHeader(writef, title, ctx.host, brokerInfo, uptime, ctx.status, now)
			writeClassicJVMHealthSection(writef, jvmStats, jvmErr, brokerStats, brokerErr)
			writeClassicQueueMetricsSection(writef, qd)
			writeClassicQueueConsumersSection(writef, qd.Consumers)
			writeClassicQueueProducersSection(writef, qd.Producers)
			writeClassicQueueMessagesSection(writef, queueMsgs, msgErr)
		})
	}
}
