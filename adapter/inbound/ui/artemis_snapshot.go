package ui

import (
	"fmt"
	"os"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type artemisSnapshotData struct {
	isQueueSnapshot   bool
	host              string
	env               string
	brokerInfo        string
	connStatus        string
	lastUpdatedStr    string
	errSummary        string
	qName             string
	qAttrRows         [][]string
	qDetailCopy       *domain.QueueDetail
	brokerMBean       string
	brokerAttrRows    [][]string
	brokerStats       domain.BrokerStats
	brokerStatsValid  bool
	jvmStats          domain.JVMStats
	jvmStatsValid     bool
	brokerStatus      domain.BrokerStatus
	brokerStatusValid bool
	queues            []domain.Queue
	addresses         []domain.Address
	topoLoaded        bool
	topoErr           error
	topoResources     []domain.TopologyResource
}

func (m *ArtemisAppModel) captureSnapshotData() artemisSnapshotData {
	brokerInfo := strings.TrimSpace(m.brokerInfo)
	if brokerInfo == "" {
		brokerInfo = "-"
	}
	connStatus := "Connecting..."
	if m.connErr != nil || (m.err != nil && !isTransientUIError(m.err)) {
		connStatus = "Disconnected"
	} else if m.hasConnected {
		connStatus = "Connected"
	}
	lastUpdatedStr := "-"
	if !m.lastUpdated.IsZero() {
		lastUpdatedStr = m.lastUpdated.Format(time.RFC3339)
	}
	var errSummary string
	if m.connErr != nil {
		errSummary = m.connErr.Error()
	} else if m.err != nil {
		errSummary = m.err.Error()
	}

	qName, qAttrRows := m.buildArtemisJMXAttributeRows()
	var qDetailCopy *domain.QueueDetail
	if m.selectedQueueDetail != nil {
		copied := *m.selectedQueueDetail
		qDetailCopy = &copied
	}
	brokerMBean, brokerAttrRows := m.buildBrokerJMXAttributeRows()

	return artemisSnapshotData{
		isQueueSnapshot:   m.activeTab == TabArtemisJMX && m.inspectedQueueName() != "",
		host:              m.host,
		env:               m.env,
		brokerInfo:        brokerInfo,
		connStatus:        connStatus,
		lastUpdatedStr:    lastUpdatedStr,
		errSummary:        errSummary,
		qName:             qName,
		qAttrRows:         qAttrRows,
		qDetailCopy:       qDetailCopy,
		brokerMBean:       brokerMBean,
		brokerAttrRows:    brokerAttrRows,
		brokerStats:       m.brokerStats,
		brokerStatsValid:  m.brokerStatsValid,
		jvmStats:          m.jvmStats,
		jvmStatsValid:     m.jvmStatsValid,
		brokerStatus:      m.brokerStatus,
		brokerStatusValid: m.brokerStatusValid,
		queues:            append([]domain.Queue(nil), m.queues...),
		addresses:         append([]domain.Address(nil), m.addresses...),
		topoLoaded:        m.topologyLoaded,
		topoErr:           m.topologyErr,
		topoResources:     append([]domain.TopologyResource(nil), m.topologyResources...),
	}
}

func (m *ArtemisAppModel) takeSnapshot() tea.Cmd {
	data := m.captureSnapshotData()

	return func() tea.Msg {
		now := time.Now()
		prefix := "artemis_snapshot"
		title := "ActiveMQ Artemis Full Diagnostic Snapshot"
		if data.isQueueSnapshot {
			prefix = "artemis_queue_snapshot"
			title = fmt.Sprintf("ActiveMQ Artemis Queue Diagnostic Snapshot (%s)", data.qName)
		}
		filename := fmt.Sprintf("%s_%s.txt", prefix, now.Format("20060102_150405"))
		// #nosec G304 -- filename is auto-generated locally
		f, err := os.Create(filename)
		if err != nil {
			return snapshotSavedMsg{err: err}
		}
		var writeErr error
		writef := func(format string, args ...interface{}) {
			if writeErr != nil {
				return
			}
			_, writeErr = fmt.Fprintf(f, format, args...)
		}

		appendSnapshotHeader(writef, data, now, title)
		if data.isQueueSnapshot {
			appendSnapshotQueueDetail(writef, data)
		} else {
			appendSnapshotBrokerMetrics(writef, data)
			appendSnapshotQueuesAndAddresses(writef, data)
		}

		if closeErr := f.Close(); closeErr != nil && writeErr == nil {
			writeErr = closeErr
		}
		if writeErr != nil {
			return snapshotSavedMsg{err: writeErr}
		}
		return snapshotSavedMsg{err: nil, filename: filename}
	}
}

func appendSnapshotHeader(writef func(string, ...interface{}), data artemisSnapshotData, now time.Time, title string) {
	sep := strings.Repeat("=", 80)
	writef("%s\n%s\nTime: %s\nEnv: %s | Host: %s | Status: %s\nLast Updated: %s\n",
		sep, title, now.Format(time.RFC3339), data.env, data.host, data.connStatus, data.lastUpdatedStr)
	if data.errSummary != "" {
		writef("Error: %s\n", data.errSummary)
	}
	writef("%s\n\n", sep)
}

func appendSnapshotQueueDetail(writef func(string, ...interface{}), data artemisSnapshotData) {
	writef("[ Queue JMX Attributes: %s ]\n", data.qName)
	for _, row := range data.qAttrRows {
		writef("  %-32s: %s\n", row[0], row[1])
	}
	qd := data.qDetailCopy
	if qd != nil && (qd.Name == "" || qd.Name == data.qName) {
		pagingStr := "Inactive"
		if qd.Paging {
			pagingStr = "ACTIVE (PAGING)"
		}
		writef("\n[ Queue Detail Metrics ]\n")
		writef("  Queue Size: %d | Consumers: %d | Producers: %d | In-Flight: %d\n",
			qd.QueueSize, qd.ConsumerCount, qd.ProducerCount, qd.InFlightCount)
		writef("  Messages Added: %d | Messages Acked: %d | Delivering: %d | Scheduled: %d\n",
			qd.MessagesAdded, qd.MessagesAcknowledged, qd.DeliveringCount, qd.ScheduledCount)
		writef("  Messages Expired: %d | Messages Killed: %d | Paging: %s | Paused: %t\n",
			qd.MessagesExpired, qd.MessagesKilled, pagingStr, qd.Paused)
		writef("  Memory Usage: %s (%d%%) | Store Size: %s\n",
			formatBytes(qd.MemoryUsageBytes), qd.MemoryPercentUsage, formatBytes(qd.StoreMessageSize))
		appendSnapshotClients(writef, qd)
	}
}

func appendSnapshotClients(writef func(string, ...interface{}), qd *domain.QueueDetail) {
	writef("\n[ Active Consumers: %d ]\n", len(qd.Consumers))
	for _, c := range qd.Consumers {
		writef("  - ID=%s Session=%s Client=%s Remote=%s Dequeues=%d\n",
			c.ConsumerID, c.SessionID, c.ClientID, stripProtocol(c.RemoteAddress), c.Dequeues)
	}
	writef("\n[ Active Producers: %d ]\n", len(qd.Producers))
	for _, p := range qd.Producers {
		writef("  - ID=%s Client=%s Remote=%s Sent=%d User=%s\n",
			p.ProducerID, p.ClientID, stripProtocol(p.RemoteAddress), p.SentCount, p.User)
	}
}

func appendSnapshotBrokerMetrics(writef func(string, ...interface{}), data artemisSnapshotData) {
	writef("[ Broker Info ]\n%s\n\n", data.brokerInfo)
	writef("[ Broker JMX Attributes (%s) ]\n", data.brokerMBean)
	for _, row := range data.brokerAttrRows {
		writef("  %-32s: %s\n", row[0], row[1])
	}

	writef("\n[ Runtime / JVM Metrics ]\n")
	if data.jvmStatsValid || data.brokerStatsValid {
		jvmStats := data.jvmStats
		brokerStats := data.brokerStats
		heapMax := "-"
		if jvmStats.HeapMemoryMax < 0 {
			heapMax = "No Limit"
		} else if jvmStats.HeapMemoryMax > 0 {
			heapMax = formatBytes(jvmStats.HeapMemoryMax)
		}
		sysMem := "-"
		if jvmStats.SystemMemoryTotal > 0 {
			sysMem = fmt.Sprintf("%s / %s", formatBytes(jvmStats.SystemMemoryUsed), formatBytes(jvmStats.SystemMemoryTotal))
		}
		startStr := "-"
		if jvmStats.StartTime > 0 {
			startStr = time.UnixMilli(jvmStats.StartTime).Format("2006-01-02 15:04:05")
		}
		uptimeStr := "-"
		if jvmStats.UptimeMillis > 0 {
			uptimeStr = formatUptimeMillis(jvmStats.UptimeMillis)
		} else if strings.TrimSpace(brokerStats.Uptime) != "" {
			uptimeStr = strings.TrimSpace(brokerStats.Uptime)
		}
		archStr := strings.TrimSpace(jvmStats.Arch)
		if archStr == "" {
			archStr = "-"
		}
		writef("  Arch: %s | Processors: %d | Start Time: %s | Uptime: %s\n",
			archStr, jvmStats.AvailableProcessors, startStr, uptimeStr)
		writef("  Heap: %s / %s | Non-Heap: %s | System Memory: %s\n",
			formatBytes(jvmStats.HeapMemoryUsed), heapMax, formatBytes(jvmStats.NonHeapMemoryUsed), sysMem)
		writef("  Process CPU: %.1f%% | System CPU: %.1f%% | Load Avg: %.2f\n",
			brokerStats.CPUUsage, jvmStats.SystemCPUUsage, jvmStats.SystemLoadAverage)
		writef("  Threads: %d (Peak: %d) | Open FDs: %d / Max FDs: %d | Loaded Classes: %d\n",
			jvmStats.ThreadCount, jvmStats.PeakThreadCount, jvmStats.OpenFileDescriptorCount, jvmStats.MaxFileDescriptorCount, jvmStats.LoadedClassCount)
	} else {
		writef("  (runtime metrics not yet loaded)\n")
	}

	if data.brokerStatusValid {
		st := data.brokerStatus
		writef("\n[ Broker Status ]\n")
		writef("  Version: %s | Started: %t | HA Policy: %s | Backup: %t | Clustered: %t | Connections: %d\n",
			st.Version, st.Started, st.HAPolicy, st.Backup, st.Clustered, st.ConnectionCount)
		writef("  Address Memory: %s (%d%%) | Disk Used: %.2f%%\n",
			formatBytes(st.AddressMemoryUsageBytes), st.AddressMemoryUsagePercent, st.DiskStoreUsagePercent)
	}
}

func appendSnapshotQueuesAndAddresses(writef func(string, ...interface{}), data artemisSnapshotData) {
	writef("\n[ Queues: %d ]\n", len(data.queues))
	for _, q := range data.queues {
		addr := strings.TrimSpace(q.Address)
		if addr == "" {
			addr = "-"
		}
		rt := strings.TrimSpace(q.RoutingType)
		if rt == "" {
			rt = "-"
		}
		writef(" - %s (Address: %s, Routing: %s, Messages: %d, Consumers: %d, Paused: %t, Paging: %t)\n",
			q.Name, addr, rt, q.Pending, q.Consumers, q.Paused, q.Paging)
	}
	writef("\n[ Addresses: %d ]\n", len(data.addresses))
	for _, a := range data.addresses {
		writef(" - %s (Routing: %v, Queues: %d, Messages: %d, Paging: %t, Paused: %t)\n",
			a.Name, a.RoutingTypes, a.BoundQueues, a.Messages, a.Paging, a.Paused)
	}
	if data.topoErr != nil {
		writef("\n[ Topology Resources ]\n  Error: %v\n", data.topoErr)
	} else if data.topoLoaded {
		writef("\n[ Topology Resources: %d ]\n", len(data.topoResources))
		for _, r := range data.topoResources {
			st := "Active"
			if r.Started != nil {
				if *r.Started {
					st = "Started"
				} else {
					st = "Stopped"
				}
			}
			writef(" - [%s] %s (%s) %s -> %s\n", r.Kind, r.Name, st, r.Address, r.ForwardingAddress)
		}
	}
}
