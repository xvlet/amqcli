package ui

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

func (m *ArtemisAppModel) fetchQueues() tea.Cmd {
	return func() tea.Msg {
		q, err := m.uc.GetQueues()
		if err != nil {
			return err
		}
		return q
	}
}

func (m *ArtemisAppModel) fetchTopics() tea.Cmd {
	return func() tea.Msg {
		t, err := m.uc.GetTopics()
		if err != nil {
			return err
		}
		return t
	}
}

func (m *ArtemisAppModel) fetchAddresses() tea.Cmd {
	return func() tea.Msg {
		addrs, err := m.uc.GetAddresses()
		if err != nil {
			return err
		}
		return addrs
	}
}

func (m *ArtemisAppModel) fetchBrokerStats() tea.Cmd {
	return func() tea.Msg {
		if m.uc == nil {
			return fmt.Errorf("usecase not initialized")
		}
		stats, err := m.uc.GetBrokerStats()
		if err != nil {
			return err
		}
		return brokerStatsMsg(stats)
	}
}

func (m *ArtemisAppModel) fetchJVMStats() tea.Cmd {
	return func() tea.Msg {
		if m.uc == nil {
			return fmt.Errorf("usecase not initialized")
		}
		stats, err := m.uc.GetJVMStats()
		if err != nil {
			return err
		}
		return jvmStatsMsg(stats)
	}
}

func (m *ArtemisAppModel) fetchBrokerInfo() tea.Cmd {
	return func() tea.Msg {
		if m.uc == nil {
			return fmt.Errorf("usecase not initialized")
		}
		info, err := m.uc.GetBrokerInfo()
		if err != nil {
			return err
		}
		return brokerInfoMsg(info)
	}
}

func (m *ArtemisAppModel) fetchBrokerStatus() tea.Cmd {
	return func() tea.Msg {
		if m.uc == nil {
			return fmt.Errorf("usecase not initialized")
		}
		st, err := m.uc.GetBrokerStatus()
		if err != nil {
			return err
		}
		return artemisBrokerStatusMsg(st)
	}
}

func (m *ArtemisAppModel) fetchAcceptors() tea.Cmd {
	return func() tea.Msg {
		if m.uc == nil {
			return fmt.Errorf("usecase not initialized")
		}
		accs, err := m.uc.GetAcceptors()
		if err != nil {
			return err
		}
		return artemisAcceptorsMsg(accs)
	}
}

func (m *ArtemisAppModel) fetchQueueDetail(name string) tea.Cmd {
	return func() tea.Msg {
		qd, err := m.uc.GetQueueDetail(name)
		if err != nil {
			return err
		}
		return qd
	}
}

func (m *ArtemisAppModel) fetchMessages() tea.Cmd {
	return func() tea.Msg {
		if m.selectedQueue == "" {
			return nil
		}
		limit := m.browseLimit
		if limit <= 0 {
			limit = config.DefaultBrowseLimit
		}
		msgs, err := m.uc.BrowseQueueWithPagination(m.selectedQueue, limit, "")
		if err != nil {
			return err
		}
		return msgs
	}
}

type globalConsumersMsg []domain.Consumer

func (m *ArtemisAppModel) fetchConnections() tea.Cmd {
	return func() tea.Msg {
		c, err := m.uc.GetConnections()
		if err != nil {
			return err
		}
		total, truncated, warning, known := m.uc.GetConnectionsMeta()
		return connectionsWithMetaMsg{
			connections: c,
			total:       total,
			truncated:   truncated,
			warning:     warning,
			known:       known,
		}
	}
}

func (m *ArtemisAppModel) fetchConsumers() tea.Cmd {
	return func() tea.Msg {
		consumers, err := m.uc.GetAllConsumers()
		if err != nil {
			return err
		}
		return globalConsumersMsg(consumers)
	}
}

func (m *ArtemisAppModel) fetchGlobalProducers() tea.Cmd {
	return func() tea.Msg {
		producers, err := m.uc.GetAllProducers()
		if err != nil {
			return err
		}
		return producers
	}
}

func (m *ArtemisAppModel) fetchSessions() tea.Cmd {
	return func() tea.Msg {
		var sessions []domain.Session
		var err error
		if m.selectedConnectionID != "" {
			sessions, err = m.uc.GetSessionsByConnection(m.selectedConnectionID)
		} else {
			sessions, err = m.uc.GetSessions()
		}
		if err != nil {
			return err
		}
		return sessions
	}
}

func (m *ArtemisAppModel) fetchQueueJMXOps(queueName, routingType string) tea.Cmd {
	if queueName == "" {
		return nil
	}
	if strings.TrimSpace(routingType) == "" {
		return func() tea.Msg {
			return fmt.Errorf("cannot list JMX operations for queue %q: routing type is unknown", queueName)
		}
	}
	return func() tea.Msg {
		ops, err := m.uc.ListJMXOperations("queue", queueName, routingType)
		if err != nil {
			return err
		}
		return artemisJMXOpsMsg{targetType: "queue", name: queueName, ops: ops}
	}
}

func (m *ArtemisAppModel) fetchBrokerJMXOps() tea.Cmd {
	return func() tea.Msg {
		ops, err := m.uc.ListJMXOperations("broker", "", "")
		if err != nil {
			return err
		}
		return brokerJMXOpsMsg(ops)
	}
}

func (m *ArtemisAppModel) fetchSystemProperties() tea.Cmd {
	return func() tea.Msg {
		props, err := m.uc.GetSystemProperties()
		if err != nil {
			return err
		}
		return sysPropsMsg(props)
	}
}

func (m *ArtemisAppModel) fetchThreads() tea.Cmd {
	return func() tea.Msg {
		threads, err := m.uc.GetThreads()
		if err != nil {
			return err
		}
		return threadsMsg(threads)
	}
}

func (m *ArtemisAppModel) executeJMXOperationCmd(targetType, queueName, routingType, opSignature string, args []interface{}) tea.Cmd {
	return func() tea.Msg {
		res, err := m.uc.ExecuteJMXOperation(targetType, queueName, routingType, opSignature, args)
		displayName := opSignature
		if idx := strings.Index(displayName, "("); idx >= 0 {
			displayName = displayName[:idx]
		}
		title := displayName + "()"
		if len(args) > 0 {
			argStrs := make([]string, len(args))
			for i, a := range args {
				argStrs[i] = fmt.Sprintf("%v", a)
			}
			title = fmt.Sprintf("%s(%s)", displayName, strings.Join(argStrs, ", "))
		}
		return jmxOpResultMsg{
			targetType: targetType,
			title:      title,
			result:     res,
			err:        err,
		}
	}
}

func (m *ArtemisAppModel) fetchTopicDetail(name string) tea.Cmd {
	return func() tea.Msg {
		td, err := m.uc.GetTopicDetail(name)
		if err != nil {
			return err
		}
		return td
	}
}

func (m *ArtemisAppModel) buildConnectionRows(connections []domain.Connection) []table.Row {
	rows := make([]table.Row, len(connections))
	for i, c := range connections {
		clientID := strings.TrimSpace(c.ClientID)
		if clientID == "" {
			clientID = c.Name
		}
		if clientID == "" {
			clientID = "-"
		}
		users := strings.TrimSpace(c.Users)
		if users == "" {
			users = "-"
		}
		protocol := strings.TrimSpace(c.Protocol)
		if protocol == "" {
			protocol = "-"
		}
		sessionCount := strconv.Itoa(c.SessionCount)
		remoteAddr := stripProtocol(c.RemoteAddress)
		if remoteAddr == "" {
			remoteAddr = "-"
		}
		localAddr := stripProtocol(c.LocalAddress)
		if localAddr == "" {
			localAddr = "-"
		}
		sessionID := strings.TrimSpace(c.SessionID)
		if sessionID == "" {
			sessionID = "-"
		}
		creationStr := strings.TrimSpace(c.CreationTimeStr)
		if creationStr == "" {
			if c.CreationTime > 0 {
				creationStr = time.UnixMilli(c.CreationTime).Format("2006-01-02 15:04:05")
			} else {
				creationStr = "-"
			}
		}
		rows[i] = table.Row{
			clientID,
			users,
			protocol,
			sessionCount,
			remoteAddr,
			localAddr,
			sessionID,
			creationStr,
		}
	}
	return rows
}

func (m *ArtemisAppModel) buildGlobalConsumerRows(consumers []domain.Consumer) []table.Row {
	rows := make([]table.Row, len(consumers))
	for i, c := range consumers {
		filter := strings.TrimSpace(c.Filter)
		if filter == "" {
			filter = "-"
		}
		sessionID := strings.TrimSpace(c.SessionID)
		if sessionID == "" {
			sessionID = "-"
		}
		creationStr := "-"
		if c.CreationTime > 0 {
			creationStr = time.UnixMilli(c.CreationTime).Format("2006-01-02 15:04:05")
		}
		remoteAddr := stripProtocol(c.RemoteAddress)
		if remoteAddr == "" {
			remoteAddr = "-"
		}
		rows[i] = table.Row{
			c.ConsumerID,
			c.DestinationName,
			sessionID,
			creationStr,
			filter,
			remoteAddr,
		}
	}
	return rows
}
