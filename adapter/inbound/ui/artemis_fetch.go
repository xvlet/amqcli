package ui

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

func (m *ArtemisAppModel) fetchQueues() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		q, err := uc.GetQueues()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return q
	}
}

func (m *ArtemisAppModel) fetchTopics() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		t, err := uc.GetTopics()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return t
	}
}

func (m *ArtemisAppModel) fetchAddresses() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		addrs, err := uc.GetAddresses()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return addrs
	}
}

func (m *ArtemisAppModel) fetchBrokerStats() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		stats, err := uc.GetBrokerStats()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return brokerStatsMsg(stats)
	}
}

func (m *ArtemisAppModel) fetchJVMStats() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		stats, err := uc.GetJVMStats()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return jvmStatsMsg(stats)
	}
}

func (m *ArtemisAppModel) fetchBrokerInfo() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		info, err := uc.GetBrokerInfo()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return brokerInfoMsg(info)
	}
}

func (m *ArtemisAppModel) fetchBrokerStatus() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		st, err := uc.GetBrokerStatus()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return artemisBrokerStatusMsg(st)
	}
}

func (m *ArtemisAppModel) fetchAcceptors() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		accs, err := uc.GetAcceptors()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return artemisAcceptorsMsg(accs)
	}
}

func (m *ArtemisAppModel) fetchQueueDetail(name string) tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		qd, err := uc.GetQueueDetail(name)
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return artemisQueueDetailMsg{queue: name, detail: qd}
	}
}

type globalConsumersMsg []domain.Consumer

func (m *ArtemisAppModel) fetchConnections() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		c, err := uc.GetConnections()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		total, truncated, warning, known := uc.GetConnectionsMeta()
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
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		consumers, err := uc.GetAllConsumers()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return globalConsumersMsg(consumers)
	}
}

func (m *ArtemisAppModel) fetchGlobalProducers() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		producers, err := uc.GetAllProducers()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return producers
	}
}

func (m *ArtemisAppModel) fetchSessions() tea.Cmd {
	uc := m.uc
	connID := m.selectedConnectionID
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		var sessions []domain.Session
		var err error
		if connID != "" {
			sessions, err = uc.GetSessionsByConnection(connID)
		} else {
			sessions, err = uc.GetSessions()
		}
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return artemisSessionsMsg{connectionID: connID, sessions: sessions}
	}
}

func (m *ArtemisAppModel) fetchQueueJMXOps(queueName, routingType string) tea.Cmd {
	if queueName == "" {
		return nil
	}
	if strings.TrimSpace(routingType) == "" {
		return func() tea.Msg {
			return artemisActionErrMsg{err: fmt.Errorf("cannot list JMX operations for queue %q: routing type is unknown", queueName)}
		}
	}
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		ops, err := uc.ListJMXOperations("queue", queueName, routingType)
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return artemisJMXOpsMsg{targetType: "queue", name: queueName, ops: ops}
	}
}

func (m *ArtemisAppModel) fetchBrokerJMXOps() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		ops, err := uc.ListJMXOperations("broker", "", "")
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return brokerJMXOpsMsg(ops)
	}
}

func (m *ArtemisAppModel) fetchSystemProperties() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		props, err := uc.GetSystemProperties()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return sysPropsMsg(props)
	}
}

func (m *ArtemisAppModel) fetchThreads() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		threads, err := uc.GetThreads()
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return threadsMsg(threads)
	}
}

func (m *ArtemisAppModel) executeJMXOperationCmd(targetType, queueName, routingType, opSignature string, args []interface{}) tea.Cmd {
	uc := m.uc
	argsCopy := append([]interface{}(nil), args...)
	return func() tea.Msg {
		if uc == nil {
			return jmxOpResultMsg{
				targetType: targetType,
				title:      opSignature,
				err:        fmt.Errorf("usecase not initialized"),
			}
		}
		res, err := uc.ExecuteJMXOperation(targetType, queueName, routingType, opSignature, argsCopy)
		displayName := opSignature
		if idx := strings.Index(displayName, "("); idx >= 0 {
			displayName = displayName[:idx]
		}
		title := displayName + "()"
		if len(argsCopy) > 0 {
			argStrs := make([]string, len(argsCopy))
			for i, a := range argsCopy {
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
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		td, err := uc.GetTopicDetail(name)
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return artemisTopicDetailMsg{topic: name, detail: td}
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
