package ui

import (
	"time"

	"github.com/xvlet/amqcli/domain"
)

// mockAdaptiveE2EUseCase is an opaque-box test double implementing usecase.UseCase
// for end-to-end verification of TUI navigation across Classic and Artemis.
type mockAdaptiveE2EUseCase struct {
	brokerType   string
	brokerInfo   string
	brokerStats  domain.BrokerStats
	brokerStatus domain.BrokerStatus
	acceptors    []domain.Acceptor
	jvmStats     domain.JVMStats
	queues       []domain.Queue
	addresses    []domain.Address
	topics       []domain.Topic
	connections  []domain.Connection
	consumers    []domain.Consumer
	sessions     []domain.Session
	queueDetail  *domain.QueueDetail
	messages     []domain.Message
	sysProps     []domain.SystemProperty
	threads      []domain.ThreadInfo
	jmxOps       []domain.JMXOperation
	jmxExecRes   string
	err          error
}

func (m *mockAdaptiveE2EUseCase) BrokerType() string             { return m.brokerType }
func (m *mockAdaptiveE2EUseCase) GetBrokerInfo() (string, error) { return m.brokerInfo, m.err }
func (m *mockAdaptiveE2EUseCase) GetBrokerStats() (domain.BrokerStats, error) {
	return m.brokerStats, m.err
}
func (m *mockAdaptiveE2EUseCase) GetBrokerStatus() (domain.BrokerStatus, error) {
	return m.brokerStatus, m.err
}
func (m *mockAdaptiveE2EUseCase) GetAcceptors() ([]domain.Acceptor, error) {
	return m.acceptors, m.err
}
func (m *mockAdaptiveE2EUseCase) GetJVMStats() (domain.JVMStats, error)   { return m.jvmStats, m.err }
func (m *mockAdaptiveE2EUseCase) GetQueues() ([]domain.Queue, error)      { return m.queues, m.err }
func (m *mockAdaptiveE2EUseCase) GetAddresses() ([]domain.Address, error) { return m.addresses, m.err }
func (m *mockAdaptiveE2EUseCase) GetTopics() ([]domain.Topic, error)      { return m.topics, m.err }
func (m *mockAdaptiveE2EUseCase) GetConnections() ([]domain.Connection, error) {
	return m.connections, m.err
}
func (m *mockAdaptiveE2EUseCase) GetAllConsumers() ([]domain.Consumer, error) {
	return m.consumers, m.err
}
func (m *mockAdaptiveE2EUseCase) GetAllProducers() ([]domain.Producer, error) {
	return []domain.Producer{}, m.err
}
func (m *mockAdaptiveE2EUseCase) GetSessions() ([]domain.Session, error) {
	return m.sessions, m.err
}
func (m *mockAdaptiveE2EUseCase) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	return m.sessions, m.err
}
func (m *mockAdaptiveE2EUseCase) GetTopicDetail(name string) (*domain.TopicDetail, error) {
	return &domain.TopicDetail{Name: name}, m.err
}
func (m *mockAdaptiveE2EUseCase) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	if m.queueDetail != nil {
		return m.queueDetail, m.err
	}
	return &domain.QueueDetail{Name: name}, m.err
}
func (m *mockAdaptiveE2EUseCase) CreateQueue(name string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) DeleteQueue(name string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) PurgeQueue(name string) error  { return m.err }
func (m *mockAdaptiveE2EUseCase) CreateTopic(name string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) DeleteTopic(name string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) SendToTopic(t string, c string, ttl time.Duration, b string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) SendToTopicWithHeaders(t string, c string, ttl time.Duration, h map[string]string, b string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) SendToQueue(q string, c string, t time.Duration, b string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) SendToQueueWithHeaders(q string, c string, t time.Duration, h map[string]string, b string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) BrowseOldMessages(q string, c string) ([]domain.Message, error) {
	return m.messages, m.err
}
func (m *mockAdaptiveE2EUseCase) DeleteOldMessages(q string, c string) error    { return m.err }
func (m *mockAdaptiveE2EUseCase) DeleteMessagesByTime(q string, o string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) BrowseQueue(name string) ([]domain.Message, error) {
	return m.messages, m.err
}
func (m *mockAdaptiveE2EUseCase) BrowseQueueWithPagination(name string, limit int, selector string) ([]domain.Message, error) {
	return m.messages, m.err
}
func (m *mockAdaptiveE2EUseCase) DeleteMessage(q string, id string) error            { return m.err }
func (m *mockAdaptiveE2EUseCase) MoveMessage(q string, id string, dest string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) CopyMessage(q string, id string, dest string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) RetryMessage(q string, id string) error             { return m.err }
func (m *mockAdaptiveE2EUseCase) RetryAllMessages(queueName string) (int, error)     { return 0, m.err }
func (m *mockAdaptiveE2EUseCase) MoveAllMessages(queueName string, destQueue string) (int, error) {
	return 0, m.err
}
func (m *mockAdaptiveE2EUseCase) GetFullMessageBody(q string, id string) (string, error) {
	return "", m.err
}
func (m *mockAdaptiveE2EUseCase) PauseQueue(queueName, routingType string) error  { return m.err }
func (m *mockAdaptiveE2EUseCase) ResumeQueue(queueName, routingType string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) ResetQueueMessageCounter(queueName, routingType string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) PauseAddress(addressName string) error     { return m.err }
func (m *mockAdaptiveE2EUseCase) ResumeAddress(addressName string) error    { return m.err }
func (m *mockAdaptiveE2EUseCase) CloseConnection(connectionID string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) CloseConsumer(consumerID string) error     { return m.err }
func (m *mockAdaptiveE2EUseCase) GetSystemProperties() ([]domain.SystemProperty, error) {
	return m.sysProps, m.err
}
func (m *mockAdaptiveE2EUseCase) GetThreads() ([]domain.ThreadInfo, error) {
	return m.threads, m.err
}
func (m *mockAdaptiveE2EUseCase) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	return m.jmxOps, m.err
}
func (m *mockAdaptiveE2EUseCase) ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error) {
	return m.jmxExecRes, m.err
}
func (m *mockAdaptiveE2EUseCase) GetConnectionsMeta() (total int, truncated bool, warning string, known bool) {
	return 0, false, "", false
}
func (m *mockAdaptiveE2EUseCase) CreateQueueWithOptions(opts domain.CreateQueueOptions) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) CreateAddress(name, routingTypes string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) DeleteAddress(name string, force bool) error   { return m.err }
func (m *mockAdaptiveE2EUseCase) SendToAddress(addressName, routingType, body string, headers map[string]string) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) CloseSession(connectionID, sessionID string) error { return m.err }
func (m *mockAdaptiveE2EUseCase) ExpireMessages(queueName, routingType, filter string) (int, error) {
	return 0, m.err
}
func (m *mockAdaptiveE2EUseCase) ChangeMessagePriority(queueName, routingType, messageID string, newPriority int) error {
	return m.err
}
func (m *mockAdaptiveE2EUseCase) GetTopologyResources() ([]domain.TopologyResource, error) {
	return nil, m.err
}
func (m *mockAdaptiveE2EUseCase) GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error) {
	return nil, m.err
}
func (m *mockAdaptiveE2EUseCase) WriteJMXAttribute(targetType, queueName, routingType, attribute string, value interface{}) error {
	return m.err
}
