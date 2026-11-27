package usecase

import (
	"testing"
	"time"

	"github.com/xvlet/amqcli/domain"
)

type mockQueueRepo struct {
	queues []domain.Queue
	detail *domain.QueueDetail
}

func (m *mockQueueRepo) GetBrokerStats() (domain.BrokerStats, error) {
	return domain.BrokerStats{TotalEnqueueCount: 100}, nil
}
func (m *mockQueueRepo) GetBrokerStatus() (domain.BrokerStatus, error) {
	return domain.BrokerStatus{Version: "2.55.0", Started: true, DiskStoreUsagePercent: 22.91}, nil
}
func (m *mockQueueRepo) GetAcceptors() ([]domain.Acceptor, error) {
	return []domain.Acceptor{{Name: "artemis", Started: true, Scheme: "tcp", Port: "61616"}}, nil
}
func (m *mockQueueRepo) BrokerType() string {
	return "classic"
}

func (m *mockQueueRepo) GetBrokerInfo() (string, error) {
	return "Apache ActiveMQ Artemis 2.33.0", nil
}
func (m *mockQueueRepo) GetJVMStats() (domain.JVMStats, error) {
	return domain.JVMStats{ThreadCount: 10}, nil
}
func (m *mockQueueRepo) GetQueues() ([]domain.Queue, error) {
	return m.queues, nil
}
func (m *mockQueueRepo) GetTopics() ([]domain.Topic, error) {
	return []domain.Topic{{Name: "TOPIC.1"}}, nil
}
func (m *mockQueueRepo) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	return m.detail, nil
}
func (m *mockQueueRepo) GetConnections() ([]domain.Connection, error) {
	return []domain.Connection{{Name: "conn-1"}}, nil
}
func (m *mockQueueRepo) GetAllConsumers() ([]domain.Consumer, error) {
	return []domain.Consumer{{ConsumerID: "c1"}}, nil
}
func (m *mockQueueRepo) CreateQueue(name string) error { return nil }
func (m *mockQueueRepo) DeleteQueue(name string) error { return nil }
func (m *mockQueueRepo) PurgeQueue(name string) error  { return nil }
func (m *mockQueueRepo) CreateTopic(name string) error { return nil }
func (m *mockQueueRepo) DeleteTopic(name string) error { return nil }
func (m *mockQueueRepo) RemoveMessage(queueName string, messageID string) error {
	return nil
}
func (m *mockQueueRepo) MoveMessage(queueName string, messageID string, destQueue string) error {
	return nil
}
func (m *mockQueueRepo) CopyMessage(queueName string, messageID string, destQueue string) error {
	return nil
}
func (m *mockQueueRepo) RetryMessage(queueName string, messageID string) error {
	return nil
}
func (m *mockQueueRepo) RetryAllMessages(queueName string) (int, error) {
	return 0, nil
}
func (m *mockQueueRepo) MoveAllMessages(queueName string, destQueue string) (int, error) {
	return 0, nil
}
func (m *mockQueueRepo) PauseQueue(queueName, routingType string) error {
	return nil
}
func (m *mockQueueRepo) ResumeQueue(queueName, routingType string) error {
	return nil
}
func (m *mockQueueRepo) ResetQueueMessageCounter(queueName, routingType string) error {
	return nil
}
func (m *mockQueueRepo) PauseAddress(addressName string) error {
	return nil
}
func (m *mockQueueRepo) ResumeAddress(addressName string) error {
	return nil
}
func (m *mockQueueRepo) CloseConnection(connectionID string) error {
	return nil
}
func (m *mockQueueRepo) CloseConsumer(consumerID string) error {
	return nil
}
func (m *mockQueueRepo) GetTopicDetail(name string) (*domain.TopicDetail, error) {
	return &domain.TopicDetail{Name: name}, nil
}
func (m *mockQueueRepo) GetAllProducers() ([]domain.Producer, error) {
	return []domain.Producer{{ProducerID: "prod-1", DestinationName: "TEST.Q"}}, nil
}
func (m *mockQueueRepo) GetSessions() ([]domain.Session, error) {
	return []domain.Session{{ID: "sess-1"}}, nil
}
func (m *mockQueueRepo) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	return []domain.Session{{ID: "sess-1", ConnectionID: connectionID}}, nil
}
func (m *mockQueueRepo) GetSystemProperties() ([]domain.SystemProperty, error) {
	return []domain.SystemProperty{{Key: "java.version", Value: "17.0.10"}}, nil
}
func (m *mockQueueRepo) GetThreads() ([]domain.ThreadInfo, error) {
	return []domain.ThreadInfo{{ID: 1, Name: "main", State: "RUNNABLE"}}, nil
}
func (m *mockQueueRepo) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	return []domain.JMXOperation{{Name: "getStatus", ReturnType: "java.lang.String"}}, nil
}
func (m *mockQueueRepo) ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error) {
	return "ok:" + operation, nil
}

type mockMessageRepo struct{}

func (m *mockMessageRepo) BrowseQueue(queueName string) ([]domain.Message, error) {
	return []domain.Message{{MessageID: "1", Body: "hello"}}, nil
}
func (m *mockMessageRepo) BrowseQueueWithPagination(queueName string, limit int, selector string) ([]domain.Message, error) {
	return []domain.Message{{MessageID: "1", Body: "hello"}}, nil
}
func (m *mockMessageRepo) SendMessage(queueName string, correlationID string, ttl time.Duration, body string) error {
	return nil
}
func (m *mockMessageRepo) SendMessageWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return nil
}
func (m *mockMessageRepo) SendTopicMessage(topicName string, correlationID string, ttl time.Duration, body string) error {
	return nil
}
func (m *mockMessageRepo) SendTopicMessageWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return nil
}
func (m *mockMessageRepo) BrowseMessagesByCorrelationID(queueName string, correlationID string) ([]domain.Message, error) {
	return []domain.Message{{MessageID: "1", CorrelationID: correlationID}}, nil
}
func (m *mockMessageRepo) DeleteMessagesByCorrelationID(queueName string, correlationID string) error {
	return nil
}
func (m *mockMessageRepo) DeleteMessagesBySelector(queueName string, selector string) error {
	return nil
}
func (m *mockMessageRepo) ConsumeMessageDestructive(queueName string) (string, error) {
	return "test message content", nil
}

func TestActiveMQUseCase_ArtemisAndClassic(t *testing.T) {
	qRepo := &mockQueueRepo{
		queues: []domain.Queue{{Name: "QUEUE.1", Pending: 10}},
		detail: &domain.QueueDetail{Name: "QUEUE.1", QueueSize: 10},
	}
	mRepo := &mockMessageRepo{}

	uc := NewActiveMQUseCase(qRepo, mRepo, "utf-8")

	info, err := uc.GetBrokerInfo()
	if err != nil || info != "Apache ActiveMQ Artemis 2.33.0" {
		t.Fatalf("GetBrokerInfo failed: %v, got %s", err, info)
	}

	queues, err := uc.GetQueues()
	if err != nil || len(queues) != 1 {
		t.Fatalf("GetQueues failed: %v", err)
	}

	fullBody, err := uc.GetFullMessageBody("QUEUE.1", "1")
	if err != nil || fullBody != "test message content" {
		t.Fatalf("GetFullMessageBody failed: %v, got %s", err, fullBody)
	}

	bType := uc.BrokerType()
	if bType != "classic" {
		t.Fatalf("BrokerType failed, expected classic, got %s", bType)
	}

	addresses, err := uc.GetAddresses()
	if err != nil || len(addresses) != 0 {
		t.Fatalf("GetAddresses failed: %v", err)
	}
}

func (m *mockQueueRepo) GetAddresses() ([]domain.Address, error) {
	return []domain.Address{}, nil
}

func TestDecodeMessageBody(t *testing.T) {
	// UTF-8 passthrough
	if res := decodeMessageBody("Hello world", "utf-8"); res != "Hello world" {
		t.Errorf("expected Hello world, got %s", res)
	}
	if res := decodeMessageBody("Hello world", ""); res != "Hello world" {
		t.Errorf("expected Hello world, got %s", res)
	}

	// EUC-KR / CP949: "안녕하세요" in EUC-KR bytes
	euckrBytes := []byte{0xbe, 0xc8, 0xb3, 0xe7, 0xc7, 0xcf, 0xbc, 0xbc, 0xbf, 0xe4}
	if res := decodeMessageBody(string(euckrBytes), "cp949"); res != "안녕하세요" {
		t.Errorf("cp949 decoding failed: got %s", res)
	}
	if res := decodeMessageBody(string(euckrBytes), "euc-kr"); res != "안녕하세요" {
		t.Errorf("euc-kr decoding failed: got %s", res)
	}

	// Shift_JIS: "こんにちは" in Shift_JIS bytes: 82 b1 82 f1 82 c9 82 bf 82 cd
	sjisBytes := []byte{0x82, 0xb1, 0x82, 0xf1, 0x82, 0xc9, 0x82, 0xbf, 0x82, 0xcd}
	if res := decodeMessageBody(string(sjisBytes), "shift_jis"); res != "こんにちは" {
		t.Errorf("shift_jis decoding failed: got %s", res)
	}

	// GBK: "你好" in GBK bytes: c4 e3 ba c3
	gbkBytes := []byte{0xc4, 0xe3, 0xba, 0xc3}
	if res := decodeMessageBody(string(gbkBytes), "gbk"); res != "你好" {
		t.Errorf("gbk decoding failed: got %s", res)
	}

	// ISO-8859-1: "Café" where 'é' is 0xe9
	isoBytes := []byte{'C', 'a', 'f', 0xe9}
	if res := decodeMessageBody(string(isoBytes), "iso-8859-1"); res != "Café" {
		t.Errorf("iso-8859-1 decoding failed: got %s", res)
	}

	// Unknown encoding should fallback to returning raw body
	unknownBytes := "unknown-raw-content"
	if res := decodeMessageBody(unknownBytes, "nonexistent-charset-123"); res != unknownBytes {
		t.Errorf("unknown charset should pass through raw body, got %s", res)
	}
}

func TestActiveMQUseCase_OperationalControls(t *testing.T) {
	qr := &mockQueueRepo{}
	mr := &mockMessageRepo{}
	uc := NewActiveMQUseCase(qr, mr, "utf-8")

	if err := uc.PauseQueue("TEST.Q", "ANYCAST"); err != nil {
		t.Errorf("PauseQueue failed: %v", err)
	}
	if err := uc.ResumeQueue("TEST.Q", "ANYCAST"); err != nil {
		t.Errorf("ResumeQueue failed: %v", err)
	}
	if err := uc.ResetQueueMessageCounter("TEST.Q", "ANYCAST"); err != nil {
		t.Errorf("ResetQueueMessageCounter failed: %v", err)
	}
	if err := uc.PauseAddress("TEST.ADDR"); err != nil {
		t.Errorf("PauseAddress failed: %v", err)
	}
	if err := uc.ResumeAddress("TEST.ADDR"); err != nil {
		t.Errorf("ResumeAddress failed: %v", err)
	}

	if err := uc.CreateTopic("TEST.TOPIC"); err != nil {
		t.Errorf("CreateTopic failed: %v", err)
	}
	if err := uc.SendToTopic("TEST.TOPIC", "corr-1", 10*time.Second, "payload"); err != nil {
		t.Errorf("SendToTopic failed: %v", err)
	}
	if err := uc.DeleteTopic("TEST.TOPIC"); err != nil {
		t.Errorf("DeleteTopic failed: %v", err)
	}

	td, err := uc.GetTopicDetail("TEST.TOPIC")
	if err != nil || td == nil || td.Name != "TEST.TOPIC" {
		t.Errorf("GetTopicDetail failed: %v, %v", td, err)
	}

	prods, err := uc.GetAllProducers()
	if err != nil || len(prods) == 0 {
		t.Errorf("GetAllProducers failed: %v, %v", prods, err)
	}

	props, err := uc.GetSystemProperties()
	if err != nil || len(props) != 1 || props[0].Key != "java.version" {
		t.Errorf("GetSystemProperties failed: %v, %v", props, err)
	}

	threads, err := uc.GetThreads()
	if err != nil || len(threads) != 1 || threads[0].Name != "main" {
		t.Errorf("GetThreads failed: %v, %v", threads, err)
	}

	ops, err := uc.ListJMXOperations("broker", "", "")
	if err != nil || len(ops) != 1 || ops[0].Name != "getStatus" {
		t.Errorf("ListJMXOperations failed: %v, %v", ops, err)
	}

	res, err := uc.ExecuteJMXOperation("broker", "", "", "getStatus", nil)
	if err != nil || res != "ok:getStatus" {
		t.Errorf("ExecuteJMXOperation failed: %v, %v", res, err)
	}

	if _, err := uc.ExecuteJMXOperation("broker", "", "", "   ", nil); err == nil {
		t.Errorf("expected error for blank JMX operation name")
	}

	nilUC := NewActiveMQUseCase(nil, nil, "utf-8")
	if _, err := nilUC.GetSystemProperties(); err == nil {
		t.Errorf("expected error for nil queueRepo in GetSystemProperties")
	}
	if _, err := nilUC.GetThreads(); err == nil {
		t.Errorf("expected error for nil queueRepo in GetThreads")
	}
	if _, err := nilUC.ListJMXOperations("broker", "", ""); err == nil {
		t.Errorf("expected error for nil queueRepo in ListJMXOperations")
	}
	if _, err := nilUC.ExecuteJMXOperation("broker", "", "", "getStatus", nil); err == nil {
		t.Errorf("expected error for nil queueRepo in ExecuteJMXOperation")
	}
	if _, err := nilUC.GetBrokerStatus(); err == nil {
		t.Errorf("expected error for nil queueRepo in GetBrokerStatus")
	}
	if _, err := nilUC.GetAcceptors(); err == nil {
		t.Errorf("expected error for nil queueRepo in GetAcceptors")
	}

	st, err := uc.GetBrokerStatus()
	if err != nil || st.Version != "2.55.0" || !st.Started {
		t.Errorf("GetBrokerStatus failed: %+v, %v", st, err)
	}
	accs, err := uc.GetAcceptors()
	if err != nil || len(accs) != 1 || accs[0].Name != "artemis" {
		t.Errorf("GetAcceptors failed: %+v, %v", accs, err)
	}
}
