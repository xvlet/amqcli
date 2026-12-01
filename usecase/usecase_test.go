package usecase

import (
	"context"
	"errors"
	"fmt"
	"net"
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
func (m *mockQueueRepo) CreateQueueWithOptions(opts domain.CreateQueueOptions) error { return nil }
func (m *mockQueueRepo) CreateAddress(name, routingTypes string) error               { return nil }
func (m *mockQueueRepo) DeleteAddress(name string, force bool) error                 { return nil }
func (m *mockQueueRepo) CloseSession(connectionID, sessionID string) error           { return nil }
func (m *mockQueueRepo) ExpireMessages(queueName, routingType, filter string) (int, error) {
	return 0, nil
}
func (m *mockQueueRepo) ChangeMessagePriority(queueName, routingType, messageID string, newPriority int) error {
	return nil
}
func (m *mockQueueRepo) GetTopologyResources() ([]domain.TopologyResource, error) {
	started := true
	return []domain.TopologyResource{{Kind: "Bridge", Name: "b1", Started: &started}}, nil
}
func (m *mockQueueRepo) GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error) {
	return []domain.JMXAttribute{{Name: "Version", Value: "2.55.0"}}, nil
}
func (m *mockQueueRepo) WriteJMXAttribute(targetType, queueName, routingType, attribute string, value interface{}) error {
	return nil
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

type mockFallbackQueueRepo struct {
	mockQueueRepo
	browseCalls int
	sendCalls   int
	lastRouting string
	lastBody    string
	lastHeaders map[string]string
	metaTotal   int
	metaTrunc   bool
	metaWarn    string
}

func (m *mockFallbackQueueRepo) BrowseQueueViaJolokia(queueName string, limit int, filter string) ([]domain.Message, error) {
	m.browseCalls++
	return []domain.Message{{MessageID: "jolokia-1", Body: "from-jolokia"}}, nil
}

func (m *mockFallbackQueueRepo) SendMessageViaJolokia(queueName, routingType, body string, headers map[string]string) error {
	m.sendCalls++
	m.lastRouting = routingType
	m.lastBody = body
	m.lastHeaders = headers
	return nil
}

func (m *mockFallbackQueueRepo) GetConnectionsMeta() (int, bool, string, bool) {
	return m.metaTotal, m.metaTrunc, m.metaWarn, true
}

type failingMessageRepo struct {
	mockMessageRepo
}

func (f *failingMessageRepo) BrowseQueue(queueName string) ([]domain.Message, error) {
	return nil, fmt.Errorf("%w: stomp browse failed", domain.ErrProtocolConnect)
}
func (f *failingMessageRepo) BrowseQueueWithPagination(queueName string, limit int, selector string) ([]domain.Message, error) {
	return nil, fmt.Errorf("%w: stomp paged browse failed", domain.ErrProtocolConnect)
}
func (f *failingMessageRepo) SendMessage(queueName string, correlationID string, ttl time.Duration, body string) error {
	return fmt.Errorf("%w: stomp send failed", domain.ErrProtocolConnect)
}
func (f *failingMessageRepo) SendMessageWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return fmt.Errorf("%w: stomp send headers failed", domain.ErrProtocolConnect)
}
func (f *failingMessageRepo) SendTopicMessage(topicName string, correlationID string, ttl time.Duration, body string) error {
	return fmt.Errorf("%w: stomp topic send failed", domain.ErrProtocolConnect)
}
func (f *failingMessageRepo) SendTopicMessageWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return fmt.Errorf("%w: stomp topic send headers failed", domain.ErrProtocolConnect)
}

func TestActiveMQUseCase_JolokiaMessageFallback(t *testing.T) {
	// 1. Primary STOMP/AMQP succeeds -> fallback MUST NOT be called
	fbRepo := &mockFallbackQueueRepo{}
	ucOK := NewActiveMQUseCase(fbRepo, &mockMessageRepo{}, "utf-8")

	msgs, err := ucOK.BrowseQueue("Q1")
	if err != nil || len(msgs) != 1 || msgs[0].MessageID != "1" {
		t.Fatalf("expected primary BrowseQueue result, got (%+v, %v)", msgs, err)
	}
	if _, err := ucOK.BrowseQueueWithPagination("Q1", 10, ""); err != nil {
		t.Fatalf("primary BrowseQueueWithPagination failed: %v", err)
	}
	if err := ucOK.SendToQueue("Q1", "c1", time.Second, "body"); err != nil {
		t.Fatalf("primary SendToQueue failed: %v", err)
	}
	if err := ucOK.SendToTopic("T1", "c1", time.Second, "body"); err != nil {
		t.Fatalf("primary SendToTopic failed: %v", err)
	}
	if err := ucOK.SendToAddress("A1", "ANYCAST", "body", nil); err != nil {
		t.Fatalf("primary SendToAddress failed: %v", err)
	}
	if fbRepo.browseCalls != 0 || fbRepo.sendCalls != 0 {
		t.Fatalf("expected 0 fallback calls when primary succeeds, got browse=%d send=%d", fbRepo.browseCalls, fbRepo.sendCalls)
	}

	// 2. Primary STOMP/AMQP errors -> fallback MUST trigger
	fbErrRepo := &mockFallbackQueueRepo{}
	ucErr := NewActiveMQUseCase(fbErrRepo, &failingMessageRepo{}, "utf-8")

	msgs, err = ucErr.BrowseQueue("Q1")
	if err != nil || len(msgs) != 1 || msgs[0].MessageID != "jolokia-1" {
		t.Fatalf("expected Jolokia BrowseQueue fallback, got (%+v, %v)", msgs, err)
	}
	msgs, err = ucErr.BrowseQueueWithPagination("Q1", 25, "p=1")
	if err != nil || len(msgs) != 1 || msgs[0].MessageID != "jolokia-1" {
		t.Fatalf("expected Jolokia BrowseQueueWithPagination fallback, got (%+v, %v)", msgs, err)
	}
	if err := ucErr.SendToQueue("Q1", "corr-q", time.Minute, "q-body"); err != nil {
		t.Fatalf("SendToQueue fallback failed: %v", err)
	}
	if fbErrRepo.lastRouting != "ANYCAST" || fbErrRepo.lastHeaders["JMSCorrelationID"] != "corr-q" || fbErrRepo.lastHeaders["JMSExpiration"] == "" {
		t.Errorf("unexpected SendToQueue fallback args: routing=%q headers=%+v", fbErrRepo.lastRouting, fbErrRepo.lastHeaders)
	}
	if _, leaked := fbErrRepo.lastHeaders["correlation-id"]; leaked {
		t.Errorf("STOMP correlation-id leaked into Jolokia headers: %+v", fbErrRepo.lastHeaders)
	}
	if err := ucErr.SendToTopic("T1", "corr-t", 0, "t-body"); err != nil {
		t.Fatalf("SendToTopic fallback failed: %v", err)
	}
	if fbErrRepo.lastRouting != "MULTICAST" || fbErrRepo.lastHeaders["JMSCorrelationID"] != "corr-t" {
		t.Errorf("unexpected SendToTopic fallback args: routing=%q headers=%+v", fbErrRepo.lastRouting, fbErrRepo.lastHeaders)
	}
	if err := ucErr.SendToAddress("A.MULTI", "MULTICAST", "addr-body", map[string]string{"h": "v"}); err != nil {
		t.Fatalf("SendToAddress MULTICAST fallback failed: %v", err)
	}
	if err := ucErr.SendToAddress("A.INVALID", "UNKNOWN", "addr-body", nil); err == nil {
		t.Errorf("expected error for invalid routingType in SendToAddress")
	}
	if fbErrRepo.lastRouting != "MULTICAST" || fbErrRepo.lastBody != "addr-body" {
		t.Errorf("unexpected SendToAddress fallback: routing=%q body=%q", fbErrRepo.lastRouting, fbErrRepo.lastBody)
	}
	if fbErrRepo.browseCalls != 2 || fbErrRepo.sendCalls != 3 {
		t.Errorf("unexpected fallback call counts: browse=%d send=%d", fbErrRepo.browseCalls, fbErrRepo.sendCalls)
	}

	// 3. nil messageRepo -> fallback MUST trigger
	fbNilRepo := &mockFallbackQueueRepo{}
	ucNil := NewActiveMQUseCase(fbNilRepo, nil, "utf-8")

	if msgs, err := ucNil.BrowseQueue("Q1"); err != nil || len(msgs) != 1 {
		t.Fatalf("nil messageRepo BrowseQueue fallback failed: %+v, %v", msgs, err)
	}
	if msgs, err := ucNil.BrowseQueueWithPagination("Q1", 10, ""); err != nil || len(msgs) != 1 {
		t.Fatalf("nil messageRepo BrowseQueueWithPagination fallback failed: %+v, %v", msgs, err)
	}
	if err := ucNil.SendToQueue("Q1", "", 0, "nil-q"); err != nil {
		t.Fatalf("nil messageRepo SendToQueue fallback failed: %v", err)
	}
	if err := ucNil.SendToTopic("T1", "", 0, "nil-t"); err != nil {
		t.Fatalf("nil messageRepo SendToTopic fallback failed: %v", err)
	}
	if err := ucNil.SendToAddress("A.ANY", "ANYCAST", "nil-a", nil); err != nil {
		t.Fatalf("nil messageRepo SendToAddress fallback failed: %v", err)
	}
	if fbNilRepo.browseCalls != 2 || fbNilRepo.sendCalls != 3 {
		t.Errorf("unexpected nil-repo fallback counts: browse=%d send=%d", fbNilRepo.browseCalls, fbNilRepo.sendCalls)
	}
}

func TestActiveMQUseCase_ParityMethods(t *testing.T) {
	fbRepo := &mockFallbackQueueRepo{
		metaTotal: 2500,
		metaTrunc: true,
		metaWarn:  "Partial/Capped (shown 2000 / total 2500)",
	}
	uc := NewActiveMQUseCase(fbRepo, &mockMessageRepo{}, "utf-8")

	// GetConnectionsMeta
	total, trunc, warn, known := uc.GetConnectionsMeta()
	if !known || total != 2500 || !trunc || warn == "" {
		t.Errorf("unexpected GetConnectionsMeta: total=%d trunc=%v warn=%q known=%v", total, trunc, warn, known)
	}
	// Non-provider repo returns known=false
	ucPlain := NewActiveMQUseCase(&mockQueueRepo{}, &mockMessageRepo{}, "utf-8")
	if tot, tr, w, k := ucPlain.GetConnectionsMeta(); k || tot != 0 || tr || w != "" {
		t.Errorf("expected unknown meta for non-provider, got (%d, %v, %q, %v)", tot, tr, w, k)
	}

	// CreateAddress / DeleteAddress
	if err := uc.CreateAddress("ADDR.1", "ANYCAST"); err != nil {
		t.Errorf("CreateAddress failed: %v", err)
	}
	if err := uc.CreateAddress("   ", "ANYCAST"); err == nil {
		t.Errorf("expected error for blank CreateAddress")
	}
	if err := uc.DeleteAddress("ADDR.1", true); err != nil {
		t.Errorf("DeleteAddress failed: %v", err)
	}
	if err := uc.DeleteAddress("   ", false); err == nil {
		t.Errorf("expected error for blank DeleteAddress")
	}

	// CreateQueueWithOptions
	if err := uc.CreateQueueWithOptions(domain.CreateQueueOptions{Name: "Q.NEW", RoutingType: "ANYCAST"}); err != nil {
		t.Errorf("CreateQueueWithOptions failed: %v", err)
	}

	// CloseSession
	if err := uc.CloseSession("conn-1", "sess-1"); err != nil {
		t.Errorf("CloseSession failed: %v", err)
	}
	if err := uc.CloseSession("conn-1", "  "); err == nil {
		t.Errorf("expected error for blank sessionID")
	}

	// ExpireMessages
	if _, err := uc.ExpireMessages("Q1", "ANYCAST", ""); err != nil {
		t.Errorf("ExpireMessages failed: %v", err)
	}

	// ChangeMessagePriority
	if err := uc.ChangeMessagePriority("Q1", "ANYCAST", "123", 5); err != nil {
		t.Errorf("ChangeMessagePriority failed: %v", err)
	}
	if err := uc.ChangeMessagePriority("Q1", "ANYCAST", " ", 5); err == nil {
		t.Errorf("expected error for blank messageID")
	}
	if err := uc.ChangeMessagePriority("Q1", "ANYCAST", "123", 10); err == nil {
		t.Errorf("expected error for invalid priority > 9")
	}
	if err := uc.ChangeMessagePriority("Q1", "ANYCAST", "123", -1); err == nil {
		t.Errorf("expected error for invalid priority < 0")
	}

	// GetTopologyResources
	topo, err := uc.GetTopologyResources()
	if err != nil || len(topo) != 1 || topo[0].Kind != "Bridge" {
		t.Errorf("GetTopologyResources failed: %+v, %v", topo, err)
	}

	// GetJMXAttributes
	if attrs, err := uc.GetJMXAttributes("broker", "", ""); err != nil || len(attrs) != 1 || attrs[0].Name != "Version" {
		t.Errorf("GetJMXAttributes failed: %+v, %v", attrs, err)
	}

	// WriteJMXAttribute
	if err := uc.WriteJMXAttribute("broker", "", "", "MaxDiskUsage", 90); err != nil {
		t.Errorf("WriteJMXAttribute failed: %v", err)
	}
	if err := uc.WriteJMXAttribute("broker", "", "", "   ", 90); err == nil {
		t.Errorf("expected error for blank JMX attribute")
	}

	// nil queueRepo checks
	nilUC := NewActiveMQUseCase(nil, nil, "utf-8")
	if err := nilUC.CreateAddress("A", "ANYCAST"); err == nil {
		t.Errorf("expected error for nil queueRepo in CreateAddress")
	}
	if err := nilUC.DeleteAddress("A", true); err == nil {
		t.Errorf("expected error for nil queueRepo in DeleteAddress")
	}
	if err := nilUC.CreateQueueWithOptions(domain.CreateQueueOptions{Name: "Q"}); err == nil {
		t.Errorf("expected error for nil queueRepo in CreateQueueWithOptions")
	}
	if err := nilUC.CloseSession("c", "s"); err == nil {
		t.Errorf("expected error for nil queueRepo in CloseSession")
	}
	if _, err := nilUC.ExpireMessages("Q", "ANYCAST", ""); err == nil {
		t.Errorf("expected error for nil queueRepo in ExpireMessages")
	}
	if err := nilUC.ChangeMessagePriority("Q", "ANYCAST", "1", 4); err == nil {
		t.Errorf("expected error for nil queueRepo in ChangeMessagePriority")
	}
	if _, err := nilUC.GetTopologyResources(); err == nil {
		t.Errorf("expected error for nil queueRepo in GetTopologyResources")
	}
	if _, err := nilUC.GetJMXAttributes("broker", "", ""); err == nil {
		t.Errorf("expected error for nil queueRepo in GetJMXAttributes")
	}
	if err := nilUC.WriteJMXAttribute("broker", "", "", "Attr", 1); err == nil {
		t.Errorf("expected error for nil queueRepo in WriteJMXAttribute")
	}
}

type customErrMessageRepo struct {
	mockMessageRepo
	sendErr error
}

func (c *customErrMessageRepo) SendMessage(string, string, time.Duration, string) error {
	return c.sendErr
}
func (c *customErrMessageRepo) SendTopicMessage(string, string, time.Duration, string) error {
	return c.sendErr
}

func TestActiveMQUseCase_SendFallbackGuard(t *testing.T) {
	blockedErrs := []struct {
		name string
		err  error
	}{
		{name: "context deadline exceeded", err: context.DeadlineExceeded},
		{name: "post-send timeout text", err: errors.New("timeout waiting for broker receipt")},
		{name: "unauthorized rejection", err: errors.New("AMQ229032: User is unauthorized")},
		{name: "broker rejected", err: errors.New("message rejected by broker policy")},
		{name: "unknown generic error fails closed", err: errors.New("unexpected protocol frame error")},
	}
	for _, tc := range blockedErrs {
		t.Run("blocked_"+tc.name, func(t *testing.T) {
			fbRepo := &mockFallbackQueueRepo{}
			uc := NewActiveMQUseCase(fbRepo, &customErrMessageRepo{sendErr: tc.err}, "utf-8")
			err := uc.SendToQueue("Q1", "c1", time.Second, "body")
			if err == nil {
				t.Fatalf("expected error %v, got nil", tc.err)
			}
			if fbRepo.sendCalls != 0 {
				t.Fatalf("expected 0 Jolokia fallback calls for %s, got %d", tc.name, fbRepo.sendCalls)
			}
		})
	}

	allowedErrs := []struct {
		name string
		err  error
	}{
		{name: "dial op error", err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("i/o timeout")}},
		{name: "connection refused", err: errors.New("dial tcp 127.0.0.1:61613: connect: connection refused")},
		{name: "sentinel ErrProtocolConnect with security hostname", err: fmt.Errorf("%w: dial security-broker.internal:61613 failed", domain.ErrProtocolConnect)},
	}
	for _, tc := range allowedErrs {
		t.Run("allowed_"+tc.name, func(t *testing.T) {
			fbRepo := &mockFallbackQueueRepo{}
			uc := NewActiveMQUseCase(fbRepo, &customErrMessageRepo{sendErr: tc.err}, "utf-8")
			if err := uc.SendToQueue("Q1", "c1", time.Second, "body"); err != nil {
				t.Fatalf("expected Jolokia fallback to succeed for %s, got %v", tc.name, err)
			}
			if fbRepo.sendCalls != 1 {
				t.Fatalf("expected 1 Jolokia fallback call for %s, got %d", tc.name, fbRepo.sendCalls)
			}
		})
	}
}
