package usecase

import (
	"bytes"
	"fmt"
	"github.com/xvlet/amqcli/domain"
	"io"
	"strconv"
	"strings"
	"time"

	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/htmlindex"
	"golang.org/x/text/encoding/ianaindex"
	"golang.org/x/text/encoding/korean"
	"golang.org/x/text/transform"
)

// ActiveMQUseCase groups all use definitions
type UseCase interface {
	BrokerType() string
	GetBrokerInfo() (string, error)
	GetBrokerStats() (domain.BrokerStats, error)
	GetBrokerStatus() (domain.BrokerStatus, error)
	GetAcceptors() ([]domain.Acceptor, error)
	GetJVMStats() (domain.JVMStats, error)
	GetQueues() ([]domain.Queue, error)
	GetAddresses() ([]domain.Address, error)
	GetTopics() ([]domain.Topic, error)
	GetTopicDetail(name string) (*domain.TopicDetail, error)
	GetConnections() ([]domain.Connection, error)
	GetAllConsumers() ([]domain.Consumer, error)
	GetAllProducers() ([]domain.Producer, error)
	GetSessions() ([]domain.Session, error)
	GetSessionsByConnection(connectionID string) ([]domain.Session, error)
	GetQueueDetail(name string) (*domain.QueueDetail, error)
	CreateQueue(name string) error
	DeleteQueue(name string) error
	PurgeQueue(name string) error
	CreateTopic(name string) error
	DeleteTopic(name string) error
	SendToTopic(topicName string, correlationID string, ttl time.Duration, body string) error
	SendToTopicWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error
	SendToQueue(queueName string, correlationID string, ttl time.Duration, body string) error
	SendToQueueWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error
	BrowseOldMessages(queueName string, correlationID string) ([]domain.Message, error)
	DeleteOldMessages(queueName string, correlationID string) error
	DeleteMessagesByTime(queueName string, olderThanStr string) error
	BrowseQueue(name string) ([]domain.Message, error)
	BrowseQueueWithPagination(name string, limit int, selector string) ([]domain.Message, error)
	DeleteMessage(queueName string, messageID string) error
	MoveMessage(queueName string, messageID string, destQueue string) error
	CopyMessage(queueName string, messageID string, destQueue string) error
	RetryMessage(queueName string, messageID string) error
	RetryAllMessages(queueName string) (int, error)
	MoveAllMessages(queueName string, destQueue string) (int, error)
	GetFullMessageBody(queueName string, messageID string) (string, error)
	PauseQueue(queueName, routingType string) error
	ResumeQueue(queueName, routingType string) error
	ResetQueueMessageCounter(queueName, routingType string) error
	PauseAddress(addressName string) error
	ResumeAddress(addressName string) error
	CloseConnection(connectionID string) error
	CloseConsumer(consumerID string) error
	GetSystemProperties() ([]domain.SystemProperty, error)
	GetThreads() ([]domain.ThreadInfo, error)
	ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error)
	ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error)
}

type activeMQInteractor struct {
	queueRepo       domain.QueueRepository
	messageRepo     domain.MessageRepository
	encoding        string
	tempQueuePrefix string
}

func NewActiveMQUseCase(queueRepo domain.QueueRepository, messageRepo domain.MessageRepository, encoding string, tempQueuePrefix ...string) UseCase {
	prefix := "CLI.TEMP."
	if len(tempQueuePrefix) > 0 && tempQueuePrefix[0] != "" {
		prefix = tempQueuePrefix[0]
	}
	return &activeMQInteractor{
		queueRepo:       queueRepo,
		messageRepo:     messageRepo,
		encoding:        encoding,
		tempQueuePrefix: prefix,
	}
}

func (u *activeMQInteractor) GetBrokerInfo() (string, error) {
	return u.queueRepo.GetBrokerInfo()
}

func (u *activeMQInteractor) GetBrokerStats() (domain.BrokerStats, error) {
	return u.queueRepo.GetBrokerStats()
}

func (u *activeMQInteractor) GetBrokerStatus() (domain.BrokerStatus, error) {
	if u.queueRepo == nil {
		return domain.BrokerStatus{}, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetBrokerStatus()
}

func (u *activeMQInteractor) GetAcceptors() ([]domain.Acceptor, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetAcceptors()
}

func (u *activeMQInteractor) GetJVMStats() (domain.JVMStats, error) {
	return u.queueRepo.GetJVMStats()
}

func (u *activeMQInteractor) GetQueues() ([]domain.Queue, error) {
	return u.queueRepo.GetQueues()
}

func (u *activeMQInteractor) GetTopics() ([]domain.Topic, error) {
	return u.queueRepo.GetTopics()
}

func (u *activeMQInteractor) GetConnections() ([]domain.Connection, error) {
	return u.queueRepo.GetConnections()
}

func (u *activeMQInteractor) GetAllConsumers() ([]domain.Consumer, error) {
	return u.queueRepo.GetAllConsumers()
}

func (u *activeMQInteractor) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	return u.queueRepo.GetQueueDetail(name)
}

func (u *activeMQInteractor) CreateQueue(name string) error {
	return u.queueRepo.CreateQueue(name)
}

func (u *activeMQInteractor) DeleteQueue(name string) error {
	return u.queueRepo.DeleteQueue(name)
}

func (u *activeMQInteractor) PurgeQueue(name string) error {
	return u.queueRepo.PurgeQueue(name)
}

func (u *activeMQInteractor) CreateTopic(name string) error {
	return u.queueRepo.CreateTopic(name)
}

func (u *activeMQInteractor) DeleteTopic(name string) error {
	return u.queueRepo.DeleteTopic(name)
}

func (u *activeMQInteractor) SendToTopic(topicName string, correlationID string, ttl time.Duration, body string) error {
	return u.messageRepo.SendTopicMessage(topicName, correlationID, ttl, body)
}

func (u *activeMQInteractor) SendToTopicWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return u.messageRepo.SendTopicMessageWithHeaders(topicName, correlationID, ttl, headers, body)
}

func (u *activeMQInteractor) SendToQueue(queueName string, correlationID string, ttl time.Duration, body string) error {
	return u.messageRepo.SendMessage(queueName, correlationID, ttl, body)
}

func (u *activeMQInteractor) SendToQueueWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return u.messageRepo.SendMessageWithHeaders(queueName, correlationID, ttl, headers, body)
}

func (u *activeMQInteractor) BrowseOldMessages(queueName string, correlationID string) ([]domain.Message, error) {
	return u.messageRepo.BrowseMessagesByCorrelationID(queueName, correlationID)
}

func (u *activeMQInteractor) DeleteOldMessages(queueName string, correlationID string) error {
	return u.messageRepo.DeleteMessagesByCorrelationID(queueName, correlationID)
}

func (u *activeMQInteractor) DeleteMessagesByTime(queueName string, olderThanStr string) error {
	var duration time.Duration
	if strings.HasSuffix(olderThanStr, "d") || strings.HasSuffix(olderThanStr, "D") {
		daysStr := olderThanStr[:len(olderThanStr)-1]
		days, err := strconv.Atoi(daysStr)
		if err != nil {
			return fmt.Errorf("invalid days format: %s", olderThanStr)
		}
		duration = time.Duration(days) * 24 * time.Hour
	} else if strings.HasSuffix(olderThanStr, "m") || strings.HasSuffix(olderThanStr, "h") {
		parsed, err := time.ParseDuration(olderThanStr)
		if err != nil {
			return fmt.Errorf("invalid time format: %s", olderThanStr)
		}
		duration = parsed
	} else {
		return fmt.Errorf("invalid format. Use '3d', '12h', '30m'")
	}

	cutoff := time.Now().Add(-duration).UnixMilli()
	selector := fmt.Sprintf("JMSTimestamp < %d", cutoff)
	return u.messageRepo.DeleteMessagesBySelector(queueName, selector)
}

func (u *activeMQInteractor) BrowseQueue(name string) ([]domain.Message, error) {
	return u.messageRepo.BrowseQueue(name)
}

func (u *activeMQInteractor) BrowseQueueWithPagination(name string, limit int, selector string) ([]domain.Message, error) {
	return u.messageRepo.BrowseQueueWithPagination(name, limit, selector)
}

func (u *activeMQInteractor) DeleteMessage(queueName string, messageID string) error {
	return u.queueRepo.RemoveMessage(queueName, messageID)
}

func (u *activeMQInteractor) MoveMessage(queueName string, messageID string, destQueue string) error {
	return u.queueRepo.MoveMessage(queueName, messageID, destQueue)
}

func (u *activeMQInteractor) CopyMessage(queueName string, messageID string, destQueue string) error {
	return u.queueRepo.CopyMessage(queueName, messageID, destQueue)
}

func (u *activeMQInteractor) RetryMessage(queueName string, messageID string) error {
	return u.queueRepo.RetryMessage(queueName, messageID)
}

func (u *activeMQInteractor) RetryAllMessages(queueName string) (int, error) {
	return u.queueRepo.RetryAllMessages(queueName)
}

func (u *activeMQInteractor) MoveAllMessages(queueName string, destQueue string) (int, error) {
	return u.queueRepo.MoveAllMessages(queueName, destQueue)
}

func (u *activeMQInteractor) GetFullMessageBody(queueName string, messageID string) (body string, retErr error) {
	// Use a unique timestamp-based name to avoid conflicts
	tempQueue := fmt.Sprintf("%s%d", u.tempQueuePrefix, time.Now().UnixNano())

	// 1. Copy the message to the temp queue via JMX (leaves original message completely untouched)
	err := u.queueRepo.CopyMessage(queueName, messageID, tempQueue)
	if err != nil {
		return "", fmt.Errorf("failed to copy message to temp queue: %v", err)
	}

	// Make sure we delete the temp queue afterward to avoid leaks
	defer func() {
		if delErr := u.queueRepo.DeleteQueue(tempQueue); delErr != nil {
			if retErr == nil {
				retErr = fmt.Errorf("message read succeeded, but failed to delete temp queue %s: %v", tempQueue, delErr)
			}
		}
	}()

	// 2. Consume the message via STOMP (fetches full payload regardless of size)
	body, err = u.messageRepo.ConsumeMessageDestructive(tempQueue)
	if err != nil {
		return "", fmt.Errorf("failed to read full message via STOMP: %v", err)
	}

	// Decode based on configured encoding
	return decodeMessageBody(body, u.encoding), nil
}

// decodeMessageBody decodes payload according to the configured character encoding (e.g. EUC-KR, CP949, Shift_JIS, GBK, ISO-8859-1).
// If encoding is empty, UTF-8, or unrecognized, it returns body as-is.
func decodeMessageBody(body string, encodingName string) string {
	encName := strings.TrimSpace(encodingName)
	if encName == "" || strings.EqualFold(encName, "utf-8") || strings.EqualFold(encName, "utf8") {
		return body
	}

	var enc encoding.Encoding
	var err error

	// Try htmlindex first (WHATWG standard mappings & aliases: EUC-KR, CP949, Shift_JIS, GBK, Big5, ISO-8859-1, Windows-1252, etc.)
	enc, err = htmlindex.Get(encName)
	if err != nil || enc == nil {
		// Fallback to IANA MIME index
		enc, err = ianaindex.MIME.Encoding(encName)
	}
	if err != nil || enc == nil {
		// Fallback to IANA standard index
		enc, err = ianaindex.IANA.Encoding(encName)
	}
	if err != nil || enc == nil {
		// Specific fallback for Korean legacy encodings
		if strings.EqualFold(encName, "euc-kr") || strings.EqualFold(encName, "cp949") {
			enc = korean.EUCKR
		} else {
			return body
		}
	}

	reader := transform.NewReader(bytes.NewReader([]byte(body)), enc.NewDecoder())
	if decodedBody, err := io.ReadAll(reader); err == nil {
		return string(decodedBody)
	}
	return body
}

func (u *activeMQInteractor) BrokerType() string {
	return u.queueRepo.BrokerType()
}

func (u *activeMQInteractor) GetAddresses() ([]domain.Address, error) {
	return u.queueRepo.GetAddresses()
}

func (u *activeMQInteractor) PauseQueue(queueName, routingType string) error {
	return u.queueRepo.PauseQueue(queueName, routingType)
}

func (u *activeMQInteractor) ResumeQueue(queueName, routingType string) error {
	return u.queueRepo.ResumeQueue(queueName, routingType)
}

func (u *activeMQInteractor) ResetQueueMessageCounter(queueName, routingType string) error {
	return u.queueRepo.ResetQueueMessageCounter(queueName, routingType)
}

func (u *activeMQInteractor) PauseAddress(addressName string) error {
	return u.queueRepo.PauseAddress(addressName)
}

func (u *activeMQInteractor) ResumeAddress(addressName string) error {
	return u.queueRepo.ResumeAddress(addressName)
}

func (u *activeMQInteractor) CloseConnection(connectionID string) error {
	trimmed := strings.TrimSpace(connectionID)
	if trimmed == "" {
		return fmt.Errorf("connection ID cannot be empty")
	}
	if u.queueRepo == nil {
		return fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.CloseConnection(trimmed)
}

func (u *activeMQInteractor) CloseConsumer(consumerID string) error {
	trimmed := strings.TrimSpace(consumerID)
	if trimmed == "" {
		return fmt.Errorf("consumer ID cannot be empty")
	}
	if u.queueRepo == nil {
		return fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.CloseConsumer(trimmed)
}

func (u *activeMQInteractor) GetTopicDetail(name string) (*domain.TopicDetail, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetTopicDetail(name)
}

func (u *activeMQInteractor) GetAllProducers() ([]domain.Producer, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetAllProducers()
}

func (u *activeMQInteractor) GetSessions() ([]domain.Session, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetSessions()
}

func (u *activeMQInteractor) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetSessionsByConnection(connectionID)
}

func (u *activeMQInteractor) GetSystemProperties() ([]domain.SystemProperty, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetSystemProperties()
}

func (u *activeMQInteractor) GetThreads() ([]domain.ThreadInfo, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetThreads()
}

func (u *activeMQInteractor) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.ListJMXOperations(targetType, queueName, routingType)
}

func (u *activeMQInteractor) ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error) {
	trimmedOp := strings.TrimSpace(operation)
	if trimmedOp == "" {
		return "", fmt.Errorf("JMX operation name cannot be empty")
	}
	if u.queueRepo == nil {
		return "", fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.ExecuteJMXOperation(targetType, queueName, routingType, trimmedOp, args)
}
