package usecase

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/xvlet/amqcli/domain"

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
	GetConnectionsMeta() (total int, truncated bool, warning string, known bool)
	GetAllConsumers() ([]domain.Consumer, error)
	GetAllProducers() ([]domain.Producer, error)
	GetSessions() ([]domain.Session, error)
	GetSessionsByConnection(connectionID string) ([]domain.Session, error)
	GetQueueDetail(name string) (*domain.QueueDetail, error)
	CreateQueue(name string) error
	CreateQueueWithOptions(opts domain.CreateQueueOptions) error
	DeleteQueue(name string) error
	PurgeQueue(name string) error
	CreateAddress(name, routingTypes string) error
	DeleteAddress(name string, force bool) error
	SendToAddress(addressName, routingType, body string, headers map[string]string) error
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
	ExpireMessages(queueName, routingType, filter string) (int, error)
	ChangeMessagePriority(queueName, routingType, messageID string, newPriority int) error
	GetFullMessageBody(queueName string, messageID string) (string, error)
	PauseQueue(queueName, routingType string) error
	ResumeQueue(queueName, routingType string) error
	ResetQueueMessageCounter(queueName, routingType string) error
	PauseAddress(addressName string) error
	ResumeAddress(addressName string) error
	CloseConnection(connectionID string) error
	CloseSession(connectionID, sessionID string) error
	CloseConsumer(consumerID string) error
	GetTopologyResources() ([]domain.TopologyResource, error)
	GetSystemProperties() ([]domain.SystemProperty, error)
	GetThreads() ([]domain.ThreadInfo, error)
	ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error)
	ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error)
	GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error)
	WriteJMXAttribute(targetType, queueName, routingType, attribute string, value interface{}) error
}

type activeMQInteractor struct {
	queueRepo       domain.QueueRepository
	messageRepo     domain.MessageRepository
	encoding        string
	tempQueuePrefix string
	browseLimit     int
}

func NewActiveMQUseCase(queueRepo domain.QueueRepository, messageRepo domain.MessageRepository, encoding string, tempQueuePrefix ...string) UseCase {
	prefix := "CLI.TEMP."
	if len(tempQueuePrefix) > 0 && tempQueuePrefix[0] != "" {
		prefix = tempQueuePrefix[0]
	}
	return NewActiveMQUseCaseWithConfig(queueRepo, messageRepo, encoding, prefix, domain.DefaultBrowseLimit)
}

// NewActiveMQUseCaseWithConfig constructs a UseCase with explicit messaging configuration (including browseLimit).
func NewActiveMQUseCaseWithConfig(queueRepo domain.QueueRepository, messageRepo domain.MessageRepository, encoding string, tempQueuePrefix string, browseLimit int) UseCase {
	prefix := strings.TrimSpace(tempQueuePrefix)
	if prefix == "" {
		prefix = "CLI.TEMP."
	}
	if browseLimit <= 0 {
		browseLimit = domain.DefaultBrowseLimit
	}
	return &activeMQInteractor{
		queueRepo:       queueRepo,
		messageRepo:     messageRepo,
		encoding:        encoding,
		tempQueuePrefix: prefix,
		browseLimit:     browseLimit,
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

func (u *activeMQInteractor) GetConnectionsMeta() (total int, truncated bool, warning string, known bool) {
	if p, ok := u.queueRepo.(domain.ConnectionsMetaProvider); ok {
		return p.GetConnectionsMeta()
	}
	return 0, false, "", false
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

func (u *activeMQInteractor) CreateQueueWithOptions(opts domain.CreateQueueOptions) error {
	if u.queueRepo == nil {
		return fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.CreateQueueWithOptions(opts)
}

func (u *activeMQInteractor) DeleteQueue(name string) error {
	return u.queueRepo.DeleteQueue(name)
}

func (u *activeMQInteractor) PurgeQueue(name string) error {
	return u.queueRepo.PurgeQueue(name)
}

func (u *activeMQInteractor) CreateAddress(name, routingTypes string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return fmt.Errorf("address name cannot be empty")
	}
	if u.queueRepo == nil {
		return fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.CreateAddress(trimmed, routingTypes)
}

func (u *activeMQInteractor) DeleteAddress(name string, force bool) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return fmt.Errorf("address name cannot be empty")
	}
	if u.queueRepo == nil {
		return fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.DeleteAddress(trimmed, force)
}

const (
	routingTypeAnycast       = "ANYCAST"
	routingTypeMulticast     = "MULTICAST"
	headerJMSCorrelationID   = "JMSCorrelationID"
	headerJMSExpiration      = "JMSExpiration"
	stompHeaderCorrelationID = "correlation-id"
	stompHeaderExpires       = "expires"
)

func (u *activeMQInteractor) SendToAddress(addressName, routingType, body string, headers map[string]string) error {
	trimmed := strings.TrimSpace(addressName)
	if trimmed == "" {
		return fmt.Errorf("address name cannot be empty")
	}
	rt := strings.ToUpper(strings.TrimSpace(routingType))
	switch rt {
	case routingTypeMulticast:
		return u.SendToTopicWithHeaders(trimmed, "", 0, headers, body)
	case routingTypeAnycast:
		return u.SendToQueueWithHeaders(trimmed, "", 0, headers, body)
	default:
		return fmt.Errorf("invalid routing type %q: must be ANYCAST or MULTICAST", routingType)
	}
}

func (u *activeMQInteractor) CreateTopic(name string) error {
	return u.queueRepo.CreateTopic(name)
}

func (u *activeMQInteractor) DeleteTopic(name string) error {
	return u.queueRepo.DeleteTopic(name)
}

// mergeSendHeaders produces a JMS-normalized header map for Jolokia sendMessage fallback
// without leaking STOMP-specific header names ("correlation-id", "expires").
func mergeSendHeaders(correlationID string, ttl time.Duration, headers map[string]string) map[string]string {
	merged := make(map[string]string, len(headers)+2)
	var stompCorr, stompExp string
	for k, v := range headers {
		switch {
		case strings.EqualFold(k, stompHeaderCorrelationID):
			stompCorr = v
		case strings.EqualFold(k, stompHeaderExpires):
			stompExp = v
		default:
			merged[k] = v
		}
	}
	if _, exists := merged[headerJMSCorrelationID]; !exists {
		if correlationID != "" {
			merged[headerJMSCorrelationID] = correlationID
		} else if stompCorr != "" {
			merged[headerJMSCorrelationID] = stompCorr
		}
	}
	if _, exists := merged[headerJMSExpiration]; !exists {
		if ttl > 0 {
			merged[headerJMSExpiration] = strconv.FormatInt(time.Now().Add(ttl).UnixMilli(), 10)
		} else if stompExp != "" {
			merged[headerJMSExpiration] = stompExp
		}
	}
	return merged
}

// shouldFallbackSendToJolokia uses a strict pre-send connection failure whitelist.
// Any post-send, timeout, authorization, rejection, or unknown error returns false
// to prevent duplicate message delivery or masking broker rejections.
func shouldFallbackSendToJolokia(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, blocked := range []string{
		"unauthorized", "authentication", "sasl",
		"securityexception", "security exception", "security error", "security check",
		"amq229031", "amq229032",
		"rejected", "access denied", "forbidden", "not authorized",
		"bad credentials", "invalid username", "invalid password", "login failed",
	} {
		if strings.Contains(msg, blocked) {
			return false
		}
	}
	if errors.Is(err, domain.ErrProtocolConnect) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return false
	}
	for _, blocked := range []string{"timeout", "deadline exceeded"} {
		if strings.Contains(msg, blocked) {
			return false
		}
	}
	for _, preSend := range []string{"dial ", "connection refused", "no route to host"} {
		if strings.Contains(msg, preSend) {
			return true
		}
	}
	return false
}

func (u *activeMQInteractor) sendWithJolokiaFallback(dest, routingType, correlationID string, ttl time.Duration, headers map[string]string, body string, primary func() error) error {
	var primaryErr error
	if u.messageRepo != nil {
		primaryErr = primary()
		if primaryErr == nil {
			return nil
		}
		if !shouldFallbackSendToJolokia(primaryErr) {
			return primaryErr
		}
	}
	if fb, ok := u.queueRepo.(domain.JolokiaMessageFallback); ok {
		if fbErr := fb.SendMessageViaJolokia(dest, routingType, body, mergeSendHeaders(correlationID, ttl, headers)); fbErr == nil {
			return nil
		} else if primaryErr == nil {
			return fbErr
		} else {
			return fmt.Errorf("primary send failed: %w; jolokia fallback failed: %v", primaryErr, fbErr)
		}
	}
	if primaryErr != nil {
		return primaryErr
	}
	return fmt.Errorf("message repository not initialized")
}

func (u *activeMQInteractor) browseWithJolokiaFallback(name string, limit int, selector string, primary func() ([]domain.Message, error)) ([]domain.Message, error) {
	if limit <= 0 {
		limit = u.browseLimit
	}
	var primaryErr error
	if u.messageRepo != nil {
		msgs, err := primary()
		if err == nil {
			return msgs, nil
		}
		primaryErr = err
	}
	if fb, ok := u.queueRepo.(domain.JolokiaMessageFallback); ok {
		msgs, fbErr := fb.BrowseQueueViaJolokia(name, limit, selector)
		if fbErr == nil {
			return msgs, nil
		}
		if primaryErr == nil || errors.Is(primaryErr, domain.ErrUnsupported) {
			return nil, fbErr
		}
		return nil, fmt.Errorf("primary browse failed: %w; jolokia fallback failed: %v", primaryErr, fbErr)
	}
	if primaryErr != nil {
		return nil, primaryErr
	}
	return nil, fmt.Errorf("message repository not initialized")
}

func (u *activeMQInteractor) SendToTopic(topicName string, correlationID string, ttl time.Duration, body string) error {
	return u.sendWithJolokiaFallback(topicName, routingTypeMulticast, correlationID, ttl, nil, body, func() error {
		return u.messageRepo.SendTopicMessage(topicName, correlationID, ttl, body)
	})
}

func (u *activeMQInteractor) SendToTopicWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return u.sendWithJolokiaFallback(topicName, routingTypeMulticast, correlationID, ttl, headers, body, func() error {
		return u.messageRepo.SendTopicMessageWithHeaders(topicName, correlationID, ttl, headers, body)
	})
}

func (u *activeMQInteractor) SendToQueue(queueName string, correlationID string, ttl time.Duration, body string) error {
	return u.sendWithJolokiaFallback(queueName, routingTypeAnycast, correlationID, ttl, nil, body, func() error {
		return u.messageRepo.SendMessage(queueName, correlationID, ttl, body)
	})
}

func (u *activeMQInteractor) SendToQueueWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return u.sendWithJolokiaFallback(queueName, routingTypeAnycast, correlationID, ttl, headers, body, func() error {
		return u.messageRepo.SendMessageWithHeaders(queueName, correlationID, ttl, headers, body)
	})
}

func (u *activeMQInteractor) BrowseOldMessages(queueName string, correlationID string) ([]domain.Message, error) {
	escaped := strings.ReplaceAll(correlationID, "'", "''")
	filter := fmt.Sprintf("JMSCorrelationID='%s'", escaped)
	return u.browseWithJolokiaFallback(queueName, u.browseLimit, filter, func() ([]domain.Message, error) {
		return u.messageRepo.BrowseMessagesByCorrelationID(queueName, correlationID)
	})
}

func (u *activeMQInteractor) DeleteOldMessages(queueName string, correlationID string) error {
	escaped := strings.ReplaceAll(correlationID, "'", "''")
	var primaryErr error
	if u.messageRepo != nil {
		primaryErr = u.messageRepo.DeleteMessagesByCorrelationID(queueName, correlationID)
		if primaryErr == nil {
			return nil
		}
	}
	canFallback := u.messageRepo == nil ||
		strings.EqualFold(u.BrokerType(), "artemis") ||
		errors.Is(primaryErr, domain.ErrUnsupported) ||
		shouldFallbackSendToJolokia(primaryErr)
	if canFallback {
		if rem, ok := u.queueRepo.(domain.JolokiaMessageFilterRemover); ok {
			_, fbErr := rem.RemoveMessagesByFilter(queueName, fmt.Sprintf("JMSCorrelationID = '%s'", escaped))
			if fbErr == nil {
				return nil
			}
			if primaryErr == nil || errors.Is(primaryErr, domain.ErrUnsupported) {
				return fbErr
			}
			return fmt.Errorf("primary delete failed: %w; jolokia fallback failed: %v", primaryErr, fbErr)
		}
	}
	if primaryErr != nil {
		return primaryErr
	}
	return fmt.Errorf("message repository not initialized")
}

func parseOlderThanDuration(olderThanStr string) (time.Duration, error) {
	trimmed := strings.TrimSpace(olderThanStr)
	var duration time.Duration
	if strings.HasSuffix(trimmed, "d") || strings.HasSuffix(trimmed, "D") {
		daysStr := trimmed[:len(trimmed)-1]
		days, err := strconv.Atoi(daysStr)
		if err != nil {
			return 0, fmt.Errorf("invalid days format: %s", olderThanStr)
		}
		duration = time.Duration(days) * 24 * time.Hour
	} else if strings.HasSuffix(trimmed, "m") || strings.HasSuffix(trimmed, "h") {
		parsed, err := time.ParseDuration(trimmed)
		if err != nil {
			return 0, fmt.Errorf("invalid time format: %s", olderThanStr)
		}
		duration = parsed
	} else {
		return 0, fmt.Errorf("invalid format. Use '3d', '12h', '30m'")
	}
	if duration <= 0 {
		return 0, fmt.Errorf("duration must be greater than zero: %s", olderThanStr)
	}
	return duration, nil
}

func (u *activeMQInteractor) DeleteMessagesByTime(queueName string, olderThanStr string) error {
	duration, err := parseOlderThanDuration(olderThanStr)
	if err != nil {
		return err
	}

	cutoff := time.Now().Add(-duration).UnixMilli()
	if strings.EqualFold(u.BrokerType(), "artemis") {
		if rem, ok := u.queueRepo.(domain.JolokiaMessageFilterRemover); ok {
			_, fbErr := rem.RemoveMessagesByFilter(queueName, fmt.Sprintf("AMQTimestamp < %d", cutoff))
			return fbErr
		}
	}

	if u.messageRepo == nil {
		return fmt.Errorf("message repository not initialized")
	}
	selector := fmt.Sprintf("JMSTimestamp < %d", cutoff)
	return u.messageRepo.DeleteMessagesBySelector(queueName, selector)
}

func (u *activeMQInteractor) BrowseQueue(name string) ([]domain.Message, error) {
	return u.browseWithJolokiaFallback(name, u.browseLimit, "", func() ([]domain.Message, error) {
		return u.messageRepo.BrowseQueue(name)
	})
}

func (u *activeMQInteractor) BrowseQueueWithPagination(name string, limit int, selector string) ([]domain.Message, error) {
	if limit <= 0 {
		limit = u.browseLimit
	}
	return u.browseWithJolokiaFallback(name, limit, selector, func() ([]domain.Message, error) {
		return u.messageRepo.BrowseQueueWithPagination(name, limit, selector)
	})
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
	if u.queueRepo == nil {
		return "", fmt.Errorf("queue repository not initialized")
	}
	if strings.EqualFold(u.BrokerType(), "artemis") {
		return u.getFullMessageBodyArtemis(queueName, messageID)
	}
	if u.messageRepo == nil {
		return "", fmt.Errorf("message repository not initialized")
	}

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

	// 2. Consume the message via protocol client (fetches full payload regardless of size)
	body, err = u.messageRepo.ConsumeMessageDestructive(tempQueue)
	if err != nil {
		return "", fmt.Errorf("failed to read full message: %v", err)
	}

	// Decode based on configured encoding
	decoded, decErr := decodeMessageBodyStrict(body, u.encoding)
	if decErr != nil {
		return body, fmt.Errorf("message read succeeded, but decoding with %q failed: %w", u.encoding, decErr)
	}
	return decoded, nil
}

func (u *activeMQInteractor) readRawBodyViaArtemisTempQueue(queueName, messageID string) (rawBody string, cleanupErr error, opErr error) {
	tempQueue := fmt.Sprintf("%s%d", u.tempQueuePrefix, time.Now().UnixNano())
	if err := u.queueRepo.CreateQueue(tempQueue); err != nil {
		return "", nil, fmt.Errorf("failed to create temp queue: %w", err)
	}
	defer func() {
		if delErr := u.queueRepo.DeleteQueue(tempQueue); delErr != nil {
			cleanupErr = fmt.Errorf("message read succeeded, but failed to delete temp queue %s: %v", tempQueue, delErr)
		}
	}()

	if err := u.queueRepo.CopyMessage(queueName, messageID, tempQueue); err != nil {
		return "", nil, fmt.Errorf("failed to copy message to temp queue: %w", err)
	}
	rawBody, err := u.messageRepo.ConsumeMessageDestructive(tempQueue)
	if err != nil {
		return "", nil, fmt.Errorf("failed to read full message: %w", err)
	}
	return rawBody, nil, nil
}

func matchMessageByID(msgs []domain.Message, targetID string) (domain.Message, bool) {
	for _, m := range msgs {
		if strings.TrimSpace(m.MessageID) == targetID {
			return m, true
		}
		if m.Headers != nil {
			if strings.TrimSpace(m.Headers["userID"]) == targetID || strings.TrimSpace(m.Headers["JMSMessageID"]) == targetID {
				return m, true
			}
		}
		if m.Properties != nil {
			if strings.TrimSpace(m.Properties["userID"]) == targetID ||
				strings.TrimSpace(m.Properties["JMSMessageID"]) == targetID ||
				strings.TrimSpace(m.Properties["AMQUserID"]) == targetID {
				return m, true
			}
		}
	}
	return domain.Message{}, false
}

func (u *activeMQInteractor) findMessageViaJolokia(fb domain.JolokiaMessageFallback, queueName, messageID string) (domain.Message, bool, error) {
	trimmedID := strings.TrimSpace(messageID)
	if _, parseErr := strconv.ParseInt(trimmedID, 10, 64); parseErr != nil && trimmedID != "" {
		escaped := strings.ReplaceAll(trimmedID, "'", "''")
		filter := fmt.Sprintf("JMSMessageID = '%s' OR AMQUserID = '%s'", escaped, escaped)
		if msgs, err := fb.BrowseQueueViaJolokia(queueName, u.browseLimit, filter); err == nil {
			if found, ok := matchMessageByID(msgs, trimmedID); ok {
				return found, true, nil
			}
		}
	}

	msgs, err := fb.BrowseQueueViaJolokia(queueName, u.browseLimit, "")
	if err != nil {
		return domain.Message{}, false, err
	}
	if found, ok := matchMessageByID(msgs, trimmedID); ok {
		return found, true, nil
	}
	return domain.Message{}, false, nil
}

func (u *activeMQInteractor) getFullMessageBodyArtemis(queueName, messageID string) (string, error) {
	var primaryErr error
	if u.messageRepo != nil {
		rawBody, cleanupErr, opErr := u.readRawBodyViaArtemisTempQueue(queueName, messageID)
		if opErr == nil {
			decoded, decErr := decodeMessageBodyStrict(rawBody, u.encoding)
			if decErr != nil {
				return rawBody, fmt.Errorf("message read succeeded, but decoding with %q failed: %w", u.encoding, decErr)
			}
			if cleanupErr != nil {
				return decoded, cleanupErr
			}
			return decoded, nil
		}
		primaryErr = opErr
	}

	if fb, ok := u.queueRepo.(domain.JolokiaMessageFallback); ok {
		found, matched, fbErr := u.findMessageViaJolokia(fb, queueName, messageID)
		if fbErr != nil {
			if primaryErr == nil {
				return "", fbErr
			}
			return "", fmt.Errorf("failed to read full message: %w; jolokia browse fallback failed: %v", primaryErr, fbErr)
		}
		if matched {
			decoded, decErr := decodeMessageBodyStrict(found.Body, u.encoding)
			if decErr != nil {
				return found.Body, fmt.Errorf("message read succeeded, but decoding with %q failed: %w", u.encoding, decErr)
			}
			return decoded, nil
		}
		if primaryErr != nil {
			return "", fmt.Errorf("failed to read full message: %w; message %q not found via jolokia browse", primaryErr, messageID)
		}
		return "", fmt.Errorf("message %q not found on queue %q", messageID, queueName)
	}

	if primaryErr != nil {
		return "", primaryErr
	}
	return "", fmt.Errorf("message repository not initialized")
}

// decodeMessageBodyStrict decodes payload according to the configured character encoding
// (e.g. EUC-KR, CP949, Shift_JIS, GBK, ISO-8859-1) and returns an explicit error if
// the encoding is unknown or transformation fails.
func decodeMessageBodyStrict(body string, encodingName string) (string, error) {
	encName := strings.TrimSpace(encodingName)
	if encName == "" || strings.EqualFold(encName, "utf-8") || strings.EqualFold(encName, "utf8") {
		return body, nil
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
			return body, fmt.Errorf("unsupported character encoding %q", encName)
		}
	}

	reader := transform.NewReader(bytes.NewReader([]byte(body)), enc.NewDecoder())
	decodedBody, err := io.ReadAll(reader)
	if err != nil {
		return body, fmt.Errorf("failed to decode body with %q: %w", encName, err)
	}
	return string(decodedBody), nil
}

// decodeMessageBody decodes payload according to the configured character encoding.
// On unknown/invalid encoding, returns raw body for legacy callers; prefer decodeMessageBodyStrict.
func decodeMessageBody(body string, encodingName string) string {
	decoded, err := decodeMessageBodyStrict(body, encodingName)
	if err != nil {
		return body
	}
	return decoded
}

func (u *activeMQInteractor) BrokerType() string {
	if u.queueRepo == nil {
		return ""
	}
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

func (u *activeMQInteractor) ExpireMessages(queueName, routingType, filter string) (int, error) {
	if u.queueRepo == nil {
		return 0, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.ExpireMessages(queueName, routingType, filter)
}

func (u *activeMQInteractor) ChangeMessagePriority(queueName, routingType, messageID string, newPriority int) error {
	if strings.TrimSpace(messageID) == "" {
		return fmt.Errorf("message ID cannot be empty")
	}
	if newPriority < 0 || newPriority > 9 {
		return fmt.Errorf("priority must be between 0 and 9")
	}
	if u.queueRepo == nil {
		return fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.ChangeMessagePriority(queueName, routingType, messageID, newPriority)
}

func (u *activeMQInteractor) CloseSession(connectionID, sessionID string) error {
	trimmedSession := strings.TrimSpace(sessionID)
	if trimmedSession == "" {
		return fmt.Errorf("session ID cannot be empty")
	}
	if u.queueRepo == nil {
		return fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.CloseSession(strings.TrimSpace(connectionID), trimmedSession)
}

func (u *activeMQInteractor) GetTopologyResources() ([]domain.TopologyResource, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetTopologyResources()
}

func (u *activeMQInteractor) GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error) {
	if u.queueRepo == nil {
		return nil, fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.GetJMXAttributes(targetType, name, routingType)
}

func (u *activeMQInteractor) WriteJMXAttribute(targetType, queueName, routingType, attribute string, value interface{}) error {
	trimmedAttr := strings.TrimSpace(attribute)
	if trimmedAttr == "" {
		return fmt.Errorf("JMX attribute name cannot be empty")
	}
	if u.queueRepo == nil {
		return fmt.Errorf("queue repository not initialized")
	}
	return u.queueRepo.WriteJMXAttribute(targetType, queueName, routingType, trimmedAttr, value)
}
