package activemq

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"

	"github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

type StompClient struct {
	url            string
	username       string
	password       string
	receiveTimeout time.Duration
	deleteTimeout  time.Duration
	prefetchSize   int
	browseLimit    int
}

func NewStompClient(cfg config.ActiveMQConfig) *StompClient {
	recvTimeout := cfg.Timeouts.StompReceive
	if recvTimeout <= 0 {
		recvTimeout = 2 * time.Second
	}
	delTimeout := cfg.Timeouts.StompDelete
	if delTimeout <= 0 {
		delTimeout = 1 * time.Second
	}
	prefetch := cfg.Messaging.StompPrefetch
	if prefetch <= 0 {
		prefetch = 10000
	}
	bLimit := cfg.Messaging.BrowseLimit
	if bLimit <= 0 {
		bLimit = 1000
	}

	return &StompClient{
		url:            cfg.StompURL,
		username:       cfg.Username,
		password:       cfg.Password,
		receiveTimeout: recvTimeout,
		deleteTimeout:  delTimeout,
		prefetchSize:   prefetch,
		browseLimit:    bLimit,
	}
}

func (s *StompClient) connect() (*stomp.Conn, error) {
	opts := []func(*stomp.Conn) error{
		stomp.ConnOpt.Login(s.username, s.password),
		stomp.ConnOpt.AcceptVersion(stomp.V12),
		stomp.ConnOpt.Host(s.url),
		stomp.ConnOpt.HeartBeat(10*time.Second, 10*time.Second),
		stomp.ConnOpt.MsgSendTimeout(5 * time.Second),
	}
	conn, err := stomp.Dial("tcp", s.url, opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrProtocolConnect, err)
	}
	return conn, nil
}

func buildSendOpts(correlationID string, ttl time.Duration, headers ...map[string]string) []func(*frame.Frame) error {
	var opts []func(*frame.Frame) error

	if correlationID != "" {
		opts = append(opts,
			stomp.SendOpt.Header("JMSCorrelationID", correlationID),
			stomp.SendOpt.Header("correlation-id", correlationID),
		)
	}

	hasPersistent := false
	if len(headers) > 0 && headers[0] != nil {
		for k := range headers[0] {
			if strings.EqualFold(k, "persistent") {
				hasPersistent = true
				break
			}
		}
	}
	if !hasPersistent {
		opts = append(opts, stomp.SendOpt.Header("persistent", "true"))
	}

	if len(headers) > 0 && headers[0] != nil {
		for k, v := range headers[0] {
			if k == "" {
				continue
			}
			opts = append(opts, stomp.SendOpt.Header(k, v))
		}
	}

	if ttl > 0 {
		expiresAt := time.Now().Add(ttl).UnixMilli()
		opts = append(opts, stomp.SendOpt.Header("expires", strconv.FormatInt(expiresAt, 10)))
	}

	return opts
}

func (s *StompClient) SendMessage(queueName string, correlationID string, ttl time.Duration, body string) error {
	return s.SendMessageWithHeaders(queueName, correlationID, ttl, nil, body)
}

func (s *StompClient) SendMessageWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	conn, err := s.connect()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Disconnect() }()

	opts := buildSendOpts(correlationID, ttl, headers)

	return conn.Send("/queue/"+queueName, "text/plain", []byte(body), opts...)
}

func (s *StompClient) SendTopicMessage(topicName string, correlationID string, ttl time.Duration, body string) error {
	return s.SendTopicMessageWithHeaders(topicName, correlationID, ttl, nil, body)
}

func (s *StompClient) SendTopicMessageWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	conn, err := s.connect()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Disconnect() }()

	opts := buildSendOpts(correlationID, ttl, headers)

	dest := topicName
	if !strings.HasPrefix(dest, "/topic/") {
		dest = "/topic/" + strings.TrimPrefix(dest, "/")
	}
	return conn.Send(dest, "text/plain", []byte(body), opts...)
}

func (s *StompClient) BrowseQueue(queueName string) ([]domain.Message, error) {
	return s.BrowseQueueWithPagination(queueName, s.browseLimit, "")
}

func (s *StompClient) BrowseQueueWithPagination(queueName string, limit int, selector string) ([]domain.Message, error) {
	conn, err := s.connect()
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Disconnect() }()

	// ActiveMQ extension: browser:true allows browsing without consuming
	headers := []func(*frame.Frame) error{
		stomp.SubscribeOpt.Header("browser", "true"),
		stomp.SubscribeOpt.Header("activemq.prefetchSize", strconv.Itoa(s.prefetchSize)),
	}
	if selector != "" {
		headers = append(headers, stomp.SubscribeOpt.Header("selector", selector))
	}

	sub, err := conn.Subscribe("/queue/"+queueName, stomp.AckClientIndividual, headers...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sub.Unsubscribe() }()

	var messages []domain.Message
	timer := time.NewTimer(s.receiveTimeout)
	defer timer.Stop()

	count := 0
Loop:
	for limit <= 0 || count < limit {
		select {
		case msg, ok := <-sub.C:
			if !ok || msg == nil {
				break Loop
			}
			if msg.Err != nil {
				return nil, fmt.Errorf("stomp browse error: %w", msg.Err)
			}

			// ActiveMQ STOMP browser emits a sentinel frame with header browser:end when finished.
			if msg.Header != nil && msg.Header.Get("browser") == "end" {
				break Loop
			}

			m := domain.Message{
				Body:       string(msg.Body),
				Properties: make(map[string]string),
			}

			if msg.Header != nil {
				m.MessageID = msg.Header.Get("message-id")
				m.CorrelationID = msg.Header.Get("correlation-id")
				m.Persistence = msg.Header.Get("persistent")
				m.ReplyTo = msg.Header.Get("reply-to")
				m.Type = msg.Header.Get("type")
				m.Redelivered = strings.EqualFold(msg.Header.Get("redelivered"), "true")

				// Priority
				if pStr := msg.Header.Get("priority"); pStr != "" {
					if p, err := strconv.Atoi(pStr); err == nil {
						m.Priority = p
					}
				}

				// Timestamp (ActiveMQ stomp uses 'timestamp' header in ms)
				if tsStr := msg.Header.Get("timestamp"); tsStr != "" {
					if ts, err := strconv.ParseInt(tsStr, 10, 64); err == nil {
						m.Timestamp = time.UnixMilli(ts)
					}
				}

				// Map all headers to properties for metadata view
				for i := 0; i < msg.Header.Len(); i++ {
					k, v := msg.Header.GetAt(i)
					m.Properties[k] = v
				}
			}

			messages = append(messages, m)
			count++
			// Reset timer on each message, wait up to receiveTimeout for next message
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(s.receiveTimeout)
		case <-timer.C:
			break Loop
		}
	}

	return messages, nil
}

func (s *StompClient) BrowseMessagesByCorrelationID(queueName string, correlationID string) ([]domain.Message, error) {
	selector := fmt.Sprintf("JMSCorrelationID = '%s'", correlationID)
	return s.BrowseQueueWithPagination(queueName, s.browseLimit, selector)
}

func (s *StompClient) DeleteMessagesByCorrelationID(queueName string, correlationID string) error {
	selector := fmt.Sprintf("JMSCorrelationID='%s'", correlationID)
	return s.DeleteMessagesBySelector(queueName, selector)
}

func (s *StompClient) DeleteMessagesBySelector(queueName string, selector string) error {
	conn, err := s.connect()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Disconnect() }()

	sub, err := conn.Subscribe("/queue/"+queueName, stomp.AckClientIndividual,
		stomp.SubscribeOpt.Header("selector", selector),
	)
	if err != nil {
		return err
	}
	defer func() { _ = sub.Unsubscribe() }()

	timer := time.NewTimer(s.deleteTimeout)
	defer timer.Stop()

	for {
		select {
		case msg, ok := <-sub.C:
			if !ok || msg == nil {
				return nil
			}
			if msg.Err != nil {
				return fmt.Errorf("stomp delete error: %w", msg.Err)
			}
			if ackErr := conn.Ack(msg); ackErr != nil {
				return ackErr
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(s.deleteTimeout)
		case <-timer.C:
			return nil
		}
	}
}

func (s *StompClient) ConsumeMessageDestructive(queueName string) (string, error) {
	conn, err := s.connect()
	if err != nil {
		return "", err
	}
	defer func() { _ = conn.Disconnect() }()

	sub, err := conn.Subscribe("/queue/"+queueName, stomp.AckClientIndividual)
	if err != nil {
		return "", err
	}
	defer func() { _ = sub.Unsubscribe() }()

	// Wait up to some timeout for the message
	select {
	case msg := <-sub.C:
		if msg != nil && msg.Err == nil {
			// Acknowledge to delete it
			if ackErr := conn.Ack(msg); ackErr != nil {
				return "", ackErr
			}
			return string(msg.Body), nil
		}
		if msg != nil {
			return "", msg.Err
		}
		return "", fmt.Errorf("subscription channel closed without message")
	case <-time.After(s.receiveTimeout):
		return "", fmt.Errorf("timeout waiting for message to appear in %s", queueName)
	}
}
