package activemq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"

	"github.com/Azure/go-amqp"
)

type AmqpClient struct {
	url            string
	username       string
	password       string
	sessionTimeout time.Duration
	receiveTimeout time.Duration
	browseLimit    int
}

func NewAmqpClient(cfg config.ActiveMQConfig) *AmqpClient {
	sessTimeout := cfg.Timeouts.AmqpSession
	if sessTimeout <= 0 {
		sessTimeout = 5 * time.Second
	}
	recvTimeout := cfg.Timeouts.AmqpReceive
	if recvTimeout <= 0 {
		recvTimeout = 2 * time.Second
	}
	bLimit := cfg.Messaging.BrowseLimit
	if bLimit <= 0 {
		bLimit = 1000
	}

	return &AmqpClient{
		url:            cfg.AmqpURL,
		username:       cfg.Username,
		password:       cfg.Password,
		sessionTimeout: sessTimeout,
		receiveTimeout: recvTimeout,
		browseLimit:    bLimit,
	}
}

func (a *AmqpClient) connect(ctx context.Context) (*amqp.Conn, error) {
	opts := &amqp.ConnOptions{
		SASLType: amqp.SASLTypePlain(a.username, a.password),
	}
	conn, err := amqp.Dial(ctx, a.url, opts)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrProtocolConnect, err)
	}
	return conn, nil
}

func (a *AmqpClient) SendMessage(queueName string, correlationID string, ttl time.Duration, body string) error {
	return a.SendMessageWithHeaders(queueName, correlationID, ttl, nil, body)
}

func (a *AmqpClient) SendMessageWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	ctx, cancel := context.WithTimeout(context.Background(), a.sessionTimeout)
	defer cancel()

	conn, err := a.connect(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = session.Close(ctx) }()

	sender, err := session.NewSender(ctx, queueName, nil)
	if err != nil {
		return err
	}
	defer func() { _ = sender.Close(ctx) }()

	msg := amqp.NewMessage([]byte(body))
	if correlationID != "" {
		msg.Properties = &amqp.MessageProperties{
			CorrelationID: correlationID,
		}
	}
	if ttl > 0 {
		msg.Header = &amqp.MessageHeader{
			TTL: ttl,
		}
	}
	if len(headers) > 0 {
		appProps := make(map[string]interface{}, len(headers))
		for k, v := range headers {
			appProps[k] = v
		}
		msg.ApplicationProperties = appProps
	}

	return sender.Send(ctx, msg, nil)
}

func (a *AmqpClient) SendTopicMessage(topicName string, correlationID string, ttl time.Duration, body string) error {
	return a.SendTopicMessageWithHeaders(topicName, correlationID, ttl, nil, body)
}

func (a *AmqpClient) SendTopicMessageWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	ctx, cancel := context.WithTimeout(context.Background(), a.sessionTimeout)
	defer cancel()

	conn, err := a.connect(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = session.Close(ctx) }()

	target := topicName
	if !strings.HasPrefix(target, "topic://") {
		target = "topic://" + target
	}
	sender, err := session.NewSender(ctx, target, nil)
	if err != nil {
		return err
	}
	defer func() { _ = sender.Close(ctx) }()

	msg := amqp.NewMessage([]byte(body))
	if correlationID != "" {
		msg.Properties = &amqp.MessageProperties{
			CorrelationID: correlationID,
		}
	}
	if ttl > 0 {
		msg.Header = &amqp.MessageHeader{
			TTL: ttl,
		}
	}
	if len(headers) > 0 {
		appProps := make(map[string]interface{}, len(headers))
		for k, v := range headers {
			appProps[k] = v
		}
		msg.ApplicationProperties = appProps
	}

	return sender.Send(ctx, msg, nil)
}

func (a *AmqpClient) BrowseQueue(queueName string) ([]domain.Message, error) {
	return a.BrowseQueueWithPagination(queueName, a.browseLimit, "")
}

func (a *AmqpClient) BrowseQueueWithPagination(queueName string, limit int, selector string) ([]domain.Message, error) {
	ctx, cancel := context.WithTimeout(context.Background(), a.sessionTimeout)
	defer cancel()

	conn, err := a.connect(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()

	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = session.Close(ctx) }()

	recvOpts := &amqp.ReceiverOptions{
		SourceDistributionMode: amqp.SourceDistributionModeCopy,
	}
	if selector != "" {
		recvOpts.Filters = []amqp.LinkFilter{
			amqp.NewLinkFilter("apache.org:selector-filter:string", 0x0000468C00000004, selector),
		}
	}

	receiver, err := session.NewReceiver(ctx, queueName, recvOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to attach AMQP browse receiver: %w", err)
	}
	defer func() { _ = receiver.Close(ctx) }()

	var messages []domain.Message
	count := 0

	for limit <= 0 || count < limit {
		msgCtx, msgCancel := context.WithTimeout(ctx, a.receiveTimeout)
		msg, err := receiver.Receive(msgCtx, nil)
		msgCancel()

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}
			return nil, fmt.Errorf("amqp browse receive error: %w", err)
		}

		m := domain.Message{
			Body:       string(msg.GetData()),
			Properties: make(map[string]string),
		}

		if msg.Header != nil {
			m.Priority = int(msg.Header.Priority)
			if msg.Header.Durable {
				m.Persistence = "Persistent"
			} else {
				m.Persistence = "Non-Persistent"
			}
			m.Redelivered = msg.Header.DeliveryCount > 0
		}

		if msg.Properties != nil {
			if msg.Properties.MessageID != nil {
				if id, ok := msg.Properties.MessageID.(string); ok {
					m.MessageID = id
				} else {
					m.MessageID = fmt.Sprintf("%v", msg.Properties.MessageID)
				}
			}
			if msg.Properties.CorrelationID != nil {
				if cid, ok := msg.Properties.CorrelationID.(string); ok {
					m.CorrelationID = cid
				} else {
					m.CorrelationID = fmt.Sprintf("%v", msg.Properties.CorrelationID)
				}
			}
			if msg.Properties.CreationTime != nil {
				m.Timestamp = *msg.Properties.CreationTime
			}
			if msg.Properties.ReplyTo != nil {
				m.ReplyTo = *msg.Properties.ReplyTo
			}
			if msg.Properties.Subject != nil {
				m.Type = *msg.Properties.Subject
			}
		}

		for k, v := range msg.ApplicationProperties {
			if v == nil {
				m.Properties[k] = ""
			} else {
				m.Properties[k] = fmt.Sprintf("%v", v)
			}
		}

		messages = append(messages, m)
		count++
	}

	return messages, nil
}

func (a *AmqpClient) BrowseMessagesByCorrelationID(queueName string, correlationID string) ([]domain.Message, error) {
	return a.BrowseQueueWithPagination(queueName, a.browseLimit, fmt.Sprintf("JMSCorrelationID='%s'", correlationID))
}

func (a *AmqpClient) DeleteMessagesByCorrelationID(queueName string, correlationID string) error {
	return a.DeleteMessagesBySelector(queueName, fmt.Sprintf("JMSCorrelationID='%s'", correlationID))
}

func (a *AmqpClient) DeleteMessagesBySelector(queueName string, selector string) error {
	ctx, cancel := context.WithTimeout(context.Background(), a.sessionTimeout)
	defer cancel()

	conn, err := a.connect(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = session.Close(ctx) }()

	recvOpts := &amqp.ReceiverOptions{}
	if selector != "" {
		recvOpts.Filters = []amqp.LinkFilter{
			amqp.NewLinkFilter("apache.org:selector-filter:string", 0x0000468C00000004, selector),
		}
	}

	receiver, err := session.NewReceiver(ctx, queueName, recvOpts)
	if err != nil {
		return fmt.Errorf("failed to attach AMQP receiver with selector filter: %w", err)
	}
	defer func() { _ = receiver.Close(ctx) }()

	for {
		msgCtx, msgCancel := context.WithTimeout(context.Background(), a.receiveTimeout)
		msg, rErr := receiver.Receive(msgCtx, nil)
		msgCancel()

		if rErr != nil {
			if errors.Is(rErr, context.DeadlineExceeded) {
				break
			}
			return fmt.Errorf("amqp delete receive error: %w", rErr)
		}

		if err := receiver.AcceptMessage(context.Background(), msg); err != nil {
			return err
		}
	}

	return nil
}

func (a *AmqpClient) ConsumeMessageDestructive(queueName string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), a.sessionTimeout)
	defer cancel()

	conn, err := a.connect(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = conn.Close() }()

	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = session.Close(ctx) }()

	receiver, err := session.NewReceiver(ctx, queueName, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = receiver.Close(ctx) }()

	msgCtx, msgCancel := context.WithTimeout(ctx, a.receiveTimeout)
	defer msgCancel()

	msg, err := receiver.Receive(msgCtx, nil)
	if err != nil {
		return "", err
	}

	if aErr := receiver.AcceptMessage(context.Background(), msg); aErr != nil {
		return "", aErr
	}
	return string(msg.GetData()), nil
}
