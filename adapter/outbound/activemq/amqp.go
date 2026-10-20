package activemq

import (
	"context"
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
	return amqp.Dial(ctx, a.url, opts)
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
	msg.Properties = &amqp.MessageProperties{
		CorrelationID: correlationID,
	}
	if ttl > 0 {
		msg.Header = &amqp.MessageHeader{
			TTL: time.Duration(ttl),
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
	msg.Properties = &amqp.MessageProperties{
		CorrelationID: correlationID,
	}
	if ttl > 0 {
		msg.Header = &amqp.MessageHeader{
			TTL: time.Duration(ttl),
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
	// Note: AMQP 1.0 browsing without consumption requires specific node properties
	// (e.g. distribution-mode = copy). For basic ActiveMQ, this might consume or fail
	// if not properly configured. This is a basic consumer implementation.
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

	// In AMQP 1.0, filtering by selector is complex (requires source filter).
	// This is a simplified receiver.
	receiver, err := session.NewReceiver(ctx, queueName, &amqp.ReceiverOptions{
		// SettleMode: amqp.ReceiverSettleModeFirst,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = receiver.Close(ctx) }()

	var messages []domain.Message
	count := 0

	for limit <= 0 || count < limit {
		msgCtx, msgCancel := context.WithTimeout(ctx, a.receiveTimeout)
		msg, err := receiver.Receive(msgCtx, nil)
		msgCancel()

		if err != nil {
			break // Timeout or error
		}

		// Don't accept() if we are just browsing (ActiveMQ might still lock it though)
		// To properly browse in AMQP 1.0, Source properties need careful configuration.

		m := domain.Message{
			Body:       string(msg.GetData()),
			Properties: make(map[string]string),
		}
		if msg.Properties != nil {
			if id, ok := msg.Properties.MessageID.(string); ok {
				m.MessageID = id
			}
			if cid, ok := msg.Properties.CorrelationID.(string); ok {
				m.CorrelationID = cid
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
			break // Timeout reached or link closed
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
