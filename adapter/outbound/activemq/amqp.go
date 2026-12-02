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

const amqpCloseTimeout = 5 * time.Second

type AmqpClient struct {
	url            string
	username       string
	password       string
	brokerType     string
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
		brokerType:     strings.ToLower(strings.TrimSpace(cfg.BrokerType)),
		sessionTimeout: sessTimeout,
		receiveTimeout: recvTimeout,
		browseLimit:    bLimit,
	}
}

// SetBrokerType updates the detected broker mode ("artemis" or "classic") after auto-detection.
func (a *AmqpClient) SetBrokerType(brokerType string) {
	a.brokerType = strings.ToLower(strings.TrimSpace(brokerType))
}

func (a *AmqpClient) isArtemis() bool {
	return a.brokerType == "artemis"
}

func (a *AmqpClient) buildConnOptions() *amqp.ConnOptions {
	opts := &amqp.ConnOptions{}
	if a.username != "" || a.password != "" {
		opts.SASLType = amqp.SASLTypePlain(a.username, a.password)
	}
	return opts
}

func (a *AmqpClient) connect(ctx context.Context) (*amqp.Conn, error) {
	conn, err := amqp.Dial(ctx, a.url, a.buildConnOptions())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrProtocolConnect, err)
	}
	return conn, nil
}

func closeAmqpWithTimeout(closeFn func(context.Context) error) {
	closeCtx, closeCancel := context.WithTimeout(context.Background(), amqpCloseTimeout)
	defer closeCancel()
	_ = closeFn(closeCtx)
}

func escapeSQLSelectorValue(v string) string {
	return strings.ReplaceAll(v, "'", "''")
}

func (a *AmqpClient) resolveTarget(name string, isTopic bool) (string, *amqp.SenderOptions) {
	if isTopic {
		if a.isArtemis() {
			return strings.TrimPrefix(name, "topic://"), &amqp.SenderOptions{
				TargetCapabilities: []string{"topic"},
			}
		}
		if !strings.HasPrefix(name, "topic://") {
			return "topic://" + name, nil
		}
		return name, nil
	}
	if a.isArtemis() {
		return name, &amqp.SenderOptions{
			TargetCapabilities: []string{"queue"},
		}
	}
	return name, nil
}

func buildAmqpMessage(correlationID string, ttl time.Duration, headers map[string]string, body string) *amqp.Message {
	msg := amqp.NewMessage([]byte(body))
	durable := true
	effectiveCorrID := correlationID

	var appProps map[string]interface{}
	if len(headers) > 0 {
		appProps = make(map[string]interface{}, len(headers))
		for k, v := range headers {
			if k == "" {
				continue
			}
			lowerKey := strings.ToLower(strings.TrimSpace(k))
			switch lowerKey {
			case "persistent", "durable":
				switch strings.ToLower(strings.TrimSpace(v)) {
				case "false", "0":
					durable = false
				case "true", "1":
					durable = true
				}
			case "correlation-id", "jmscorrelationid":
				if effectiveCorrID == "" && v != "" {
					effectiveCorrID = v
				}
			default:
				appProps[k] = v
			}
		}
	}

	msg.Header = &amqp.MessageHeader{
		Durable:  durable,
		Priority: 4,
	}
	if ttl > 0 {
		msg.Header.TTL = ttl
	}
	if effectiveCorrID != "" {
		msg.Properties = &amqp.MessageProperties{
			CorrelationID: effectiveCorrID,
		}
	}
	if len(appProps) > 0 {
		msg.ApplicationProperties = appProps
	}
	return msg
}

func extractAmqpBody(msg *amqp.Message) string {
	if msg == nil {
		return ""
	}
	if data := msg.GetData(); len(data) > 0 {
		return string(data)
	}
	if msg.Value != nil {
		switch v := msg.Value.(type) {
		case string:
			return v
		case []byte:
			return string(v)
		default:
			return fmt.Sprintf("%v", v)
		}
	}
	return ""
}

func amqpMessageToDomain(msg *amqp.Message) domain.Message {
	m := domain.Message{
		Body:       extractAmqpBody(msg),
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

	return m
}

func (a *AmqpClient) sendToTarget(name string, isTopic bool, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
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
	defer closeAmqpWithTimeout(session.Close)

	target, senderOpts := a.resolveTarget(name, isTopic)
	sender, err := session.NewSender(ctx, target, senderOpts)
	if err != nil {
		return err
	}
	defer closeAmqpWithTimeout(sender.Close)

	msg := buildAmqpMessage(correlationID, ttl, headers, body)
	return sender.Send(ctx, msg, nil)
}

func (a *AmqpClient) SendMessage(queueName string, correlationID string, ttl time.Duration, body string) error {
	return a.SendMessageWithHeaders(queueName, correlationID, ttl, nil, body)
}

func (a *AmqpClient) SendMessageWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return a.sendToTarget(queueName, false, correlationID, ttl, headers, body)
}

func (a *AmqpClient) SendTopicMessage(topicName string, correlationID string, ttl time.Duration, body string) error {
	return a.SendTopicMessageWithHeaders(topicName, correlationID, ttl, nil, body)
}

func (a *AmqpClient) SendTopicMessageWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return a.sendToTarget(topicName, true, correlationID, ttl, headers, body)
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
	defer closeAmqpWithTimeout(session.Close)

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
	defer closeAmqpWithTimeout(receiver.Close)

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

		messages = append(messages, amqpMessageToDomain(msg))
		count++
	}

	return messages, nil
}

func (a *AmqpClient) BrowseMessagesByCorrelationID(queueName string, correlationID string) ([]domain.Message, error) {
	escaped := escapeSQLSelectorValue(correlationID)
	return a.BrowseQueueWithPagination(queueName, a.browseLimit, fmt.Sprintf("JMSCorrelationID='%s'", escaped))
}

func (a *AmqpClient) DeleteMessagesByCorrelationID(queueName string, correlationID string) error {
	escaped := escapeSQLSelectorValue(correlationID)
	return a.DeleteMessagesBySelector(queueName, fmt.Sprintf("JMSCorrelationID='%s'", escaped))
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
	defer closeAmqpWithTimeout(session.Close)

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
	defer closeAmqpWithTimeout(receiver.Close)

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
	defer closeAmqpWithTimeout(session.Close)

	receiver, err := session.NewReceiver(ctx, queueName, nil)
	if err != nil {
		return "", err
	}
	defer closeAmqpWithTimeout(receiver.Close)

	msgCtx, msgCancel := context.WithTimeout(ctx, a.receiveTimeout)
	defer msgCancel()

	msg, err := receiver.Receive(msgCtx, nil)
	if err != nil {
		return "", err
	}

	if aErr := receiver.AcceptMessage(context.Background(), msg); aErr != nil {
		return "", aErr
	}
	return extractAmqpBody(msg), nil
}
