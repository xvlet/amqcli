package activemq

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"

	"github.com/Azure/go-amqp"
)

const defaultAmqpCloseTimeout = 5 * time.Second

type AmqpClient struct {
	url            string
	username       string
	password       string
	brokerType     string
	sessionTimeout time.Duration
	receiveTimeout time.Duration
	closeTimeout   time.Duration
	browseLimit    int
	tlsEnabled     bool
	tlsConfig      *tls.Config
	tlsErr         error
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
	closeTimeout := cfg.Timeouts.AmqpClose
	if closeTimeout <= 0 {
		closeTimeout = defaultAmqpCloseTimeout
	}
	bLimit := cfg.Messaging.BrowseLimit
	if bLimit <= 0 {
		bLimit = domain.DefaultBrowseLimit
	}
	amqpURL := strings.TrimSpace(cfg.Paths.AmqpURL)
	if amqpURL == "" {
		amqpURL = strings.TrimSpace(cfg.AmqpURL)
	}
	tlsCfg, tlsErr := buildTLSConfig(cfg.TLS)

	return &AmqpClient{
		url:            amqpURL,
		username:       cfg.Username,
		password:       cfg.Password,
		brokerType:     strings.ToLower(strings.TrimSpace(cfg.BrokerType)),
		sessionTimeout: sessTimeout,
		receiveTimeout: recvTimeout,
		closeTimeout:   closeTimeout,
		browseLimit:    bLimit,
		tlsEnabled:     cfg.TLS.Enabled,
		tlsConfig:      tlsCfg,
		tlsErr:         tlsErr,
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
	if a.tlsConfig != nil {
		opts.TLSConfig = a.tlsConfig
	}
	return opts
}

func isAuthOrSecurityConnectErr(err error) bool {
	if err == nil {
		return false
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, token := range []string{
		"unauthorized", "authentication", "sasl",
		"securityexception", "security exception", "security error", "security check",
		"amq229031", "amq229032",
		"forbidden", "access denied", "not authorized",
		"bad credentials", "invalid username", "invalid password",
		"login failed", "rejected",
	} {
		if strings.Contains(msg, token) {
			return true
		}
	}
	return false
}

func (a *AmqpClient) connect(ctx context.Context) (*amqp.Conn, error) {
	if a.tlsErr != nil {
		return nil, a.tlsErr
	}
	if a.tlsEnabled && strings.HasPrefix(strings.ToLower(strings.TrimSpace(a.url)), "amqp://") {
		return nil, fmt.Errorf("TLS is enabled (tls.enabled: true) but amqp_url %q uses plaintext amqp:// scheme; use amqps://", a.url)
	}
	conn, err := amqp.Dial(ctx, a.url, a.buildConnOptions())
	if err != nil {
		if isAuthOrSecurityConnectErr(err) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", domain.ErrProtocolConnect, err)
	}
	return conn, nil
}

func (a *AmqpClient) closeWithTimeout(closeFn func(context.Context) error) {
	timeout := a.closeTimeout
	if timeout <= 0 {
		timeout = defaultAmqpCloseTimeout
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), timeout)
	defer closeCancel()
	_ = closeFn(closeCtx)
}

func (a *AmqpClient) acceptMessageWithTimeout(receiver *amqp.Receiver, msg *amqp.Message) error {
	timeout := a.receiveTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	acceptCtx, acceptCancel := context.WithTimeout(context.Background(), timeout)
	defer acceptCancel()
	return receiver.AcceptMessage(acceptCtx, msg)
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
	defer a.closeWithTimeout(session.Close)

	target, senderOpts := a.resolveTarget(name, isTopic)
	sender, err := session.NewSender(ctx, target, senderOpts)
	if err != nil {
		return err
	}
	defer a.closeWithTimeout(sender.Close)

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

const (
	amqpDefaultBrowseCredit int32 = 100
	amqpMaxBrowseCredit     int32 = 200
)

func (a *AmqpClient) newBrowseReceiverOptions(limit int, selector string) *amqp.ReceiverOptions {
	credit := amqpDefaultBrowseCredit
	if limit > 0 {
		if limit >= int(amqpMaxBrowseCredit) {
			credit = amqpMaxBrowseCredit
		} else {
			// #nosec G115 -- limit is explicitly bounded to (0, amqpMaxBrowseCredit)
			credit = int32(limit)
		}
	}
	recvOpts := &amqp.ReceiverOptions{
		SourceDistributionMode:    amqp.SourceDistributionModeCopy,
		RequestedSenderSettleMode: amqp.SenderSettleModeSettled.Ptr(),
		Credit:                    credit,
	}
	if a.isArtemis() {
		recvOpts.SourceCapabilities = []string{"queue"}
	}
	if selector != "" {
		recvOpts.Filters = []amqp.LinkFilter{
			amqp.NewLinkFilter("apache.org:selector-filter:string", 0x0000468C00000004, selector),
		}
	}
	return recvOpts
}

func (a *AmqpClient) newQueueReceiverOptions(selector string) *amqp.ReceiverOptions {
	recvOpts := &amqp.ReceiverOptions{}
	if a.isArtemis() {
		recvOpts.SourceCapabilities = []string{"queue"}
	}
	if selector != "" {
		recvOpts.Filters = []amqp.LinkFilter{
			amqp.NewLinkFilter("apache.org:selector-filter:string", 0x0000468C00000004, selector),
		}
	}
	return recvOpts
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
	defer a.closeWithTimeout(session.Close)

	receiver, err := session.NewReceiver(ctx, queueName, a.newBrowseReceiverOptions(limit, selector))
	if err != nil {
		return nil, fmt.Errorf("failed to attach AMQP browse receiver: %w", err)
	}
	defer a.closeWithTimeout(receiver.Close)

	var messages []domain.Message
	count := 0

	for limit <= 0 || count < limit {
		msgCtx, msgCancel := context.WithTimeout(context.Background(), a.receiveTimeout)
		msg, err := receiver.Receive(msgCtx, nil)
		msgCancel()

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}
			return nil, fmt.Errorf("amqp browse receive error: %w", err)
		}

		// Settle copy-mode deliveries so unsettled brokers replenish link credit;
		// go-amqp treats AcceptMessage as a no-op if the broker already pre-settled.
		settleCtx, settleCancel := context.WithTimeout(context.Background(), a.receiveTimeout)
		_ = receiver.AcceptMessage(settleCtx, msg)
		settleCancel()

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
	defer a.closeWithTimeout(session.Close)

	receiver, err := session.NewReceiver(ctx, queueName, a.newQueueReceiverOptions(selector))
	if err != nil {
		return fmt.Errorf("failed to attach AMQP receiver with selector filter: %w", err)
	}
	defer a.closeWithTimeout(receiver.Close)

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

		if err := a.acceptMessageWithTimeout(receiver, msg); err != nil {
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
	defer a.closeWithTimeout(session.Close)

	var recvOpts *amqp.ReceiverOptions
	if a.isArtemis() {
		recvOpts = a.newQueueReceiverOptions("")
	}
	receiver, err := session.NewReceiver(ctx, queueName, recvOpts)
	if err != nil {
		return "", err
	}
	defer a.closeWithTimeout(receiver.Close)

	msgCtx, msgCancel := context.WithTimeout(ctx, a.receiveTimeout)
	defer msgCancel()

	msg, err := receiver.Receive(msgCtx, nil)
	if err != nil {
		return "", err
	}

	if aErr := a.acceptMessageWithTimeout(receiver, msg); aErr != nil {
		return "", aErr
	}
	return extractAmqpBody(msg), nil
}
