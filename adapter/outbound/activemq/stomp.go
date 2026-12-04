package activemq

import (
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"

	"github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

const (
	defaultStompDialTimeout = 10 * time.Second
	defaultStompSendTimeout = 5 * time.Second
	defaultStompHeartbeat   = 10 * time.Second
)

type StompClient struct {
	url            string
	username       string
	password       string
	brokerType     string
	dialTimeout    time.Duration
	sendTimeout    time.Duration
	heartbeat      time.Duration
	receiveTimeout time.Duration
	deleteTimeout  time.Duration
	prefetchSize   int
	browseLimit    int
	tlsEnabled     bool
	tlsConfig      *tls.Config
	tlsErr         error
}

func NewStompClient(cfg config.ActiveMQConfig) *StompClient {
	dialTimeout := cfg.Timeouts.StompDial
	if dialTimeout <= 0 {
		dialTimeout = defaultStompDialTimeout
	}
	sendTimeout := cfg.Timeouts.StompSend
	if sendTimeout <= 0 {
		sendTimeout = defaultStompSendTimeout
	}
	heartbeat := cfg.Timeouts.StompHeartbeat
	if heartbeat <= 0 {
		heartbeat = defaultStompHeartbeat
	}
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
		bLimit = domain.DefaultBrowseLimit
	}
	stompURL := strings.TrimSpace(cfg.Paths.StompURL)
	if stompURL == "" {
		stompURL = strings.TrimSpace(cfg.StompURL)
	}
	tlsCfg, tlsErr := buildTLSConfig(cfg.TLS)

	return &StompClient{
		url:            stompURL,
		username:       cfg.Username,
		password:       cfg.Password,
		brokerType:     strings.ToLower(strings.TrimSpace(cfg.BrokerType)),
		dialTimeout:    dialTimeout,
		sendTimeout:    sendTimeout,
		heartbeat:      heartbeat,
		receiveTimeout: recvTimeout,
		deleteTimeout:  delTimeout,
		prefetchSize:   prefetch,
		browseLimit:    bLimit,
		tlsEnabled:     cfg.TLS.Enabled,
		tlsConfig:      tlsCfg,
		tlsErr:         tlsErr,
	}
}

// SetBrokerType updates the detected broker mode ("artemis" or "classic") after auto-detection.
func (s *StompClient) SetBrokerType(brokerType string) {
	s.brokerType = strings.ToLower(strings.TrimSpace(brokerType))
}

func (s *StompClient) isArtemis() bool {
	return s.brokerType == "artemis"
}

func (s *StompClient) queueDestination(queueName string) string {
	if s.isArtemis() {
		return strings.TrimPrefix(queueName, "/queue/")
	}
	if strings.HasPrefix(queueName, "/queue/") {
		return queueName
	}
	return "/queue/" + strings.TrimPrefix(queueName, "/")
}

func (s *StompClient) topicDestination(topicName string) string {
	if s.isArtemis() {
		return strings.TrimPrefix(topicName, "/topic/")
	}
	if strings.HasPrefix(topicName, "/topic/") {
		return topicName
	}
	return "/topic/" + strings.TrimPrefix(topicName, "/")
}

func (s *StompClient) connect() (*stomp.Conn, error) {
	if s.tlsErr != nil {
		return nil, s.tlsErr
	}
	dialTimeout := s.dialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultStompDialTimeout
	}
	var (
		rawConn net.Conn
		err     error
	)
	if s.tlsEnabled && s.tlsConfig != nil {
		dialer := &net.Dialer{Timeout: dialTimeout}
		rawConn, err = tls.DialWithDialer(dialer, "tcp", s.url, s.tlsConfig)
	} else {
		rawConn, err = net.DialTimeout("tcp", s.url, dialTimeout)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrProtocolConnect, err)
	}
	_ = rawConn.SetDeadline(time.Now().Add(dialTimeout))

	heartbeat := s.heartbeat
	if heartbeat <= 0 {
		heartbeat = defaultStompHeartbeat
	}
	sendTimeout := s.sendTimeout
	if sendTimeout <= 0 {
		sendTimeout = defaultStompSendTimeout
	}

	var opts []func(*stomp.Conn) error
	if s.username != "" || s.password != "" {
		opts = append(opts, stomp.ConnOpt.Login(s.username, s.password))
	}
	opts = append(opts,
		stomp.ConnOpt.AcceptVersion(stomp.V12),
		stomp.ConnOpt.Host(s.url),
		stomp.ConnOpt.HeartBeat(heartbeat, heartbeat),
		stomp.ConnOpt.MsgSendTimeout(sendTimeout),
	)

	conn, err := stomp.Connect(rawConn, opts...)
	if err != nil {
		_ = rawConn.Close()
		if isAuthOrSecurityConnectErr(err) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", domain.ErrProtocolConnect, err)
	}
	_ = rawConn.SetDeadline(time.Time{})
	return conn, nil
}

func hasHeaderIgnoreCase(headers map[string]string, target string) bool {
	for k := range headers {
		if strings.EqualFold(k, target) {
			return true
		}
	}
	return false
}

func buildSendOpts(correlationID string, ttl time.Duration, headers ...map[string]string) []func(*frame.Frame) error {
	var opts []func(*frame.Frame) error

	if correlationID != "" {
		opts = append(opts,
			stomp.SendOpt.Header("JMSCorrelationID", correlationID),
			stomp.SendOpt.Header("correlation-id", correlationID),
		)
	}

	var hdrMap map[string]string
	if len(headers) > 0 {
		hdrMap = headers[0]
	}

	if !hasHeaderIgnoreCase(hdrMap, "persistent") {
		opts = append(opts, stomp.SendOpt.Header("persistent", "true"))
	}

	for k, v := range hdrMap {
		if k == "" {
			continue
		}
		opts = append(opts, stomp.SendOpt.Header(k, v))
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
	if s.isArtemis() && !hasHeaderIgnoreCase(headers, "destination-type") {
		opts = append(opts, stomp.SendOpt.Header("destination-type", "ANYCAST"))
	}

	return conn.Send(s.queueDestination(queueName), "text/plain", []byte(body), opts...)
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
	if s.isArtemis() && !hasHeaderIgnoreCase(headers, "destination-type") {
		opts = append(opts, stomp.SendOpt.Header("destination-type", "MULTICAST"))
	}

	return conn.Send(s.topicDestination(topicName), "text/plain", []byte(body), opts...)
}

func (s *StompClient) BrowseQueue(queueName string) ([]domain.Message, error) {
	if s.isArtemis() {
		return nil, fmt.Errorf("STOMP browse is not supported on Artemis: %w", domain.ErrUnsupported)
	}
	return s.BrowseQueueWithPagination(queueName, s.browseLimit, "")
}

func stompMessageToDomain(msg *stomp.Message) domain.Message {
	m := domain.Message{
		Body:       string(msg.Body),
		Properties: make(map[string]string),
	}
	if msg.Header == nil {
		return m
	}

	m.MessageID = msg.Header.Get("message-id")
	m.CorrelationID = msg.Header.Get("correlation-id")
	m.Persistence = msg.Header.Get("persistent")
	m.ReplyTo = msg.Header.Get("reply-to")
	m.Type = msg.Header.Get("type")
	m.Redelivered = strings.EqualFold(msg.Header.Get("redelivered"), "true")

	if pStr := msg.Header.Get("priority"); pStr != "" {
		if p, err := strconv.Atoi(pStr); err == nil {
			m.Priority = p
		}
	}
	if tsStr := msg.Header.Get("timestamp"); tsStr != "" {
		if ts, err := strconv.ParseInt(tsStr, 10, 64); err == nil {
			m.Timestamp = time.UnixMilli(ts)
		}
	}
	for i := 0; i < msg.Header.Len(); i++ {
		k, v := msg.Header.GetAt(i)
		m.Properties[k] = v
	}
	return m
}

func (s *StompClient) BrowseQueueWithPagination(queueName string, limit int, selector string) ([]domain.Message, error) {
	if s.isArtemis() {
		return nil, fmt.Errorf("STOMP browse is not supported on Artemis: %w", domain.ErrUnsupported)
	}

	conn, err := s.connect()
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Disconnect() }()

	// ActiveMQ Classic extension: browser:true allows browsing without consuming
	headers := []func(*frame.Frame) error{
		stomp.SubscribeOpt.Header("browser", "true"),
		stomp.SubscribeOpt.Header("activemq.prefetchSize", strconv.Itoa(s.prefetchSize)),
	}
	if selector != "" {
		headers = append(headers, stomp.SubscribeOpt.Header("selector", selector))
	}

	sub, err := conn.Subscribe(s.queueDestination(queueName), stomp.AckClientIndividual, headers...)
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

			messages = append(messages, stompMessageToDomain(msg))
			count++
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
	if s.isArtemis() {
		return nil, fmt.Errorf("STOMP browse is not supported on Artemis: %w", domain.ErrUnsupported)
	}
	selector := fmt.Sprintf("JMSCorrelationID = '%s'", escapeSQLSelectorValue(correlationID))
	return s.BrowseQueueWithPagination(queueName, s.browseLimit, selector)
}

func (s *StompClient) DeleteMessagesByCorrelationID(queueName string, correlationID string) error {
	selector := fmt.Sprintf("JMSCorrelationID='%s'", escapeSQLSelectorValue(correlationID))
	return s.DeleteMessagesBySelector(queueName, selector)
}

func (s *StompClient) DeleteMessagesBySelector(queueName string, selector string) error {
	conn, err := s.connect()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Disconnect() }()

	var subOpts []func(*frame.Frame) error
	if s.isArtemis() {
		subOpts = append(subOpts, stomp.SubscribeOpt.Header("subscription-type", "ANYCAST"))
	}
	if selector != "" {
		subOpts = append(subOpts, stomp.SubscribeOpt.Header("selector", selector))
	}

	sub, err := conn.Subscribe(s.queueDestination(queueName), stomp.AckClientIndividual, subOpts...)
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

	var subOpts []func(*frame.Frame) error
	if s.isArtemis() {
		subOpts = append(subOpts, stomp.SubscribeOpt.Header("subscription-type", "ANYCAST"))
	}
	sub, err := conn.Subscribe(s.queueDestination(queueName), stomp.AckClientIndividual, subOpts...)
	if err != nil {
		return "", err
	}
	defer func() { _ = sub.Unsubscribe() }()

	select {
	case msg := <-sub.C:
		if msg != nil && msg.Err == nil {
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
