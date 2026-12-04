package activemq

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

type JolokiaClient struct {
	url              string
	originOverride   string
	username         string
	password         string
	brokerNameMu     sync.RWMutex
	resolveMu        sync.Mutex
	brokerName       string
	maxResponseBytes int64
	tlsErr           error
	client           *http.Client
}

func (j *JolokiaClient) getBrokerName() string {
	j.brokerNameMu.RLock()
	defer j.brokerNameMu.RUnlock()
	return j.brokerName
}

func (j *JolokiaClient) setBrokerName(name string) {
	j.brokerNameMu.Lock()
	defer j.brokerNameMu.Unlock()
	j.brokerName = name
}

func extractMBeanProperty(mbean, prop string) string {
	idx := strings.IndexByte(mbean, ':')
	propsPart := mbean
	if idx >= 0 {
		propsPart = mbean[idx+1:]
	}
	prefix := prop + "="
	for _, part := range splitJMXProperties(propsPart) {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, prefix) {
			return unquoteJMXValue(strings.TrimPrefix(part, prefix))
		}
	}
	return ""
}

// splitJMXProperties splits a JMX ObjectName key=value property list on top-level commas,
// ignoring commas inside quoted values.
func splitJMXProperties(props string) []string {
	var parts []string
	start := 0
	inQuotes := false
	escaped := false
	for i := 0; i < len(props); i++ {
		ch := props[i]
		if escaped {
			escaped = false
			continue
		}
		if ch == '\\' && inQuotes {
			escaped = true
			continue
		}
		if ch == '"' {
			inQuotes = !inQuotes
			continue
		}
		if ch == ',' && !inQuotes {
			parts = append(parts, props[start:i])
			start = i + 1
		}
	}
	parts = append(parts, props[start:])
	return parts
}

// unquoteJMXValue reverses JMX ObjectName.quote() escaping when s is enclosed in quotes.
func unquoteJMXValue(s string) string {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return s
	}
	inner := s[1 : len(s)-1]
	var b strings.Builder
	b.Grow(len(inner))
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			i++
			switch inner[i] {
			case 'n':
				b.WriteByte('\n')
			case '\\', '"', '*', '?':
				b.WriteByte(inner[i])
			default:
				b.WriteByte('\\')
				b.WriteByte(inner[i])
			}
			continue
		}
		b.WriteByte(inner[i])
	}
	return b.String()
}

func isClassicMBeanNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "InstanceNotFoundException") || strings.Contains(msg, "No MBean")
}

func (j *JolokiaClient) resolveBrokerName() (string, error) {
	if bn := j.getBrokerName(); bn != "" {
		return bn, nil
	}

	j.resolveMu.Lock()
	defer j.resolveMu.Unlock()

	if bn := j.getBrokerName(); bn != "" {
		return bn, nil
	}

	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq:type=Broker,brokerName=*",
		Attribute: "BrokerName",
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return "", fmt.Errorf("failed to resolve ActiveMQ Classic broker name: %w", err)
	}

	var mapResp struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &mapResp); err == nil && len(mapResp.Value) > 0 {
		keys := make([]string, 0, len(mapResp.Value))
		for k := range mapResp.Value {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			switch val := mapResp.Value[k].(type) {
			case map[string]interface{}:
				if bn, ok := val["BrokerName"].(string); ok && bn != "" {
					j.setBrokerName(bn)
					return bn, nil
				}
			case string:
				if val != "" {
					j.setBrokerName(val)
					return val, nil
				}
			}
			if bn := extractMBeanProperty(k, "brokerName"); bn != "" {
				j.setBrokerName(bn)
				return bn, nil
			}
		}
	}

	var strResp struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &strResp); err == nil && strResp.Value != "" {
		j.setBrokerName(strResp.Value)
		return strResp.Value, nil
	}

	return "", fmt.Errorf("could not resolve ActiveMQ Classic broker name from Jolokia response")
}

func NewJolokiaClient(cfg config.ActiveMQConfig) *JolokiaClient {
	jolokiaURL := resolveJolokiaBaseURL(cfg, "/api/jolokia")
	maxDepth, maxCollectionSize, maxObjects := resolveJmxLimits(cfg.Jmx)
	jolokiaURL = applyJolokiaQueryParams(jolokiaURL, maxDepth, maxCollectionSize, maxObjects)

	timeout := cfg.Timeouts.Jolokia
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	tlsCfg, tlsErr := buildTLSConfig(cfg.TLS)

	return &JolokiaClient{
		url:              jolokiaURL,
		originOverride:   resolveJolokiaOriginOverride(cfg),
		username:         cfg.Username,
		password:         cfg.Password,
		brokerName:       "",
		maxResponseBytes: cfg.Jmx.MaxResponseBytes,
		tlsErr:           tlsErr,
		client:           newHTTPClient(timeout, tlsCfg),
	}
}

// JolokiaRequest represents a JSON request to Jolokia
type JolokiaRequest struct {
	Type      string        `json:"type"`
	Mbean     string        `json:"mbean,omitempty"`
	Attribute string        `json:"attribute,omitempty"`
	Operation string        `json:"operation,omitempty"`
	Path      string        `json:"path,omitempty"`
	Value     interface{}   `json:"value,omitempty"`
	Arguments []interface{} `json:"arguments,omitempty"`
}

var _ domain.QueueRepository = (*JolokiaClient)(nil)

func (j *JolokiaClient) setCommonHeaders(req *http.Request) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", jolokiaOriginHeader(j.url, j.originOverride))

	if j.username != "" && j.password != "" {
		req.SetBasicAuth(j.username, j.password)
	}
}

func (j *JolokiaClient) doRequest(reqData JolokiaRequest) ([]byte, error) {
	if j.tlsErr != nil {
		return nil, j.tlsErr
	}
	b, err := json.Marshal(reqData)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequest(http.MethodPost, j.url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	j.setCommonHeaders(req)

	// #nosec G704 -- URL sourced from config file, not user input
	resp, err := j.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, err := readBoundedBody(resp.Body, j.maxResponseBytes)
	if err != nil {
		return nil, err
	}

	// Check inner Jolokia JSON status
	var baseResp struct {
		Status    int    `json:"status"`
		Error     string `json:"error"`
		ErrorType string `json:"error_type"`
	}
	if jsonErr := json.Unmarshal(respBytes, &baseResp); jsonErr == nil {
		if baseResp.Status != http.StatusOK && baseResp.Status != 0 {
			errDetail := baseResp.Error
			if baseResp.ErrorType != "" && !strings.Contains(errDetail, baseResp.ErrorType) {
				if errDetail != "" {
					errDetail = baseResp.ErrorType + ": " + errDetail
				} else {
					errDetail = baseResp.ErrorType
				}
			}
			return nil, fmt.Errorf("jolokia error (status %d): %s", baseResp.Status, errDetail)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("jolokia HTTP error (status %d): %s", resp.StatusCode, truncateForError(string(respBytes), defaultErrorBodyMaxLen))
		}
		return respBytes, nil
	} else {
		if resp.StatusCode == http.StatusUnauthorized {
			return nil, fmt.Errorf("jolokia authentication failed (401): check username/password")
		}
		if resp.StatusCode == http.StatusForbidden {
			return nil, fmt.Errorf("jolokia access forbidden (403): check origins/permissions")
		}
		trimmed := truncateForError(string(respBytes), defaultErrorBodyMaxLen)
		if strings.HasPrefix(trimmed, "<") {
			return nil, fmt.Errorf("jolokia returned HTML instead of JSON (status %d): check URL and credentials", resp.StatusCode)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("jolokia HTTP error (status %d): %s", resp.StatusCode, trimmed)
		}
		return nil, fmt.Errorf("jolokia returned invalid JSON (status %d): %w", resp.StatusCode, jsonErr)
	}
}

func (j *JolokiaClient) GetBrokerStats() (domain.BrokerStats, error) {
	var stats domain.BrokerStats

	// 1. Get Broker Stats
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq:type=Broker,brokerName=*",
		Attribute: strings.Join([]string{
			"BrokerName",
			"BrokerId",
			"Slave",
			"MemoryPercentUsage",
			"StorePercentUsage",
			"TempPercentUsage",
			"StoreLimit",
			"TotalEnqueueCount",
			"TotalDequeueCount",
			"TotalProducerCount",
			"TotalConsumerCount",
			"CurrentConnectionsCount",
			"TotalMessageCount",
			"Uptime",
		}, ","),
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return stats, err
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return stats, fmt.Errorf("failed to parse Classic broker stats: %w", err)
	}
	if len(result.Value) == 0 {
		return stats, fmt.Errorf("no ActiveMQ Classic broker MBean found")
	}

	keys := make([]string, 0, len(result.Value))
	for k := range result.Value {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	brokerKey := keys[0]
	v := result.Value[brokerKey]

	if bn, ok := v["BrokerName"].(string); ok && bn != "" {
		stats.BrokerName = bn
	} else if bn := extractMBeanProperty(brokerKey, "brokerName"); bn != "" {
		stats.BrokerName = bn
	}
	if stats.BrokerName != "" && j.getBrokerName() == "" {
		j.setBrokerName(stats.BrokerName)
	}
	if id, ok := v["BrokerId"].(string); ok {
		stats.NodeID = id
	}
	slave := parseValBool(v["Slave"])
	stats.Active = !slave
	stats.MemoryPercentUsage = int(parseValInt64(v["MemoryPercentUsage"]))
	stats.StorePercentUsage = int(parseValInt64(v["StorePercentUsage"]))
	stats.TempPercentUsage = int(parseValInt64(v["TempPercentUsage"]))
	stats.StoreLimit = parseValInt64(v["StoreLimit"])
	stats.TotalEnqueueCount = parseValInt64(v["TotalEnqueueCount"])
	stats.TotalDequeueCount = parseValInt64(v["TotalDequeueCount"])
	stats.TotalProducerCount = parseValInt64(v["TotalProducerCount"])
	stats.HasTotalProducerCount = true
	stats.TotalConsumerCount = parseValInt64(v["TotalConsumerCount"])
	stats.TotalConnectionCount = parseValInt64(v["CurrentConnectionsCount"])
	stats.TotalMessageCount = parseValInt64(v["TotalMessageCount"])
	if uptime, ok := v["Uptime"].(string); ok {
		stats.Uptime = uptime
	}

	// 2. Get CPU Load (best-effort; OperatingSystemMXBean CPU attributes vary by JVM)
	stats.CPUUsage = j.readClassicBrokerCPUUsage()

	return stats, nil
}

func (j *JolokiaClient) readClassicBrokerCPUUsage() float64 {
	osReq := JolokiaRequest{
		Type:      "read",
		Mbean:     "java.lang:type=OperatingSystem",
		Attribute: "ProcessCpuLoad,SystemCpuLoad",
	}
	osBytes, osErr := j.doRequest(osReq)
	if osErr != nil {
		return 0
	}
	var osResult struct {
		Value struct {
			ProcessCpuLoad float64 `json:"ProcessCpuLoad"`
			SystemCpuLoad  float64 `json:"SystemCpuLoad"`
		} `json:"value"`
	}
	if json.Unmarshal(osBytes, &osResult) != nil {
		return 0
	}
	cpu := osResult.Value.ProcessCpuLoad
	if cpu < 0 {
		cpu = osResult.Value.SystemCpuLoad
	}
	if cpu > 0 {
		return cpu * 100.0
	}
	return 0
}

// GetBrokerStatus queries Classic ActiveMQ Broker MBean attributes for broker status.
func (j *JolokiaClient) GetBrokerStatus() (domain.BrokerStatus, error) {
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq:type=Broker,brokerName=*",
		Attribute: strings.Join([]string{
			"BrokerVersion",
			"Uptime",
			"Slave",
			"CurrentConnectionsCount",
			"MemoryLimit",
			"MemoryPercentUsage",
			"StorePercentUsage",
			"BrokerName",
		}, ","),
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return domain.BrokerStatus{}, err
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return domain.BrokerStatus{}, fmt.Errorf("failed to parse Classic broker status: %w", err)
	}
	if len(result.Value) == 0 {
		return domain.BrokerStatus{}, fmt.Errorf("no ActiveMQ Classic broker MBean found")
	}

	keys := make([]string, 0, len(result.Value))
	for k := range result.Value {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	brokerKey := keys[0]
	v := result.Value[brokerKey]

	if bn, ok := v["BrokerName"].(string); ok && bn != "" && j.getBrokerName() == "" {
		j.setBrokerName(bn)
	} else if bn := extractMBeanProperty(brokerKey, "brokerName"); bn != "" && j.getBrokerName() == "" {
		j.setBrokerName(bn)
	}

	status := domain.BrokerStatus{
		Started:                   true,
		HAPolicy:                  "",
		Backup:                    parseValBool(v["Slave"]),
		ConnectionCount:           parseValInt64(v["CurrentConnectionsCount"]),
		GlobalMaxSizeBytes:        parseValInt64(v["MemoryLimit"]),
		AddressMemoryUsagePercent: int(parseValInt64(v["MemoryPercentUsage"])),
		DiskStoreUsagePercent:     parseValFloat64(v["StorePercentUsage"]),
	}
	if ver, ok := v["BrokerVersion"].(string); ok {
		status.Version = ver
	}
	if uptime, ok := v["Uptime"].(string); ok {
		status.Uptime = uptime
	}

	return status, nil
}

// GetAcceptors queries Classic ActiveMQ client transport connector MBeans.
func (j *JolokiaClient) GetAcceptors() ([]domain.Acceptor, error) {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return nil, err
	}

	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,connector=clientConnectors,connectorName=*", classicJMXValue(bn)),
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		if isClassicMBeanNotFound(err) {
			return []domain.Acceptor{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, fmt.Errorf("failed to parse Classic acceptors: %w", err)
	}

	acceptors := make([]domain.Acceptor, 0, len(result.Value))
	for mbeanKey, props := range result.Value {
		name := extractMBeanProperty(mbeanKey, "connectorName")
		if name == "" {
			if v, ok := props["Name"].(string); ok {
				name = v
			}
		}
		if name == "" {
			continue
		}

		started := true
		if v, ok := props["Started"]; ok {
			started = parseValBool(v)
		} else if v, ok := props["StatisticsEnabled"]; ok {
			started = parseValBool(v)
		}

		acc := domain.Acceptor{
			Name:       name,
			Started:    started,
			Parameters: make(map[string]string),
		}

		if connectURI, ok := props["ConnectUri"].(string); ok && connectURI != "" {
			acc.Parameters["connectUri"] = connectURI
			if u, parseErr := url.Parse(connectURI); parseErr == nil {
				acc.Scheme = u.Scheme
				acc.Host = u.Hostname()
				acc.Port = u.Port()
				for qk, qv := range u.Query() {
					if len(qv) > 0 {
						acc.Parameters[qk] = qv[0]
					}
				}
			}
		}

		acceptors = append(acceptors, acc)
	}

	sort.Slice(acceptors, func(i, k int) bool {
		li, lk := strings.ToLower(acceptors[i].Name), strings.ToLower(acceptors[k].Name)
		if li != lk {
			return li < lk
		}
		return acceptors[i].Name < acceptors[k].Name
	})

	return acceptors, nil
}

func (j *JolokiaClient) BrokerType() string {
	return "classic"
}

func (j *JolokiaClient) GetBrokerInfo() (string, error) {
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq:type=Broker,brokerName=*",
		Attribute: "BrokerVersion",
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return "", err
	}

	var result struct {
		Value map[string]struct {
			BrokerVersion string `json:"BrokerVersion"`
		} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err == nil && len(result.Value) > 0 {
		keys := make([]string, 0, len(result.Value))
		for k := range result.Value {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if j.getBrokerName() == "" {
				if bn := extractMBeanProperty(k, "brokerName"); bn != "" {
					j.setBrokerName(bn)
				}
			}
			if v := result.Value[k]; v.BrokerVersion != "" {
				return fmt.Sprintf("Apache ActiveMQ %s", v.BrokerVersion), nil
			}
		}
	}

	var resultStr struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &resultStr); err == nil && resultStr.Value != "" {
		return fmt.Sprintf("Apache ActiveMQ %s", resultStr.Value), nil
	}

	return "", fmt.Errorf("could not determine ActiveMQ Classic broker info")
}

func (j *JolokiaClient) GetConnections() ([]domain.Connection, error) {
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq:type=Broker,connectionName=*,*",
		Attribute: "RemoteAddress,Active,Slow",
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		if isClassicMBeanNotFound(err) {
			return []domain.Connection{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]struct {
			RemoteAddress string `json:"RemoteAddress"`
			Active        bool   `json:"Active"`
			Slow          bool   `json:"Slow"`
		} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	var connections []domain.Connection
	for k, v := range result.Value {
		name := extractMBeanProperty(k, "connectionName")
		if name != "" {
			connections = append(connections, domain.Connection{
				Name:          name,
				RemoteAddress: strings.TrimPrefix(v.RemoteAddress, "tcp://"),
				Active:        v.Active,
				ActiveSet:     true,
				Slow:          v.Slow,
				SlowSet:       true,
			})
		}
	}

	sort.Slice(connections, func(i, j int) bool {
		return connections[i].Name < connections[j].Name
	})

	return connections, nil
}

func (j *JolokiaClient) GetQueues() ([]domain.Queue, error) {
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq:type=Broker,brokerName=*,destinationType=Queue,destinationName=*",
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		if isClassicMBeanNotFound(err) {
			return []domain.Queue{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]struct {
			QueueSize            int64  `json:"QueueSize"`
			ConsumerCount        int64  `json:"ConsumerCount"`
			EnqueueCount         int64  `json:"EnqueueCount"`
			DequeueCount         int64  `json:"DequeueCount"`
			DispatchCount        int64  `json:"DispatchCount"`
			InFlightCount        int64  `json:"InFlightCount"`
			ExpiredCount         int64  `json:"ExpiredCount"`
			MemoryPercentUsage   int    `json:"MemoryPercentUsage"`
			MemoryUsageByteCount int64  `json:"MemoryUsageByteCount"`
			MemoryLimit          int64  `json:"MemoryLimit"`
			StoreMessageSize     int64  `json:"StoreMessageSize"`
			Paused               bool   `json:"Paused"`
			Name                 string `json:"Name"`
		} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	var queues []domain.Queue
	for k, v := range result.Value {
		name := v.Name
		if name == "" {
			name = extractMBeanProperty(k, "destinationName")
		}

		if name != "" {
			if j.getBrokerName() == "" {
				if bn := extractMBeanProperty(k, "brokerName"); bn != "" {
					j.setBrokerName(bn)
				}
			}

			queues = append(queues, domain.Queue{
				Name:               name,
				Pending:            v.QueueSize,
				Consumers:          v.ConsumerCount,
				Enqueued:           v.EnqueueCount,
				Dequeued:           v.DequeueCount,
				DispatchCount:      v.DispatchCount,
				InFlightCount:      v.InFlightCount,
				ExpiredCount:       v.ExpiredCount,
				MemoryPercentUsage: v.MemoryPercentUsage,
				MemoryUsageBytes:   v.MemoryUsageByteCount,
				MemoryLimit:        v.MemoryLimit,
				StoreMessageSize:   v.StoreMessageSize,
				Paused:             v.Paused,
			})
		}
	}

	sort.Slice(queues, func(i, j int) bool {
		if queues[i].Name == "ActiveMQ.DLQ" {
			return true
		}
		if queues[j].Name == "ActiveMQ.DLQ" {
			return false
		}
		return queues[i].Name < queues[j].Name
	})

	return queues, nil
}

func (j *JolokiaClient) GetTopics() ([]domain.Topic, error) {
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq:type=Broker,brokerName=*,destinationType=Topic,destinationName=*",
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		if isClassicMBeanNotFound(err) {
			return []domain.Topic{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]struct {
			EnqueueCount         int64  `json:"EnqueueCount"`
			DequeueCount         int64  `json:"DequeueCount"`
			ConsumerCount        int64  `json:"ConsumerCount"`
			MemoryPercentUsage   int    `json:"MemoryPercentUsage"`
			MemoryUsageByteCount int64  `json:"MemoryUsageByteCount"`
			MemoryLimit          int64  `json:"MemoryLimit"`
			StoreMessageSize     int64  `json:"StoreMessageSize"`
			Name                 string `json:"Name"`
		} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	var topics []domain.Topic
	for k, v := range result.Value {
		name := v.Name
		if name == "" {
			name = extractMBeanProperty(k, "destinationName")
		}

		if name != "" {
			topics = append(topics, domain.Topic{
				Name:               name,
				EnqueueCount:       v.EnqueueCount,
				DequeueCount:       v.DequeueCount,
				ConsumerCount:      v.ConsumerCount,
				MemoryPercentUsage: v.MemoryPercentUsage,
				MemoryUsageBytes:   v.MemoryUsageByteCount,
				MemoryLimit:        v.MemoryLimit,
				StoreMessageSize:   v.StoreMessageSize,
			})
		}
	}

	sort.Slice(topics, func(i, k int) bool {
		return topics[i].Name < topics[k].Name
	})

	return topics, nil
}

func parseClassicSubscriptionAttr(id string, props map[string]interface{}) (domain.Consumer, string) {
	c := domain.Consumer{
		ConsumerID: id,
	}
	if v, ok := props["ClientId"].(string); ok {
		c.ClientID = v
	}
	if v, ok := props["ConnectionId"].(string); ok {
		c.ConnectionID = v
	}

	c.DestinationName = extractMBeanProperty(id, "destinationName")
	destType := extractMBeanProperty(id, "destinationType")
	if destType == "Topic" && c.DestinationName != "" && !strings.HasPrefix(c.DestinationName, "topic://") {
		c.DestinationName = "topic://" + c.DestinationName
	}

	connObjName := ""
	if conn, ok := props["Connection"].(map[string]interface{}); ok {
		if objName, ok := conn["objectName"].(string); ok && objName != "" {
			connObjName = objName
		}
	}

	if v, ok := props["EnqueueCounter"].(float64); ok {
		c.Enqueues = int64(v)
	}
	if v, ok := props["DequeueCounter"].(float64); ok {
		c.Dequeues = int64(v)
	}
	if v, ok := props["PrefetchSize"].(float64); ok {
		c.PrefetchSize = int(v)
	}
	if v, ok := props["Exclusive"].(bool); ok {
		c.Exclusive = v
	}
	if v, ok := props["Retroactive"].(bool); ok {
		c.Retroactive = v
	}
	if v, ok := props["DispatchedQueueSize"].(float64); ok {
		c.DispatchedQueueSize = int64(v)
	}
	if v, ok := props["PendingQueueSize"].(float64); ok {
		c.PendingQueueSize = int64(v)
	}
	if v, ok := props["Selector"].(string); ok {
		c.Filter = v
	}
	c.PID, c.Uptime = parseClientIDMetrics(c.ClientID, c.ConnectionID, true)

	return c, connObjName
}

func (j *JolokiaClient) populateClassicConsumerRemoteAddrs(consumers []domain.Consumer, consumerIndices []int, batchReqs []JolokiaRequest) {
	if len(batchReqs) == 0 || j.tlsErr != nil {
		return
	}
	b, mErr := json.Marshal(batchReqs)
	if mErr != nil {
		return
	}
	req, rErr := http.NewRequest(http.MethodPost, j.url, bytes.NewReader(b))
	if rErr != nil {
		return
	}
	j.setCommonHeaders(req)
	// #nosec G704 -- URL sourced from config file, not user input
	resp, err := j.client.Do(req)
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return
	}
	body, err := readBoundedBody(resp.Body, j.maxResponseBytes)
	if err != nil {
		return
	}
	var batchResults []struct {
		Status int    `json:"status"`
		Value  string `json:"value"`
	}
	if err := json.Unmarshal(body, &batchResults); err != nil || len(batchResults) != len(consumerIndices) {
		return
	}
	for i, res := range batchResults {
		if (res.Status == 0 || res.Status == http.StatusOK) && res.Value != "" {
			idx := consumerIndices[i]
			if idx < len(consumers) {
				consumers[idx].RemoteAddress = strings.TrimPrefix(res.Value, "tcp://")
			}
		}
	}
}

func (j *JolokiaClient) GetAllConsumers() ([]domain.Consumer, error) {
	patterns := []string{
		"org.apache.activemq:type=Broker,brokerName=*,destinationType=Queue,destinationName=*,endpoint=Consumer,clientId=*,consumerId=*",
		"org.apache.activemq:type=Broker,brokerName=*,destinationType=Topic,destinationName=*,endpoint=Consumer,clientId=*,consumerId=*",
	}

	mergedValues := make(map[string]map[string]interface{})
	for _, pattern := range patterns {
		reqData := JolokiaRequest{
			Type:  "read",
			Mbean: pattern,
		}
		respBytes, err := j.doRequest(reqData)
		if err != nil {
			if isClassicMBeanNotFound(err) {
				continue
			}
			return nil, err
		}
		var result struct {
			Value map[string]map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err != nil {
			return nil, fmt.Errorf("failed to parse Classic consumers: %w", err)
		}
		for k, v := range result.Value {
			mergedValues[k] = v
		}
	}

	if len(mergedValues) == 0 {
		return []domain.Consumer{}, nil
	}

	var consumers []domain.Consumer
	var consumerIndices []int
	var batchReqs []JolokiaRequest

	ids := make([]string, 0, len(mergedValues))
	for id := range mergedValues {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	for _, id := range ids {
		c, connObjName := parseClassicSubscriptionAttr(id, mergedValues[id])
		if connObjName != "" {
			consumerIndices = append(consumerIndices, len(consumers))
			batchReqs = append(batchReqs, JolokiaRequest{
				Type:      "read",
				Mbean:     connObjName,
				Attribute: "RemoteAddress",
			})
		}
		consumers = append(consumers, c)
	}

	j.populateClassicConsumerRemoteAddrs(consumers, consumerIndices, batchReqs)

	sort.Slice(consumers, func(i, k int) bool {
		if consumers[i].DestinationName != consumers[k].DestinationName {
			return consumers[i].DestinationName < consumers[k].DestinationName
		}
		return consumers[i].ConsumerID < consumers[k].ConsumerID
	})

	return consumers, nil
}

func (j *JolokiaClient) readClassicQueueAttrs(bn, name string) (*domain.QueueDetail, error) {
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(name))
	respBytes, err := j.doRequest(JolokiaRequest{
		Type:  "read",
		Mbean: mbean,
	})
	if err != nil {
		return nil, err
	}

	var result struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	qd := &domain.QueueDetail{
		Name: name,
	}
	if v, ok := result.Value["QueueSize"].(float64); ok {
		qd.QueueSize = int64(v)
	}
	if v, ok := result.Value["ConsumerCount"].(float64); ok {
		qd.ConsumerCount = int64(v)
	}
	if v, ok := result.Value["EnqueueCount"].(float64); ok {
		qd.EnqueueCount = int64(v)
	}
	if v, ok := result.Value["DequeueCount"].(float64); ok {
		qd.DequeueCount = int64(v)
	}
	if v, ok := result.Value["InFlightCount"].(float64); ok {
		qd.InFlightCount = int64(v)
	}
	if v, ok := result.Value["ExpiredCount"].(float64); ok {
		qd.ExpiredCount = int64(v)
	}
	if v, ok := result.Value["DispatchCount"].(float64); ok {
		qd.DispatchCount = int64(v)
	}
	if v, ok := result.Value["ProducerCount"].(float64); ok {
		qd.ProducerCount = int64(v)
	}
	if v, ok := result.Value["MemoryUsageByteCount"].(float64); ok {
		qd.MemoryUsageBytes = int64(v)
	}
	if v, ok := result.Value["MemoryPercentUsage"].(float64); ok {
		qd.MemoryPercentUsage = int(v)
	}
	if v, ok := result.Value["StoreMessageSize"].(float64); ok {
		qd.StoreMessageSize = int64(v)
	}
	if v, ok := result.Value["AverageBlockedTime"].(float64); ok {
		qd.AverageBlockedTime = v
	}
	if v, ok := result.Value["Paused"]; ok {
		qd.Paused = parseValBool(v)
	}
	return qd, nil
}

func (j *JolokiaClient) readClassicQueueSubscribers(bn, name string, qd *domain.QueueDetail) error {
	consumerPattern := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,endpoint=Consumer,destinationType=Queue,destinationName=%s,consumerId=*,*", classicJMXValue(bn), classicJMXValue(name))
	consRespBytes, err := j.doRequest(JolokiaRequest{
		Type:  "read",
		Mbean: consumerPattern,
	})
	if err != nil {
		if isClassicMBeanNotFound(err) {
			return nil
		}
		return err
	}

	var consResult struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(consRespBytes, &consResult); err != nil {
		return fmt.Errorf("failed to parse Classic queue consumers: %w", err)
	}

	var consumerIndices []int
	var batchReqs []JolokiaRequest

	ids := make([]string, 0, len(consResult.Value))
	for id := range consResult.Value {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	for _, id := range ids {
		c, connObjName := parseClassicSubscriptionAttr(id, consResult.Value[id])
		c.DestinationName = name
		if connObjName != "" {
			consumerIndices = append(consumerIndices, len(qd.Consumers))
			batchReqs = append(batchReqs, JolokiaRequest{
				Type:      "read",
				Mbean:     connObjName,
				Attribute: "RemoteAddress",
			})
		}
		qd.Consumers = append(qd.Consumers, c)
	}

	j.populateClassicConsumerRemoteAddrs(qd.Consumers, consumerIndices, batchReqs)
	return nil
}

func (j *JolokiaClient) readClassicQueueProducers(name string, qd *domain.QueueDetail) error {
	allProds, err := j.GetAllProducers()
	if err != nil {
		return err
	}
	for _, p := range allProds {
		if p.DestinationName == name && (p.DestinationType == "Queue" || p.DestinationType == "") {
			qd.Producers = append(qd.Producers, p)
		}
	}
	if qd.ProducerCount == 0 && len(qd.Producers) > 0 {
		qd.ProducerCount = int64(len(qd.Producers))
	}
	return nil
}

func (j *JolokiaClient) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return nil, err
	}

	qd, err := j.readClassicQueueAttrs(bn, name)
	if err != nil {
		return nil, err
	}

	if err := j.readClassicQueueSubscribers(bn, name, qd); err != nil {
		return nil, err
	}

	if err := j.readClassicQueueProducers(name, qd); err != nil {
		return nil, err
	}

	return qd, nil
}

func formatDuration(d time.Duration) string {
	d = d.Round(time.Minute)
	h := d / time.Hour
	d -= h * time.Hour
	m := d / time.Minute

	if h > 0 {
		return fmt.Sprintf("%dh %dm", h, m)
	}
	return fmt.Sprintf("%dm", m)
}

func parseClassicProducerMBean(id string, props map[string]interface{}) domain.Producer {
	p := domain.Producer{
		ProducerID: id,
	}
	if v, ok := props["ProducerId"].(string); ok && v != "" {
		p.ProducerID = v
	} else if pid := extractMBeanProperty(id, "producerId"); pid != "" {
		p.ProducerID = pid
	}
	if v, ok := props["ClientId"].(string); ok {
		p.ClientID = v
	}
	if v, ok := props["ConnectionId"].(string); ok {
		p.ConnectionID = v
	}
	if v, ok := props["DestinationName"].(string); ok && v != "NOTSET" {
		p.DestinationName = v
	}
	if v, ok := props["DestinationType"].(string); ok && v != "" {
		p.DestinationType = v
	} else if isQ, ok := props["DestinationQueue"].(bool); ok && isQ {
		p.DestinationType = "Queue"
	} else if isT, ok := props["DestinationTopic"].(bool); ok && isT {
		p.DestinationType = "Topic"
	}
	if v, ok := props["SentCount"].(float64); ok {
		p.SentCount = int64(v)
	}
	if v, ok := props["TotalTimeBlocked"].(float64); ok {
		p.BlockedTime = int64(v)
	} else if v, ok := props["BlockedTime"].(float64); ok {
		p.BlockedTime = int64(v)
	}
	if v, ok := props["UserName"].(string); ok {
		p.User = v
	} else if v, ok := props["User"].(string); ok {
		p.User = v
	}
	if p.DestinationName == "" {
		if dn := extractMBeanProperty(id, "destinationName"); dn != "" && dn != "NOTSET" {
			p.DestinationName = dn
		}
	}
	if p.DestinationType == "" {
		p.DestinationType = extractMBeanProperty(id, "destinationType")
	}
	return p
}

func (j *JolokiaClient) fetchClassicClientRemoteAddrs(bn string) map[string]string {
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,connector=clientConnectors,connectorName=*,connectionViewType=clientId,connectionName=*", classicJMXValue(bn)),
		Attribute: "ClientId,RemoteAddress",
	}
	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return nil
	}
	var result struct {
		Value map[string]struct {
			ClientID      string `json:"ClientId"`
			RemoteAddress string `json:"RemoteAddress"`
		} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil
	}
	addrMap := make(map[string]string, len(result.Value))
	for _, v := range result.Value {
		if v.ClientID != "" && v.RemoteAddress != "" {
			addrMap[v.ClientID] = strings.TrimPrefix(v.RemoteAddress, "tcp://")
		}
	}
	return addrMap
}

func (j *JolokiaClient) GetAllProducers() ([]domain.Producer, error) {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return nil, err
	}

	patterns := []string{
		fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,endpoint=Producer,*", classicJMXValue(bn)),
		fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,endpoint=dynamicProducer,*", classicJMXValue(bn)),
	}

	mergedValues := make(map[string]map[string]interface{})
	for _, pattern := range patterns {
		respBytes, reqErr := j.doRequest(JolokiaRequest{
			Type:  "read",
			Mbean: pattern,
		})
		if reqErr != nil {
			if isClassicMBeanNotFound(reqErr) {
				continue
			}
			return nil, reqErr
		}
		var result struct {
			Value map[string]map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err != nil {
			return nil, fmt.Errorf("failed to parse Classic producers: %w", err)
		}
		for id, props := range result.Value {
			mergedValues[id] = props
		}
	}

	if len(mergedValues) == 0 {
		return []domain.Producer{}, nil
	}

	addrMap := j.fetchClassicClientRemoteAddrs(bn)
	producers := make([]domain.Producer, 0, len(mergedValues))
	for id, props := range mergedValues {
		p := parseClassicProducerMBean(id, props)
		if addrMap != nil {
			if addr, ok := addrMap[p.ClientID]; ok {
				p.RemoteAddress = addr
			} else if addr, ok := addrMap[p.ConnectionID]; ok {
				p.RemoteAddress = addr
			}
		}
		producers = append(producers, p)
	}

	sort.Slice(producers, func(i, k int) bool {
		if producers[i].DestinationName == producers[k].DestinationName {
			return producers[i].ProducerID < producers[k].ProducerID
		}
		return producers[i].DestinationName < producers[k].DestinationName
	})

	return producers, nil
}

func (j *JolokiaClient) GetTopicDetail(name string) (*domain.TopicDetail, error) {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return nil, err
	}

	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Topic,destinationName=%s", classicJMXValue(bn), classicJMXValue(name))
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: mbean,
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return nil, err
	}

	var result struct {
		Value map[string]interface{} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	td := &domain.TopicDetail{
		Name: name,
	}
	if v, ok := result.Value["ConsumerCount"].(float64); ok {
		td.ConsumerCount = int64(v)
	}
	if v, ok := result.Value["EnqueueCount"].(float64); ok {
		td.EnqueueCount = int64(v)
	}
	if v, ok := result.Value["DequeueCount"].(float64); ok {
		td.DequeueCount = int64(v)
	}
	if v, ok := result.Value["MemoryUsageByteCount"].(float64); ok {
		td.MemoryUsageBytes = int64(v)
	}
	if v, ok := result.Value["MemoryPercentUsage"].(float64); ok {
		td.MemoryPercentUsage = int(v)
	}
	if v, ok := result.Value["StoreMessageSize"].(float64); ok {
		td.StoreMessageSize = int64(v)
	}

	// Fetch Subscribers for this Topic
	subPattern := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,endpoint=Consumer,destinationType=Topic,destinationName=%s,consumerId=*,*", classicJMXValue(bn), classicJMXValue(name))
	subReq := JolokiaRequest{
		Type:  "read",
		Mbean: subPattern,
	}
	subRespBytes, err := j.doRequest(subReq)
	if err != nil && !isClassicMBeanNotFound(err) {
		return nil, err
	}
	if err == nil {
		var subResult struct {
			Value map[string]map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(subRespBytes, &subResult); err != nil {
			return nil, fmt.Errorf("failed to parse Classic topic subscribers: %w", err)
		}
		ids := make([]string, 0, len(subResult.Value))
		for id := range subResult.Value {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			props := subResult.Value[id]
			c := domain.Consumer{
				ConsumerID:      id,
				DestinationName: name,
			}
			if v, ok := props["ClientId"].(string); ok {
				c.ClientID = v
			}
			if v, ok := props["ConnectionId"].(string); ok {
				c.ConnectionID = v
			}
			if v, ok := props["EnqueueCounter"].(float64); ok {
				c.Enqueues = int64(v)
			}
			if v, ok := props["DequeueCounter"].(float64); ok {
				c.Dequeues = int64(v)
			}
			if v, ok := props["Selector"].(string); ok {
				c.Filter = v
			}
			c.PID, c.Uptime = parseClientIDMetrics(c.ClientID, c.ConnectionID, true)
			td.Subscribers = append(td.Subscribers, c)
		}
	}

	// Fetch Producers for this Topic
	allProds, err := j.GetAllProducers()
	if err != nil {
		return nil, err
	}
	for _, p := range allProds {
		if p.DestinationName == name && (p.DestinationType == "Topic" || p.DestinationType == "") {
			td.Producers = append(td.Producers, p)
		}
	}

	return td, nil
}
