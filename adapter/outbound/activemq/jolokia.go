package activemq

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

var (
	pidRegex       = regexp.MustCompile(`(?:^|[^0-9])([0-9]{4,8})(?:$|[^0-9])`)
	timestampRegex = regexp.MustCompile(`(?:^|[^0-9])([0-9]{10,14})(?:$|[^0-9])`)
)

type JolokiaClient struct {
	url          string
	username     string
	password     string
	brokerNameMu sync.RWMutex
	brokerName   string
	client       *http.Client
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

func NewJolokiaClient(cfg config.ActiveMQConfig) *JolokiaClient {
	url := cfg.JolokiaURL
	if url == "" {
		host := cfg.Host
		if host == "" {
			host = "127.0.0.1"
		}
		webPort := cfg.WebPort
		if webPort == "" {
			webPort = "8161"
		}
		url = fmt.Sprintf("http://%s:%s/api/jolokia", host, webPort)
	}

	maxDepth := cfg.Jmx.MaxDepth
	if maxDepth <= 0 {
		maxDepth = 10
	}
	maxCollectionSize := cfg.Jmx.MaxCollectionSize
	if maxCollectionSize <= 0 {
		maxCollectionSize = 10000
	}

	if !strings.Contains(url, "?") {
		url += fmt.Sprintf("?maxDepth=%d&maxCollectionSize=%d&maxObjects=%d", maxDepth, maxCollectionSize, maxCollectionSize)
	}

	timeout := cfg.Timeouts.Jolokia
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	return &JolokiaClient{
		url:        url,
		username:   cfg.Username,
		password:   cfg.Password,
		brokerName: "localhost", // default fallback
		client: &http.Client{
			Timeout: timeout,
		},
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

func (j *JolokiaClient) doRequest(reqData JolokiaRequest) ([]byte, error) {
	b, err := json.Marshal(reqData)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequest(http.MethodPost, j.url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	// Set Origin header to satisfy Jolokia CORS policies (allow localhost / 127.0.0.1)
	origin := "http://localhost:8161"
	if parts := strings.Split(j.url, "/"); len(parts) >= 3 {
		hostPort := parts[2]
		scheme := parts[0]
		if strings.HasPrefix(scheme, "http") {
			if strings.HasPrefix(hostPort, "127.0.0.1") {
				port := ""
				if hp := strings.Split(hostPort, ":"); len(hp) > 1 {
					port = ":" + hp[1]
				}
				origin = fmt.Sprintf("%s//localhost%s", scheme, port)
			} else {
				origin = fmt.Sprintf("%s//%s", scheme, hostPort)
			}
		}
	}
	req.Header.Set("Origin", origin)

	if j.username != "" && j.password != "" {
		req.SetBasicAuth(j.username, j.password)
	}

	// #nosec G704 -- internal http client
	resp, err := j.client.Do(req) // #nosec G704 -- URL sourced from config file, not user input
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	// Check inner Jolokia JSON status
	var baseResp struct {
		Status int    `json:"status"`
		Error  string `json:"error"`
	}
	if err := json.Unmarshal(respBytes, &baseResp); err == nil {
		// Valid JSON parsed
		if baseResp.Status != 200 && baseResp.Status != 0 {
			return nil, fmt.Errorf("jolokia error (status %d): %s", baseResp.Status, baseResp.Error)
		}
	} else {
		// Not a valid JSON or parsing failed.
		// If it looks like HTML, it might be an unauthorized page or error page from the server.
		trimmed := strings.TrimSpace(string(respBytes))
		if strings.HasPrefix(trimmed, "<") {
			if resp.StatusCode == http.StatusUnauthorized {
				return nil, fmt.Errorf("jolokia authentication failed (401): check username/password")
			}
			if resp.StatusCode == http.StatusForbidden {
				return nil, fmt.Errorf("jolokia access forbidden (403): check origins/permissions")
			}
			return nil, fmt.Errorf("jolokia returned HTML instead of JSON (status %d): check URL and credentials", resp.StatusCode)
		}
	}

	return respBytes, nil
}

func (j *JolokiaClient) GetBrokerStats() (domain.BrokerStats, error) {
	var stats domain.BrokerStats

	// 1. Get Broker Stats
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq:type=Broker,brokerName=*",
		Attribute: "MemoryPercentUsage,StorePercentUsage,StoreLimit,TempPercentUsage,TotalEnqueueCount,TotalDequeueCount,TotalProducerCount,TotalConsumerCount,Uptime",
	}

	respBytes, err := j.doRequest(reqData)
	if err == nil {
		var result struct {
			Value map[string]struct {
				MemoryPercentUsage int    `json:"MemoryPercentUsage"`
				StorePercentUsage  int    `json:"StorePercentUsage"`
				TempPercentUsage   int    `json:"TempPercentUsage"`
				StoreLimit         int64  `json:"StoreLimit"`
				TotalEnqueueCount  int64  `json:"TotalEnqueueCount"`
				TotalDequeueCount  int64  `json:"TotalDequeueCount"`
				TotalProducerCount int64  `json:"TotalProducerCount"`
				TotalConsumerCount int64  `json:"TotalConsumerCount"`
				Uptime             string `json:"Uptime"`
			} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err == nil {
			for _, v := range result.Value {
				stats.MemoryPercentUsage = v.MemoryPercentUsage
				stats.StorePercentUsage = v.StorePercentUsage
				stats.TempPercentUsage = v.TempPercentUsage
				stats.StoreLimit = v.StoreLimit
				stats.TotalEnqueueCount = v.TotalEnqueueCount
				stats.TotalDequeueCount = v.TotalDequeueCount
				stats.TotalProducerCount = v.TotalProducerCount
				stats.TotalConsumerCount = v.TotalConsumerCount
				stats.Uptime = v.Uptime
				break // only one broker usually
			}
		}
	}

	// 2. Get CPU Load
	osReq := JolokiaRequest{
		Type:      "read",
		Mbean:     "java.lang:type=OperatingSystem",
		Attribute: "ProcessCpuLoad,SystemCpuLoad",
	}
	osBytes, err := j.doRequest(osReq)
	if err == nil {
		var result struct {
			Value struct {
				ProcessCpuLoad float64 `json:"ProcessCpuLoad"`
				SystemCpuLoad  float64 `json:"SystemCpuLoad"`
			} `json:"value"`
		}
		if err := json.Unmarshal(osBytes, &result); err == nil {
			cpu := result.Value.ProcessCpuLoad
			if cpu < 0 {
				cpu = result.Value.SystemCpuLoad
			}
			if cpu > 0 {
				stats.CPUUsage = cpu * 100.0 // Convert to percentage
			}
		}
	}

	return stats, nil
}

// GetBrokerStatus returns a summary broker status derived from Classic ActiveMQ stats and info.
func (j *JolokiaClient) GetBrokerStatus() (domain.BrokerStatus, error) {
	stats, err := j.GetBrokerStats()
	if err != nil {
		return domain.BrokerStatus{}, err
	}

	version := ""
	if info, infoErr := j.GetBrokerInfo(); infoErr == nil {
		version = info
	}

	return domain.BrokerStatus{
		Version:                   version,
		Uptime:                    stats.Uptime,
		Started:                   true,
		HAPolicy:                  "-",
		AddressMemoryUsagePercent: stats.MemoryPercentUsage,
		DiskStoreUsagePercent:     float64(stats.StorePercentUsage),
	}, nil
}

// GetAcceptors returns an empty slice for Classic ActiveMQ brokers.
func (j *JolokiaClient) GetAcceptors() ([]domain.Acceptor, error) {
	return []domain.Acceptor{}, nil
}

func (j *JolokiaClient) GetJVMStats() (domain.JVMStats, error) {
	var stats domain.JVMStats

	// Batch request for Memory and Threading
	batchReq := []JolokiaRequest{
		{
			Type:  "read",
			Mbean: "java.lang:type=Memory",
		},
		{
			Type:  "read",
			Mbean: "java.lang:type=Threading",
		},
		{
			Type:  "read",
			Mbean: "java.lang:type=OperatingSystem",
		},
	}

	b, err := json.Marshal(batchReq)
	if err != nil {
		return stats, err
	}
	req, err := http.NewRequest(http.MethodPost, j.url, bytes.NewReader(b))
	if err != nil {
		return stats, err
	}
	req.Header.Set("Content-Type", "application/json")
	if parts := strings.Split(j.url, "/api/jolokia"); len(parts) > 0 {
		req.Header.Set("Origin", parts[0])
	}
	req.SetBasicAuth(j.username, j.password)

	// #nosec G704 -- internal http client
	resp, err := j.client.Do(req)
	if err != nil {
		return stats, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return stats, fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return stats, err
	}

	var results []struct {
		Request struct {
			Mbean string `json:"mbean"`
		} `json:"request"`
		Value map[string]interface{} `json:"value"`
	}

	if err := json.Unmarshal(body, &results); err != nil {
		return stats, err
	}

	for _, r := range results {
		switch r.Request.Mbean {
		case "java.lang:type=Memory":
			if heap, ok := r.Value["HeapMemoryUsage"].(map[string]interface{}); ok {
				if used, ok := heap["used"].(float64); ok {
					stats.HeapMemoryUsed = int64(used)
				}
				if max, ok := heap["max"].(float64); ok {
					stats.HeapMemoryMax = int64(max)
				}
			}
			if nonHeap, ok := r.Value["NonHeapMemoryUsage"].(map[string]interface{}); ok {
				if used, ok := nonHeap["used"].(float64); ok {
					stats.NonHeapMemoryUsed = int64(used)
				}
			}
		case "java.lang:type=Threading":
			if count, ok := r.Value["ThreadCount"].(float64); ok {
				stats.ThreadCount = int(count)
			}
			if peak, ok := r.Value["PeakThreadCount"].(float64); ok {
				stats.PeakThreadCount = int(peak)
			}
		case "java.lang:type=OperatingSystem":
			if openFD, ok := r.Value["OpenFileDescriptorCount"]; ok {
				val := parseValInt64(openFD)
				if val > 0 {
					stats.OpenFileDescriptorCount = val
				}
			}
			if maxFD, ok := r.Value["MaxFileDescriptorCount"]; ok {
				val := parseValInt64(maxFD)
				if val > 0 {
					stats.MaxFileDescriptorCount = val
				}
			}
		}
	}

	return stats, nil
}

func (j *JolokiaClient) BrokerType() string {
	return "classic"
}

func (j *JolokiaClient) GetBrokerInfo() (string, error) {
	// Try Classic first
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq:type=Broker,brokerName=*",
		Attribute: "BrokerVersion",
	}

	respBytes, err := j.doRequest(reqData)
	if err == nil {
		var result struct {
			Value map[string]struct {
				BrokerVersion string `json:"BrokerVersion"`
			} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err == nil && len(result.Value) > 0 {
			for _, v := range result.Value {
				if v.BrokerVersion != "" {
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
	}

	// Try Artemis
	artemisReq := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq.artemis:broker=*",
		Attribute: "Version",
	}

	respBytes, err = j.doRequest(artemisReq)
	if err == nil {
		var result struct {
			Value map[string]struct {
				Version string `json:"Version"`
			} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err == nil && len(result.Value) > 0 {
			for _, v := range result.Value {
				if v.Version != "" {
					return fmt.Sprintf("Apache Artemis %s", v.Version), nil
				}
			}
		}
		var resultStr struct {
			Value string `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &resultStr); err == nil && resultStr.Value != "" {
			return fmt.Sprintf("Apache Artemis %s", resultStr.Value), nil
		}
	}

	return "", fmt.Errorf("could not determine broker info")
}

func (j *JolokiaClient) GetConnections() ([]domain.Connection, error) {
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq:type=Broker,connectionName=*,*",
		Attribute: "RemoteAddress,Active,Slow",
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		if strings.Contains(err.Error(), "status 404") && strings.Contains(err.Error(), "No MBean") {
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
		// Extract connection name from mbean string
		// org.apache.activemq:brokerName=localhost,connectionName=ID_S822-38295-...,connector=clientConnectors,connectorName=openwire,type=Broker
		name := ""
		parts := strings.Split(k, ",")
		for _, p := range parts {
			if strings.HasPrefix(p, "connectionName=") {
				name = strings.TrimPrefix(p, "connectionName=")
				break
			}
		}

		if name != "" {
			connections = append(connections, domain.Connection{
				Name:          name,
				RemoteAddress: strings.TrimPrefix(v.RemoteAddress, "tcp://"),
				Active:        v.Active,
				Slow:          v.Slow,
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
		if strings.Contains(err.Error(), "status 404") && strings.Contains(err.Error(), "No MBean") {
			return []domain.Queue{}, nil
		}
		return nil, err
	}

	// This is a simplified JSON parse. In a real ActiveMQ Jolokia response,
	// it will return a complex map under the "value" property.
	// Structure: { "value": { "org.apache.activemq:brokerName=localhost,destinationName=TEST,destinationType=Queue,type=Broker": { "QueueSize": 0, "ConsumerCount": 0, "EnqueueCount": 0, "DequeueCount": 0 } } }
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
			Name                 string `json:"Name"`
		} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	var queues []domain.Queue
	for k, v := range result.Value {
		// Extract queue name from mbean string or from "Name" attribute if present
		name := v.Name
		if name == "" {
			parts := strings.Split(k, ",")
			for _, p := range parts {
				if strings.HasPrefix(p, "destinationName=") {
					name = strings.TrimPrefix(p, "destinationName=")
					break
				}
			}
		}

		if name != "" {
			// Extract brokerName if not already set or "localhost"
			if j.getBrokerName() == "localhost" || j.getBrokerName() == "" {
				parts := strings.Split(k, ",")
				for _, p := range parts {
					if strings.HasPrefix(p, "brokerName=") {
						j.setBrokerName(strings.TrimPrefix(p, "brokerName="))
						break
					}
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
		if strings.Contains(err.Error(), "status 404") && strings.Contains(err.Error(), "No MBean") {
			return []domain.Topic{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]struct {
			EnqueueCount  int64  `json:"EnqueueCount"`
			DequeueCount  int64  `json:"DequeueCount"`
			ConsumerCount int64  `json:"ConsumerCount"`
			Name          string `json:"Name"`
		} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	var topics []domain.Topic
	for k, v := range result.Value {
		name := v.Name
		if name == "" {
			parts := strings.Split(k, ",")
			for _, p := range parts {
				if strings.HasPrefix(p, "destinationName=") {
					name = strings.TrimPrefix(p, "destinationName=")
					break
				}
			}
		}

		if name != "" {
			topics = append(topics, domain.Topic{
				Name:          name,
				EnqueueCount:  v.EnqueueCount,
				DequeueCount:  v.DequeueCount,
				ConsumerCount: v.ConsumerCount,
			})
		}
	}

	// sort by name
	sort.Slice(topics, func(i, k int) bool {
		return topics[i].Name < topics[k].Name
	})

	return topics, nil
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
		if err == nil {
			var result struct {
				Value map[string]map[string]interface{} `json:"value"`
			}
			if err := json.Unmarshal(respBytes, &result); err == nil && len(result.Value) > 0 {
				for k, v := range result.Value {
					mergedValues[k] = v
				}
			}
		}
	}

	if len(mergedValues) == 0 {
		return []domain.Consumer{}, nil
	}

	var consumers []domain.Consumer
	var batchReqs []JolokiaRequest

	for id, props := range mergedValues {
		c := domain.Consumer{
			ConsumerID: id,
		}
		if v, ok := props["ClientId"].(string); ok {
			c.ClientID = v
		}
		if v, ok := props["ConnectionId"].(string); ok {
			c.ConnectionID = v
		}

		parts := strings.Split(id, ",")
		destType := ""
		for _, p := range parts {
			if strings.HasPrefix(p, "destinationName=") {
				c.DestinationName = strings.TrimPrefix(p, "destinationName=")
			} else if strings.HasPrefix(p, "destinationType=") {
				destType = strings.TrimPrefix(p, "destinationType=")
			}
		}
		if destType == "Topic" && !strings.HasPrefix(c.DestinationName, "topic://") {
			c.DestinationName = "topic://" + c.DestinationName
		}

		if conn, ok := props["Connection"].(map[string]interface{}); ok {
			if objName, ok := conn["objectName"].(string); ok {
				batchReqs = append(batchReqs, JolokiaRequest{
					Type:      "read",
					Mbean:     objName,
					Attribute: "RemoteAddress",
				})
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
		if v, ok := props["DispatchedQueueSize"].(float64); ok {
			c.DispatchedQueueSize = int64(v)
		}
		if v, ok := props["PendingQueueSize"].(float64); ok {
			c.PendingQueueSize = int64(v)
		}

		consumers = append(consumers, c)
	}

	// Fetch RemoteAddresses
	if len(batchReqs) > 0 {
		if b, mErr := json.Marshal(batchReqs); mErr == nil {
			if req, rErr := http.NewRequest(http.MethodPost, j.url, bytes.NewReader(b)); rErr == nil {
				req.Header.Set("Content-Type", "application/json")
				req.SetBasicAuth(j.username, j.password)
				if // #nosec G704 -- internal http client
				resp, err := j.client.Do(req); err == nil {
					defer func() { _ = resp.Body.Close() }()
					if body, err := io.ReadAll(resp.Body); err == nil {
						var batchResults []struct {
							Request struct {
								Mbean string `json:"mbean"`
							} `json:"request"`
							Value string `json:"value"`
						}
						if err := json.Unmarshal(body, &batchResults); err == nil {
							remoteAddrMap := make(map[string]string)
							for _, res := range batchResults {
								remoteAddrMap[res.Request.Mbean] = res.Value
							}
							for i, c := range consumers {
								for _, props := range mergedValues {
									if props["ClientId"] == c.ClientID && props["ConnectionId"] == c.ConnectionID {
										if conn, ok := props["Connection"].(map[string]interface{}); ok {
											if objName, ok := conn["objectName"].(string); ok {
												if addr, exists := remoteAddrMap[objName]; exists {
													consumers[i].RemoteAddress = addr
												}
											}
										}
										break
									}
								}
							}
						}
					}
				}
			}
		}
	}

	for i := range consumers {
		pid, uptime := j.parseConsumerInfo(consumers[i].ClientID, consumers[i].ConnectionID)
		consumers[i].PID = pid
		consumers[i].Uptime = uptime
	}

	return consumers, nil
}

func (j *JolokiaClient) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", j.getBrokerName(), name)

	// 1. Fetch Queue Attributes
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

	// 2. Fetch Consumers for this Queue
	// org.apache.activemq:type=Broker,brokerName=localhost,endpoint=Consumer,destinationType=Queue,destinationName=TEST,consumerId=*
	// Added ,* at the end to match MBeans that have additional properties like clientId
	consumerPattern := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,endpoint=Consumer,destinationType=Queue,destinationName=%s,consumerId=*,*", j.getBrokerName(), name)
	consReq := JolokiaRequest{
		Type:  "read",
		Mbean: consumerPattern,
	}

	consRespBytes, err := j.doRequest(consReq)
	if err != nil {
		// If no consumers found, Jolokia might return error or empty, but we can treat it as empty consumers
		return qd, nil
	}

	var consResult struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(consRespBytes, &consResult); err == nil {
		// Prepare batch requests for RemoteAddresses.
		// Track the mbean->consumerIndex mapping so results can be correctly matched back.
		type batchEntry struct {
			mbean         string
			consumerIndex int
		}
		var batchEntries []batchEntry
		var batchReqs []JolokiaRequest

		for id, props := range consResult.Value {
			c := domain.Consumer{
				ConsumerID: id,
			}
			if v, ok := props["ClientId"].(string); ok {
				c.ClientID = v
			}
			if v, ok := props["ConnectionId"].(string); ok {
				c.ConnectionID = v
			}

			if conn, ok := props["Connection"].(map[string]interface{}); ok {
				if objName, ok := conn["objectName"].(string); ok {
					batchEntries = append(batchEntries, batchEntry{
						mbean:         objName,
						consumerIndex: len(qd.Consumers),
					})
					batchReqs = append(batchReqs, JolokiaRequest{
						Type:      "read",
						Mbean:     objName,
						Attribute: "RemoteAddress",
					})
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

			qd.Consumers = append(qd.Consumers, c)
		}

		// Execute Batch Request for RemoteAddresses
		if len(batchReqs) > 0 {
			if b, err := json.Marshal(batchReqs); err == nil {
				if req, err := http.NewRequest(http.MethodPost, j.url, bytes.NewReader(b)); err == nil {
					req.Header.Set("Content-Type", "application/json")
					if parts := strings.Split(j.url, "/api/jolokia"); len(parts) > 0 {
						req.Header.Set("Origin", parts[0])
					}
					if j.username != "" && j.password != "" {
						req.SetBasicAuth(j.username, j.password)
					}
					// #nosec G704 -- The URL is intentionally provided by the user via CLI config to connect to their own broker.
					resp, err := j.client.Do(req)
					if err == nil {
						var batchResp []struct {
							Value string `json:"value"`
						}
						if body, err := io.ReadAll(resp.Body); err == nil {
							if err := json.Unmarshal(body, &batchResp); err == nil && len(batchResp) == len(batchEntries) {
								// Use the tracked mbean->consumerIndex mapping for correct assignment
								for i, r := range batchResp {
									idx := batchEntries[i].consumerIndex
									if idx < len(qd.Consumers) {
										qd.Consumers[idx].RemoteAddress = strings.TrimPrefix(r.Value, "tcp://")
									}
								}
							}
						}
						_ = resp.Body.Close()
					}
				}
			}
		}

		// PID & Uptime Extraction (Done after all fields are populated)
		for i := range qd.Consumers {
			pid, uptime := j.parseConsumerInfo(qd.Consumers[i].ClientID, qd.Consumers[i].ConnectionID)
			qd.Consumers[i].PID = pid
			qd.Consumers[i].Uptime = uptime
		}
	}

	// 3. Fetch Producers for this Queue
	allProds, _ := j.GetAllProducers()
	for _, p := range allProds {
		if p.DestinationName == name && (p.DestinationType == "Queue" || p.DestinationType == "") {
			qd.Producers = append(qd.Producers, p)
		}
	}

	return qd, nil
}

func (j *JolokiaClient) parseConsumerInfo(clientID, connectionID string) (string, string) {
	// If ClientID or ConnectionID starts with "ID:", it's likely a default ActiveMQ ID.
	// In this case, we should not extract PID from it as it might be a port number.
	isDefaultCID := strings.HasPrefix(clientID, "ID:")
	isDefaultConnID := strings.HasPrefix(connectionID, "ID:")

	// ActiveMQ's ClientID often contains ':' or '_' as separator
	cleanCID := strings.ReplaceAll(clientID, ":", "-")
	cleanCID = strings.ReplaceAll(cleanCID, "_", "-")
	cleanConnID := strings.ReplaceAll(connectionID, ":", "-")
	cleanConnID = strings.ReplaceAll(cleanConnID, "_", "-")

	pid := "-"
	uptime := "-"

	// Try to find PID (4-8 digits)
	if !isDefaultCID {
		if match := pidRegex.FindStringSubmatch(cleanCID); len(match) > 1 {
			pid = match[1]
		}
	}

	if pid == "-" && !isDefaultConnID {
		if match := pidRegex.FindStringSubmatch(cleanConnID); len(match) > 1 {
			pid = match[1]
		}
	}

	// Try to find Timestamp (10-14 digits)
	var ts int64
	foundTS := false
	if match := timestampRegex.FindStringSubmatch(cleanCID); len(match) > 1 {
		if val, err := strconv.ParseInt(match[1], 10, 64); err == nil {
			ts = val
			foundTS = true
		}
	}

	if foundTS {
		var connectedAt time.Time
		strTS := strconv.FormatInt(ts, 10)
		switch len(strTS) {
		case 10: // Unix Seconds
			connectedAt = time.Unix(ts, 0)
		case 13: // Unix Milliseconds
			connectedAt = time.Unix(ts/1000, (ts%1000)*1e6)
		case 14: // YYYYMMDDHHMMSS
			if t, err := time.Parse("20060102150405", strTS); err == nil {
				connectedAt = t
			}
		}

		if !connectedAt.IsZero() {
			duration := time.Since(connectedAt)
			if duration > 0 {
				uptime = formatDuration(duration)
			}
		}
	}

	return pid, uptime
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

func (j *JolokiaClient) CreateQueue(name string) error {
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", j.getBrokerName()),
		Operation: "addQueue",
		Arguments: []interface{}{name},
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) DeleteQueue(name string) error {
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", j.getBrokerName()),
		Operation: "removeQueue",
		Arguments: []interface{}{name},
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) CreateTopic(name string) error {
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", j.getBrokerName()),
		Operation: "addTopic",
		Arguments: []interface{}{name},
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) DeleteTopic(name string) error {
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", j.getBrokerName()),
		Operation: "removeTopic",
		Arguments: []interface{}{name},
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) PurgeQueue(name string) error {
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", j.getBrokerName(), name)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "purge",
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) SetAttribute(mbean string, attribute string, value interface{}) error {
	reqData := JolokiaRequest{
		Type:      "write",
		Mbean:     mbean,
		Attribute: attribute,
		Value:     value,
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) RemoveMessage(queueName string, messageID string) error {
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", j.getBrokerName(), queueName)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "removeMessage(java.lang.String)",
		Arguments: []interface{}{messageID},
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) MoveMessage(queueName string, messageID string, destQueue string) error {
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", j.getBrokerName(), queueName)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "moveMessageTo(java.lang.String,java.lang.String)",
		Arguments: []interface{}{messageID, destQueue},
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) CopyMessage(queueName string, messageID string, destQueue string) error {
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", j.getBrokerName(), queueName)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "copyMessageTo(java.lang.String,java.lang.String)",
		Arguments: []interface{}{messageID, destQueue},
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) RetryMessage(queueName string, messageID string) error {
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", j.getBrokerName(), queueName)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "retryMessage(java.lang.String)",
		Arguments: []interface{}{messageID},
	}
	_, err := j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) RetryAllMessages(queueName string) (int, error) {
	return 0, fmt.Errorf("retry all messages is only supported on Artemis brokers")
}

func (j *JolokiaClient) MoveAllMessages(queueName string, destQueue string) (int, error) {
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", j.getBrokerName(), queueName)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "moveMatchingMessagesTo(java.lang.String,java.lang.String)",
		Arguments: []interface{}{"", destQueue},
	}
	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return 0, err
	}
	var res struct {
		Value interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &res); err == nil && res.Value != nil {
		return int(parseValInt64(res.Value)), nil
	}
	return 0, nil
}

func (j *JolokiaClient) GetAddresses() ([]domain.Address, error) {
	return []domain.Address{}, nil
}

func (j *JolokiaClient) GetSessions() ([]domain.Session, error) {
	return []domain.Session{}, nil
}

func (j *JolokiaClient) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	return []domain.Session{}, nil
}

func (j *JolokiaClient) PauseQueue(queueName, routingType string) error {
	return nil
}

func (j *JolokiaClient) ResumeQueue(queueName, routingType string) error {
	return nil
}

func (j *JolokiaClient) ResetQueueMessageCounter(queueName, routingType string) error {
	return nil
}

func (j *JolokiaClient) PauseAddress(addressName string) error {
	return nil
}

func (j *JolokiaClient) ResumeAddress(addressName string) error {
	return nil
}

func (j *JolokiaClient) CloseConnection(connectionID string) error {
	return nil
}

func (j *JolokiaClient) CloseConsumer(consumerID string) error {
	return nil
}

func (j *JolokiaClient) GetAllProducers() ([]domain.Producer, error) {
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,endpoint=Producer,*", j.getBrokerName()),
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		if strings.Contains(err.Error(), "status 404") {
			return []domain.Producer{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return []domain.Producer{}, nil
	}

	var producers []domain.Producer
	for id, props := range result.Value {
		p := domain.Producer{
			ProducerID: id,
		}
		if v, ok := props["ClientId"].(string); ok {
			p.ClientID = v
		}
		if v, ok := props["ConnectionId"].(string); ok {
			p.ConnectionID = v
		}
		if v, ok := props["DestinationName"].(string); ok {
			p.DestinationName = v
		}
		if v, ok := props["DestinationType"].(string); ok {
			p.DestinationType = v
		}
		if v, ok := props["SentCount"].(float64); ok {
			p.SentCount = int64(v)
		}
		if v, ok := props["BlockedTime"].(float64); ok {
			p.BlockedTime = int64(v)
		}
		if v, ok := props["UserName"].(string); ok {
			p.User = v
		} else if v, ok := props["User"].(string); ok {
			p.User = v
		}

		parts := strings.Split(id, ",")
		for _, part := range parts {
			if strings.HasPrefix(part, "destinationName=") && p.DestinationName == "" {
				p.DestinationName = strings.TrimPrefix(part, "destinationName=")
			}
			if strings.HasPrefix(part, "destinationType=") && p.DestinationType == "" {
				p.DestinationType = strings.TrimPrefix(part, "destinationType=")
			}
			if strings.HasPrefix(part, "producerId=") {
				p.ProducerID = strings.TrimPrefix(part, "producerId=")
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
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Topic,destinationName=%s", j.getBrokerName(), name)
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

	// Fetch Subscribers for this Topic
	subPattern := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,endpoint=Consumer,destinationType=Topic,destinationName=%s,consumerId=*,*", j.getBrokerName(), name)
	subReq := JolokiaRequest{
		Type:  "read",
		Mbean: subPattern,
	}
	if subRespBytes, err := j.doRequest(subReq); err == nil {
		var subResult struct {
			Value map[string]map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(subRespBytes, &subResult); err == nil {
			for id, props := range subResult.Value {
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
				td.Subscribers = append(td.Subscribers, c)
			}
		}
	}

	// Fetch Producers for this Topic
	allProds, _ := j.GetAllProducers()
	for _, p := range allProds {
		if p.DestinationName == name && (p.DestinationType == "Topic" || p.DestinationType == "") {
			td.Producers = append(td.Producers, p)
		}
	}

	return td, nil
}

// GetSystemProperties reads JVM system properties via java.lang:type=Runtime.
func (j *JolokiaClient) GetSystemProperties() ([]domain.SystemProperty, error) {
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "java.lang:type=Runtime",
		Attribute: "SystemProperties",
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return nil, err
	}

	return parseSystemPropertiesResponse(respBytes)
}

// GetThreads dumps live JVM threads via java.lang:type=Threading.
func (j *JolokiaClient) GetThreads() ([]domain.ThreadInfo, error) {
	return fetchThreadsWithFallback(j.doRequest)
}

func fetchThreadsWithFallback(doReq func(JolokiaRequest) ([]byte, error)) ([]domain.ThreadInfo, error) {
	dumpReq := JolokiaRequest{
		Type:      "exec",
		Mbean:     "java.lang:type=Threading",
		Operation: "dumpAllThreads(boolean,boolean)",
		Arguments: []interface{}{false, false},
	}
	if respBytes, err := doReq(dumpReq); err == nil {
		return parseThreadsResponse(respBytes)
	} else {
		// Fallback for RBAC-restricted brokers (e.g., Artemis default management.xml allows read + get* but blocks dump*):
		// Step 1: read AllThreadIds
		idsResp, idErr := doReq(JolokiaRequest{
			Type:      "read",
			Mbean:     "java.lang:type=Threading",
			Attribute: "AllThreadIds",
		})
		if idErr != nil {
			return nil, err
		}
		ids, parseErr := parseThreadIDsResponse(idsResp)
		if parseErr != nil {
			return nil, err
		}
		if len(ids) == 0 {
			return []domain.ThreadInfo{}, nil
		}

		// Step 2: exec getThreadInfo([J,int) with stack frame cap, then getThreadInfo([J) if signature unavailable
		infoResp, infoErr := doReq(JolokiaRequest{
			Type:      "exec",
			Mbean:     "java.lang:type=Threading",
			Operation: "getThreadInfo([J,int)",
			Arguments: []interface{}{ids, maxThreadStackFrames},
		})
		if infoErr != nil {
			infoResp, infoErr = doReq(JolokiaRequest{
				Type:      "exec",
				Mbean:     "java.lang:type=Threading",
				Operation: "getThreadInfo([J)",
				Arguments: []interface{}{ids},
			})
		}
		if infoErr != nil {
			return nil, err
		}
		return parseThreadsResponse(infoResp)
	}
}

func parseThreadIDsResponse(respBytes []byte) ([]int64, error) {
	var result struct {
		Value []interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, fmt.Errorf("failed to parse thread IDs response: %w", err)
	}
	ids := make([]int64, 0, len(result.Value))
	for _, raw := range result.Value {
		if id := parseValInt64(raw); id > 0 {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (j *JolokiaClient) resolveJMXTargetMBean(targetType, queueName, _ string) (string, error) {
	target := strings.TrimSpace(targetType)
	if target == "" || strings.EqualFold(target, "broker") {
		return fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", j.getBrokerName()), nil
	}
	if strings.EqualFold(target, "queue") {
		q := strings.TrimSpace(queueName)
		if q == "" {
			return "", fmt.Errorf("queueName is required when targetType is 'queue'")
		}
		return fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", j.getBrokerName(), q), nil
	}
	return "", fmt.Errorf("unsupported JMX target type %q (expected \"broker\" or \"queue\")", targetType)
}

// ListJMXOperations discovers executable JMX operations on a Classic broker or queue MBean.
func (j *JolokiaClient) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	mbean, err := j.resolveJMXTargetMBean(targetType, queueName, routingType)
	if err != nil {
		return nil, err
	}

	reqData := JolokiaRequest{
		Type: "list",
		Path: jolokiaEscapeListPath(mbean),
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return nil, err
	}

	return parseJMXOperationsResponse(respBytes)
}

// ExecuteJMXOperation executes a JMX operation on a Classic broker or queue MBean.
func (j *JolokiaClient) ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error) {
	op := strings.TrimSpace(operation)
	if op == "" {
		return "", fmt.Errorf("operation cannot be empty")
	}

	mbean, err := j.resolveJMXTargetMBean(targetType, queueName, routingType)
	if err != nil {
		return "", err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: op,
		Arguments: args,
	}

	respBytes, err := j.doRequest(reqData)
	if err != nil {
		return "", err
	}

	return formatJMXExecResponse(respBytes)
}

const maxThreadStackFrames = 64

func escapeJolokiaPathSegment(seg string) string {
	escaped := strings.ReplaceAll(seg, "!", "!!")
	escaped = strings.ReplaceAll(escaped, "/", "!/")
	return escaped
}

// jolokiaEscapeListPath converts an ObjectName ("domain:props") to a Jolokia list path ("domain/escaped-props").
func jolokiaEscapeListPath(mbean string) string {
	idx := strings.IndexByte(mbean, ':')
	if idx < 0 {
		return escapeJolokiaPathSegment(mbean)
	}
	domainPart := escapeJolokiaPathSegment(mbean[:idx])
	propsPart := escapeJolokiaPathSegment(mbean[idx+1:])
	return domainPart + "/" + propsPart
}

func parseSystemPropertiesResponse(respBytes []byte) ([]domain.SystemProperty, error) {
	var result struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, fmt.Errorf("failed to parse system properties response: %w", err)
	}

	props := make([]domain.SystemProperty, 0, len(result.Value))
	for k, v := range result.Value {
		valStr := ""
		if v != nil {
			if s, ok := v.(string); ok {
				valStr = s
			} else {
				valStr = fmt.Sprint(v)
			}
		}
		props = append(props, domain.SystemProperty{
			Key:   k,
			Value: valStr,
		})
	}

	sort.Slice(props, func(i, j int) bool {
		return props[i].Key < props[j].Key
	})

	return props, nil
}

func parseThreadsResponse(respBytes []byte) ([]domain.ThreadInfo, error) {
	var result struct {
		Value []map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, fmt.Errorf("failed to parse threads response: %w", err)
	}

	threads := make([]domain.ThreadInfo, 0, len(result.Value))
	for _, tm := range result.Value {
		if tm == nil {
			continue
		}

		ti := domain.ThreadInfo{
			ID:           parseValInt64(tm["threadId"]),
			BlockedCount: parseValInt64(tm["blockedCount"]),
			WaitedCount:  parseValInt64(tm["waitedCount"]),
			InNative:     parseValBool(tm["inNative"]),
			Suspended:    parseValBool(tm["suspended"]),
		}
		if name, ok := tm["threadName"].(string); ok {
			ti.Name = name
		}
		if state, ok := tm["threadState"].(string); ok {
			ti.State = state
		}
		if lockName, ok := tm["lockName"].(string); ok {
			ti.LockName = lockName
		}

		if rawFrames, ok := tm["stackTrace"].([]interface{}); ok && len(rawFrames) > 0 {
			limit := len(rawFrames)
			if limit > maxThreadStackFrames {
				limit = maxThreadStackFrames
			}
			stack := make([]string, 0, limit)
			for _, rf := range rawFrames[:limit] {
				fm, ok := rf.(map[string]interface{})
				if !ok || fm == nil {
					continue
				}
				className, _ := fm["className"].(string)
				methodName, _ := fm["methodName"].(string)
				fileName, _ := fm["fileName"].(string)
				lineNumber := parseValInt64(fm["lineNumber"])
				nativeMethod := parseValBool(fm["nativeMethod"])

				if className == "" && methodName == "" {
					continue
				}

				var loc string
				switch {
				case nativeMethod:
					loc = "Native Method"
				case fileName == "":
					loc = "Unknown Source"
				case lineNumber > 0:
					loc = fmt.Sprintf("%s:%d", fileName, lineNumber)
				default:
					loc = fileName
				}

				stack = append(stack, fmt.Sprintf("%s.%s(%s)", className, methodName, loc))
			}
			ti.StackTrace = stack
		}

		threads = append(threads, ti)
	}

	sort.Slice(threads, func(i, j int) bool {
		if threads[i].ID == threads[j].ID {
			return threads[i].Name < threads[j].Name
		}
		return threads[i].ID < threads[j].ID
	})

	return threads, nil
}

func extractJMXOpMap(val map[string]interface{}) map[string]interface{} {
	if val == nil {
		return nil
	}
	if opMap, ok := val["op"].(map[string]interface{}); ok {
		return opMap
	}

	topKeys := make([]string, 0, len(val))
	for k := range val {
		topKeys = append(topKeys, k)
	}
	sort.Strings(topKeys)

	for _, k := range topKeys {
		child, ok := val[k].(map[string]interface{})
		if !ok || child == nil {
			continue
		}
		if opMap, ok := child["op"].(map[string]interface{}); ok {
			return opMap
		}

		childKeys := make([]string, 0, len(child))
		for ck := range child {
			childKeys = append(childKeys, ck)
		}
		sort.Strings(childKeys)

		for _, ck := range childKeys {
			grandchild, ok := child[ck].(map[string]interface{})
			if !ok || grandchild == nil {
				continue
			}
			if opMap, ok := grandchild["op"].(map[string]interface{}); ok {
				return opMap
			}
		}
	}

	return nil
}

func parseSingleJMXOp(name string, m map[string]interface{}) domain.JMXOperation {
	op := domain.JMXOperation{
		Name: name,
	}
	if ret, ok := m["ret"].(string); ok {
		op.ReturnType = ret
	}
	if desc, ok := m["desc"].(string); ok {
		op.Desc = desc
	}
	if rawArgs, ok := m["args"].([]interface{}); ok && len(rawArgs) > 0 {
		args := make([]domain.JMXOperationArg, 0, len(rawArgs))
		for _, ra := range rawArgs {
			am, ok := ra.(map[string]interface{})
			if !ok || am == nil {
				continue
			}
			arg := domain.JMXOperationArg{}
			if n, ok := am["name"].(string); ok {
				arg.Name = n
			}
			if t, ok := am["type"].(string); ok {
				arg.Type = t
			}
			if d, ok := am["desc"].(string); ok {
				arg.Desc = d
			}
			args = append(args, arg)
		}
		op.Args = args
	}
	return op
}

func jmxOpArgSignature(args []domain.JMXOperationArg) string {
	if len(args) == 0 {
		return ""
	}
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = a.Type + ":" + a.Name
	}
	return strings.Join(parts, ",")
}

func parseJMXOperationsResponse(respBytes []byte) ([]domain.JMXOperation, error) {
	var result struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, fmt.Errorf("failed to parse JMX list response: %w", err)
	}

	opMap := extractJMXOpMap(result.Value)
	if len(opMap) == 0 {
		return []domain.JMXOperation{}, nil
	}

	ops := make([]domain.JMXOperation, 0, len(opMap))
	for opName, rawEntry := range opMap {
		switch entry := rawEntry.(type) {
		case map[string]interface{}:
			ops = append(ops, parseSingleJMXOp(opName, entry))
		case []interface{}:
			for _, item := range entry {
				if overload, ok := item.(map[string]interface{}); ok && overload != nil {
					ops = append(ops, parseSingleJMXOp(opName, overload))
				}
			}
		}
	}

	sort.Slice(ops, func(i, j int) bool {
		if ops[i].Name != ops[j].Name {
			return ops[i].Name < ops[j].Name
		}
		if len(ops[i].Args) != len(ops[j].Args) {
			return len(ops[i].Args) < len(ops[j].Args)
		}
		sigI := jmxOpArgSignature(ops[i].Args)
		sigJ := jmxOpArgSignature(ops[j].Args)
		if sigI != sigJ {
			return sigI < sigJ
		}
		return ops[i].ReturnType < ops[j].ReturnType
	})

	return ops, nil
}

func formatJMXExecResponse(respBytes []byte) (string, error) {
	var result struct {
		Value interface{} `json:"value"`
	}
	dec := json.NewDecoder(bytes.NewReader(respBytes))
	dec.UseNumber()
	if err := dec.Decode(&result); err != nil {
		return "", fmt.Errorf("failed to parse JMX exec response: %w", err)
	}

	if result.Value == nil {
		return "OK (void)", nil
	}

	switch v := result.Value.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if (strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}")) ||
			(strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]")) {
			var buf bytes.Buffer
			if err := json.Indent(&buf, []byte(trimmed), "", "  "); err == nil {
				return buf.String(), nil
			}
		}
		return v, nil
	case map[string]interface{}, []interface{}:
		formatted, err := json.MarshalIndent(v, "", "  ")
		if err == nil {
			return string(formatted), nil
		}
		return fmt.Sprintf("%v", v), nil
	case json.Number:
		return v.String(), nil
	case bool:
		return strconv.FormatBool(v), nil
	default:
		return fmt.Sprintf("%v", v), nil
	}
}
