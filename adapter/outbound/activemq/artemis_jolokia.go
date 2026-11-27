package activemq

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

// ArtemisJolokiaClient implements domain.QueueRepository for Apache ActiveMQ Artemis (2.x / 3.x)
type ArtemisJolokiaClient struct {
	url          string
	username     string
	password     string
	brokerNameMu sync.RWMutex
	brokerName   string
	client       *http.Client
}

var _ domain.QueueRepository = (*ArtemisJolokiaClient)(nil)

func (a *ArtemisJolokiaClient) getBrokerName() string {
	a.brokerNameMu.RLock()
	defer a.brokerNameMu.RUnlock()
	return a.brokerName
}

func (a *ArtemisJolokiaClient) setBrokerName(name string) {
	a.brokerNameMu.Lock()
	defer a.brokerNameMu.Unlock()
	a.brokerName = name
}

func NewArtemisJolokiaClient(cfg config.ActiveMQConfig) *ArtemisJolokiaClient {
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
		// Default Artemis Jolokia path in Hawtio
		url = fmt.Sprintf("http://%s:%s/console/jolokia", host, webPort)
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

	return &ArtemisJolokiaClient{
		url:        url,
		username:   cfg.Username,
		password:   cfg.Password,
		brokerName: "localhost",
		client: &http.Client{
			Timeout: timeout,
		},
	}
}

// GetURL returns the active Jolokia URL
func (a *ArtemisJolokiaClient) GetURL() string {
	return a.url
}

// SetURL sets or updates the Jolokia URL
func (a *ArtemisJolokiaClient) SetURL(url string) {
	if !strings.Contains(url, "?") {
		url += "?maxDepth=10&maxCollectionSize=10000&maxObjects=10000"
	}
	a.url = url
}

func (a *ArtemisJolokiaClient) doRequest(reqData JolokiaRequest) ([]byte, error) {
	b, err := json.Marshal(reqData)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequest(http.MethodPost, a.url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	// Set Origin header to satisfy Artemis Jolokia CORS policies (allow localhost / 127.0.0.1)
	origin := "http://localhost:8161"
	if parts := strings.Split(a.url, "/"); len(parts) >= 3 {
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

	if a.username != "" && a.password != "" {
		req.SetBasicAuth(a.username, a.password)
	}

	// #nosec G704 -- internal http client using configured URL
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var baseResp struct {
		Status int    `json:"status"`
		Error  string `json:"error"`
	}
	if err := json.Unmarshal(respBytes, &baseResp); err == nil {
		if baseResp.Status != 200 && baseResp.Status != 0 {
			return nil, fmt.Errorf("artemis jolokia error (status %d): %s", baseResp.Status, baseResp.Error)
		}
	} else {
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
		return nil, fmt.Errorf("invalid json response from jolokia: %w", err)
	}

	return respBytes, nil
}

func (a *ArtemisJolokiaClient) GetBrokerStats() (domain.BrokerStats, error) {
	var stats domain.BrokerStats
	stats.Active = true

	// 1. Get Artemis ServerControl Stats
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*",
	}

	respBytes, err := a.doRequest(reqData)
	if err == nil {
		var result struct {
			Value map[string]map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err == nil {
			for mbeanKey, v := range result.Value {
				// Cache brokerName from MBean key
				a.extractBrokerName(mbeanKey)

				if nodeID, ok := v["NodeID"].(string); ok {
					stats.NodeID = nodeID
				}
				if name, ok := v["Name"].(string); ok && name != "" {
					stats.BrokerName = name
				} else {
					stats.BrokerName = a.getBrokerName()
				}
				if active, ok := v["Active"].(bool); ok {
					stats.Active = active
				} else if activeVal, ok := v["Active"]; ok && activeVal != nil {
					stats.Active = parseValBool(activeVal)
				}

				if val, ok := v["TotalMessagesAdded"].(float64); ok {
					stats.TotalEnqueueCount = int64(val)
				}
				if val, ok := v["TotalMessagesAcknowledged"].(float64); ok {
					stats.TotalDequeueCount = int64(val)
				}
				if val, ok := v["TotalConsumerCount"].(float64); ok {
					stats.TotalConsumerCount = int64(val)
				}
				if val, ok := v["TotalConnectionCount"].(float64); ok {
					stats.TotalProducerCount = int64(val) // Use Connection count as proxy if producer count is not global
				} else if val, ok := v["ConnectionCount"].(float64); ok {
					stats.TotalProducerCount = int64(val)
				}
				if val, ok := v["AddressMemoryUsagePercentage"].(float64); ok {
					stats.MemoryPercentUsage = int(val)
				}
				if val, ok := v["DiskStoreUsage"].(float64); ok {
					stats.StorePercentUsage = int(val)
				}
				if uptime, ok := v["Uptime"].(string); ok && uptime != "" {
					stats.Uptime = uptime
				} else if uptimeMillis, ok := v["UptimeMillis"].(float64); ok && uptimeMillis > 0 {
					stats.Uptime = formatDuration(time.Duration(uptimeMillis) * time.Millisecond)
				}
				break
			}
		}
	}
	if stats.BrokerName == "" {
		stats.BrokerName = a.getBrokerName()
	}

	// 2. Get Operating System CPU Stats
	osReq := JolokiaRequest{
		Type:      "read",
		Mbean:     "java.lang:type=OperatingSystem",
		Attribute: "ProcessCpuLoad,SystemCpuLoad",
	}
	if osBytes, err := a.doRequest(osReq); err == nil {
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
				stats.CPUUsage = cpu * 100.0
			}
		}
	}

	return stats, nil
}

// GetBrokerStatus reads ActiveMQServerControl overview metrics for the Status dashboard.
func (a *ArtemisJolokiaClient) GetBrokerStatus() (domain.BrokerStatus, error) {
	mbean := a.getServerControlMBean()
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: mbean,
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil && strings.Contains(mbean, "*") {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
			reqData.Mbean = concrete
			respBytes, err = a.doRequest(reqData)
		}
	}
	if err != nil {
		return domain.BrokerStatus{}, err
	}

	attrs, err := a.extractServerControlAttributes(respBytes)
	if err != nil {
		return domain.BrokerStatus{}, err
	}
	if len(attrs) == 0 && strings.Contains(mbean, "*") {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
			reqData.Mbean = concrete
			if fallbackBytes, fallbackErr := a.doRequest(reqData); fallbackErr == nil {
				if fallbackAttrs, parseErr := a.extractServerControlAttributes(fallbackBytes); parseErr == nil {
					attrs = fallbackAttrs
				}
			}
		}
	}
	if len(attrs) == 0 {
		return domain.BrokerStatus{}, fmt.Errorf("no Artemis broker status attributes returned")
	}

	var status domain.BrokerStatus

	if v, ok := attrs["Version"].(string); ok {
		status.Version = v
	}
	if v, ok := attrs["Uptime"].(string); ok && v != "" {
		status.Uptime = v
	} else if v, ok := attrs["UptimeMillis"]; ok {
		if millis := parseValInt64(v); millis > 0 {
			status.Uptime = formatDuration(time.Duration(millis) * time.Millisecond)
		}
	}
	if v, ok := attrs["Started"]; ok {
		status.Started = parseValBool(v)
	} else if v, ok := attrs["Active"]; ok {
		status.Started = parseValBool(v)
	}
	if v, ok := attrs["HAPolicy"].(string); ok && strings.TrimSpace(v) != "" {
		status.HAPolicy = strings.TrimSpace(v)
	} else {
		status.HAPolicy = "-"
	}
	if v, ok := attrs["Backup"]; ok {
		status.Backup = parseValBool(v)
	}
	if v, ok := attrs["Clustered"]; ok {
		status.Clustered = parseValBool(v)
	}
	if v, ok := attrs["ReplicaSync"]; ok {
		status.ReplicaSync = parseValBool(v)
	}
	if v, ok := attrs["ConnectionCount"]; ok {
		status.ConnectionCount = parseValInt64(v)
	} else if v, ok := attrs["TotalConnectionCount"]; ok {
		status.ConnectionCount = parseValInt64(v)
	}
	if v, ok := attrs["AddressMemoryUsage"]; ok {
		status.AddressMemoryUsageBytes = parseValInt64(v)
	}
	if v, ok := attrs["AddressMemoryUsagePercentage"]; ok {
		status.AddressMemoryUsagePercent = int(parseValInt64(v))
	}
	if v, ok := attrs["GlobalMaxSize"]; ok {
		status.GlobalMaxSizeBytes = parseValInt64(v)
	}
	if v, ok := attrs["DiskStoreUsage"]; ok {
		pct := parseValFloat64(v)
		// Artemis ActiveMQServerControl.getDiskStoreUsage() returns a ratio in [0.0, 1.0].
		if pct > 0 && pct <= 1.0 {
			pct = math.Round(pct*100.0*1e6) / 1e6
		}
		if pct < 0 {
			pct = 0
		}
		if pct > 100.0 {
			pct = 100.0
		}
		status.DiskStoreUsagePercent = pct
	}

	return status, nil
}

func (a *ArtemisJolokiaClient) extractServerControlAttributes(respBytes []byte) (map[string]interface{}, error) {
	var result struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}
	if len(result.Value) == 0 {
		return nil, nil
	}

	// Detect wildcard response: map[mbeanKey]map[attr]val
	keys := make([]string, 0, len(result.Value))
	for k := range result.Value {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var fallbackMBeanAttrs map[string]interface{}
	for _, k := range keys {
		sub, ok := result.Value[k].(map[string]interface{})
		if !ok || sub == nil {
			continue
		}
		if strings.Contains(k, "org.apache.activemq.artemis:") || strings.Contains(k, "broker=") {
			a.extractBrokerName(k)
			if !strings.Contains(k, "component=") {
				return sub, nil
			}
			if fallbackMBeanAttrs == nil {
				fallbackMBeanAttrs = sub
			}
		}
	}
	if fallbackMBeanAttrs != nil {
		return fallbackMBeanAttrs, nil
	}

	// Direct single-MBean attribute map
	return result.Value, nil
}

// GetAcceptors retrieves all configured broker acceptors from Artemis JMX.
func (a *ArtemisJolokiaClient) GetAcceptors() ([]domain.Acceptor, error) {
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=acceptors,name=*",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		if strings.Contains(err.Error(), "status 404") || strings.Contains(err.Error(), "No MBean") {
			return []domain.Acceptor{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	acceptors := make([]domain.Acceptor, 0, len(result.Value))
	for mbeanKey, props := range result.Value {
		a.extractBrokerName(mbeanKey)

		name := ""
		if v, ok := props["Name"].(string); ok && v != "" {
			name = v
		} else {
			name = a.extractProperty(mbeanKey, "name")
		}
		if name == "" {
			continue
		}

		acc := domain.Acceptor{
			Name:       name,
			Parameters: make(map[string]string),
		}
		if v, ok := props["Started"]; ok {
			acc.Started = parseValBool(v)
		}
		if v, ok := props["FactoryClassName"].(string); ok {
			acc.FactoryClassName = v
		}

		if rawParams, ok := props["Parameters"].(map[string]interface{}); ok {
			for pk, pv := range rawParams {
				var strVal string
				switch val := pv.(type) {
				case nil:
					strVal = ""
				case float64:
					if val == float64(int64(val)) {
						strVal = strconv.FormatInt(int64(val), 10)
					} else {
						strVal = strconv.FormatFloat(val, 'f', -1, 64)
					}
				default:
					strVal = fmt.Sprintf("%v", val)
				}
				acc.Parameters[pk] = strVal

				switch strings.ToLower(pk) {
				case "scheme":
					acc.Scheme = strVal
				case "host":
					acc.Host = strVal
				case "port":
					acc.Port = strVal
				case "protocols":
					acc.Protocols = strVal
				}
			}
		}

		acceptors = append(acceptors, acc)
	}

	sort.Slice(acceptors, func(i, j int) bool {
		li, lj := strings.ToLower(acceptors[i].Name), strings.ToLower(acceptors[j].Name)
		if li != lj {
			return li < lj
		}
		return acceptors[i].Name < acceptors[j].Name
	})

	return acceptors, nil
}

func (a *ArtemisJolokiaClient) GetBrokerInfo() (string, error) {
	artemisReq := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq.artemis:broker=*",
		Attribute: "Version",
	}

	respBytes, err := a.doRequest(artemisReq)
	if err != nil {
		return "", err
	}

	var result struct {
		Value map[string]struct {
			Version string `json:"Version"`
		} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err == nil && len(result.Value) > 0 {
		for k, v := range result.Value {
			a.extractBrokerName(k)
			if v.Version != "" {
				return fmt.Sprintf("Apache ActiveMQ Artemis %s", v.Version), nil
			}
		}
	}

	var resultStr struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &resultStr); err == nil && resultStr.Value != "" {
		return fmt.Sprintf("Apache ActiveMQ Artemis %s", resultStr.Value), nil
	}

	return "Apache ActiveMQ Artemis", nil
}

func (a *ArtemisJolokiaClient) GetJVMStats() (domain.JVMStats, error) {
	var stats domain.JVMStats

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
		{
			Type:  "read",
			Mbean: "java.lang:type=ClassLoading",
		},
	}

	b, err := json.Marshal(batchReq)
	if err != nil {
		return stats, err
	}
	req, err := http.NewRequest(http.MethodPost, a.url, bytes.NewReader(b))
	if err != nil {
		return stats, err
	}
	req.Header.Set("Content-Type", "application/json")
	if a.username != "" && a.password != "" {
		req.SetBasicAuth(a.username, a.password)
	}

	// #nosec G704 -- internal http client
	resp, err := a.client.Do(req)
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
			if procs, ok := r.Value["AvailableProcessors"]; ok {
				stats.AvailableProcessors = int(parseValInt64(procs))
			}
			if load, ok := r.Value["SystemLoadAverage"]; ok {
				if f, ok := load.(float64); ok {
					stats.SystemLoadAverage = f
				}
			}
		case "java.lang:type=ClassLoading":
			if count, ok := r.Value["LoadedClassCount"].(float64); ok {
				stats.LoadedClassCount = int(count)
			}
		}
	}

	return stats, nil
}

func (a *ArtemisJolokiaClient) GetQueues() ([]domain.Queue, error) {
	// Query all queues across all addresses
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=*",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		if strings.Contains(err.Error(), "status 404") || strings.Contains(err.Error(), "No MBean") {
			return []domain.Queue{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	var queues []domain.Queue
	for mbeanKey, props := range result.Value {
		name := ""
		if v, ok := props["Name"].(string); ok && v != "" {
			name = v
		} else if v, ok := props["QueueName"].(string); ok && v != "" {
			name = v
		} else {
			name = a.extractProperty(mbeanKey, "queue")
		}

		// Filter out internal multicast or temporary sub-queues if needed, but display all named queues
		if name != "" {
			q := domain.Queue{
				Name: name,
			}

			if v, ok := props["MessageCount"]; ok {
				q.Pending = parseValInt64(v)
			}
			if v, ok := props["Address"].(string); ok && v != "" {
				q.Address = v
			} else {
				q.Address = a.extractProperty(mbeanKey, "address")
			}
			if v, ok := props["RoutingType"].(string); ok && v != "" {
				q.RoutingType = v
			} else {
				q.RoutingType = a.extractProperty(mbeanKey, "routing-type")
			}
			if v, ok := props["Durable"]; ok {
				q.Durable = parseValBool(v)
			}
			if v, ok := props["Filter"].(string); ok && v != "" {
				q.Filter = v
			}
			if v, ok := props["MaxConsumers"]; ok {
				q.MaxConsumers = int(parseValInt64(v))
			} else {
				q.MaxConsumers = -1
			}
			if v, ok := props["PurgeOnNoConsumers"]; ok {
				q.PurgeOnNoConsumers = parseValBool(v)
			}
			if v, ok := props["ConsumerCount"]; ok {
				q.Consumers = parseValInt64(v)
			}
			if v, ok := props["MessagesAdded"]; ok {
				q.Enqueued = parseValInt64(v)
			}
			if v, ok := props["MessagesAcknowledged"]; ok {
				q.Dequeued = parseValInt64(v)
			}
			if v, ok := props["DeliveringCount"]; ok {
				q.InFlightCount = parseValInt64(v)
				q.DeliveringCount = parseValInt64(v)
			}
			if v, ok := props["ScheduledCount"]; ok {
				q.ScheduledCount = parseValInt64(v)
			}
			if v, ok := props["Paging"]; ok {
				q.Paging = parseValBool(v)
			} else if v, ok := props["IsPaging"]; ok {
				q.Paging = parseValBool(v)
			}
			if v, ok := props["MessagesExpired"]; ok {
				q.ExpiredCount = parseValInt64(v)
			}
			if v, ok := props["MessagesKilled"]; ok && q.ExpiredCount == 0 {
				q.ExpiredCount = parseValInt64(v)
			}
			if v, ok := props["MessagesDispatched"]; ok {
				q.DispatchCount = parseValInt64(v)
			} else if v, ok := props["DispatchCount"]; ok {
				q.DispatchCount = parseValInt64(v)
			}
			if v, ok := props["PersistentSize"]; ok {
				q.StoreMessageSize = parseValInt64(v)
			}
			if v, ok := props["Paused"]; ok {
				q.Paused = parseValBool(v)
			}

			queues = append(queues, q)
		}
	}

	sort.Slice(queues, func(i, j int) bool {
		// DLQ to the top if present
		if strings.EqualFold(queues[i].Name, "DLQ") || strings.EqualFold(queues[i].Name, "ActiveMQ.DLQ") {
			return true
		}
		if strings.EqualFold(queues[j].Name, "DLQ") || strings.EqualFold(queues[j].Name, "ActiveMQ.DLQ") {
			return false
		}
		return strings.ToLower(queues[i].Name) < strings.ToLower(queues[j].Name)
	})

	return queues, nil
}

func (a *ArtemisJolokiaClient) GetTopics() ([]domain.Topic, error) {
	// In Artemis, topics are multicast queues or addresses with multicast routing
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=\"multicast\",queue=*",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		if strings.Contains(err.Error(), "status 404") || strings.Contains(err.Error(), "No MBean") {
			return []domain.Topic{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	var topics []domain.Topic
	for mbeanKey, props := range result.Value {
		name := ""
		if v, ok := props["Address"].(string); ok && v != "" {
			name = v
		} else if v, ok := props["Name"].(string); ok && v != "" {
			name = v
		} else {
			name = a.extractProperty(mbeanKey, "address")
			if name == "" {
				name = a.extractProperty(mbeanKey, "queue")
			}
		}

		if name != "" {
			t := domain.Topic{
				Name: name,
			}
			if v, ok := props["MessagesAdded"]; ok {
				t.EnqueueCount = parseValInt64(v)
			}
			if v, ok := props["MessagesAcknowledged"]; ok {
				t.DequeueCount = parseValInt64(v)
			}
			if v, ok := props["ConsumerCount"]; ok {
				t.ConsumerCount = parseValInt64(v)
			}
			topics = append(topics, t)
		}
	}

	sort.Slice(topics, func(i, j int) bool {
		return strings.ToLower(topics[i].Name) < strings.ToLower(topics[j].Name)
	})

	return topics, nil
}

func (a *ArtemisJolokiaClient) GetConnections() ([]domain.Connection, error) {
	// 1. Try listConnectionsAsJSON() operation on ActiveMQServerControl
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.getServerControlMBean(),
		Operation: "listConnectionsAsJSON()",
	}

	respBytes, err := a.doRequest(reqData)
	if err == nil {
		var rawJSON string
		var resultStr struct {
			Value string `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &resultStr); err == nil && resultStr.Value != "" {
			rawJSON = resultStr.Value
		} else {
			var resultMap struct {
				Value map[string]string `json:"value"`
			}
			if err := json.Unmarshal(respBytes, &resultMap); err == nil && len(resultMap.Value) > 0 {
				for k, v := range resultMap.Value {
					a.extractBrokerName(k)
					rawJSON = v
					break
				}
			}
		}

		if rawJSON != "" {
			var connList []struct {
				ConnectionID  string      `json:"connectionID"`
				ClientAddress string      `json:"clientAddress"`
				RemoteAddress string      `json:"remoteAddress"`
				CreationTime  int64       `json:"creationTime"`
				Protocol      string      `json:"protocol"`
				ClientID      string      `json:"clientID"`
				SessionCount  interface{} `json:"sessionCount"`
			}
			if err := json.Unmarshal([]byte(rawJSON), &connList); err == nil && len(connList) > 0 {
				var connections []domain.Connection
				for _, c := range connList {
					addr := c.ClientAddress
					if addr == "" {
						addr = c.RemoteAddress
					}
					addr = strings.TrimPrefix(addr, "/")
					addr = strings.TrimPrefix(addr, "tcp://")

					sCount := 0
					if c.SessionCount != nil {
						sCount = int(parseValInt64(c.SessionCount))
					}

					connections = append(connections, domain.Connection{
						Name:          c.ConnectionID,
						RemoteAddress: addr,
						Active:        true,
						Slow:          false,
						CreationTime:  c.CreationTime,
						Protocol:      c.Protocol,
						ClientID:      c.ClientID,
						SessionCount:  sCount,
					})
				}
				sort.Slice(connections, func(i, j int) bool {
					return strings.ToLower(connections[i].Name) < strings.ToLower(connections[j].Name)
				})
				return connections, nil
			}
		}
	}

	// 2. Fallback: Query connection MBeans directly
	connReq := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=connections,connection=*",
	}
	if connBytes, err := a.doRequest(connReq); err == nil {
		var connRes struct {
			Value map[string]map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(connBytes, &connRes); err == nil {
			var connections []domain.Connection
			for k, v := range connRes.Value {
				name := a.extractProperty(k, "connection")
				addr := ""
				if aVal, ok := v["RemoteAddress"].(string); ok {
					addr = aVal
				} else if aVal, ok := v["ClientAddress"].(string); ok {
					addr = aVal
				}
				addr = strings.TrimPrefix(addr, "/")
				addr = strings.TrimPrefix(addr, "tcp://")

				var creationTime int64
				if ct, ok := v["CreationTime"]; ok {
					creationTime = parseValInt64(ct)
				}
				protocol := ""
				if p, ok := v["Protocol"].(string); ok {
					protocol = p
				}
				clientID := ""
				if cid, ok := v["ClientID"].(string); ok {
					clientID = cid
				}
				sessionCount := 0
				if sc, ok := v["SessionCount"]; ok {
					sessionCount = int(parseValInt64(sc))
				}

				if name != "" {
					connections = append(connections, domain.Connection{
						Name:          name,
						RemoteAddress: addr,
						Active:        true,
						CreationTime:  creationTime,
						Protocol:      protocol,
						ClientID:      clientID,
						SessionCount:  sessionCount,
					})
				}
			}
			sort.Slice(connections, func(i, j int) bool {
				return strings.ToLower(connections[i].Name) < strings.ToLower(connections[j].Name)
			})
			return connections, nil
		}
	}

	return []domain.Connection{}, nil
}

func (a *ArtemisJolokiaClient) GetSessions() ([]domain.Session, error) {
	return a.GetSessionsByConnection("")
}

func (a *ArtemisJolokiaClient) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	var reqData JolokiaRequest
	if connectionID != "" {
		reqData = JolokiaRequest{
			Type:      "exec",
			Mbean:     a.getServerControlMBean(),
			Operation: "listSessionsAsJSON(java.lang.String)",
			Arguments: []interface{}{connectionID},
		}
	} else {
		reqData = JolokiaRequest{
			Type:      "exec",
			Mbean:     a.getServerControlMBean(),
			Operation: "listSessionsAsJSON()",
		}
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil && connectionID == "" {
		reqData = JolokiaRequest{
			Type:      "exec",
			Mbean:     a.getServerControlMBean(),
			Operation: "listSessionsAsJSON(java.lang.String)",
			Arguments: []interface{}{""},
		}
		respBytes, err = a.doRequest(reqData)
	}
	if err != nil {
		return []domain.Session{}, err
	}

	var rawJSON string
	var resultStr struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &resultStr); err == nil && resultStr.Value != "" {
		rawJSON = resultStr.Value
	} else {
		var resultMap struct {
			Value map[string]string `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &resultMap); err == nil && len(resultMap.Value) > 0 {
			for _, v := range resultMap.Value {
				rawJSON = v
				break
			}
		}
	}

	if rawJSON != "" {
		var rawSessions []struct {
			ID            interface{} `json:"id"`
			SessionID     interface{} `json:"sessionID"`
			ConnectionID  string      `json:"connectionID"`
			User          string      `json:"user"`
			CreationTime  int64       `json:"creationTime"`
			ConsumerCount interface{} `json:"consumerCount"`
			ProducerCount interface{} `json:"producerCount"`
			Closed        bool        `json:"closed"`
		}
		if err := json.Unmarshal([]byte(rawJSON), &rawSessions); err == nil {
			var sessions []domain.Session
			for _, rs := range rawSessions {
				sID := fmt.Sprintf("%v", rs.ID)
				if sID == "" || sID == "<nil>" {
					sID = fmt.Sprintf("%v", rs.SessionID)
				}
				cCount := 0
				if rs.ConsumerCount != nil {
					cCount = int(parseValInt64(rs.ConsumerCount))
				}
				pCount := 0
				if rs.ProducerCount != nil {
					pCount = int(parseValInt64(rs.ProducerCount))
				}

				if connectionID != "" && rs.ConnectionID != "" && rs.ConnectionID != connectionID {
					continue
				}

				sessions = append(sessions, domain.Session{
					ID:            sID,
					ConnectionID:  rs.ConnectionID,
					User:          rs.User,
					CreationTime:  rs.CreationTime,
					ConsumerCount: cCount,
					ProducerCount: pCount,
					Closed:        rs.Closed,
				})
			}
			sort.Slice(sessions, func(i, j int) bool {
				return strings.ToLower(sessions[i].ID) < strings.ToLower(sessions[j].ID)
			})
			return sessions, nil
		}
	}

	return []domain.Session{}, nil
}

func (a *ArtemisJolokiaClient) GetAllConsumers() ([]domain.Consumer, error) {
	// 1. Try listConsumersAsJSON(java.lang.String) operation on ActiveMQServerControl
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.getServerControlMBean(),
		Operation: "listConsumersAsJSON(java.lang.String)",
		Arguments: []interface{}{"{}"},
	}

	respBytes, err := a.doRequest(reqData)
	if err == nil {
		var rawJSON string
		var resultStr struct {
			Value string `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &resultStr); err == nil && resultStr.Value != "" {
			rawJSON = resultStr.Value
		} else {
			var resultMap struct {
				Value map[string]string `json:"value"`
			}
			if err := json.Unmarshal(respBytes, &resultMap); err == nil && len(resultMap.Value) > 0 {
				for k, v := range resultMap.Value {
					a.extractBrokerName(k)
					rawJSON = v
					break
				}
			}
		}

		if rawJSON != "" {
			var rawConsumers []struct {
				ConsumerID           interface{} `json:"consumerID"`
				ConnectionID         string      `json:"connectionID"`
				SessionID            string      `json:"sessionID"`
				QueueName            string      `json:"queueName"`
				Address              string      `json:"address"`
				RemoteAddress        string      `json:"remoteAddress"`
				ClientAddress        string      `json:"clientAddress"`
				DeliveringCount      int64       `json:"deliveringCount"`
				MessagesAcknowledged int64       `json:"messagesAcknowledged"`
				CreationTime         int64       `json:"creationTime"`
				Filter               string      `json:"filter"`
				FilterString         string      `json:"filterString"`
			}
			if err := json.Unmarshal([]byte(rawJSON), &rawConsumers); err == nil {
				var consumers []domain.Consumer
				for _, rc := range rawConsumers {
					addr := rc.RemoteAddress
					if addr == "" {
						addr = rc.ClientAddress
					}
					addr = strings.TrimPrefix(addr, "/")
					addr = strings.TrimPrefix(addr, "tcp://")

					dest := rc.QueueName
					if dest == "" {
						dest = rc.Address
					}

					filter := rc.Filter
					if filter == "" {
						filter = rc.FilterString
					}

					cID := fmt.Sprintf("%v", rc.ConsumerID)
					c := domain.Consumer{
						ConsumerID:       cID,
						ConnectionID:     rc.ConnectionID,
						ClientID:         rc.SessionID,
						DestinationName:  dest,
						RemoteAddress:    addr,
						Dequeues:         rc.MessagesAcknowledged,
						PendingQueueSize: rc.DeliveringCount,
						Filter:           filter,
					}

					pid, uptime := a.parseConsumerInfo(c.ClientID, c.ConnectionID)
					if rc.CreationTime > 0 {
						dur := time.Since(time.UnixMilli(rc.CreationTime))
						if dur > 0 {
							uptime = formatDuration(dur)
						}
					}
					c.PID = pid
					c.Uptime = uptime

					consumers = append(consumers, c)
				}

				sort.Slice(consumers, func(i, j int) bool {
					return strings.ToLower(consumers[i].DestinationName) < strings.ToLower(consumers[j].DestinationName)
				})
				return consumers, nil
			}
		}
	}

	// 2. Fallback: Query consumer MBeans directly
	mbeanPattern := "org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=*,subcomponent=consumers,consumer-id=*"
	consReq := JolokiaRequest{
		Type:  "read",
		Mbean: mbeanPattern,
	}

	consBytes, err := a.doRequest(consReq)
	if err != nil {
		return []domain.Consumer{}, nil
	}

	var mbeanResult struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(consBytes, &mbeanResult); err != nil {
		return []domain.Consumer{}, nil
	}

	var consumers []domain.Consumer
	for k, props := range mbeanResult.Value {
		cID := a.extractProperty(k, "consumer-id")
		qName := a.extractProperty(k, "queue")

		c := domain.Consumer{
			ConsumerID:      cID,
			DestinationName: qName,
		}

		if v, ok := props["ConnectionID"].(string); ok {
			c.ConnectionID = v
		}
		if v, ok := props["SessionID"].(string); ok {
			c.ClientID = v
		}
		if v, ok := props["RemoteAddress"].(string); ok {
			c.RemoteAddress = strings.TrimPrefix(strings.TrimPrefix(v, "/"), "tcp://")
		}
		if v, ok := props["MessagesAcknowledged"].(float64); ok {
			c.Dequeues = int64(v)
		}
		if v, ok := props["DeliveringCount"].(float64); ok {
			c.PendingQueueSize = int64(v)
		}
		if v, ok := props["Filter"].(string); ok {
			c.Filter = v
		} else if v, ok := props["FilterString"].(string); ok {
			c.Filter = v
		}

		pid, uptime := a.parseConsumerInfo(c.ClientID, c.ConnectionID)
		c.PID = pid
		c.Uptime = uptime

		consumers = append(consumers, c)
	}

	sort.Slice(consumers, func(i, j int) bool {
		return strings.ToLower(consumers[i].DestinationName) < strings.ToLower(consumers[j].DestinationName)
	})

	return consumers, nil
}

func (a *ArtemisJolokiaClient) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	// Query specific queue MBean using wildcard address to support any address binding
	mbeanPattern := fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=%s", name)
	if !strings.Contains(name, "\"") {
		mbeanPattern = fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=\"%s\"", name)
	}

	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: mbeanPattern,
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		// Fallback without quotes
		mbeanPattern = fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=%s", name)
		reqData.Mbean = mbeanPattern
		respBytes, err = a.doRequest(reqData)
		if err != nil {
			return nil, err
		}
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	qd := &domain.QueueDetail{
		Name: name,
	}

	var specificMBean string
	for mbeanKey, props := range result.Value {
		specificMBean = mbeanKey
		if v, ok := props["MessageCount"]; ok {
			qd.QueueSize = parseValInt64(v)
		}
		if v, ok := props["ConsumerCount"]; ok {
			qd.ConsumerCount = parseValInt64(v)
		}
		if v, ok := props["MessagesAdded"]; ok {
			qd.EnqueueCount = parseValInt64(v)
		}
		if v, ok := props["MessagesAcknowledged"]; ok {
			qd.DequeueCount = parseValInt64(v)
		}
		if v, ok := props["DeliveringCount"]; ok {
			qd.DeliveringCount = parseValInt64(v)
			qd.InFlightCount = qd.DeliveringCount
		}
		if v, ok := props["MessagesExpired"]; ok {
			qd.MessagesExpired = parseValInt64(v)
			qd.ExpiredCount = qd.MessagesExpired
		}
		if v, ok := props["MessagesKilled"]; ok {
			qd.MessagesKilled = parseValInt64(v)
			if qd.ExpiredCount == 0 {
				qd.ExpiredCount = qd.MessagesKilled
			}
		}
		if v, ok := props["ID"]; ok {
			qd.ID = fmt.Sprintf("%v", v)
		}
		if v, ok := props["Paused"]; ok {
			qd.Paused = parseValBool(v)
		}
		if v, ok := props["MessagesDispatched"]; ok {
			qd.DispatchCount = parseValInt64(v)
		} else if v, ok := props["DispatchCount"]; ok {
			qd.DispatchCount = parseValInt64(v)
		}
		if v, ok := props["PersistentSize"]; ok {
			qd.StoreMessageSize = parseValInt64(v)
		}
		if v, ok := props["MemoryUsageBytes"]; ok {
			qd.MemoryUsageBytes = parseValInt64(v)
		} else if v, ok := props["MemoryUsage"]; ok {
			qd.MemoryUsageBytes = parseValInt64(v)
		} else {
			qd.MemoryUsageBytes = qd.StoreMessageSize
		}
		if v, ok := props["Address"].(string); ok && v != "" {
			qd.Address = v
		} else {
			qd.Address = a.extractProperty(mbeanKey, "address")
		}
		if v, ok := props["RoutingType"].(string); ok && v != "" {
			qd.RoutingType = v
		} else {
			qd.RoutingType = a.extractProperty(mbeanKey, "routing-type")
		}
		if v, ok := props["Durable"]; ok {
			qd.Durable = parseValBool(v)
		}
		if v, ok := props["Temporary"]; ok {
			qd.Temporary = parseValBool(v)
		}
		if v, ok := props["Filter"].(string); ok {
			qd.Filter = v
		} else if v, ok := props["FilterString"].(string); ok {
			qd.Filter = v
		}
		if v, ok := props["MaxConsumers"]; ok {
			qd.MaxConsumers = int(parseValInt64(v))
		}
		if v, ok := props["PurgeOnNoConsumers"]; ok {
			qd.PurgeOnNoConsumers = parseValBool(v)
		}
		if v, ok := props["Exclusive"]; ok {
			qd.Exclusive = parseValBool(v)
		}
		if v, ok := props["NonDestructive"]; ok {
			qd.NonDestructive = parseValBool(v)
		}
		if v, ok := props["GroupRebalance"]; ok {
			qd.GroupRebalance = parseValBool(v)
		}
		if v, ok := props["RingSize"]; ok {
			qd.RingSize = parseValInt64(v)
		}
		if v, ok := props["ForwardingAddress"].(string); ok {
			qd.ForwardingAddress = v
		} else if v, ok := props["FwdAddress"].(string); ok {
			qd.ForwardingAddress = v
		}
		if v, ok := props["DeadLetterAddress"].(string); ok {
			qd.DeadLetterAddress = v
		} else if v, ok := props["DLA"].(string); ok {
			qd.DeadLetterAddress = v
		}
		if v, ok := props["ExpiryAddress"].(string); ok {
			qd.ExpiryAddress = v
		}
		if v, ok := props["User"].(string); ok && v != "" {
			qd.User = v
		} else if v, ok := props["Owner"].(string); ok && v != "" {
			qd.User = v
		}
		if v, ok := props["ScheduledCount"]; ok {
			qd.ScheduledCount = parseValInt64(v)
		} else if v, ok := props["MessagesScheduled"]; ok {
			qd.ScheduledCount = parseValInt64(v)
		}
		break
	}

	// Resolve connection RemoteAddress map
	connMap := make(map[string]string)
	conns, _ := a.GetConnections()
	for _, conn := range conns {
		connMap[conn.Name] = conn.RemoteAddress
	}

	// Directly query consumers on this specific queue MBean
	if specificMBean != "" {
		consReq := JolokiaRequest{
			Type:      "exec",
			Mbean:     specificMBean,
			Operation: "listConsumersAsJSON()",
		}
		if cBytes, err := a.doRequest(consReq); err == nil {
			var cResult struct {
				Value string `json:"value"`
			}
			if err := json.Unmarshal(cBytes, &cResult); err == nil && cResult.Value != "" {
				var rawCons []struct {
					ConsumerID           interface{} `json:"consumerID"`
					SequentialID         interface{} `json:"sequentialId"`
					ConnectionID         string      `json:"connectionID"`
					SessionID            string      `json:"sessionID"`
					MessagesAcknowledged int64       `json:"messagesAcknowledged"`
					CreationTime         int64       `json:"creationTime"`
				}
				if err := json.Unmarshal([]byte(cResult.Value), &rawCons); err == nil {
					for _, rc := range rawCons {
						cID := fmt.Sprintf("%v", rc.ConsumerID)
						remoteAddr := connMap[rc.ConnectionID]
						if remoteAddr == "" {
							remoteAddr = "127.0.0.1"
						}

						uptime := "-"
						if rc.CreationTime > 0 {
							dur := time.Since(time.UnixMilli(rc.CreationTime))
							if dur > 0 {
								uptime = formatDuration(dur)
							}
						}

						pid, _ := a.parseConsumerInfo(rc.SessionID, rc.ConnectionID)
						qd.Consumers = append(qd.Consumers, domain.Consumer{
							ConsumerID:      cID,
							ConnectionID:    rc.ConnectionID,
							ClientID:        rc.SessionID,
							DestinationName: name,
							RemoteAddress:   remoteAddr,
							Dequeues:        rc.MessagesAcknowledged,
							PID:             pid,
							Uptime:          uptime,
						})
					}
				}
			}
		}
	}

	// Fallback to GetAllConsumers if specific MBean query returned nothing but ConsumerCount > 0
	if len(qd.Consumers) == 0 && qd.ConsumerCount > 0 {
		allConsumers, err := a.GetAllConsumers()
		if err == nil {
			for _, c := range allConsumers {
				if strings.EqualFold(c.DestinationName, name) {
					qd.Consumers = append(qd.Consumers, c)
				}
			}
		}
	}

	// Populate Producers for this Queue
	allProds, _ := a.GetAllProducers()
	for _, p := range allProds {
		if p.DestinationName == name || strings.EqualFold(p.DestinationName, name) {
			qd.Producers = append(qd.Producers, p)
		}
	}

	return qd, nil
}

func (a *ArtemisJolokiaClient) CreateQueue(name string) error {
	// In Artemis, createQueue on ActiveMQServerControl takes (address, queueName, routingType)
	// e.g. createQueue(java.lang.String,java.lang.String,java.lang.String)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.getServerControlMBean(),
		Operation: "createQueue(java.lang.String,java.lang.String,java.lang.String)",
		Arguments: []interface{}{name, name, "ANYCAST"},
	}

	_, err := a.doRequest(reqData)
	if err != nil {
		// Fallback for older Artemis versions: createAddress or 2-arg createQueue
		reqData.Operation = "createQueue(java.lang.String,java.lang.String)"
		reqData.Arguments = []interface{}{name, name}
		_, err2 := a.doRequest(reqData)
		if err2 == nil {
			return nil
		}
		return err
	}
	return nil
}

func (a *ArtemisJolokiaClient) DeleteQueue(name string) error {
	// In Artemis: destroyQueue(java.lang.String,boolean) or destroyQueue(java.lang.String)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.getServerControlMBean(),
		Operation: "destroyQueue(java.lang.String,boolean)",
		Arguments: []interface{}{name, true},
	}

	_, err := a.doRequest(reqData)
	if err != nil {
		// Fallback for single arg destroyQueue
		reqData.Operation = "destroyQueue(java.lang.String)"
		reqData.Arguments = []interface{}{name}
		_, err2 := a.doRequest(reqData)
		if err2 == nil {
			return nil
		}
		return err
	}
	return nil
}

func (a *ArtemisJolokiaClient) CreateTopic(name string) error {
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.getServerControlMBean(),
		Operation: "createAddress(java.lang.String,java.lang.String)",
		Arguments: []interface{}{name, "MULTICAST"},
	}

	_, err := a.doRequest(reqData)
	if err != nil {
		// Fallback for createQueue with MULTICAST routing
		reqData.Operation = "createQueue(java.lang.String,java.lang.String,java.lang.String)"
		reqData.Arguments = []interface{}{name, name, "MULTICAST"}
		_, err2 := a.doRequest(reqData)
		if err2 == nil {
			return nil
		}
		return err
	}
	return nil
}

func (a *ArtemisJolokiaClient) DeleteTopic(name string) error {
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.getServerControlMBean(),
		Operation: "deleteAddress(java.lang.String)",
		Arguments: []interface{}{name},
	}

	_, err := a.doRequest(reqData)
	if err != nil {
		// Fallback: destroyQueue
		reqData.Operation = "destroyQueue(java.lang.String,boolean)"
		reqData.Arguments = []interface{}{name, true}
		_, err2 := a.doRequest(reqData)
		if err2 == nil {
			return nil
		}
		return err
	}
	return nil
}

func (a *ArtemisJolokiaClient) PurgeQueue(name string) error {
	queueMBean, err := a.findQueueMBean(name)
	if err != nil {
		return err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "removeAllMessages()",
	}

	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) RemoveMessage(queueName string, messageID string) error {
	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return err
	}

	// Artemis removeMessage can take long messageID or string filter
	if numID, err := strconv.ParseInt(messageID, 10, 64); err == nil {
		reqData := JolokiaRequest{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "removeMessage(long)",
			Arguments: []interface{}{numID},
		}
		if _, err := a.doRequest(reqData); err == nil {
			return nil
		}
	}

	// Fallback using filter
	filter := fmt.Sprintf("JMSMessageID = '%s' OR AMQMessageID = '%s'", messageID, messageID)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "removeMessages(java.lang.String)",
		Arguments: []interface{}{filter},
	}
	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) MoveMessage(queueName string, messageID string, destQueue string) error {
	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return err
	}

	filter := fmt.Sprintf("JMSMessageID = '%s' OR AMQMessageID = '%s'", messageID, messageID)
	if _, err := strconv.ParseInt(messageID, 10, 64); err == nil {
		filter = fmt.Sprintf("AMQMessageID = %s OR JMSMessageID = '%s'", messageID, messageID)
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "moveMessages(java.lang.String,java.lang.String)",
		Arguments: []interface{}{filter, destQueue},
	}

	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) CopyMessage(queueName string, messageID string, destQueue string) error {
	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return err
	}

	filter := fmt.Sprintf("JMSMessageID = '%s' OR AMQMessageID = '%s'", messageID, messageID)
	if _, err := strconv.ParseInt(messageID, 10, 64); err == nil {
		filter = fmt.Sprintf("AMQMessageID = %s OR JMSMessageID = '%s'", messageID, messageID)
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "copyMessages(java.lang.String,java.lang.String)",
		Arguments: []interface{}{filter, destQueue},
	}

	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) RetryMessage(queueName string, messageID string) error {
	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return err
	}

	if numID, err := strconv.ParseInt(messageID, 10, 64); err == nil {
		reqData := JolokiaRequest{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "retryMessage(long)",
			Arguments: []interface{}{numID},
		}
		if _, err := a.doRequest(reqData); err == nil {
			return nil
		}
	}

	filter := fmt.Sprintf("JMSMessageID = '%s' OR AMQMessageID = '%s'", messageID, messageID)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "retryMessages(java.lang.String)",
		Arguments: []interface{}{filter},
	}

	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) RetryAllMessages(queueName string) (int, error) {
	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return 0, err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "retryMessages(java.lang.String)",
		Arguments: []interface{}{""},
	}

	respBytes, err := a.doRequest(reqData)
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

func (a *ArtemisJolokiaClient) MoveAllMessages(queueName string, destQueue string) (int, error) {
	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return 0, err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "moveMessages(java.lang.String,java.lang.String)",
		Arguments: []interface{}{"", destQueue},
	}

	respBytes, err := a.doRequest(reqData)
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

func (a *ArtemisJolokiaClient) PauseQueue(queueName, routingType string) error {
	queueMBean, err := a.findQueueMBeanWithRouting(queueName, routingType)
	if err != nil {
		return err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "pause()",
	}

	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) ResumeQueue(queueName, routingType string) error {
	queueMBean, err := a.findQueueMBeanWithRouting(queueName, routingType)
	if err != nil {
		return err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "resume()",
	}

	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) ResetQueueMessageCounter(queueName, routingType string) error {
	queueMBean, err := a.findQueueMBeanWithRouting(queueName, routingType)
	if err != nil {
		return err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "resetMessageCounter()",
	}

	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) PauseAddress(addressName string) error {
	addressMBean, err := a.findAddressMBean(addressName)
	if err != nil {
		return err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     addressMBean,
		Operation: "pause()",
	}

	_, err = a.doRequest(reqData)
	return err
}

func (a *ArtemisJolokiaClient) ResumeAddress(addressName string) error {
	addressMBean, err := a.findAddressMBean(addressName)
	if err != nil {
		return err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     addressMBean,
		Operation: "resume()",
	}

	_, err = a.doRequest(reqData)
	return err
}

// CloseConnection severs an active client connection by its ID.
func (a *ArtemisJolokiaClient) CloseConnection(connectionID string) error {
	trimmedID := strings.TrimSpace(connectionID)
	if trimmedID == "" {
		return fmt.Errorf("connectionID cannot be empty")
	}

	mbean := a.getServerControlMBean()

	// Primary operation: closeConnectionWithID(java.lang.String)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "closeConnectionWithID(java.lang.String)",
		Arguments: []interface{}{trimmedID},
	}

	_, err := a.doRequest(reqData)
	if err == nil {
		return nil
	}

	// Fallback 1: bare operation name
	reqData.Operation = "closeConnectionWithID"
	if _, fallbackErr := a.doRequest(reqData); fallbackErr == nil {
		return nil
	}

	// Fallback 2: closeConnection(java.lang.String)
	reqData.Operation = "closeConnection(java.lang.String)"
	if _, fallbackErr := a.doRequest(reqData); fallbackErr == nil {
		return nil
	}

	// Fallback 3: bare closeConnection
	reqData.Operation = "closeConnection"
	if _, fallbackErr := a.doRequest(reqData); fallbackErr == nil {
		return nil
	}

	return err
}

// CloseConsumer terminates an active consumer by its ID.
func (a *ArtemisJolokiaClient) CloseConsumer(consumerID string) error {
	trimmedID := strings.TrimSpace(consumerID)
	if trimmedID == "" {
		return fmt.Errorf("consumerID cannot be empty")
	}

	mbean := a.getServerControlMBean()

	// Tier 1: Fast path / Mock compatibility with 1-argument closeConsumerWithID
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "closeConsumerWithID(java.lang.String)",
		Arguments: []interface{}{trimmedID},
	}

	_, err := a.doRequest(reqData)
	if err == nil {
		return nil
	}

	// Tier 2: Real Artemis compatibility - resolve sessionID from GetAllConsumers
	if consumers, listErr := a.GetAllConsumers(); listErr == nil {
		for _, c := range consumers {
			if c.ConsumerID == trimmedID && c.ClientID != "" {
				sessionID := c.ClientID
				twoArgReq := JolokiaRequest{
					Type:      "exec",
					Mbean:     mbean,
					Operation: "closeConsumerWithID(java.lang.String,java.lang.String)",
					Arguments: []interface{}{sessionID, trimmedID},
				}
				if _, twoArgErr := a.doRequest(twoArgReq); twoArgErr == nil {
					return nil
				}
				break
			}
		}
	}

	// Tier 3: Fallback to closeConsumer(java.lang.String) on ServerControl
	reqData.Operation = "closeConsumer(java.lang.String)"
	if _, fallbackErr := a.doRequest(reqData); fallbackErr == nil {
		return nil
	}

	return err
}

// Helper methods

func (a *ArtemisJolokiaClient) getServerControlMBean() string {
	bn := a.getBrokerName()
	if bn != "" && bn != "localhost" {
		return fmt.Sprintf("org.apache.activemq.artemis:broker=\"%s\"", bn)
	}
	return "org.apache.activemq.artemis:broker=*"
}

func (a *ArtemisJolokiaClient) findQueueMBean(queueName string) (string, error) {
	return a.findQueueMBeanWithRouting(queueName, "")
}

func (a *ArtemisJolokiaClient) findQueueMBeanWithRouting(queueName, routingType string) (string, error) {
	var patterns []string
	if routingType != "" {
		rtQuoted := fmt.Sprintf("%q", strings.ToLower(routingType))
		patterns = append(patterns,
			fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=%s,queue=\"%s\"", rtQuoted, queueName),
		)
	}
	patterns = append(patterns,
		fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=\"%s\"", queueName),
		fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=%s", queueName),
	)

	var respBytes []byte
	var lastErr error
	for _, pattern := range patterns {
		reqData := JolokiaRequest{
			Type:  "read",
			Mbean: pattern,
		}
		respBytes, lastErr = a.doRequest(reqData)
		if lastErr == nil && len(respBytes) > 0 {
			break
		}
	}
	if lastErr != nil {
		return "", fmt.Errorf("queue mbean not found for '%s': %w", queueName, lastErr)
	}

	var result struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err == nil && len(result.Value) > 0 {
		for mbean := range result.Value {
			return mbean, nil
		}
	}

	defaultRT := "anycast"
	if routingType != "" {
		defaultRT = strings.ToLower(routingType)
	}

	// Default template if query returned empty
	bn := a.getBrokerName()
	if bn != "" && bn != "localhost" {
		return fmt.Sprintf("org.apache.activemq.artemis:broker=\"%s\",component=addresses,address=\"%s\",subcomponent=queues,routing-type=\"%s\",queue=\"%s\"", bn, queueName, defaultRT, queueName), nil
	}
	return fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=\"%s\",subcomponent=queues,routing-type=\"%s\",queue=\"%s\"", queueName, defaultRT, queueName), nil
}

func (a *ArtemisJolokiaClient) findAddressMBean(addressName string) (string, error) {
	pattern := fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=%q", addressName)
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: pattern,
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil || len(respBytes) == 0 {
		pattern = fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=%s", addressName)
		reqData.Mbean = pattern
		respBytes, err = a.doRequest(reqData)
	}

	if err == nil && len(respBytes) > 0 {
		var result struct {
			Value map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err == nil && len(result.Value) > 0 {
			targetKey := fmt.Sprintf("address=%q", addressName)
			targetKeyUnquoted := fmt.Sprintf("address=%s", addressName)
			for mbean := range result.Value {
				a.extractBrokerName(mbean)
				if strings.Contains(mbean, targetKey) || strings.Contains(mbean, targetKeyUnquoted) {
					return mbean, nil
				}
			}
			for mbean := range result.Value {
				return mbean, nil
			}
		}
	}

	bn := a.getBrokerName()
	if bn != "" && bn != "localhost" {
		return fmt.Sprintf("org.apache.activemq.artemis:broker=%q,component=addresses,address=%q", bn, addressName), nil
	}
	return fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=%q", addressName), nil
}

func parseValInt64(v interface{}) int64 {
	switch val := v.(type) {
	case float64:
		return int64(val)
	case float32:
		return int64(val)
	case int64:
		return val
	case int:
		return int64(val)
	case int32:
		return int64(val)
	case json.Number:
		if n, err := val.Int64(); err == nil {
			return n
		}
	case string:
		if parsed, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64); err == nil {
			return parsed
		}
	}
	return 0
}

func parseValBool(v interface{}) bool {
	switch val := v.(type) {
	case bool:
		return val
	case int:
		return val == 1
	case int64:
		return val == 1
	case float64:
		return val == 1.0
	case string:
		return strings.EqualFold(strings.TrimSpace(val), "true")
	}
	return false
}

func parseValFloat64(v interface{}) float64 {
	switch val := v.(type) {
	case float64:
		return val
	case float32:
		return float64(val)
	case int64:
		return float64(val)
	case int:
		return float64(val)
	case int32:
		return float64(val)
	case json.Number:
		if f, err := val.Float64(); err == nil {
			return f
		}
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(val), 64); err == nil {
			return f
		}
	}
	return 0
}

func (a *ArtemisJolokiaClient) extractProperty(mbeanStr, propName string) string {
	parts := strings.Split(mbeanStr, ",")
	for _, p := range parts {
		kv := strings.SplitN(p, "=", 2)
		if len(kv) == 2 && strings.TrimSpace(kv[0]) == propName {
			val := strings.TrimSpace(kv[1])
			val = strings.Trim(val, "\"")
			return val
		}
	}
	return ""
}

func (a *ArtemisJolokiaClient) extractBrokerName(mbeanStr string) {
	if a.getBrokerName() == "localhost" || a.getBrokerName() == "" {
		bn := a.extractProperty(mbeanStr, "broker")
		if bn != "" {
			a.setBrokerName(bn)
		}
	}
}

func (a *ArtemisJolokiaClient) parseConsumerInfo(clientID, connectionID string) (string, string) {
	isDefaultCID := strings.HasPrefix(clientID, "ID:")
	isDefaultConnID := strings.HasPrefix(connectionID, "ID:")

	cleanCID := strings.ReplaceAll(clientID, ":", "-")
	cleanCID = strings.ReplaceAll(cleanCID, "_", "-")
	cleanConnID := strings.ReplaceAll(connectionID, ":", "-")
	cleanConnID = strings.ReplaceAll(cleanConnID, "_", "-")

	pid := "-"
	uptime := "-"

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
		case 10:
			connectedAt = time.Unix(ts, 0)
		case 13:
			connectedAt = time.Unix(ts/1000, (ts%1000)*1e6)
		case 14:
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

func (a *ArtemisJolokiaClient) BrokerType() string {
	return "artemis"
}

func (a *ArtemisJolokiaClient) GetAddresses() ([]domain.Address, error) {
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=addresses,address=*",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		if strings.Contains(err.Error(), "status 404") || strings.Contains(err.Error(), "No MBean") {
			return []domain.Address{}, nil
		}
		return nil, err
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}

	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, err
	}

	var addresses []domain.Address
	for mbeanKey, props := range result.Value {
		name := ""
		if v, ok := props["Address"].(string); ok && v != "" {
			name = v
		} else if v, ok := props["Name"].(string); ok && v != "" {
			name = v
		} else {
			name = a.extractProperty(mbeanKey, "address")
		}

		if name != "" {
			addr := domain.Address{
				Name: name,
			}

			// RoutingTypes can be []interface{}, []string, or a string array representation
			switch v := props["RoutingTypes"].(type) {
			case []interface{}:
				for _, rt := range v {
					if rtStr, ok := rt.(string); ok {
						addr.RoutingTypes = append(addr.RoutingTypes, rtStr)
					}
				}
			case []string:
				addr.RoutingTypes = append(addr.RoutingTypes, v...)
			case string:
				if v != "" {
					trimmed := strings.Trim(v, "[]\" ")
					for _, part := range strings.Split(trimmed, ",") {
						p := strings.Trim(part, " \"'")
						if p != "" {
							addr.RoutingTypes = append(addr.RoutingTypes, p)
						}
					}
				}
			}
			if len(addr.RoutingTypes) == 0 {
				if rt, ok := props["RoutingType"].(string); ok && rt != "" {
					addr.RoutingTypes = []string{rt}
				}
			}

			switch v := props["QueueNames"].(type) {
			case []interface{}:
				addr.BoundQueues = len(v)
			case []string:
				addr.BoundQueues = len(v)
			case string:
				if v != "" {
					trimmed := strings.Trim(v, "[]\" ")
					count := 0
					for _, part := range strings.Split(trimmed, ",") {
						if strings.TrimSpace(part) != "" {
							count++
						}
					}
					addr.BoundQueues = count
				}
			case float64, int64, int:
				addr.BoundQueues = int(parseValInt64(v))
			}

			if addr.BoundQueues == 0 {
				if v, ok := props["NumberOfQueues"]; ok {
					addr.BoundQueues = int(parseValInt64(v))
				} else if v, ok := props["QueueCount"]; ok {
					addr.BoundQueues = int(parseValInt64(v))
				}
			}

			if v, ok := props["NumberOfMessages"]; ok {
				addr.Messages = parseValInt64(v)
			} else if v, ok := props["MessageCount"]; ok {
				addr.Messages = parseValInt64(v)
			} else if v, ok := props["Messages"]; ok {
				addr.Messages = parseValInt64(v)
			}

			if v, ok := props["AddressSize"]; ok {
				addr.AddressSize = parseValInt64(v)
			} else if v, ok := props["MemoryUsage"]; ok {
				addr.AddressSize = parseValInt64(v)
			}

			if v, ok := props["IsPaging"]; ok {
				addr.Paging = parseValBool(v)
			} else if v, ok := props["Paging"]; ok {
				addr.Paging = parseValBool(v)
			}

			if v, ok := props["AddressLimitPercent"]; ok {
				addr.AddressLimitPercent = int(parseValInt64(v))
			}

			if v, ok := props["Paused"]; ok {
				addr.Paused = parseValBool(v)
			}

			addresses = append(addresses, addr)
		}
	}

	// Sort alphabetically by name
	sort.Slice(addresses, func(i, j int) bool {
		return addresses[i].Name < addresses[j].Name
	})

	return addresses, nil
}

func (a *ArtemisJolokiaClient) GetAllProducers() ([]domain.Producer, error) {
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.getServerControlMBean(),
		Operation: "listProducersAsJSON(java.lang.String)",
		Arguments: []interface{}{"{}"},
	}

	respBytes, err := a.doRequest(reqData)
	if err == nil {
		var rawJSON string
		var resultStr struct {
			Value string `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &resultStr); err == nil && resultStr.Value != "" {
			rawJSON = resultStr.Value
		} else {
			var resultMap struct {
				Value map[string]string `json:"value"`
			}
			if err := json.Unmarshal(respBytes, &resultMap); err == nil && len(resultMap.Value) > 0 {
				for _, v := range resultMap.Value {
					rawJSON = v
					break
				}
			}
		}

		if rawJSON != "" {
			var rawProducers []struct {
				ID            interface{} `json:"id"`
				ProducerID    interface{} `json:"producerID"`
				ConnectionID  string      `json:"connectionID"`
				SessionID     string      `json:"sessionID"`
				Address       string      `json:"address"`
				RemoteAddress string      `json:"remoteAddress"`
				ClientAddress string      `json:"clientAddress"`
				User          string      `json:"user"`
				MsgSent       int64       `json:"msgSent"`
				MessagesSent  int64       `json:"messagesSent"`
			}
			if err := json.Unmarshal([]byte(rawJSON), &rawProducers); err == nil {
				var producers []domain.Producer
				for _, rp := range rawProducers {
					pID := fmt.Sprintf("%v", rp.ID)
					if pID == "" || pID == "<nil>" {
						pID = fmt.Sprintf("%v", rp.ProducerID)
					}
					addr := rp.RemoteAddress
					if addr == "" {
						addr = rp.ClientAddress
					}
					addr = strings.TrimPrefix(addr, "/")
					addr = strings.TrimPrefix(addr, "tcp://")

					sent := rp.MsgSent
					if sent == 0 {
						sent = rp.MessagesSent
					}

					producers = append(producers, domain.Producer{
						ProducerID:      pID,
						ClientID:        rp.SessionID,
						ConnectionID:    rp.ConnectionID,
						DestinationName: rp.Address,
						RemoteAddress:   addr,
						SentCount:       sent,
						User:            rp.User,
					})
				}
				sort.Slice(producers, func(i, j int) bool {
					if producers[i].DestinationName == producers[j].DestinationName {
						return producers[i].ProducerID < producers[j].ProducerID
					}
					return producers[i].DestinationName < producers[j].DestinationName
				})
				return producers, nil
			}
		}
	}
	return []domain.Producer{}, nil
}

func (a *ArtemisJolokiaClient) GetTopicDetail(name string) (*domain.TopicDetail, error) {
	topics, err := a.GetTopics()
	if err != nil {
		return nil, err
	}
	var matched *domain.Topic
	for _, t := range topics {
		if t.Name == name {
			matched = &t
			break
		}
	}
	if matched == nil {
		return &domain.TopicDetail{
			Name: name,
		}, nil
	}

	td := &domain.TopicDetail{
		Name:          matched.Name,
		ConsumerCount: matched.ConsumerCount,
		EnqueueCount:  matched.EnqueueCount,
		DequeueCount:  matched.DequeueCount,
	}

	allConsumers, _ := a.GetAllConsumers()
	for _, c := range allConsumers {
		if c.DestinationName == name || strings.EqualFold(c.DestinationName, name) {
			td.Subscribers = append(td.Subscribers, c)
		}
	}

	allProducers, _ := a.GetAllProducers()
	for _, p := range allProducers {
		if p.DestinationName == name || strings.EqualFold(p.DestinationName, name) {
			td.Producers = append(td.Producers, p)
		}
	}

	return td, nil
}

// GetSystemProperties reads JVM system properties via java.lang:type=Runtime.
func (a *ArtemisJolokiaClient) GetSystemProperties() ([]domain.SystemProperty, error) {
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "java.lang:type=Runtime",
		Attribute: "SystemProperties",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return nil, err
	}

	return parseSystemPropertiesResponse(respBytes)
}

// GetThreads dumps live JVM threads via java.lang:type=Threading.
// Falls back to AllThreadIds (read) + getThreadInfo (exec) when dumpAllThreads is blocked by RBAC (403).
func (a *ArtemisJolokiaClient) GetThreads() ([]domain.ThreadInfo, error) {
	return fetchThreadsWithFallback(a.doRequest)
}

func (a *ArtemisJolokiaClient) resolveJMXTargetMBean(targetType, queueName, routingType string) (string, error) {
	target := strings.TrimSpace(targetType)
	if target == "" || strings.EqualFold(target, "broker") {
		return a.getServerControlMBean(), nil
	}
	if strings.EqualFold(target, "queue") {
		q := strings.TrimSpace(queueName)
		if q == "" {
			return "", fmt.Errorf("queueName is required when targetType is 'queue'")
		}
		return a.findQueueMBeanWithRouting(q, routingType)
	}
	return "", fmt.Errorf("unsupported JMX target type %q (expected \"broker\" or \"queue\")", targetType)
}

func (a *ArtemisJolokiaClient) resolveConcreteServerControlMBean() (string, error) {
	reqData := JolokiaRequest{
		Type:      "read",
		Mbean:     "org.apache.activemq.artemis:broker=*",
		Attribute: "Version",
	}
	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return "", err
	}
	var result struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return "", err
	}
	for mbean := range result.Value {
		a.extractBrokerName(mbean)
		return mbean, nil
	}
	return "", fmt.Errorf("no Artemis broker MBean found")
}

// ListJMXOperations discovers executable JMX operations on an Artemis broker or queue MBean.
func (a *ArtemisJolokiaClient) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	mbean, err := a.resolveJMXTargetMBean(targetType, queueName, routingType)
	if err != nil {
		return nil, err
	}

	reqData := JolokiaRequest{
		Type: "list",
		Path: jolokiaEscapeListPath(mbean),
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil && strings.Contains(mbean, "*") && (strings.TrimSpace(targetType) == "" || strings.EqualFold(strings.TrimSpace(targetType), "broker")) {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
			reqData.Path = jolokiaEscapeListPath(concrete)
			respBytes, err = a.doRequest(reqData)
		}
	}
	if err != nil {
		return nil, err
	}

	return parseJMXOperationsResponse(respBytes)
}

// ExecuteJMXOperation executes a JMX operation on an Artemis broker or queue MBean.
func (a *ArtemisJolokiaClient) ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error) {
	op := strings.TrimSpace(operation)
	if op == "" {
		return "", fmt.Errorf("operation cannot be empty")
	}

	mbean, err := a.resolveJMXTargetMBean(targetType, queueName, routingType)
	if err != nil {
		return "", err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: op,
		Arguments: args,
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil && strings.Contains(mbean, "*") && (strings.TrimSpace(targetType) == "" || strings.EqualFold(strings.TrimSpace(targetType), "broker")) {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
			reqData.Mbean = concrete
			respBytes, err = a.doRequest(reqData)
		}
	}
	if err != nil {
		return "", err
	}

	return formatJMXExecResponse(respBytes)
}
