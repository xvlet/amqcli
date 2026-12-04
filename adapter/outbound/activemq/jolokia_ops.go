package activemq

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/xvlet/amqcli/domain"
)

func (j *JolokiaClient) CreateQueue(name string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", classicJMXValue(bn)),
		Operation: "addQueue",
		Arguments: []interface{}{name},
	}
	_, err = j.doRequest(reqData)
	return err
}

// CreateQueueWithOptions delegates to CreateQueue on Classic ActiveMQ brokers.
func (j *JolokiaClient) CreateQueueWithOptions(opts domain.CreateQueueOptions) error {
	name := strings.TrimSpace(opts.Name)
	if name == "" {
		name = strings.TrimSpace(opts.Address)
	}
	if name == "" {
		return fmt.Errorf("queue name cannot be empty")
	}
	return j.CreateQueue(name)
}

func (j *JolokiaClient) DeleteQueue(name string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", classicJMXValue(bn)),
		Operation: "removeQueue",
		Arguments: []interface{}{name},
	}
	_, err = j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) CreateTopic(name string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", classicJMXValue(bn)),
		Operation: "addTopic",
		Arguments: []interface{}{name},
	}
	_, err = j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) DeleteTopic(name string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", classicJMXValue(bn)),
		Operation: "removeTopic",
		Arguments: []interface{}{name},
	}
	_, err = j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) PurgeQueue(name string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(name))
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "purge",
	}
	_, err = j.doRequest(reqData)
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
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(queueName))
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "removeMessage(java.lang.String)",
		Arguments: []interface{}{messageID},
	}
	_, err = j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) MoveMessage(queueName string, messageID string, destQueue string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(queueName))
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "moveMessageTo(java.lang.String,java.lang.String)",
		Arguments: []interface{}{messageID, destQueue},
	}
	_, err = j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) CopyMessage(queueName string, messageID string, destQueue string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(queueName))
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "copyMessageTo(java.lang.String,java.lang.String)",
		Arguments: []interface{}{messageID, destQueue},
	}
	_, err = j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) RetryMessage(queueName string, messageID string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(queueName))
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "retryMessage(java.lang.String)",
		Arguments: []interface{}{messageID},
	}
	_, err = j.doRequest(reqData)
	return err
}

func (j *JolokiaClient) MoveAllMessages(queueName string, destQueue string) (int, error) {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return 0, err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(queueName))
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
	if err := json.Unmarshal(respBytes, &res); err != nil {
		return 0, fmt.Errorf("failed to parse MoveAllMessages response: %w", err)
	}
	if res.Value == nil {
		return 0, nil
	}
	return int(parseValInt64(res.Value)), nil
}

func (j *JolokiaClient) PauseQueue(queueName, _ string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(queueName))
	_, err = j.doRequest(JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "pause",
	})
	return err
}

func (j *JolokiaClient) ResumeQueue(queueName, _ string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(queueName))
	_, err = j.doRequest(JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "resume",
	})
	return err
}

func (j *JolokiaClient) ResetQueueMessageCounter(queueName, _ string) error {
	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}
	mbean := fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(queueName))
	_, err = j.doRequest(JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "resetStatistics",
	})
	return err
}

func (j *JolokiaClient) doMultiAttrRead(mbean string, attributes []string) ([]byte, error) {
	if j.tlsErr != nil {
		return nil, j.tlsErr
	}
	b, err := json.Marshal(jolokiaMultiAttrRequest{
		Type:      "read",
		Mbean:     mbean,
		Attribute: attributes,
	})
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
	}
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
	return nil, fmt.Errorf("jolokia returned invalid JSON (status %d)", resp.StatusCode)
}

func (j *JolokiaClient) CloseConnection(connectionID string) error {
	target := strings.TrimSpace(connectionID)
	if target == "" {
		return fmt.Errorf("connectionID cannot be empty")
	}

	if strings.HasPrefix(target, "org.apache.activemq:") {
		_, err := j.doRequest(JolokiaRequest{
			Type:      "exec",
			Mbean:     target,
			Operation: "stop",
		})
		return err
	}

	bn, err := j.resolveBrokerName()
	if err != nil {
		return err
	}

	patterns := []string{
		fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,connector=clientConnectors,connectorName=*,connectionViewType=clientId,connectionName=*", classicJMXValue(bn)),
		fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,connector=clientConnectors,connectorName=*,connectionViewType=remoteAddress,connectionName=*", classicJMXValue(bn)),
		fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,connector=clientConnectors,connectorName=*,connectionName=*", classicJMXValue(bn)),
	}

	targetAddr := strings.TrimPrefix(target, "tcp://")
	for _, pattern := range patterns {
		respBytes, err := j.doMultiAttrRead(pattern, []string{"ClientId", "RemoteAddress"})
		if err != nil {
			if isClassicMBeanNotFound(err) {
				continue
			}
			return err
		}

		var result struct {
			Value map[string]map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err != nil {
			return fmt.Errorf("failed to parse Classic connections: %w", err)
		}

		keys := make([]string, 0, len(result.Value))
		for k := range result.Value {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		for _, mbeanKey := range keys {
			props := result.Value[mbeanKey]
			connName := extractMBeanProperty(mbeanKey, "connectionName")
			clientID := parseMapString(props, "ClientId")
			remoteAddr := parseMapString(props, "RemoteAddress")

			if connName == target ||
				clientID == target ||
				remoteAddr == target ||
				(remoteAddr != "" && strings.TrimPrefix(remoteAddr, "tcp://") == targetAddr) {
				_, err := j.doRequest(JolokiaRequest{
					Type:      "exec",
					Mbean:     mbeanKey,
					Operation: "stop",
				})
				return err
			}
		}
	}

	return fmt.Errorf("connection %q not found on ActiveMQ Classic broker %q", target, bn)
}

func (j *JolokiaClient) GetJVMStats() (domain.JVMStats, error) {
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
			Mbean: "java.lang:type=Runtime",
		},
		{
			Type:  "read",
			Mbean: "java.lang:type=ClassLoading",
		},
	}

	if j.tlsErr != nil {
		return stats, j.tlsErr
	}
	b, err := json.Marshal(batchReq)
	if err != nil {
		return stats, err
	}
	req, err := http.NewRequest(http.MethodPost, j.url, bytes.NewReader(b))
	if err != nil {
		return stats, err
	}
	j.setCommonHeaders(req)

	// #nosec G704 -- URL sourced from config file, not user input
	resp, err := j.client.Do(req)
	if err != nil {
		return stats, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return stats, fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}

	body, err := readBoundedBody(resp.Body, j.maxResponseBytes)
	if err != nil {
		return stats, err
	}

	var results []struct {
		Status  int    `json:"status"`
		Error   string `json:"error"`
		Request struct {
			Mbean string `json:"mbean"`
		} `json:"request"`
		Value map[string]interface{} `json:"value"`
	}

	if err := json.Unmarshal(body, &results); err != nil {
		return stats, err
	}
	if len(results) == 0 {
		return stats, fmt.Errorf("jolokia JVM stats returned empty batch response")
	}

	for _, r := range results {
		if (r.Status != 0 && r.Status != http.StatusOK) || r.Error != "" {
			errMsg := r.Error
			if errMsg == "" {
				errMsg = fmt.Sprintf("status %d", r.Status)
			}
			return stats, fmt.Errorf("jolokia JVM stats error for %s (status %d): %s", r.Request.Mbean, r.Status, errMsg)
		}

		switch r.Request.Mbean {
		case "java.lang:type=Memory":
			readClassicJVMMemory(r.Value, &stats)
		case "java.lang:type=Threading", "java.lang:type=ClassLoading":
			readClassicJVMGCThreads(r.Request.Mbean, r.Value, &stats)
		case "java.lang:type=OperatingSystem", "java.lang:type=Runtime":
			readClassicJVMRuntimeOS(r.Request.Mbean, r.Value, &stats)
		}
	}

	return stats, nil
}

func readClassicJVMMemory(value map[string]interface{}, stats *domain.JVMStats) {
	if heap, ok := value["HeapMemoryUsage"].(map[string]interface{}); ok {
		if used, ok := heap["used"].(float64); ok {
			stats.HeapMemoryUsed = int64(used)
		}
		if max, ok := heap["max"].(float64); ok {
			stats.HeapMemoryMax = int64(max)
		}
	}
	if nonHeap, ok := value["NonHeapMemoryUsage"].(map[string]interface{}); ok {
		if used, ok := nonHeap["used"].(float64); ok {
			stats.NonHeapMemoryUsed = int64(used)
		}
	}
}

func readClassicJVMGCThreads(mbean string, value map[string]interface{}, stats *domain.JVMStats) {
	switch mbean {
	case "java.lang:type=Threading":
		if count, ok := value["ThreadCount"].(float64); ok {
			stats.ThreadCount = int(count)
		}
		if peak, ok := value["PeakThreadCount"].(float64); ok {
			stats.PeakThreadCount = int(peak)
		}
	case "java.lang:type=ClassLoading":
		if count, ok := value["LoadedClassCount"]; ok {
			stats.LoadedClassCount = int(parseValInt64(count))
		}
	}
}

func readClassicJVMRuntimeOS(mbean string, value map[string]interface{}, stats *domain.JVMStats) {
	if mbean == "java.lang:type=Runtime" {
		if st, ok := value["StartTime"]; ok {
			stats.StartTime = parseValInt64(st)
		}
		if up, ok := value["Uptime"]; ok {
			stats.UptimeMillis = parseValInt64(up)
		}
		return
	}
	if openFD, ok := value["OpenFileDescriptorCount"]; ok {
		if val := parseValInt64(openFD); val > 0 {
			stats.OpenFileDescriptorCount = val
		}
	}
	if maxFD, ok := value["MaxFileDescriptorCount"]; ok {
		if val := parseValInt64(maxFD); val > 0 {
			stats.MaxFileDescriptorCount = val
		}
	}
	if procs, ok := value["AvailableProcessors"]; ok {
		if val := int(parseValInt64(procs)); val > 0 {
			stats.AvailableProcessors = val
		}
	}
	if load, ok := value["SystemLoadAverage"]; ok && load != nil {
		if f := parseValFloat64(load); f >= 0 {
			stats.SystemLoadAverage = f
		}
	}
	if arch, ok := value["Arch"].(string); ok {
		stats.Arch = arch
	}
	cpu := -1.0
	if rawCPU, ok := value["SystemCpuLoad"]; ok && rawCPU != nil {
		cpu = parseValFloat64(rawCPU)
	}
	if cpu < 0 {
		if rawCPU, ok := value["ProcessCpuLoad"]; ok && rawCPU != nil {
			cpu = parseValFloat64(rawCPU)
		}
	}
	if cpu >= 0 {
		if cpu <= 1.0 {
			cpu *= 100.0
		}
		stats.SystemCPUUsage = cpu
	}
	var totalMem, freeMem int64
	if v, ok := value["TotalPhysicalMemorySize"]; ok {
		totalMem = parseValInt64(v)
	} else if v, ok := value["TotalMemorySize"]; ok {
		totalMem = parseValInt64(v)
	}
	if v, ok := value["FreePhysicalMemorySize"]; ok {
		freeMem = parseValInt64(v)
	} else if v, ok := value["FreeMemorySize"]; ok {
		freeMem = parseValInt64(v)
	}
	if totalMem > 0 {
		stats.SystemMemoryTotal = totalMem
		if freeMem > 0 && totalMem >= freeMem {
			stats.SystemMemoryUsed = totalMem - freeMem
		}
	}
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
		bn, err := j.resolveBrokerName()
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s", classicJMXValue(bn)), nil
	}
	if strings.EqualFold(target, "queue") {
		q := strings.TrimSpace(queueName)
		if q == "" {
			return "", fmt.Errorf("queueName is required when targetType is 'queue'")
		}
		bn, err := j.resolveBrokerName()
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("org.apache.activemq:type=Broker,brokerName=%s,destinationType=Queue,destinationName=%s", classicJMXValue(bn), classicJMXValue(q)), nil
	}
	if strings.EqualFold(target, "acceptor") || strings.EqualFold(target, "address") {
		return "", fmt.Errorf("%w: JMX target type %q is not supported on ActiveMQ Classic", domain.ErrUnsupported, targetType)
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
				className := parseMapString(fm, "className")
				methodName := parseMapString(fm, "methodName")
				fileName := parseMapString(fm, "fileName")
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

func (j *JolokiaClient) RetryAllMessages(queueName string) (int, error) {
	return 0, fmt.Errorf("%w: RetryAllMessages is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

func (j *JolokiaClient) GetAddresses() ([]domain.Address, error) {
	return nil, fmt.Errorf("%w: GetAddresses is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

func (j *JolokiaClient) GetSessions() ([]domain.Session, error) {
	return nil, fmt.Errorf("%w: GetSessions is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

func (j *JolokiaClient) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	return nil, fmt.Errorf("%w: GetSessionsByConnection is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

func (j *JolokiaClient) PauseAddress(addressName string) error {
	return fmt.Errorf("%w: PauseAddress is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

func (j *JolokiaClient) ResumeAddress(addressName string) error {
	return fmt.Errorf("%w: ResumeAddress is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

func (j *JolokiaClient) CloseConsumer(consumerID string) error {
	return fmt.Errorf("%w: CloseConsumer is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

// CreateAddress is unsupported on Classic ActiveMQ brokers.
func (j *JolokiaClient) CreateAddress(name, routingTypes string) error {
	return fmt.Errorf("%w: CreateAddress is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

// DeleteAddress is unsupported on Classic ActiveMQ brokers.
func (j *JolokiaClient) DeleteAddress(name string, force bool) error {
	return fmt.Errorf("%w: DeleteAddress is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

// CloseSession is unsupported on Classic ActiveMQ brokers.
func (j *JolokiaClient) CloseSession(connectionID, sessionID string) error {
	return fmt.Errorf("%w: CloseSession is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

// ExpireMessages is unsupported on Classic ActiveMQ brokers.
func (j *JolokiaClient) ExpireMessages(queueName, routingType, filter string) (int, error) {
	return 0, fmt.Errorf("%w: ExpireMessages is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

// ChangeMessagePriority is unsupported on Classic ActiveMQ brokers.
func (j *JolokiaClient) ChangeMessagePriority(queueName, routingType, messageID string, newPriority int) error {
	return fmt.Errorf("%w: ChangeMessagePriority is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

// GetTopologyResources is unsupported on Classic ActiveMQ brokers.
func (j *JolokiaClient) GetTopologyResources() ([]domain.TopologyResource, error) {
	return nil, fmt.Errorf("%w: GetTopologyResources is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

// GetJMXAttributes is unsupported on Classic ActiveMQ brokers.
func (j *JolokiaClient) GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error) {
	return nil, fmt.Errorf("%w: GetJMXAttributes is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}

// WriteJMXAttribute is unsupported on Classic ActiveMQ brokers.
func (j *JolokiaClient) WriteJMXAttribute(targetType, queueName, routingType, attribute string, value interface{}) error {
	return fmt.Errorf("%w: WriteJMXAttribute is not supported on ActiveMQ Classic", domain.ErrUnsupported)
}
