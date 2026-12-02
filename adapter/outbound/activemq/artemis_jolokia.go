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

const artemisConnAddrCacheTTL = 5 * time.Second

// ArtemisJolokiaClient implements domain.QueueRepository for Apache ActiveMQ Artemis (2.x / 3.x)
type ArtemisJolokiaClient struct {
	urlMu             sync.RWMutex
	url               string
	originOverride    string
	maxDepth          int
	maxCollectionSize int
	maxObjects        int
	pageSize          int
	maxPages          int
	maxPagesSet       bool
	browseLimit       int
	username          string
	password          string
	brokerNameMu      sync.RWMutex
	brokerName        string
	connMetaMu        sync.RWMutex
	connTotal         int
	connTrunc         bool
	connWarning       string
	connMetaKnown     bool
	connAddrCacheMu   sync.RWMutex
	connAddrCache     map[string]string
	connAddrCacheAt   time.Time
	client            *http.Client
}

var (
	_ domain.QueueRepository             = (*ArtemisJolokiaClient)(nil)
	_ domain.JolokiaMessageFallback      = (*ArtemisJolokiaClient)(nil)
	_ domain.JolokiaMessageFilterRemover = (*ArtemisJolokiaClient)(nil)
	_ domain.ConnectionsMetaProvider     = (*ArtemisJolokiaClient)(nil)
)

// jolokiaMultiAttrRequest represents a Jolokia read request specifying multiple attributes
// as a JSON array, as required by the Jolokia POST protocol.
type jolokiaMultiAttrRequest struct {
	Type      string   `json:"type"`
	Mbean     string   `json:"mbean,omitempty"`
	Attribute []string `json:"attribute,omitempty"`
}

func (a *ArtemisJolokiaClient) setConnectionsMeta(total int, truncated bool, warning string) {
	a.connMetaMu.Lock()
	defer a.connMetaMu.Unlock()
	a.connTotal = total
	a.connTrunc = truncated
	a.connWarning = warning
	a.connMetaKnown = true
}

// GetConnectionsMeta returns pagination/truncation metadata from the most recent GetConnections call.
func (a *ArtemisJolokiaClient) GetConnectionsMeta() (total int, truncated bool, warning string, known bool) {
	a.connMetaMu.RLock()
	defer a.connMetaMu.RUnlock()
	return a.connTotal, a.connTrunc, a.connWarning, a.connMetaKnown
}

func (a *ArtemisJolokiaClient) updateConnectionAddressCache(conns []domain.Connection) map[string]string {
	addrMap := make(map[string]string, len(conns))
	for _, conn := range conns {
		addrMap[conn.Name] = conn.RemoteAddress
	}
	a.connAddrCacheMu.Lock()
	a.connAddrCache = addrMap
	a.connAddrCacheAt = time.Now()
	a.connAddrCacheMu.Unlock()

	copyMap := make(map[string]string, len(addrMap))
	for k, v := range addrMap {
		copyMap[k] = v
	}
	return copyMap
}

// getConnectionAddressMap returns a short-TTL cached connectionID -> remoteAddress map
// without overwriting GetConnectionsMeta truncation/warning state.
func (a *ArtemisJolokiaClient) getConnectionAddressMap() map[string]string {
	a.connAddrCacheMu.RLock()
	if a.connAddrCache != nil && time.Since(a.connAddrCacheAt) < artemisConnAddrCacheTTL {
		copyMap := make(map[string]string, len(a.connAddrCache))
		for k, v := range a.connAddrCache {
			copyMap[k] = v
		}
		a.connAddrCacheMu.RUnlock()
		return copyMap
	}
	a.connAddrCacheMu.RUnlock()

	conns, err := a.fetchConnectionsInternal(false)
	if err != nil {
		return make(map[string]string)
	}
	return a.updateConnectionAddressCache(conns)
}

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
	rawURL := resolveJolokiaBaseURL(cfg, "/console/jolokia")
	maxDepth, maxCollectionSize, maxObjects := resolveJmxLimits(cfg.Jmx)
	rawURL = applyJolokiaQueryParams(rawURL, maxDepth, maxCollectionSize, maxObjects)

	timeout := cfg.Timeouts.Jolokia
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	pageSize := cfg.Jmx.PageSize
	if pageSize <= 0 {
		pageSize = config.DefaultJmxPageSize
	}
	browseLimit := cfg.Messaging.BrowseLimit
	if browseLimit <= 0 {
		browseLimit = domain.DefaultBrowseLimit
	}
	tlsCfg, _ := buildTLSConfig(cfg.TLS)

	return &ArtemisJolokiaClient{
		url:               rawURL,
		originOverride:    resolveJolokiaOriginOverride(cfg),
		maxDepth:          maxDepth,
		maxCollectionSize: maxCollectionSize,
		maxObjects:        maxObjects,
		pageSize:          pageSize,
		maxPages:          cfg.Jmx.EffectiveMaxPages(),
		maxPagesSet:       true,
		browseLimit:       browseLimit,
		username:          cfg.Username,
		password:          cfg.Password,
		brokerName:        "",
		client:            newHTTPClient(timeout, tlsCfg),
	}
}

func (a *ArtemisJolokiaClient) effectivePageSize() int {
	if a.pageSize > 0 {
		return a.pageSize
	}
	return config.DefaultJmxPageSize
}

func (a *ArtemisJolokiaClient) withinMaxPages(page int) bool {
	if !a.maxPagesSet {
		return page <= config.DefaultJmxMaxPages
	}
	if a.maxPages <= 0 {
		return true
	}
	return page <= a.maxPages
}

func (a *ArtemisJolokiaClient) effectiveBrowseLimit() int {
	if a.browseLimit > 0 {
		return a.browseLimit
	}
	return domain.DefaultBrowseLimit
}

// GetURL returns the active Jolokia URL.
func (a *ArtemisJolokiaClient) GetURL() string {
	a.urlMu.RLock()
	defer a.urlMu.RUnlock()
	return a.url
}

// SetURL sets or updates the Jolokia URL and resets cached broker/connection state.
func (a *ArtemisJolokiaClient) SetURL(rawURL string) {
	rawURL = applyJolokiaQueryParams(rawURL, a.maxDepth, a.maxCollectionSize, a.maxObjects)
	a.urlMu.Lock()
	a.url = rawURL
	a.urlMu.Unlock()

	a.setBrokerName("")

	a.connAddrCacheMu.Lock()
	a.connAddrCache = nil
	a.connAddrCacheAt = time.Time{}
	a.connAddrCacheMu.Unlock()

	a.connMetaMu.Lock()
	a.connTotal = 0
	a.connTrunc = false
	a.connWarning = ""
	a.connMetaKnown = false
	a.connMetaMu.Unlock()
}

// buildOrigin constructs the Origin header to satisfy Artemis Jolokia CORS policies.
func (a *ArtemisJolokiaClient) buildOrigin() string {
	return jolokiaOriginHeader(a.GetURL(), a.originOverride)
}

func (a *ArtemisJolokiaClient) setRequestHeaders(req *http.Request) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", a.buildOrigin())
	if a.username != "" && a.password != "" {
		req.SetBasicAuth(a.username, a.password)
	}
}

// isArtemisMBeanNotFound returns true only when Jolokia reports an MBean-missing error
// (InstanceNotFoundException or "No MBean" in a Jolokia JSON error), never for generic HTTP 404.
func isArtemisMBeanNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if !strings.Contains(msg, "artemis jolokia error") {
		return false
	}
	return strings.Contains(msg, "InstanceNotFoundException") ||
		strings.Contains(msg, "No MBean")
}

func (a *ArtemisJolokiaClient) doRequest(reqData JolokiaRequest) ([]byte, error) {
	return a.doRequestPayload(reqData)
}

func (a *ArtemisJolokiaClient) doRequestPayload(payload interface{}) ([]byte, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequest(http.MethodPost, a.GetURL(), bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	a.setRequestHeaders(req)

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

	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusUnauthorized {
			return nil, fmt.Errorf("jolokia authentication failed (HTTP 401): check username/password")
		}
		if resp.StatusCode == http.StatusForbidden {
			return nil, fmt.Errorf("jolokia access forbidden (HTTP 403): check origins/permissions")
		}
		trimmed := strings.TrimSpace(string(respBytes))
		if strings.HasPrefix(trimmed, "<") {
			return nil, fmt.Errorf("jolokia returned HTML instead of JSON (HTTP %d): check URL and credentials", resp.StatusCode)
		}
		if trimmed != "" {
			if len(trimmed) > 200 {
				trimmed = trimmed[:200] + "..."
			}
			return nil, fmt.Errorf("jolokia HTTP error (status %d): %s", resp.StatusCode, trimmed)
		}
		return nil, fmt.Errorf("jolokia HTTP error (status %d)", resp.StatusCode)
	}

	var baseResp struct {
		Status    int    `json:"status"`
		Error     string `json:"error"`
		ErrorType string `json:"error_type"`
	}
	if err := json.Unmarshal(respBytes, &baseResp); err != nil {
		trimmed := strings.TrimSpace(string(respBytes))
		if strings.HasPrefix(trimmed, "<") {
			return nil, fmt.Errorf("jolokia returned HTML instead of JSON (status %d): check URL and credentials", resp.StatusCode)
		}
		return nil, fmt.Errorf("invalid json response from jolokia: %w", err)
	}

	if (baseResp.Status != http.StatusOK && baseResp.Status != 0) || baseResp.Error != "" {
		errDetail := baseResp.Error
		if baseResp.ErrorType != "" && !strings.Contains(errDetail, baseResp.ErrorType) {
			if errDetail != "" {
				errDetail = baseResp.ErrorType + ": " + errDetail
			} else {
				errDetail = baseResp.ErrorType
			}
		}
		return nil, fmt.Errorf("artemis jolokia error (status %d): %s", baseResp.Status, errDetail)
	}

	return respBytes, nil
}

func (a *ArtemisJolokiaClient) populateArtemisBrokerStats(attrs map[string]interface{}, stats *domain.BrokerStats) {
	if nodeID, ok := attrs["NodeID"].(string); ok {
		stats.NodeID = nodeID
	}
	if name, ok := attrs["Name"].(string); ok && name != "" {
		stats.BrokerName = name
	} else {
		stats.BrokerName = a.getBrokerName()
	}
	if activeVal, ok := attrs["Active"]; ok && activeVal != nil {
		stats.Active = parseValBool(activeVal)
	} else if startedVal, ok := attrs["Started"]; ok && startedVal != nil {
		stats.Active = parseValBool(startedVal)
	}

	if val, ok := attrs["TotalMessagesAdded"]; ok && val != nil {
		stats.TotalEnqueueCount = parseValInt64(val)
	}
	if val, ok := attrs["TotalMessagesAcknowledged"]; ok && val != nil {
		stats.TotalDequeueCount = parseValInt64(val)
	}
	if val, ok := attrs["TotalConsumerCount"]; ok && val != nil {
		stats.TotalConsumerCount = parseValInt64(val)
	}
	if val, ok := attrs["TotalProducerCount"]; ok && val != nil {
		stats.TotalProducerCount = parseValInt64(val)
		stats.HasTotalProducerCount = true
	}
	if val, ok := attrs["TotalConnectionCount"]; ok && val != nil {
		stats.TotalConnectionCount = parseValInt64(val)
	} else if val, ok := attrs["ConnectionCount"]; ok && val != nil {
		stats.TotalConnectionCount = parseValInt64(val)
	}
	if val, ok := attrs["TotalMessageCount"]; ok && val != nil {
		stats.TotalMessageCount = parseValInt64(val)
	}
	if val, ok := attrs["FailoverOnServerShutdown"]; ok && val != nil {
		b := parseValBool(val)
		stats.FailoverOnServerShutdown = &b
	}
	if val, ok := attrs["MessageCounterMaxDayCount"]; ok && val != nil {
		n := parseValInt64(val)
		stats.MessageCounterMaxDayCount = &n
	}
	if val, ok := attrs["MessageCounterSamplePeriod"]; ok && val != nil {
		n := parseValInt64(val)
		stats.MessageCounterSamplePeriod = &n
	}
	if val, ok := attrs["AddressMemoryUsagePercentage"]; ok && val != nil {
		stats.MemoryPercentUsage = int(parseValInt64(val))
	}
	if val, ok := attrs["DiskStoreUsage"]; ok && val != nil {
		diskVal := parseValFloat64(val)
		if diskVal >= 0 && diskVal <= 1.0 {
			stats.StorePercentUsage = int(math.Round(diskVal * 100.0))
		} else if diskVal > 1.0 {
			stats.StorePercentUsage = int(math.Round(diskVal))
		}
	}
	if uptime, ok := attrs["Uptime"].(string); ok && uptime != "" {
		stats.Uptime = uptime
	} else if uptimeMillisVal, ok := attrs["UptimeMillis"]; ok && uptimeMillisVal != nil {
		if uptimeMillis := parseValInt64(uptimeMillisVal); uptimeMillis > 0 {
			stats.Uptime = formatDuration(time.Duration(uptimeMillis) * time.Millisecond)
		}
	}
	if stats.BrokerName == "" {
		stats.BrokerName = a.getBrokerName()
	}
}

func (a *ArtemisJolokiaClient) readArtemisBrokerCPUUsage() float64 {
	osReq := jolokiaMultiAttrRequest{
		Type:      "read",
		Mbean:     "java.lang:type=OperatingSystem",
		Attribute: []string{"ProcessCpuLoad", "SystemCpuLoad"},
	}
	osBytes, err := a.doRequestPayload(osReq)
	if err != nil {
		return 0
	}
	var result struct {
		Value struct {
			ProcessCpuLoad float64 `json:"ProcessCpuLoad"`
			SystemCpuLoad  float64 `json:"SystemCpuLoad"`
		} `json:"value"`
	}
	if err := json.Unmarshal(osBytes, &result); err != nil {
		return 0
	}
	cpu := result.Value.ProcessCpuLoad
	if cpu < 0 {
		cpu = result.Value.SystemCpuLoad
	}
	if cpu > 0 {
		return cpu * 100.0
	}
	return 0
}

func (a *ArtemisJolokiaClient) GetBrokerStats() (domain.BrokerStats, error) {
	var stats domain.BrokerStats

	// 1. Get Artemis ServerControl Stats
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return domain.BrokerStats{}, err
	}

	attrs, err := a.extractServerControlAttributes(respBytes)
	if err != nil {
		return domain.BrokerStats{}, err
	}
	if len(attrs) == 0 {
		return domain.BrokerStats{}, fmt.Errorf("no Artemis broker stats attributes returned")
	}

	a.populateArtemisBrokerStats(attrs, &stats)

	// 2. Get Operating System CPU Stats (supplementary)
	stats.CPUUsage = a.readArtemisBrokerCPUUsage()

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
	if err != nil && hasUnescapedJMXWildcard(mbean) {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
			mbean = concrete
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
	if len(attrs) == 0 && hasUnescapedJMXWildcard(mbean) {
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

	sawMBeanKeys := false
	for _, k := range keys {
		sub, ok := result.Value[k].(map[string]interface{})
		if !ok || sub == nil {
			continue
		}
		if strings.Contains(k, "org.apache.activemq.artemis:") || strings.Contains(k, "broker=") {
			sawMBeanKeys = true
			if !strings.Contains(k, "component=") {
				a.extractBrokerName(k)
				return sub, nil
			}
		}
	}
	if sawMBeanKeys {
		// Never fall back to component= sub-MBeans (acceptors, addresses, etc.).
		return nil, nil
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
		if isArtemisMBeanNotFound(err) {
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
		keys := make([]string, 0, len(result.Value))
		for k := range result.Value {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if strings.Contains(k, "component=") {
				continue
			}
			a.extractBrokerName(k)
			if v := strings.TrimSpace(result.Value[k].Version); v != "" {
				return fmt.Sprintf("Apache ActiveMQ Artemis %s", v), nil
			}
		}
	}

	var resultStr struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &resultStr); err == nil && strings.TrimSpace(resultStr.Value) != "" {
		return fmt.Sprintf("Apache ActiveMQ Artemis %s", strings.TrimSpace(resultStr.Value)), nil
	}

	return "", fmt.Errorf("no Artemis broker version returned from Jolokia")
}

func readJVMMemoryStats(value map[string]interface{}, stats *domain.JVMStats) {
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

func readJVMGCAndThreadStats(mbean string, value map[string]interface{}, stats *domain.JVMStats) {
	switch mbean {
	case "java.lang:type=Threading":
		if count, ok := value["ThreadCount"].(float64); ok {
			stats.ThreadCount = int(count)
		}
		if peak, ok := value["PeakThreadCount"].(float64); ok {
			stats.PeakThreadCount = int(peak)
		}
	case "java.lang:type=ClassLoading":
		if count, ok := value["LoadedClassCount"].(float64); ok {
			stats.LoadedClassCount = int(count)
		}
	}
}

func readJVMRuntimeOSStats(mbean string, value map[string]interface{}, stats *domain.JVMStats) {
	if mbean == "java.lang:type=Runtime" {
		if v, ok := value["StartTime"]; ok && v != nil {
			if st := parseValInt64(v); st > 0 {
				stats.StartTime = st
			}
		}
		if v, ok := value["Uptime"]; ok && v != nil {
			if up := parseValInt64(v); up > 0 {
				stats.UptimeMillis = up
			}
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
		stats.AvailableProcessors = int(parseValInt64(procs))
	}
	if load, ok := value["SystemLoadAverage"]; ok && load != nil {
		if f := parseValFloat64(load); f >= 0 {
			stats.SystemLoadAverage = f
		}
	}
	if arch, ok := value["Arch"].(string); ok {
		stats.Arch = arch
	}

	cpuVal := -1.0
	for _, key := range []string{"SystemCpuLoad", "CpuLoad", "ProcessCpuLoad"} {
		if cpuVal >= 0 {
			break
		}
		if v, ok := value[key]; ok && v != nil {
			if f := parseValFloat64(v); f >= 0 {
				cpuVal = f
			}
		}
	}
	if cpuVal >= 0 {
		if cpuVal <= 1.0 {
			stats.SystemCPUUsage = cpuVal * 100.0
		} else {
			stats.SystemCPUUsage = cpuVal
		}
	}

	var totalMem, freeMem int64
	if v, ok := value["TotalPhysicalMemorySize"]; ok && v != nil {
		totalMem = parseValInt64(v)
	} else if v, ok := value["TotalMemorySize"]; ok && v != nil {
		totalMem = parseValInt64(v)
	}
	if v, ok := value["FreePhysicalMemorySize"]; ok && v != nil {
		freeMem = parseValInt64(v)
	} else if v, ok := value["FreeMemorySize"]; ok && v != nil {
		freeMem = parseValInt64(v)
	}
	if totalMem > 0 {
		stats.SystemMemoryTotal = totalMem
		if freeMem > 0 && totalMem >= freeMem {
			stats.SystemMemoryUsed = totalMem - freeMem
		}
	}
}

func (a *ArtemisJolokiaClient) GetJVMStats() (domain.JVMStats, error) {
	var stats domain.JVMStats

	batchReq := []JolokiaRequest{
		{Type: "read", Mbean: "java.lang:type=Memory"},
		{Type: "read", Mbean: "java.lang:type=Threading"},
		{Type: "read", Mbean: "java.lang:type=OperatingSystem"},
		{Type: "read", Mbean: "java.lang:type=ClassLoading"},
		{Type: "read", Mbean: "java.lang:type=Runtime"},
	}

	b, err := json.Marshal(batchReq)
	if err != nil {
		return stats, err
	}
	req, err := http.NewRequest(http.MethodPost, a.GetURL(), bytes.NewReader(b))
	if err != nil {
		return stats, err
	}
	a.setRequestHeaders(req)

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
		return stats, fmt.Errorf("empty JVM stats batch response from jolokia")
	}

	for _, r := range results {
		if (r.Status != 0 && r.Status != http.StatusOK) || r.Error != "" {
			errMsg := r.Error
			if errMsg == "" {
				errMsg = fmt.Sprintf("status %d", r.Status)
			}
			return stats, fmt.Errorf("artemis jolokia JVM batch error for %s (status %d): %s", r.Request.Mbean, r.Status, errMsg)
		}

		switch r.Request.Mbean {
		case "java.lang:type=Memory":
			readJVMMemoryStats(r.Value, &stats)
		case "java.lang:type=Threading", "java.lang:type=ClassLoading":
			readJVMGCAndThreadStats(r.Request.Mbean, r.Value, &stats)
		case "java.lang:type=OperatingSystem", "java.lang:type=Runtime":
			readJVMRuntimeOSStats(r.Request.Mbean, r.Value, &stats)
		}
	}

	return stats, nil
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

func (a *ArtemisJolokiaClient) findAcceptorMBean(acceptorName string) (string, error) {
	trimmed := strings.TrimSpace(acceptorName)
	if trimmed == "" {
		return "", fmt.Errorf("acceptor name is required when targetType is 'acceptor'")
	}

	reqData := JolokiaRequest{
		Type:  "search",
		Mbean: "org.apache.activemq.artemis:broker=*,component=acceptors,name=*",
	}
	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return "", err
	}

	var result struct {
		Value []string `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return "", err
	}

	sort.Strings(result.Value)
	for _, mbean := range result.Value {
		if a.extractProperty(mbean, "name") == trimmed {
			a.extractBrokerName(mbean)
			return mbean, nil
		}
	}
	return "", fmt.Errorf("acceptor MBean not found for %q", trimmed)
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
	if strings.EqualFold(target, "address") {
		addr := strings.TrimSpace(queueName)
		if addr == "" {
			return "", fmt.Errorf("address name is required when targetType is 'address'")
		}
		return a.findAddressMBean(addr)
	}
	if strings.EqualFold(target, "acceptor") {
		return a.findAcceptorMBean(queueName)
	}
	return "", fmt.Errorf("unsupported JMX target type %q (expected \"broker\", \"queue\", \"address\", or \"acceptor\")", targetType)
}

// hasUnescapedJMXWildcard reports whether mbean contains an unescaped JMX
// wildcard ('*' or '?'), ignoring backslash-escaped characters inside quotes.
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
	keys := make([]string, 0, len(result.Value))
	for mbean := range result.Value {
		keys = append(keys, mbean)
	}
	sort.Strings(keys)
	for _, mbean := range keys {
		if a.extractProperty(mbean, "broker") == "" || a.extractProperty(mbean, "component") != "" {
			continue
		}
		a.extractBrokerName(mbean)
		return mbean, nil
	}
	return "", fmt.Errorf("no Artemis broker MBean found")
}

// ensureConcreteServerControlMBean resolves a concrete broker ServerControl MBean on cold start
// (when brokerName is not yet cached and getServerControlMBean returns broker=*).
// Falls back to the wildcard MBean if resolution fails so minimal mock servers still work.
func (a *ArtemisJolokiaClient) ensureConcreteServerControlMBean() string {
	mbean := a.getServerControlMBean()
	if !hasUnescapedJMXWildcard(mbean) {
		return mbean
	}
	if concrete, err := a.resolveConcreteServerControlMBean(); err == nil && concrete != "" {
		return concrete
	}
	return mbean
}

// ListJMXOperations discovers executable JMX operations on an Artemis broker, queue, address, or acceptor MBean.
func (a *ArtemisJolokiaClient) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	mbean, err := a.resolveJMXTargetMBean(targetType, queueName, routingType)
	if err != nil {
		return nil, err
	}

	isBroker := strings.TrimSpace(targetType) == "" || strings.EqualFold(strings.TrimSpace(targetType), "broker")
	reqData := JolokiaRequest{
		Type: "list",
		Path: jolokiaEscapeListPath(mbean),
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil && isBroker && hasUnescapedJMXWildcard(mbean) {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
			mbean = concrete
			reqData.Path = jolokiaEscapeListPath(concrete)
			respBytes, err = a.doRequest(reqData)
		}
	}
	if err != nil {
		return nil, err
	}

	ops, parseErr := parseJMXOperationsResponse(respBytes)
	if (parseErr != nil || len(ops) == 0) && isBroker && hasUnescapedJMXWildcard(mbean) {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
			reqData.Path = jolokiaEscapeListPath(concrete)
			if retryBytes, retryErr := a.doRequest(reqData); retryErr == nil {
				return parseJMXOperationsResponse(retryBytes)
			}
		}
	}
	return ops, parseErr
}

// ExecuteJMXOperation executes a JMX operation on an Artemis broker, queue, address, or acceptor MBean.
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
	if err != nil && hasUnescapedJMXWildcard(mbean) && (strings.TrimSpace(targetType) == "" || strings.EqualFold(strings.TrimSpace(targetType), "broker")) {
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

var artemisBrokerWritableAttrSet = map[string]bool{
	"FailoverOnServerShutdown":   true,
	"MessageCounterMaxDayCount":  true,
	"MessageCounterSamplePeriod": true,
}

// GetJMXAttributes reads all attributes from an Artemis broker, queue, address, or acceptor MBean.
func (a *ArtemisJolokiaClient) GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error) {
	mbean, err := a.resolveJMXTargetMBean(targetType, name, routingType)
	if err != nil {
		return nil, err
	}
	isBroker := strings.TrimSpace(targetType) == "" || strings.EqualFold(strings.TrimSpace(targetType), "broker")
	if isBroker && hasUnescapedJMXWildcard(mbean) {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" {
			mbean = concrete
		}
	}

	respBytes, err := a.doRequest(JolokiaRequest{
		Type:  "read",
		Mbean: mbean,
	})
	if err != nil {
		return nil, err
	}

	rawAttrs, err := parseJolokiaReadAttrMap(respBytes, mbean)
	if err != nil {
		return nil, err
	}

	attrs := make([]domain.JMXAttribute, 0, len(rawAttrs))
	for k, v := range rawAttrs {
		attrs = append(attrs, domain.JMXAttribute{
			Name:     k,
			Value:    formatJMXAttrValue(v),
			Writable: isBroker && artemisBrokerWritableAttrSet[k],
		})
	}
	sort.Slice(attrs, func(i, j int) bool {
		return attrs[i].Name < attrs[j].Name
	})
	return attrs, nil
}

func parseJolokiaReadAttrMap(respBytes []byte, requestedMBean string) (map[string]interface{}, error) {
	var result struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &result); err != nil {
		return nil, fmt.Errorf("failed to parse JMX attributes response: %w", err)
	}
	if len(result.Value) == 0 {
		return map[string]interface{}{}, nil
	}
	if !hasUnescapedJMXWildcard(requestedMBean) {
		if len(result.Value) == 1 {
			if nested, ok := result.Value[requestedMBean].(map[string]interface{}); ok {
				return nested, nil
			}
		}
		return result.Value, nil
	}
	keys := make([]string, 0, len(result.Value))
	for k := range result.Value {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	isObjectNameKey := func(k string) bool {
		return strings.Contains(k, ":") && strings.Contains(k, "=")
	}
	for _, k := range keys {
		if isObjectNameKey(k) && !strings.Contains(k, "component=") {
			if m, ok := result.Value[k].(map[string]interface{}); ok {
				return m, nil
			}
		}
	}
	for _, k := range keys {
		if isObjectNameKey(k) {
			if m, ok := result.Value[k].(map[string]interface{}); ok {
				return m, nil
			}
		}
	}
	return result.Value, nil
}

func formatJMXAttrValue(v interface{}) string {
	switch val := v.(type) {
	case nil:
		return "-"
	case string:
		return val
	case bool:
		return strconv.FormatBool(val)
	case float64:
		if !math.IsNaN(val) && !math.IsInf(val, 0) && val == math.Trunc(val) && math.Abs(val) < 1e18 {
			return strconv.FormatInt(int64(val), 10)
		}
		return strconv.FormatFloat(val, 'f', -1, 64)
	case []interface{}, map[string]interface{}:
		if b, err := json.Marshal(val); err == nil {
			return string(b)
		}
		return fmt.Sprintf("%v", val)
	default:
		return fmt.Sprintf("%v", val)
	}
}

var artemisTopologyDetailKeys = []string{
	"QueueName",
	"FilterString",
	"Exclusive",
	"RoutingName",
	"TransformerClassName",
	"ConnectorName",
	"StaticConnectors",
	"DiscoveryGroupName",
	"GroupAddress",
	"GroupPort",
	"RefreshTimeout",
	"BroadcastPeriod",
	"NodeID",
	"MaxHops",
	"DuplicateDetection",
	"ReconnectAttempts",
	"HA",
	"MessagesPendingAcknowledgement",
	"MessagesAcknowledged",
}

func (a *ArtemisJolokiaClient) parseArtemisTopologyRecord(kind, mbeanKey string, props map[string]interface{}) (domain.TopologyResource, bool) {
	a.extractBrokerName(mbeanKey)
	name := ""
	if v, ok := props["Name"].(string); ok && v != "" {
		name = v
	} else {
		name = a.extractProperty(mbeanKey, "name")
		if name == "" {
			name = a.extractProperty(mbeanKey, "divert")
		}
	}
	if name == "" {
		return domain.TopologyResource{}, false
	}

	res := domain.TopologyResource{
		Kind:    kind,
		Name:    name,
		Details: make(map[string]string),
	}
	if v, ok := props["Started"]; ok && v != nil {
		started := parseValBool(v)
		res.Started = &started
	}
	if v, ok := props["Address"].(string); ok && v != "" {
		res.Address = v
	} else if v, ok := props["QueueName"].(string); ok && v != "" {
		res.Address = v
	} else if addrProp := a.extractProperty(mbeanKey, "address"); addrProp != "" {
		res.Address = addrProp
	}
	if v, ok := props["ForwardingAddress"].(string); ok {
		res.ForwardingAddress = v
	}

	for _, dk := range artemisTopologyDetailKeys {
		if v, ok := props[dk]; ok && v != nil {
			if s := formatJolokiaScalar(v); s != "" {
				res.Details[dk] = s
			}
		}
	}

	return res, true
}

// GetTopologyResources queries Artemis topology MBeans (ClusterConnection, Bridge, Divert,
// BroadcastGroup, DiscoveryGroup) on a best-effort basis.
func (a *ArtemisJolokiaClient) GetTopologyResources() ([]domain.TopologyResource, error) {
	brokerFilter := "*"
	if bn := a.getBrokerName(); bn != "" {
		brokerFilter = quoteJMXValue(bn)
	}

	specs := []struct {
		kind     string
		patterns []string
	}{
		{
			kind:     "ClusterConnection",
			patterns: []string{fmt.Sprintf("org.apache.activemq.artemis:broker=%s,component=cluster-connections,name=*", brokerFilter)},
		},
		{
			kind:     "Bridge",
			patterns: []string{fmt.Sprintf("org.apache.activemq.artemis:broker=%s,component=bridges,name=*", brokerFilter)},
		},
		{
			kind: "Divert",
			patterns: []string{
				fmt.Sprintf("org.apache.activemq.artemis:broker=%s,component=addresses,address=*,subcomponent=diverts,divert=*", brokerFilter),
				fmt.Sprintf("org.apache.activemq.artemis:broker=%s,component=diverts,name=*", brokerFilter),
			},
		},
		{
			kind:     "BroadcastGroup",
			patterns: []string{fmt.Sprintf("org.apache.activemq.artemis:broker=%s,component=broadcast-groups,name=*", brokerFilter)},
		},
		{
			kind:     "DiscoveryGroup",
			patterns: []string{fmt.Sprintf("org.apache.activemq.artemis:broker=%s,component=discovery-groups,name=*", brokerFilter)},
		},
	}

	var resources []domain.TopologyResource

	for _, spec := range specs {
		for _, pattern := range spec.patterns {
			reqData := JolokiaRequest{
				Type:  "read",
				Mbean: pattern,
			}
			respBytes, err := a.doRequest(reqData)
			if err != nil {
				if isArtemisMBeanNotFound(err) {
					continue
				}
				return nil, err
			}

			var result struct {
				Value map[string]map[string]interface{} `json:"value"`
			}
			if err := json.Unmarshal(respBytes, &result); err != nil {
				return nil, fmt.Errorf("failed to parse %s topology response: %w", spec.kind, err)
			}

			matched := 0
			for mbeanKey, props := range result.Value {
				if res, ok := a.parseArtemisTopologyRecord(spec.kind, mbeanKey, props); ok {
					resources = append(resources, res)
					matched++
				}
			}
			if matched > 0 {
				break
			}
		}
	}

	sort.Slice(resources, func(i, j int) bool {
		if resources[i].Kind != resources[j].Kind {
			return resources[i].Kind < resources[j].Kind
		}
		return strings.ToLower(resources[i].Name) < strings.ToLower(resources[j].Name)
	})

	if resources == nil {
		return []domain.TopologyResource{}, nil
	}
	return resources, nil
}

// Helper methods

// quoteJMXValue implements javax.management.ObjectName.quote(String):
// wraps s in double quotes and escapes only \, ", *, ?, and newline (\n),
// preserving UTF-8 and all other characters verbatim.
func quoteJMXValue(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '*':
			b.WriteString(`\*`)
		case '?':
			b.WriteString(`\?`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(s[i])
		}
	}
	b.WriteByte('"')
	return b.String()
}

func needsJMXQuoting(s string) bool {
	return strings.ContainsAny(s, `\"*?,:=`+"\n")
}

func (a *ArtemisJolokiaClient) getServerControlMBean() string {
	bn := a.getBrokerName()
	if bn != "" {
		return fmt.Sprintf("org.apache.activemq.artemis:broker=%s", quoteJMXValue(bn))
	}
	return "org.apache.activemq.artemis:broker=*"
}

func (a *ArtemisJolokiaClient) findQueueMBean(queueName string) (string, error) {
	return a.findQueueMBeanWithRouting(queueName, "")
}

func (a *ArtemisJolokiaClient) findQueueMBeanWithRouting(queueName, routingType string) (string, error) {
	quotedQueue := quoteJMXValue(queueName)
	trimmedRT := strings.ToLower(strings.TrimSpace(routingType))

	var patterns []string
	if trimmedRT != "" {
		rtQuoted := quoteJMXValue(trimmedRT)
		patterns = append(patterns,
			fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=%s,queue=%s", rtQuoted, quotedQueue),
		)
		if !needsJMXQuoting(queueName) {
			patterns = append(patterns,
				fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=%s,queue=%s", rtQuoted, queueName),
			)
		}
	} else {
		patterns = append(patterns,
			fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=%s", quotedQueue),
		)
		if !needsJMXQuoting(queueName) {
			patterns = append(patterns,
				fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=%s", queueName),
			)
		}
	}

	var lastErr error
	for _, pattern := range patterns {
		reqData := JolokiaRequest{
			Type:  "read",
			Mbean: pattern,
		}
		respBytes, err := a.doRequest(reqData)
		if err != nil {
			lastErr = err
			continue
		}
		if len(respBytes) == 0 {
			continue
		}
		var result struct {
			Value map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err != nil {
			lastErr = err
			continue
		}
		if len(result.Value) > 0 {
			keys := make([]string, 0, len(result.Value))
			for mbean := range result.Value {
				keys = append(keys, mbean)
			}
			sort.Strings(keys)
			a.extractBrokerName(keys[0])
			return keys[0], nil
		}
	}
	if lastErr != nil {
		return "", fmt.Errorf("queue mbean not found for %q: %w", queueName, lastErr)
	}
	return "", fmt.Errorf("queue mbean not found for %q", queueName)
}

func (a *ArtemisJolokiaClient) findAddressMBean(addressName string) (string, error) {
	quotedAddr := quoteJMXValue(addressName)
	patterns := []string{
		fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=%s", quotedAddr),
	}
	if !needsJMXQuoting(addressName) {
		patterns = append(patterns,
			fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=%s", addressName),
		)
	}

	var lastErr error
	for _, pattern := range patterns {
		reqData := JolokiaRequest{
			Type:  "read",
			Mbean: pattern,
		}
		respBytes, err := a.doRequest(reqData)
		if err != nil {
			lastErr = err
			continue
		}
		if len(respBytes) == 0 {
			continue
		}
		var result struct {
			Value map[string]interface{} `json:"value"`
		}
		if err := json.Unmarshal(respBytes, &result); err != nil {
			lastErr = err
			continue
		}
		if len(result.Value) == 0 {
			continue
		}
		keys := make([]string, 0, len(result.Value))
		for mbean := range result.Value {
			keys = append(keys, mbean)
		}
		sort.Strings(keys)
		for _, mbean := range keys {
			if a.extractProperty(mbean, "subcomponent") != "" {
				continue
			}
			a.extractBrokerName(mbean)
			if a.extractProperty(mbean, "address") == addressName {
				return mbean, nil
			}
		}
		for _, mbean := range keys {
			if a.extractProperty(mbean, "subcomponent") != "" {
				continue
			}
			a.extractBrokerName(mbean)
			return mbean, nil
		}
	}

	if lastErr != nil {
		return "", fmt.Errorf("address mbean not found for %q: %w", addressName, lastErr)
	}
	return "", fmt.Errorf("address mbean not found for %q", addressName)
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
	case json.Number:
		if n, err := val.Int64(); err == nil {
			return n == 1
		}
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

// parseObjectNameProperties parses JMX ObjectName key=value pairs with full support for
// double-quoted values containing commas and JMX backslash escapes (\", \\, \*, \?, \n).
func parseObjectNameProperties(mbeanStr string) map[string]string {
	s := mbeanStr
	if idx := strings.IndexByte(s, ':'); idx >= 0 {
		eqIdx := strings.IndexByte(s, '=')
		if eqIdx < 0 || idx < eqIdx {
			s = s[idx+1:]
		}
	}

	props := make(map[string]string)
	i := 0
	n := len(s)
	for i < n {
		for i < n && (s[i] == ',' || s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= n {
			break
		}
		keyStart := i
		for i < n && s[i] != '=' && s[i] != ',' {
			i++
		}
		if i >= n || s[i] != '=' {
			continue
		}
		key := strings.TrimSpace(s[keyStart:i])
		i++ // skip '='
		for i < n && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		var val string
		if i < n && s[i] == '"' {
			i++ // skip opening '"'
			var b strings.Builder
			for i < n && s[i] != '"' {
				if s[i] == '\\' && i+1 < n {
					i++
					switch s[i] {
					case '"', '\\', '*', '?':
						b.WriteByte(s[i])
					case 'n':
						b.WriteByte('\n')
					default:
						b.WriteByte('\\')
						b.WriteByte(s[i])
					}
					i++
					continue
				}
				b.WriteByte(s[i])
				i++
			}
			if i < n && s[i] == '"' {
				i++ // skip closing '"'
			}
			for i < n && s[i] != ',' {
				i++
			}
			val = b.String()
		} else {
			valStart := i
			for i < n && s[i] != ',' {
				i++
			}
			val = strings.TrimSpace(s[valStart:i])
		}
		if key != "" {
			props[key] = val
		}
	}
	return props
}

func (a *ArtemisJolokiaClient) extractProperty(mbeanStr, propName string) string {
	return parseObjectNameProperties(mbeanStr)[propName]
}

func (a *ArtemisJolokiaClient) extractBrokerName(mbeanStr string) {
	if a.getBrokerName() == "" {
		bn := a.extractProperty(mbeanStr, "broker")
		if bn != "" && bn != "*" {
			a.setBrokerName(bn)
		}
	}
}

func (a *ArtemisJolokiaClient) BrokerType() string {
	return "artemis"
}

func formatJolokiaScalar(v interface{}) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return val
	case json.Number:
		return val.String()
	case bool:
		return strconv.FormatBool(val)
	case float64:
		if !math.IsNaN(val) && !math.IsInf(val, 0) && val == math.Trunc(val) && math.Abs(val) < 1e18 {
			return strconv.FormatInt(int64(val), 10)
		}
		return strconv.FormatFloat(val, 'f', -1, 64)
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case []interface{}:
		parts := make([]string, 0, len(val))
		for _, item := range val {
			s := formatJolokiaScalar(item)
			if s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, ",")
	default:
		return fmt.Sprintf("%v", val)
	}
}

// formatJolokiaID converts numeric or string JMX identifiers without float64 scientific notation.
func formatJolokiaID(v interface{}) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return val
	case json.Number:
		return val.String()
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case int32:
		return strconv.FormatInt(int64(val), 10)
	case float64:
		if !math.IsNaN(val) && !math.IsInf(val, 0) && val == math.Trunc(val) && math.Abs(val) < 1e18 {
			return strconv.FormatInt(int64(val), 10)
		}
		return strconv.FormatFloat(val, 'f', -1, 64)
	default:
		return fmt.Sprintf("%v", val)
	}
}

func decodeJSONWithUseNumber(data []byte, dst interface{}) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return dec.Decode(dst)
}

// extractJolokiaStringValue extracts the string payload from a Jolokia response.
// For wildcard MBean responses (map[string]string), keys are sorted lexicographically
// so selection is deterministic; callers are responsible for any side effects (e.g. extractBrokerName).
func extractJolokiaStringValue(respBytes []byte) (string, string) {
	var resultStr struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &resultStr); err == nil && resultStr.Value != "" {
		return resultStr.Value, ""
	}
	var resultMap struct {
		Value map[string]string `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &resultMap); err == nil && len(resultMap.Value) > 0 {
		keys := make([]string, 0, len(resultMap.Value))
		for k := range resultMap.Value {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		firstKey := keys[0]
		return resultMap.Value[firstKey], firstKey
	}
	return "", ""
}
