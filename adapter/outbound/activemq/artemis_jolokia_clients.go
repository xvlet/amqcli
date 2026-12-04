package activemq

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

var artemisCreationTimeLayouts = []string{
	time.UnixDate,
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02 15:04:05",
	"2006-01-02T15:04:05",
}

func parseArtemisConnectionCreationTime(raw interface{}) (int64, string) {
	switch v := raw.(type) {
	case json.Number:
		if ms, err := v.Int64(); err == nil && ms > 0 {
			return ms, ""
		}
		if f, err := v.Float64(); err == nil && f > 0 {
			return int64(f), ""
		}
	case float64:
		if v > 0 {
			return int64(v), ""
		}
	case int64:
		if v > 0 {
			return v, ""
		}
	case int:
		if v > 0 {
			return int64(v), ""
		}
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return 0, ""
		}
		if ms, err := strconv.ParseInt(s, 10, 64); err == nil && ms > 0 {
			return ms, ""
		}
		for _, layout := range artemisCreationTimeLayouts {
			if t, err := time.ParseInLocation(layout, s, time.Local); err == nil && !t.IsZero() {
				return t.UnixMilli(), s
			}
		}
		return 0, s
	}
	return 0, ""
}

const (
	artemisConnPageSize = config.DefaultJmxPageSize
	artemisConnMaxPages = config.DefaultJmxMaxPages
)

type artemisConnJSON struct {
	ConnectionID  string      `json:"connectionID"`
	ClientID      string      `json:"clientID"`
	Users         string      `json:"users"`
	Protocol      string      `json:"protocol"`
	SessionCount  interface{} `json:"sessionCount"`
	RemoteAddress string      `json:"remoteAddress"`
	ClientAddress string      `json:"clientAddress"`
	LocalAddress  string      `json:"localAddress"`
	SessionID     string      `json:"sessionID"`
	CreationTime  interface{} `json:"creationTime"`
	Active        *bool       `json:"active,omitempty"`
	Slow          *bool       `json:"slow,omitempty"`
}

type artemisPagedConnResponse struct {
	Count int               `json:"count"`
	Data  []artemisConnJSON `json:"data"`
}

func toDomainConnection(c artemisConnJSON) domain.Connection {
	remote := c.RemoteAddress
	if remote == "" {
		remote = c.ClientAddress
	}
	remote = strings.TrimPrefix(strings.TrimPrefix(remote, "/"), "tcp://")
	local := strings.TrimPrefix(strings.TrimPrefix(c.LocalAddress, "/"), "tcp://")

	sCount := 0
	if c.SessionCount != nil {
		sCount = int(parseValInt64(c.SessionCount))
	}
	ctMs, ctStr := parseArtemisConnectionCreationTime(c.CreationTime)

	conn := domain.Connection{
		Name:            c.ConnectionID,
		ClientID:        c.ClientID,
		Users:           c.Users,
		Protocol:        c.Protocol,
		SessionCount:    sCount,
		RemoteAddress:   remote,
		LocalAddress:    local,
		SessionID:       c.SessionID,
		CreationTime:    ctMs,
		CreationTimeStr: ctStr,
	}
	if c.Active != nil {
		conn.Active = *c.Active
		conn.ActiveSet = true
	}
	if c.Slow != nil {
		conn.Slow = *c.Slow
		conn.SlowSet = true
	}
	return conn
}

func sortArtemisConnections(connections []domain.Connection) {
	sort.Slice(connections, func(i, j int) bool {
		ki := strings.TrimSpace(connections[i].ClientID)
		if ki == "" {
			ki = connections[i].Name
		}
		kj := strings.TrimSpace(connections[j].ClientID)
		if kj == "" {
			kj = connections[j].Name
		}
		li, lj := strings.ToLower(ki), strings.ToLower(kj)
		if li != lj {
			return li < lj
		}
		return strings.ToLower(connections[i].Name) < strings.ToLower(connections[j].Name)
	})
}

// fetchArtemisConnectionPages queries Artemis 2.x listConnections(String,int,int) across pages.
// Partial-result policy: if a subsequent page fails or returns invalid/empty data, pagination stops
// and the connections collected so far are returned. Results are capped at artemisConnMaxPages pages
// (artemisConnPageSize * artemisConnMaxPages = 2,000 connections) to bound memory and latency.
func (a *ArtemisJolokiaClient) fetchArtemisConnectionPages(updateMeta bool) ([]domain.Connection, bool, error) {
	mbean := a.getServerControlMBean()
	execListPage := func(page int) ([]byte, error) {
		listReq := JolokiaRequest{
			Type:      "exec",
			Mbean:     mbean,
			Operation: "listConnections(java.lang.String,int,int)",
			Arguments: []interface{}{"", page, a.effectivePageSize()},
		}
		resp, err := a.doRequest(listReq)
		if err != nil && page == 1 && hasUnescapedJMXWildcard(mbean) {
			if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
				mbean = concrete
				listReq.Mbean = concrete
				resp, err = a.doRequest(listReq)
			}
		}
		return resp, err
	}

	listResp, listErr := execListPage(1)
	if listErr != nil {
		return nil, false, listErr
	}
	rawJSON, mbeanKey := extractJolokiaStringValue(listResp)
	if mbeanKey != "" {
		a.extractBrokerName(mbeanKey)
	}
	if rawJSON == "" {
		return nil, false, fmt.Errorf("empty or non-string response from listConnections")
	}

	var paged artemisPagedConnResponse
	if err := json.Unmarshal([]byte(rawJSON), &paged); err != nil {
		return nil, false, err
	}
	if len(paged.Data) == 0 && (paged.Count != 0 || !strings.Contains(rawJSON, `"data"`)) {
		return nil, false, fmt.Errorf("unexpected listConnections response shape")
	}

	connections := make([]domain.Connection, 0, len(paged.Data))
	for _, c := range paged.Data {
		connections = append(connections, toDomainConnection(c))
	}

	totalCount := paged.Count
	partialFailure := false
	for page := 2; a.withinMaxPages(page) && len(connections) < totalCount && len(paged.Data) > 0; page++ {
		nextResp, nextErr := execListPage(page)
		if nextErr != nil {
			partialFailure = true
			break
		}
		nextRaw, nextKey := extractJolokiaStringValue(nextResp)
		if nextKey != "" {
			a.extractBrokerName(nextKey)
		}
		if nextRaw == "" {
			partialFailure = true
			break
		}
		var nextPaged artemisPagedConnResponse
		if err := json.Unmarshal([]byte(nextRaw), &nextPaged); err != nil || len(nextPaged.Data) == 0 {
			partialFailure = true
			break
		}
		for _, c := range nextPaged.Data {
			connections = append(connections, toDomainConnection(c))
		}
		paged = nextPaged
	}

	sortArtemisConnections(connections)

	if updateMeta {
		effectiveTotal := totalCount
		if effectiveTotal < len(connections) {
			effectiveTotal = len(connections)
		}
		truncated := false
		warning := ""
		if partialFailure {
			truncated = true
			warning = fmt.Sprintf("Partial/Capped (shown %d / total %d): subsequent page fetch failed", len(connections), effectiveTotal)
		} else if len(connections) < totalCount {
			truncated = true
			warning = fmt.Sprintf("Partial/Capped (shown %d / total %d)", len(connections), totalCount)
		}
		a.setConnectionsMeta(effectiveTotal, truncated, warning)
	}

	return connections, true, nil
}

func (a *ArtemisJolokiaClient) fetchArtemisConnectionsFromMBeans() ([]domain.Connection, error) {
	connReq := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=connections,connection=*",
	}
	connBytes, err := a.doRequest(connReq)
	if err != nil {
		return nil, err
	}
	var connRes struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(connBytes, &connRes); err != nil {
		return nil, err
	}
	connections := make([]domain.Connection, 0, len(connRes.Value))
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
			conn := domain.Connection{
				Name:          name,
				RemoteAddress: addr,
				CreationTime:  creationTime,
				Protocol:      protocol,
				ClientID:      clientID,
				SessionCount:  sessionCount,
			}
			if activeVal, ok := v["Active"]; ok && activeVal != nil {
				conn.Active = parseValBool(activeVal)
				conn.ActiveSet = true
			}
			if slowVal, ok := v["Slow"]; ok && slowVal != nil {
				conn.Slow = parseValBool(slowVal)
				conn.SlowSet = true
			}
			connections = append(connections, conn)
		}
	}
	sort.Slice(connections, func(i, j int) bool {
		return strings.ToLower(connections[i].Name) < strings.ToLower(connections[j].Name)
	})
	return connections, nil
}

func (a *ArtemisJolokiaClient) GetConnections() ([]domain.Connection, error) {
	conns, err := a.fetchConnectionsInternal(true)
	if err == nil {
		a.updateConnectionAddressCache(conns)
	}
	return conns, err
}

func (a *ArtemisJolokiaClient) fetchConnectionsInternal(updateMeta bool) ([]domain.Connection, error) {
	// 1. Primary (Artemis 2.x Web Console parity): listConnections(String filter, int page, int pageSize)
	connections, ok, pageErr := a.fetchArtemisConnectionPages(updateMeta)
	if ok {
		return connections, nil
	}

	// 2. Fallback: listConnectionsAsJSON() operation on ActiveMQServerControl
	var fallbackErr error
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.getServerControlMBean(),
		Operation: "listConnectionsAsJSON()",
	}
	respBytes, err := a.doRequest(reqData)
	if err != nil {
		fallbackErr = err
	} else {
		rawJSON, mbeanKey := extractJolokiaStringValue(respBytes)
		if mbeanKey != "" {
			a.extractBrokerName(mbeanKey)
		}
		if rawJSON != "" {
			var connList []artemisConnJSON
			if unmarshalErr := json.Unmarshal([]byte(rawJSON), &connList); unmarshalErr != nil {
				return nil, fmt.Errorf("failed to parse listConnectionsAsJSON payload: %w", unmarshalErr)
			}
			conns := make([]domain.Connection, 0, len(connList))
			for _, c := range connList {
				conns = append(conns, toDomainConnection(c))
			}
			sortArtemisConnections(conns)
			if updateMeta {
				a.setConnectionsMeta(len(conns), false, "")
			}
			return conns, nil
		}
		fallbackErr = fmt.Errorf("empty or non-string response from listConnectionsAsJSON")
	}

	// 3. Fallback: Query connection MBeans directly
	mbeanConns, mbeanErr := a.fetchArtemisConnectionsFromMBeans()
	if mbeanErr == nil {
		if updateMeta {
			a.setConnectionsMeta(len(mbeanConns), false, "")
		}
		return mbeanConns, nil
	}
	if isArtemisMBeanNotFound(mbeanErr) {
		if updateMeta {
			a.setConnectionsMeta(0, false, "")
		}
		return []domain.Connection{}, nil
	}

	if fallbackErr != nil {
		return nil, fallbackErr
	}
	if pageErr != nil {
		return nil, pageErr
	}
	return nil, mbeanErr
}

type artemisSessionJSON struct {
	ID            interface{} `json:"id"`
	SessionID     interface{} `json:"sessionID"`
	ConnectionID  string      `json:"connectionID"`
	User          string      `json:"user"`
	CreationTime  interface{} `json:"creationTime"`
	ConsumerCount interface{} `json:"consumerCount"`
	ProducerCount interface{} `json:"producerCount"`
	Closed        bool        `json:"closed"`
}

type artemisPagedSessionResponse struct {
	Count int                  `json:"count"`
	Data  []artemisSessionJSON `json:"data"`
}

func toDomainSession(rs artemisSessionJSON) domain.Session {
	sID := formatJolokiaID(rs.ID)
	if sID == "" {
		sID = formatJolokiaID(rs.SessionID)
	}
	cCount := 0
	if rs.ConsumerCount != nil {
		cCount = int(parseValInt64(rs.ConsumerCount))
	}
	pCount := 0
	if rs.ProducerCount != nil {
		pCount = int(parseValInt64(rs.ProducerCount))
	}
	ctMs, _ := parseArtemisConnectionCreationTime(rs.CreationTime)
	return domain.Session{
		ID:            sID,
		ConnectionID:  rs.ConnectionID,
		User:          rs.User,
		CreationTime:  ctMs,
		ConsumerCount: cCount,
		ProducerCount: pCount,
		Closed:        rs.Closed,
	}
}

func (a *ArtemisJolokiaClient) fetchArtemisSessionPages(connectionID string) ([]domain.Session, bool) {
	mbean := a.getServerControlMBean()
	execListPage := func(page int) ([]byte, error) {
		listReq := JolokiaRequest{
			Type:      "exec",
			Mbean:     mbean,
			Operation: "listSessions(java.lang.String,int,int)",
			Arguments: []interface{}{"", page, a.effectivePageSize()},
		}
		resp, err := a.doRequest(listReq)
		if err != nil && page == 1 && hasUnescapedJMXWildcard(mbean) {
			if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
				mbean = concrete
				listReq.Mbean = concrete
				resp, err = a.doRequest(listReq)
			}
		}
		return resp, err
	}

	listResp, listErr := execListPage(1)
	if listErr != nil {
		return nil, false
	}
	rawJSON, mbeanKey := extractJolokiaStringValue(listResp)
	if mbeanKey != "" {
		a.extractBrokerName(mbeanKey)
	}
	if rawJSON == "" {
		return nil, false
	}

	var paged artemisPagedSessionResponse
	if err := decodeJSONWithUseNumber([]byte(rawJSON), &paged); err != nil {
		return nil, false
	}
	if len(paged.Data) == 0 && (paged.Count != 0 || !strings.Contains(rawJSON, `"data"`)) {
		return nil, false
	}

	sessions := make([]domain.Session, 0, len(paged.Data))
	fetchedRaw := len(paged.Data)
	for _, rs := range paged.Data {
		if connectionID != "" && rs.ConnectionID != "" && rs.ConnectionID != connectionID {
			continue
		}
		sessions = append(sessions, toDomainSession(rs))
	}

	totalCount := paged.Count
	for page := 2; a.withinMaxPages(page) && fetchedRaw < totalCount && len(paged.Data) > 0; page++ {
		nextResp, nextErr := execListPage(page)
		if nextErr != nil {
			break
		}
		nextRaw, nextKey := extractJolokiaStringValue(nextResp)
		if nextKey != "" {
			a.extractBrokerName(nextKey)
		}
		if nextRaw == "" {
			break
		}
		var nextPaged artemisPagedSessionResponse
		if err := decodeJSONWithUseNumber([]byte(nextRaw), &nextPaged); err != nil || len(nextPaged.Data) == 0 {
			break
		}
		fetchedRaw += len(nextPaged.Data)
		for _, rs := range nextPaged.Data {
			if connectionID != "" && rs.ConnectionID != "" && rs.ConnectionID != connectionID {
				continue
			}
			sessions = append(sessions, toDomainSession(rs))
		}
		paged = nextPaged
	}

	sort.Slice(sessions, func(i, j int) bool {
		return strings.ToLower(sessions[i].ID) < strings.ToLower(sessions[j].ID)
	})
	return sessions, true
}

func (a *ArtemisJolokiaClient) GetSessions() ([]domain.Session, error) {
	return a.GetSessionsByConnection("")
}

func (a *ArtemisJolokiaClient) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	// 1. Primary (Artemis 2.x Web Console parity): listSessions(String filter, int page, int pageSize)
	if connectionID == "" {
		if sessions, ok := a.fetchArtemisSessionPages(""); ok {
			return sessions, nil
		}
	}

	mbean := a.ensureConcreteServerControlMBean()
	var reqData JolokiaRequest
	if connectionID != "" {
		reqData = JolokiaRequest{
			Type:      "exec",
			Mbean:     mbean,
			Operation: "listSessionsAsJSON(java.lang.String)",
			Arguments: []interface{}{connectionID},
		}
	} else {
		reqData = JolokiaRequest{
			Type:      "exec",
			Mbean:     mbean,
			Operation: "listSessionsAsJSON()",
		}
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil && connectionID == "" {
		reqData = JolokiaRequest{
			Type:      "exec",
			Mbean:     mbean,
			Operation: "listSessionsAsJSON(java.lang.String)",
			Arguments: []interface{}{""},
		}
		respBytes, err = a.doRequest(reqData)
	}
	if err != nil {
		return []domain.Session{}, err
	}

	rawJSON, mbeanKey := extractJolokiaStringValue(respBytes)
	if mbeanKey != "" {
		a.extractBrokerName(mbeanKey)
	}

	if rawJSON == "" {
		return nil, fmt.Errorf("empty or non-string session list response from Jolokia")
	}

	var rawSessions []artemisSessionJSON
	if err := decodeJSONWithUseNumber([]byte(rawJSON), &rawSessions); err != nil {
		return nil, fmt.Errorf("failed to parse session list JSON: %w", err)
	}

	sessions := make([]domain.Session, 0, len(rawSessions))
	for _, rs := range rawSessions {
		if connectionID != "" && rs.ConnectionID != "" && rs.ConnectionID != connectionID {
			continue
		}
		sessions = append(sessions, toDomainSession(rs))
	}
	sort.Slice(sessions, func(i, j int) bool {
		return strings.ToLower(sessions[i].ID) < strings.ToLower(sessions[j].ID)
	})
	return sessions, nil
}

type artemisConsumerJSON struct {
	ConsumerID           interface{} `json:"consumerID"`
	ID                   interface{} `json:"id"`
	ClientID             string      `json:"clientID"`
	ConnectionID         string      `json:"connectionID"`
	SessionID            string      `json:"sessionID"`
	Session              string      `json:"session"`
	QueueName            string      `json:"queueName"`
	Queue                string      `json:"queue"`
	Address              string      `json:"address"`
	AddressName          string      `json:"addressName"`
	RemoteAddress        string      `json:"remoteAddress"`
	ClientAddress        string      `json:"clientAddress"`
	DeliveringCount      interface{} `json:"deliveringCount"`
	MessagesAcknowledged interface{} `json:"messagesAcknowledged"`
	CreationTime         interface{} `json:"creationTime"`
	Filter               string      `json:"filter"`
	FilterString         string      `json:"filterString"`
}

type artemisPagedConsumerResponse struct {
	Count int                   `json:"count"`
	Data  []artemisConsumerJSON `json:"data"`
}

func (a *ArtemisJolokiaClient) toDomainConsumer(rc artemisConsumerJSON) domain.Consumer {
	addr := rc.RemoteAddress
	if addr == "" {
		addr = rc.ClientAddress
	}
	addr = strings.TrimPrefix(addr, "/")
	addr = strings.TrimPrefix(addr, "tcp://")

	consumerAddr := rc.Address
	if consumerAddr == "" {
		consumerAddr = rc.AddressName
	}

	dest := rc.QueueName
	if dest == "" {
		dest = rc.Queue
	}
	if dest == "" {
		dest = consumerAddr
	}

	filter := rc.Filter
	if filter == "" {
		filter = rc.FilterString
	}

	sessID := rc.SessionID
	if sessID == "" {
		sessID = rc.Session
	}

	cID := formatJolokiaID(rc.ConsumerID)
	if cID == "" {
		cID = formatJolokiaID(rc.ID)
	}

	c := domain.Consumer{
		ConsumerID:      cID,
		ClientID:        rc.ClientID,
		ConnectionID:    rc.ConnectionID,
		SessionID:       sessID,
		DestinationName: dest,
		Address:         consumerAddr,
		RemoteAddress:   addr,
		Dequeues:        parseValInt64(rc.MessagesAcknowledged),
		Filter:          filter,
	}

	if ct, _ := parseArtemisConnectionCreationTime(rc.CreationTime); ct > 0 {
		c.CreationTime = ct
		if dur := time.Since(time.UnixMilli(ct)); dur > 0 {
			c.Uptime = formatDuration(dur)
		}
	}
	if pid, parsedUptime := parseClientIDMetrics(c.ClientID, "", false); pid != "" || parsedUptime != "" {
		if c.PID == "" {
			c.PID = pid
		}
		if c.Uptime == "" {
			c.Uptime = parsedUptime
		}
	}
	return c
}

func (a *ArtemisJolokiaClient) fetchArtemisConsumerPages() ([]domain.Consumer, bool) {
	mbean := a.getServerControlMBean()
	execListPage := func(page int) ([]byte, error) {
		listReq := JolokiaRequest{
			Type:      "exec",
			Mbean:     mbean,
			Operation: "listConsumers(java.lang.String,int,int)",
			Arguments: []interface{}{"", page, a.effectivePageSize()},
		}
		resp, err := a.doRequest(listReq)
		if err != nil && page == 1 && hasUnescapedJMXWildcard(mbean) {
			if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
				mbean = concrete
				listReq.Mbean = concrete
				resp, err = a.doRequest(listReq)
			}
		}
		return resp, err
	}

	listResp, listErr := execListPage(1)
	if listErr != nil {
		return nil, false
	}
	rawJSON, mbeanKey := extractJolokiaStringValue(listResp)
	if mbeanKey != "" {
		a.extractBrokerName(mbeanKey)
	}
	if rawJSON == "" {
		return nil, false
	}

	var paged artemisPagedConsumerResponse
	if err := decodeJSONWithUseNumber([]byte(rawJSON), &paged); err != nil {
		return nil, false
	}
	if len(paged.Data) == 0 && (paged.Count != 0 || !strings.Contains(rawJSON, `"data"`)) {
		return nil, false
	}

	consumers := make([]domain.Consumer, 0, len(paged.Data))
	for _, rc := range paged.Data {
		consumers = append(consumers, a.toDomainConsumer(rc))
	}

	totalCount := paged.Count
	for page := 2; a.withinMaxPages(page) && len(consumers) < totalCount && len(paged.Data) > 0; page++ {
		nextResp, nextErr := execListPage(page)
		if nextErr != nil {
			break
		}
		nextRaw, nextKey := extractJolokiaStringValue(nextResp)
		if nextKey != "" {
			a.extractBrokerName(nextKey)
		}
		if nextRaw == "" {
			break
		}
		var nextPaged artemisPagedConsumerResponse
		if err := decodeJSONWithUseNumber([]byte(nextRaw), &nextPaged); err != nil || len(nextPaged.Data) == 0 {
			break
		}
		for _, rc := range nextPaged.Data {
			consumers = append(consumers, a.toDomainConsumer(rc))
		}
		paged = nextPaged
	}

	sort.Slice(consumers, func(i, j int) bool {
		return strings.ToLower(consumers[i].DestinationName) < strings.ToLower(consumers[j].DestinationName)
	})
	return consumers, true
}

func (a *ArtemisJolokiaClient) parseConsumerListResponse(respBytes []byte, opName string) ([]domain.Consumer, error) {
	rawJSON, mbeanKey := extractJolokiaStringValue(respBytes)
	if mbeanKey != "" {
		a.extractBrokerName(mbeanKey)
	}
	if rawJSON == "" {
		return nil, fmt.Errorf("empty or non-string response from %s", opName)
	}
	var rawConsumers []artemisConsumerJSON
	if unmarshalErr := decodeJSONWithUseNumber([]byte(rawJSON), &rawConsumers); unmarshalErr != nil {
		return nil, fmt.Errorf("failed to parse %s payload: %w", opName, unmarshalErr)
	}
	consumers := make([]domain.Consumer, 0, len(rawConsumers))
	for _, rc := range rawConsumers {
		consumers = append(consumers, a.toDomainConsumer(rc))
	}
	sort.Slice(consumers, func(i, j int) bool {
		return strings.ToLower(consumers[i].DestinationName) < strings.ToLower(consumers[j].DestinationName)
	})
	return consumers, nil
}

func (a *ArtemisJolokiaClient) GetAllConsumers() ([]domain.Consumer, error) {
	// 1. Primary (Artemis 2.x Web Console parity): listConsumers(String filter, int page, int pageSize)
	if consumers, ok := a.fetchArtemisConsumerPages(); ok {
		return consumers, nil
	}

	mbean := a.ensureConcreteServerControlMBean()

	// 2. Fallback: Artemis 2.x ActiveMQServerControl.listAllConsumersAsJSON() (0-arg)
	respBytes, err := a.doRequest(JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "listAllConsumersAsJSON()",
	})
	if err == nil {
		if consumers, parseErr := a.parseConsumerListResponse(respBytes, "listAllConsumersAsJSON"); parseErr == nil {
			return consumers, nil
		}
	}

	// 3. Legacy fallback: listConsumersAsJSON(java.lang.String)
	legacyResp, legacyErr := a.doRequest(JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "listConsumersAsJSON(java.lang.String)",
		Arguments: []interface{}{""},
	})
	if legacyErr == nil {
		return a.parseConsumerListResponse(legacyResp, "listConsumersAsJSON")
	}

	if err != nil {
		return nil, err
	}
	return nil, legacyErr
}

type artemisProducerJSON struct {
	ID            interface{} `json:"id"`
	ProducerID    interface{} `json:"producerID"`
	ClientID      string      `json:"clientID"`
	ConnectionID  string      `json:"connectionID"`
	SessionID     string      `json:"sessionID"`
	Session       string      `json:"session"`
	Address       string      `json:"address"`
	Destination   string      `json:"destination"`
	RemoteAddress string      `json:"remoteAddress"`
	ClientAddress string      `json:"clientAddress"`
	User          string      `json:"user"`
	MsgSent       interface{} `json:"msgSent"`
	MessagesSent  interface{} `json:"messagesSent"`
}

type artemisPagedProducerResponse struct {
	Count int                   `json:"count"`
	Data  []artemisProducerJSON `json:"data"`
}

func toDomainProducer(rp artemisProducerJSON) domain.Producer {
	pID := formatJolokiaID(rp.ID)
	if pID == "" {
		pID = formatJolokiaID(rp.ProducerID)
	}
	addr := rp.RemoteAddress
	if addr == "" {
		addr = rp.ClientAddress
	}
	addr = strings.TrimPrefix(addr, "/")
	addr = strings.TrimPrefix(addr, "tcp://")

	sessID := rp.SessionID
	if sessID == "" {
		sessID = rp.Session
	}

	dest := rp.Address
	if dest == "" {
		dest = rp.Destination
	}

	sent := parseValInt64(rp.MsgSent)
	if sent == 0 {
		sent = parseValInt64(rp.MessagesSent)
	}

	return domain.Producer{
		ProducerID:      pID,
		ClientID:        rp.ClientID,
		SessionID:       sessID,
		ConnectionID:    rp.ConnectionID,
		DestinationName: dest,
		RemoteAddress:   addr,
		SentCount:       sent,
		User:            rp.User,
	}
}

func (a *ArtemisJolokiaClient) fetchArtemisProducerPages() ([]domain.Producer, bool) {
	mbean := a.getServerControlMBean()
	execListPage := func(page int) ([]byte, error) {
		listReq := JolokiaRequest{
			Type:      "exec",
			Mbean:     mbean,
			Operation: "listProducers(java.lang.String,int,int)",
			Arguments: []interface{}{"", page, a.effectivePageSize()},
		}
		resp, err := a.doRequest(listReq)
		if err != nil && page == 1 && hasUnescapedJMXWildcard(mbean) {
			if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
				mbean = concrete
				listReq.Mbean = concrete
				resp, err = a.doRequest(listReq)
			}
		}
		return resp, err
	}

	listResp, listErr := execListPage(1)
	if listErr != nil {
		return nil, false
	}
	rawJSON, mbeanKey := extractJolokiaStringValue(listResp)
	if mbeanKey != "" {
		a.extractBrokerName(mbeanKey)
	}
	if rawJSON == "" {
		return nil, false
	}

	var paged artemisPagedProducerResponse
	if err := decodeJSONWithUseNumber([]byte(rawJSON), &paged); err != nil {
		return nil, false
	}
	if len(paged.Data) == 0 && (paged.Count != 0 || !strings.Contains(rawJSON, `"data"`)) {
		return nil, false
	}

	producers := make([]domain.Producer, 0, len(paged.Data))
	for _, rp := range paged.Data {
		producers = append(producers, toDomainProducer(rp))
	}

	totalCount := paged.Count
	for page := 2; a.withinMaxPages(page) && len(producers) < totalCount && len(paged.Data) > 0; page++ {
		nextResp, nextErr := execListPage(page)
		if nextErr != nil {
			break
		}
		nextRaw, nextKey := extractJolokiaStringValue(nextResp)
		if nextKey != "" {
			a.extractBrokerName(nextKey)
		}
		if nextRaw == "" {
			break
		}
		var nextPaged artemisPagedProducerResponse
		if err := decodeJSONWithUseNumber([]byte(nextRaw), &nextPaged); err != nil || len(nextPaged.Data) == 0 {
			break
		}
		for _, rp := range nextPaged.Data {
			producers = append(producers, toDomainProducer(rp))
		}
		paged = nextPaged
	}

	sort.Slice(producers, func(i, j int) bool {
		if producers[i].DestinationName == producers[j].DestinationName {
			return producers[i].ProducerID < producers[j].ProducerID
		}
		return producers[i].DestinationName < producers[j].DestinationName
	})
	return producers, true
}

func (a *ArtemisJolokiaClient) GetAllProducers() ([]domain.Producer, error) {
	// 1. Primary (Artemis 2.x Web Console parity): listProducers(String filter, int page, int pageSize)
	if producers, ok := a.fetchArtemisProducerPages(); ok {
		return producers, nil
	}

	// 2. Fallback: Artemis 2.x ActiveMQServerControl.listProducersInfoAsJSON()
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.ensureConcreteServerControlMBean(),
		Operation: "listProducersInfoAsJSON()",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return nil, err
	}

	rawJSON, mbeanKey := extractJolokiaStringValue(respBytes)
	if mbeanKey != "" {
		a.extractBrokerName(mbeanKey)
	}
	if rawJSON == "" {
		return nil, fmt.Errorf("empty or non-string producer list response from Jolokia")
	}

	var rawProducers []artemisProducerJSON
	if err := decodeJSONWithUseNumber([]byte(rawJSON), &rawProducers); err != nil {
		return nil, fmt.Errorf("failed to parse producer list JSON: %w", err)
	}

	producers := make([]domain.Producer, 0, len(rawProducers))
	for _, rp := range rawProducers {
		producers = append(producers, toDomainProducer(rp))
	}
	sort.Slice(producers, func(i, j int) bool {
		if producers[i].DestinationName == producers[j].DestinationName {
			return producers[i].ProducerID < producers[j].ProducerID
		}
		return producers[i].DestinationName < producers[j].DestinationName
	})
	return producers, nil
}

func validateJolokiaCloseResult(respBytes []byte, resourceKind, id string) error {
	if b, isBool := parseJolokiaExecBool(respBytes); isBool {
		if !b {
			return fmt.Errorf("%s %q not found or already closed", resourceKind, id)
		}
		return nil
	}
	if n, isInt := parseJolokiaExecInt(respBytes); isInt {
		if n <= 0 {
			return fmt.Errorf("%s %q not found or already closed (0 affected)", resourceKind, id)
		}
		return nil
	}
	return nil
}

// CloseConnection severs an active client connection by its ID.
func (a *ArtemisJolokiaClient) CloseConnection(connectionID string) error {
	trimmedID := strings.TrimSpace(connectionID)
	if trimmedID == "" {
		return fmt.Errorf("connectionID cannot be empty")
	}

	mbean := a.ensureConcreteServerControlMBean()

	// Primary operation: closeConnectionWithID(java.lang.String)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "closeConnectionWithID(java.lang.String)",
		Arguments: []interface{}{trimmedID},
	}

	respBytes, err := a.doRequest(reqData)
	if err == nil {
		return validateJolokiaCloseResult(respBytes, "connection", trimmedID)
	}

	// Fallbacks for older brokers / alternate signatures
	for _, op := range []string{"closeConnectionWithID", "closeConnection(java.lang.String)", "closeConnection"} {
		reqData.Operation = op
		if fbBytes, fallbackErr := a.doRequest(reqData); fallbackErr == nil {
			return validateJolokiaCloseResult(fbBytes, "connection", trimmedID)
		}
	}

	return err
}

// CloseSession terminates an active session by its ID (resolving connectionID via GetSessions if empty).
func (a *ArtemisJolokiaClient) CloseSession(connectionID, sessionID string) error {
	trimmedSession := strings.TrimSpace(sessionID)
	if trimmedSession == "" {
		return fmt.Errorf("sessionID cannot be empty")
	}
	trimmedConn := strings.TrimSpace(connectionID)
	mbean := a.ensureConcreteServerControlMBean()

	if trimmedConn == "" {
		if sessions, listErr := a.GetSessions(); listErr == nil {
			for _, s := range sessions {
				if s.ID == trimmedSession && strings.TrimSpace(s.ConnectionID) != "" {
					trimmedConn = strings.TrimSpace(s.ConnectionID)
					break
				}
			}
		}
	}

	var firstErr error
	if trimmedConn != "" {
		reqTwo := JolokiaRequest{
			Type:      "exec",
			Mbean:     mbean,
			Operation: "closeSessionWithID(java.lang.String,java.lang.String)",
			Arguments: []interface{}{trimmedConn, trimmedSession},
		}
		if respBytes, err := a.doRequest(reqTwo); err == nil {
			return validateJolokiaCloseResult(respBytes, "session", trimmedSession)
		} else {
			firstErr = err
		}
	}

	reqOne := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "closeSessionWithID(java.lang.String)",
		Arguments: []interface{}{trimmedSession},
	}
	if respBytes, err := a.doRequest(reqOne); err == nil {
		return validateJolokiaCloseResult(respBytes, "session", trimmedSession)
	} else if firstErr == nil {
		firstErr = err
	}

	return firstErr
}

// CloseConsumer terminates an active consumer by its ID.
func (a *ArtemisJolokiaClient) CloseConsumer(consumerID string) error {
	trimmedID := strings.TrimSpace(consumerID)
	if trimmedID == "" {
		return fmt.Errorf("consumerID cannot be empty")
	}

	mbean := a.ensureConcreteServerControlMBean()

	// Tier 1: Fast path / Mock compatibility with 1-argument closeConsumerWithID
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "closeConsumerWithID(java.lang.String)",
		Arguments: []interface{}{trimmedID},
	}

	respBytes, err := a.doRequest(reqData)
	if err == nil {
		return validateJolokiaCloseResult(respBytes, "consumer", trimmedID)
	}

	// Tier 2: Real Artemis compatibility - resolve sessionID (or connectionID) from GetAllConsumers
	if consumers, listErr := a.GetAllConsumers(); listErr == nil {
		if hasUnescapedJMXWildcard(mbean) {
			mbean = a.ensureConcreteServerControlMBean()
			reqData.Mbean = mbean
		}
		for _, c := range consumers {
			if c.ConsumerID != trimmedID {
				continue
			}
			if c.SessionID != "" {
				twoArgReq := JolokiaRequest{
					Type:      "exec",
					Mbean:     mbean,
					Operation: "closeConsumerWithID(java.lang.String,java.lang.String)",
					Arguments: []interface{}{c.SessionID, trimmedID},
				}
				if twoResp, twoArgErr := a.doRequest(twoArgReq); twoArgErr == nil {
					return validateJolokiaCloseResult(twoResp, "consumer", trimmedID)
				}
			}
			if c.ConnectionID != "" && c.ConnectionID != c.SessionID {
				twoArgReq := JolokiaRequest{
					Type:      "exec",
					Mbean:     mbean,
					Operation: "closeConsumerWithID(java.lang.String,java.lang.String)",
					Arguments: []interface{}{c.ConnectionID, trimmedID},
				}
				if twoResp, twoArgErr := a.doRequest(twoArgReq); twoArgErr == nil {
					return validateJolokiaCloseResult(twoResp, "consumer", trimmedID)
				}
			}
			break
		}
	}

	// Tier 3: Fallback to closeConsumer(java.lang.String) on concrete ServerControl MBean
	reqData.Mbean = mbean
	reqData.Operation = "closeConsumer(java.lang.String)"
	if fbResp, fallbackErr := a.doRequest(reqData); fallbackErr == nil {
		return validateJolokiaCloseResult(fbResp, "consumer", trimmedID)
	}

	return err
}
