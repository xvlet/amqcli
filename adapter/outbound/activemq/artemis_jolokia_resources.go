package activemq

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/xvlet/amqcli/domain"
)

func (a *ArtemisJolokiaClient) parseArtemisQueueRecord(mbeanKey string, props map[string]interface{}) (domain.Queue, bool) {
	name := ""
	if v, ok := props["Name"].(string); ok && v != "" {
		name = v
	} else if v, ok := props["QueueName"].(string); ok && v != "" {
		name = v
	} else {
		name = a.extractProperty(mbeanKey, "queue")
	}
	if name == "" {
		return domain.Queue{}, false
	}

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
	if v, ok := props["MaxConsumers"]; ok && v != nil {
		q.MaxConsumers = int(parseValInt64(v))
		q.HasMaxConsumers = true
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

	return q, true
}

func (a *ArtemisJolokiaClient) GetQueues() ([]domain.Queue, error) {
	// Query all queues across all addresses
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=*",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		if isArtemisMBeanNotFound(err) {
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
		// Filter out internal multicast or temporary sub-queues if needed, but display all named queues
		if q, ok := a.parseArtemisQueueRecord(mbeanKey, props); ok {
			queues = append(queues, q)
		}
	}

	sort.Slice(queues, func(i, j int) bool {
		// DLQ to the top if present (strict weak ordering)
		isDLQi := strings.EqualFold(queues[i].Name, "DLQ") || strings.EqualFold(queues[i].Name, "ActiveMQ.DLQ")
		isDLQj := strings.EqualFold(queues[j].Name, "DLQ") || strings.EqualFold(queues[j].Name, "ActiveMQ.DLQ")
		if isDLQi != isDLQj {
			return isDLQi
		}
		li, lj := strings.ToLower(queues[i].Name), strings.ToLower(queues[j].Name)
		if li != lj {
			return li < lj
		}
		return queues[i].Name < queues[j].Name
	})

	return queues, nil
}

func supportsRoutingType(routingTypes []string, target string) bool {
	for _, rt := range routingTypes {
		if strings.EqualFold(strings.TrimSpace(rt), target) {
			return true
		}
	}
	return false
}

func (a *ArtemisJolokiaClient) aggregateMulticastQueueMetrics(topicsByName map[string]*domain.Topic) {
	qReq := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=\"multicast\",queue=*",
	}
	qBytes, qErr := a.doRequest(qReq)
	if qErr != nil || len(qBytes) == 0 {
		return
	}
	var qRes struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	if unmarshalErr := json.Unmarshal(qBytes, &qRes); unmarshalErr != nil {
		return
	}
	for mbeanKey, props := range qRes.Value {
		a.extractBrokerName(mbeanKey)
		name := ""
		if v, ok := props["Address"].(string); ok && v != "" {
			name = v
		} else if v := a.extractProperty(mbeanKey, "address"); v != "" {
			name = v
		} else if v, ok := props["Name"].(string); ok && v != "" {
			name = v
		} else {
			name = a.extractProperty(mbeanKey, "queue")
		}
		if name == "" {
			continue
		}
		t, exists := topicsByName[name]
		if !exists {
			t = &domain.Topic{Name: name}
			topicsByName[name] = t
		}
		if v, ok := props["MessagesAdded"]; ok {
			t.EnqueueCount += parseValInt64(v)
		}
		if v, ok := props["MessagesAcknowledged"]; ok {
			t.DequeueCount += parseValInt64(v)
		}
		if v, ok := props["ConsumerCount"]; ok {
			t.ConsumerCount += parseValInt64(v)
		}
	}
}

func (a *ArtemisJolokiaClient) GetTopics() ([]domain.Topic, error) {
	// 1. Query all addresses and retain those supporting MULTICAST routing so
	// 0-subscriber topics are included and N-subscriber topics are deduplicated by address.
	addrReq := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=addresses,address=*",
	}
	addrBytes, err := a.doRequest(addrReq)
	if err != nil {
		if !isArtemisMBeanNotFound(err) {
			return nil, err
		}
		addrBytes = nil
	}

	topicsByName := make(map[string]*domain.Topic)
	if len(addrBytes) > 0 {
		var addrRes struct {
			Value map[string]map[string]interface{} `json:"value"`
		}
		if unmarshalErr := json.Unmarshal(addrBytes, &addrRes); unmarshalErr != nil {
			return nil, unmarshalErr
		}
		for mbeanKey, props := range addrRes.Value {
			if a.extractProperty(mbeanKey, "subcomponent") != "" {
				continue
			}
			a.extractBrokerName(mbeanKey)
			if !supportsRoutingType(parseArtemisRoutingTypes(props), "MULTICAST") {
				continue
			}
			addrName := ""
			if v, ok := props["Address"].(string); ok && v != "" {
				addrName = v
			} else if v, ok := props["Name"].(string); ok && v != "" {
				addrName = v
			} else {
				addrName = a.extractProperty(mbeanKey, "address")
			}
			if addrName != "" {
				if _, exists := topicsByName[addrName]; !exists {
					topicsByName[addrName] = &domain.Topic{Name: addrName}
				}
			}
		}
	}

	// 2. Aggregate multicast subscriber queue metrics across each topic address.
	a.aggregateMulticastQueueMetrics(topicsByName)

	topics := make([]domain.Topic, 0, len(topicsByName))
	for _, t := range topicsByName {
		topics = append(topics, *t)
	}

	sort.Slice(topics, func(i, j int) bool {
		li, lj := strings.ToLower(topics[i].Name), strings.ToLower(topics[j].Name)
		if li != lj {
			return li < lj
		}
		return topics[i].Name < topics[j].Name
	})

	return topics, nil
}

func parseArtemisRoutingTypes(props map[string]interface{}) []string {
	var routingTypes []string
	// RoutingTypes can be []interface{}, []string, or a string array representation
	switch v := props["RoutingTypes"].(type) {
	case []interface{}:
		for _, rt := range v {
			if rtStr, ok := rt.(string); ok {
				routingTypes = append(routingTypes, rtStr)
			}
		}
	case []string:
		routingTypes = append(routingTypes, v...)
	case string:
		if v != "" {
			trimmed := strings.Trim(v, "[]\" ")
			for _, part := range strings.Split(trimmed, ",") {
				p := strings.Trim(part, " \"'")
				if p != "" {
					routingTypes = append(routingTypes, p)
				}
			}
		}
	}
	if len(routingTypes) == 0 {
		if rt, ok := props["RoutingType"].(string); ok && rt != "" {
			routingTypes = []string{rt}
		}
	}
	return routingTypes
}

func parseArtemisBoundQueues(props map[string]interface{}) int {
	boundQueues := 0
	switch v := props["QueueNames"].(type) {
	case []interface{}:
		boundQueues = len(v)
	case []string:
		boundQueues = len(v)
	case string:
		if v != "" {
			trimmed := strings.Trim(v, "[]\" ")
			count := 0
			for _, part := range strings.Split(trimmed, ",") {
				if strings.TrimSpace(part) != "" {
					count++
				}
			}
			boundQueues = count
		}
	case float64, int64, int:
		boundQueues = int(parseValInt64(v))
	}

	if boundQueues == 0 {
		if v, ok := props["NumberOfQueues"]; ok {
			boundQueues = int(parseValInt64(v))
		} else if v, ok := props["QueueCount"]; ok {
			boundQueues = int(parseValInt64(v))
		}
	}
	return boundQueues
}

func (a *ArtemisJolokiaClient) parseArtemisAddressRecord(mbeanKey string, props map[string]interface{}) (domain.Address, bool) {
	name := ""
	if v, ok := props["Address"].(string); ok && v != "" {
		name = v
	} else if v, ok := props["Name"].(string); ok && v != "" {
		name = v
	} else {
		name = a.extractProperty(mbeanKey, "address")
	}
	if name == "" {
		return domain.Address{}, false
	}

	addr := domain.Address{
		Name:         name,
		RoutingTypes: parseArtemisRoutingTypes(props),
		BoundQueues:  parseArtemisBoundQueues(props),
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

	return addr, true
}

func (a *ArtemisJolokiaClient) GetAddresses() ([]domain.Address, error) {
	reqData := JolokiaRequest{
		Type:  "read",
		Mbean: "org.apache.activemq.artemis:broker=*,component=addresses,address=*",
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		if isArtemisMBeanNotFound(err) {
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
		if addr, ok := a.parseArtemisAddressRecord(mbeanKey, props); ok {
			addresses = append(addresses, addr)
		}
	}

	// Sort alphabetically by name
	sort.Slice(addresses, func(i, j int) bool {
		return addresses[i].Name < addresses[j].Name
	})

	return addresses, nil
}

func (a *ArtemisJolokiaClient) populateQueueDetailMetrics(mbeanKey string, props map[string]interface{}, qd *domain.QueueDetail) {
	if v, ok := props["MessageCount"]; ok {
		qd.QueueSize = parseValInt64(v)
	}
	if v, ok := props["ConsumerCount"]; ok {
		qd.ConsumerCount = parseValInt64(v)
	}
	if v, ok := props["MessagesAdded"]; ok {
		val := parseValInt64(v)
		qd.EnqueueCount = val
		qd.MessagesAdded = val
	}
	if v, ok := props["MessagesAcknowledged"]; ok {
		val := parseValInt64(v)
		qd.DequeueCount = val
		qd.MessagesAcknowledged = val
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
	}
	if v, ok := props["ID"]; ok && v != nil {
		qd.ID = formatJolokiaID(v)
	}
	if v, ok := props["Paused"]; ok {
		qd.Paused = parseValBool(v)
	}
	if v, ok := props["Paging"]; ok {
		qd.Paging = parseValBool(v)
	} else if v, ok := props["IsPaging"]; ok {
		qd.Paging = parseValBool(v)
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
	}
	if v, ok := props["ScheduledCount"]; ok {
		qd.ScheduledCount = parseValInt64(v)
	} else if v, ok := props["MessagesScheduled"]; ok {
		qd.ScheduledCount = parseValInt64(v)
	}

	a.populateQueueDetailConfig(mbeanKey, props, qd)
}

func (a *ArtemisJolokiaClient) populateQueueDetailConfig(mbeanKey string, props map[string]interface{}, qd *domain.QueueDetail) {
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
	if v, ok := props["MaxConsumers"]; ok && v != nil {
		qd.MaxConsumers = int(parseValInt64(v))
		qd.HasMaxConsumers = true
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
}

func (a *ArtemisJolokiaClient) populateQueueDetailConsumers(name, specificMBean string, qd *domain.QueueDetail) {
	// Resolve connection RemoteAddress map (cached with short TTL, does not overwrite connMeta)
	connMap := a.getConnectionAddressMap()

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
					ClientID             string      `json:"clientID"`
					ConnectionID         string      `json:"connectionID"`
					SessionID            string      `json:"sessionID"`
					MessagesAcknowledged int64       `json:"messagesAcknowledged"`
					CreationTime         interface{} `json:"creationTime"`
				}
				if err := decodeJSONWithUseNumber([]byte(cResult.Value), &rawCons); err == nil {
					for _, rc := range rawCons {
						cID := formatJolokiaID(rc.ConsumerID)
						remoteAddr := connMap[rc.ConnectionID]

						ctMs, _ := parseArtemisConnectionCreationTime(rc.CreationTime)
						uptime := ""
						if ctMs > 0 {
							dur := time.Since(time.UnixMilli(ctMs))
							if dur > 0 {
								uptime = formatDuration(dur)
							}
						}
						pid, parsedUptime := parseClientIDMetrics(rc.ClientID, "", false)
						if uptime == "" {
							uptime = parsedUptime
						}

						qd.Consumers = append(qd.Consumers, domain.Consumer{
							ConsumerID:      cID,
							ClientID:        rc.ClientID,
							ConnectionID:    rc.ConnectionID,
							SessionID:       rc.SessionID,
							DestinationName: name,
							Address:         qd.Address,
							RemoteAddress:   remoteAddr,
							Dequeues:        rc.MessagesAcknowledged,
							CreationTime:    ctMs,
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
}

func (a *ArtemisJolokiaClient) populateQueueDetailProducers(name string, qd *domain.QueueDetail) {
	target := qd.Address
	if target == "" {
		target = qd.Name
	}
	if target == "" {
		target = name
	}
	// Populate Producers for this Queue (best-effort enrichment)
	if allProds, err := a.GetAllProducers(); err == nil {
		for _, p := range allProds {
			if p.DestinationName == target || strings.EqualFold(p.DestinationName, target) {
				qd.Producers = append(qd.Producers, p)
			}
		}
	}
	qd.ProducerCount = int64(len(qd.Producers))
}

func (a *ArtemisJolokiaClient) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	// Query specific queue MBean using wildcard address to support any address binding
	quotedName := quoteJMXValue(name)
	patterns := []string{
		fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=%s", quotedName),
	}
	if !needsJMXQuoting(name) {
		patterns = append(patterns, fmt.Sprintf("org.apache.activemq.artemis:broker=*,component=addresses,address=*,subcomponent=queues,routing-type=*,queue=%s", name))
	}

	var result struct {
		Value map[string]map[string]interface{} `json:"value"`
	}
	var lastErr error
	for _, mbeanPattern := range patterns {
		reqData := JolokiaRequest{
			Type:  "read",
			Mbean: mbeanPattern,
		}
		respBytes, err := a.doRequest(reqData)
		if err != nil {
			lastErr = err
			continue
		}
		result.Value = nil
		if err := decodeJSONWithUseNumber(respBytes, &result); err != nil {
			return nil, err
		}
		if len(result.Value) > 0 {
			lastErr = nil
			break
		}
	}
	if len(result.Value) == 0 {
		if lastErr != nil {
			return nil, lastErr
		}
		return nil, fmt.Errorf("queue %q not found", name)
	}

	qd := &domain.QueueDetail{
		Name: name,
	}

	mbeanKeys := make([]string, 0, len(result.Value))
	for k := range result.Value {
		mbeanKeys = append(mbeanKeys, k)
	}
	sort.Strings(mbeanKeys)

	mbeanKey := mbeanKeys[0]
	a.extractBrokerName(mbeanKey)
	a.populateQueueDetailMetrics(mbeanKey, result.Value[mbeanKey], qd)
	a.populateQueueDetailConsumers(name, mbeanKey, qd)
	a.populateQueueDetailProducers(name, qd)

	return qd, nil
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
		return nil, fmt.Errorf("topic %q not found", name)
	}

	td := &domain.TopicDetail{
		Name:          matched.Name,
		ConsumerCount: matched.ConsumerCount,
		EnqueueCount:  matched.EnqueueCount,
		DequeueCount:  matched.DequeueCount,
	}

	if allConsumers, err := a.GetAllConsumers(); err == nil {
		for _, c := range allConsumers {
			matchedSub := false
			if c.Address != "" {
				matchedSub = c.Address == name || strings.EqualFold(c.Address, name)
			} else {
				matchedSub = c.DestinationName == name || strings.EqualFold(c.DestinationName, name)
			}
			if matchedSub {
				td.Subscribers = append(td.Subscribers, c)
			}
		}
	}

	if allProducers, err := a.GetAllProducers(); err == nil {
		for _, p := range allProducers {
			if p.DestinationName == name || strings.EqualFold(p.DestinationName, name) {
				td.Producers = append(td.Producers, p)
			}
		}
	}

	return td, nil
}

func (a *ArtemisJolokiaClient) CreateQueue(name string) error {
	return a.CreateQueueWithOptions(domain.CreateQueueOptions{
		Address:           name,
		Name:              name,
		RoutingType:       "ANYCAST",
		Durable:           true,
		MaxConsumers:      -1,
		AutoCreateAddress: true,
	})
}

// CreateQueueWithOptions creates an Artemis queue using Artemis 2.x JSON config signature
// with multi-tier fallbacks to 8-arg, 3-arg, and 2-arg createQueue overloads.
func (a *ArtemisJolokiaClient) CreateQueueWithOptions(opts domain.CreateQueueOptions) error {
	name := strings.TrimSpace(opts.Name)
	if name == "" {
		return fmt.Errorf("queue name cannot be empty")
	}
	address := strings.TrimSpace(opts.Address)
	if address == "" {
		address = name
	}
	routingType := strings.ToUpper(strings.TrimSpace(opts.RoutingType))
	if routingType == "" {
		routingType = "ANYCAST"
	}
	maxConsumers := opts.MaxConsumers
	if maxConsumers == 0 {
		maxConsumers = -1
	}

	mbean := a.ensureConcreteServerControlMBean()

	// 1st priority: Artemis 2.x standard createQueue(java.lang.String) with JSON config payload
	payload := map[string]interface{}{
		"name":                  name,
		"address":               address,
		"routing-type":          routingType,
		"filter-string":         opts.Filter,
		"durable":               opts.Durable,
		"max-consumers":         maxConsumers,
		"purge-on-no-consumers": opts.PurgeOnNoConsumers,
		"auto-create-address":   opts.AutoCreateAddress,
	}
	jsonBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal queue config: %w", err)
	}

	req1 := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "createQueue(java.lang.String)",
		Arguments: []interface{}{string(jsonBytes)},
	}
	_, err1 := a.doRequest(req1)
	if err1 == nil {
		return nil
	}

	// 2nd priority: 8-arg createQueue overload
	req2 := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "createQueue(java.lang.String,java.lang.String,java.lang.String,java.lang.String,boolean,int,boolean,boolean)",
		Arguments: []interface{}{address, routingType, name, opts.Filter, opts.Durable, maxConsumers, opts.PurgeOnNoConsumers, opts.AutoCreateAddress},
	}
	if _, err2 := a.doRequest(req2); err2 == nil {
		return nil
	}

	// 3rd priority: legacy 3-arg createQueue(address, name, filter) and 2-arg overloads
	req3 := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "createQueue(java.lang.String,java.lang.String,java.lang.String)",
		Arguments: []interface{}{address, name, opts.Filter},
	}
	if _, err3 := a.doRequest(req3); err3 == nil {
		return nil
	}

	req4 := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "createQueue(java.lang.String,java.lang.String)",
		Arguments: []interface{}{address, name},
	}
	if _, err4 := a.doRequest(req4); err4 == nil {
		return nil
	}

	return err1
}

// CreateAddress creates an Artemis address with the specified routing types (ANYCAST, MULTICAST, or ANYCAST,MULTICAST).
func (a *ArtemisJolokiaClient) CreateAddress(name, routingTypes string) error {
	trimmedName := strings.TrimSpace(name)
	if trimmedName == "" {
		return fmt.Errorf("address name cannot be empty")
	}

	rawRT := strings.ToUpper(strings.TrimSpace(routingTypes))
	if rawRT == "" {
		rawRT = "ANYCAST"
	}

	parts := strings.Split(rawRT, ",")
	normalized := make([]string, 0, len(parts))
	for _, p := range parts {
		token := strings.TrimSpace(p)
		if token == "" {
			continue
		}
		if token != "ANYCAST" && token != "MULTICAST" {
			return fmt.Errorf("invalid routing type %q (expected ANYCAST, MULTICAST, or ANYCAST,MULTICAST)", routingTypes)
		}
		normalized = append(normalized, token)
	}
	if len(normalized) == 0 {
		normalized = append(normalized, "ANYCAST")
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     a.ensureConcreteServerControlMBean(),
		Operation: "createAddress(java.lang.String,java.lang.String)",
		Arguments: []interface{}{trimmedName, strings.Join(normalized, ",")},
	}
	_, err := a.doRequest(reqData)
	return err
}

// DeleteAddress removes an Artemis address, optionally forcing deletion of bound queues.
func (a *ArtemisJolokiaClient) DeleteAddress(name string, force bool) error {
	trimmedName := strings.TrimSpace(name)
	if trimmedName == "" {
		return fmt.Errorf("address name cannot be empty")
	}

	mbean := a.ensureConcreteServerControlMBean()
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "deleteAddress(java.lang.String,boolean)",
		Arguments: []interface{}{trimmedName, force},
	}
	_, err := a.doRequest(reqData)
	if err == nil {
		return nil
	}

	// Fallback to 1-arg deleteAddress(java.lang.String)
	reqFallback := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "deleteAddress(java.lang.String)",
		Arguments: []interface{}{trimmedName},
	}
	if _, err2 := a.doRequest(reqFallback); err2 == nil {
		return nil
	}
	return err
}

func (a *ArtemisJolokiaClient) DeleteQueue(name string) error {
	mbean := a.ensureConcreteServerControlMBean()
	// In Artemis: destroyQueue(java.lang.String,boolean) or destroyQueue(java.lang.String)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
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
	trimmedName := strings.TrimSpace(name)
	if trimmedName == "" {
		return fmt.Errorf("topic name cannot be empty")
	}

	mbean := a.ensureConcreteServerControlMBean()
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "createAddress(java.lang.String,java.lang.String)",
		Arguments: []interface{}{trimmedName, "MULTICAST"},
	}

	_, err := a.doRequest(reqData)
	if err != nil {
		// Fallback: create a MULTICAST queue with auto-created address via CreateQueueWithOptions
		if err2 := a.CreateQueueWithOptions(domain.CreateQueueOptions{
			Address:           trimmedName,
			Name:              trimmedName,
			RoutingType:       "MULTICAST",
			Durable:           true,
			MaxConsumers:      -1,
			AutoCreateAddress: true,
		}); err2 == nil {
			return nil
		}
		return err
	}
	return nil
}

func (a *ArtemisJolokiaClient) DeleteTopic(name string) error {
	trimmedName := strings.TrimSpace(name)
	if trimmedName == "" {
		return fmt.Errorf("topic name cannot be empty")
	}

	mbean := a.ensureConcreteServerControlMBean()
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     mbean,
		Operation: "deleteAddress(java.lang.String,boolean)",
		Arguments: []interface{}{trimmedName, true},
	}

	_, err := a.doRequest(reqData)
	if err == nil {
		return nil
	}

	// Fallback 1: 1-arg deleteAddress(java.lang.String)
	reqData.Operation = "deleteAddress(java.lang.String)"
	reqData.Arguments = []interface{}{trimmedName}
	if _, err2 := a.doRequest(reqData); err2 == nil {
		return nil
	}

	// Fallback 2: destroyQueue(java.lang.String,boolean)
	reqData.Operation = "destroyQueue(java.lang.String,boolean)"
	reqData.Arguments = []interface{}{trimmedName, true}
	if _, err3 := a.doRequest(reqData); err3 == nil {
		return nil
	}
	return err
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

// WriteJMXAttribute writes a JMX attribute on an Artemis broker, queue, or address MBean.
func (a *ArtemisJolokiaClient) WriteJMXAttribute(targetType, queueName, routingType, attribute string, value interface{}) error {
	attr := strings.TrimSpace(attribute)
	if attr == "" {
		return fmt.Errorf("JMX attribute name cannot be empty")
	}

	mbean, err := a.resolveJMXTargetMBean(targetType, queueName, routingType)
	if err != nil {
		return err
	}

	reqData := JolokiaRequest{
		Type:      "write",
		Mbean:     mbean,
		Attribute: attr,
		Value:     value,
	}

	_, err = a.doRequest(reqData)
	if err != nil && hasUnescapedJMXWildcard(mbean) && (strings.TrimSpace(targetType) == "" || strings.EqualFold(strings.TrimSpace(targetType), "broker")) {
		if concrete, resolveErr := a.resolveConcreteServerControlMBean(); resolveErr == nil && concrete != "" && concrete != mbean {
			reqData.Mbean = concrete
			_, err = a.doRequest(reqData)
		}
	}
	return err
}
