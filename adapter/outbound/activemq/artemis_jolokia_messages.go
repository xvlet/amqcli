package activemq

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xvlet/amqcli/domain"
)

var errAmbiguousMessageID = errors.New("ambiguous message ID matched multiple messages")

func buildArtemisMessageIDFilter(id string) string {
	escapedID := escapeSQLSelectorValue(id)
	return fmt.Sprintf("JMSMessageID = '%s' OR AMQUserID = '%s'", escapedID, escapedID)
}

func (a *ArtemisJolokiaClient) ensureSingleFilterMatch(queueMBean, filter, targetID, queueName string) error {
	req := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "countMessages(java.lang.String)",
		Arguments: []interface{}{filter},
	}
	respBytes, err := a.doRequest(req)
	if err != nil {
		return fmt.Errorf("cannot verify single-message match via countMessages for %q on queue %q: %w", targetID, queueName, err)
	}
	n, countErr := parseExecCount(respBytes, "countMessages")
	if countErr != nil {
		return fmt.Errorf("cannot verify single-message match via countMessages for %q on queue %q: %w", targetID, queueName, countErr)
	}
	if n > 1 {
		return fmt.Errorf("%w: filter matched %d messages for %q on queue %q; refusing multi-message operation", errAmbiguousMessageID, n, targetID, queueName)
	}
	return nil
}

func (a *ArtemisJolokiaClient) execSingleMessageFilterFallback(
	queueMBean, operation string,
	extraArgs []interface{},
	action, trimmedID, queueName, primaryOp string,
	primaryErr error,
) error {
	filter := buildArtemisMessageIDFilter(trimmedID)
	if err := a.ensureSingleFilterMatch(queueMBean, filter, trimmedID, queueName); err != nil {
		return err
	}
	args := make([]interface{}, 0, 1+len(extraArgs))
	args = append(args, filter)
	args = append(args, extraArgs...)
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: operation,
		Arguments: args,
	}
	respBytes, err := a.doRequest(reqData)
	if err != nil {
		if primaryErr != nil {
			return fmt.Errorf("%s failed (%v); fallback %s failed: %w", primaryOp, primaryErr, operation, err)
		}
		return err
	}
	if valErr := validateExecAffected(respBytes, action, trimmedID, queueName); valErr != nil {
		if primaryErr != nil {
			return fmt.Errorf("%s failed (%v); fallback %w", primaryOp, primaryErr, valErr)
		}
		return valErr
	}
	return nil
}

func (a *ArtemisJolokiaClient) resolveTargetNumericID(queueName, trimmedID string) (int64, bool, error) {
	if numID, parseErr := strconv.ParseInt(trimmedID, 10, 64); parseErr == nil {
		return numID, true, nil
	}
	numID, err := a.resolveNumericMessageID(queueName, trimmedID)
	if err != nil {
		if errors.Is(err, errAmbiguousMessageID) {
			return 0, false, err
		}
		return 0, false, nil
	}
	return numID, true, nil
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

func validateExecAffected(respBytes []byte, action, messageID, queueName string) error {
	var res struct {
		Value interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &res); err != nil {
		return fmt.Errorf("invalid %s response JSON: %w", action, err)
	}
	if res.Value == nil {
		return fmt.Errorf("%s returned empty result for message %q on queue %q", action, messageID, queueName)
	}
	if b, isBool := parseJolokiaExecBool(respBytes); isBool {
		if !b {
			return fmt.Errorf("message %q not found or not %s on queue %q", messageID, action, queueName)
		}
		return nil
	}
	if n, isInt := parseJolokiaExecInt(respBytes); isInt {
		if n <= 0 {
			return fmt.Errorf("message %q not found or not %s on queue %q (0 matched)", messageID, action, queueName)
		}
		return nil
	}
	return fmt.Errorf("unexpected %s response value %v for message %q on queue %q", action, res.Value, messageID, queueName)
}

func parseExecCount(respBytes []byte, opName string) (int, error) {
	var res struct {
		Value interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &res); err != nil {
		return 0, fmt.Errorf("failed to parse %s response JSON: %w", opName, err)
	}
	if res.Value == nil {
		return 0, fmt.Errorf("%s returned empty value", opName)
	}
	n, ok := parseJolokiaExecInt(respBytes)
	if !ok {
		return 0, fmt.Errorf("unexpected non-numeric %s response value: %v", opName, res.Value)
	}
	return int(n), nil
}

func (a *ArtemisJolokiaClient) RemoveMessage(queueName string, messageID string) error {
	trimmedID := strings.TrimSpace(messageID)
	if trimmedID == "" {
		return fmt.Errorf("message ID cannot be empty")
	}

	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return err
	}

	var primaryErr error
	// Artemis removeMessage can take long messageID or string filter
	numID, hasNumID, resolveErr := a.resolveTargetNumericID(queueName, trimmedID)
	if resolveErr != nil {
		return resolveErr
	}
	if hasNumID {
		reqData := JolokiaRequest{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "removeMessage(long)",
			Arguments: []interface{}{numID},
		}
		respBytes, err := a.doRequest(reqData)
		if err == nil {
			return validateExecAffected(respBytes, "removed", trimmedID, queueName)
		}
		primaryErr = err
	}

	// Fallback using filter (pre-checked to prevent multi-message deletion on non-unique AMQUserID)
	return a.execSingleMessageFilterFallback(
		queueMBean, "removeMessages(java.lang.String)", nil,
		"removed", trimmedID, queueName, "removeMessage", primaryErr,
	)
}

// RemoveMessagesByFilter removes messages matching an Artemis SQL filter expression
// from queueName and returns the number of removed messages.
func (a *ArtemisJolokiaClient) RemoveMessagesByFilter(queueName, filter string) (int, error) {
	trimmedQueue := strings.TrimSpace(queueName)
	if trimmedQueue == "" {
		return 0, fmt.Errorf("queue name cannot be empty")
	}
	if strings.TrimSpace(filter) == "" {
		return 0, fmt.Errorf("filter cannot be empty")
	}

	queueMBean, err := a.findQueueMBean(trimmedQueue)
	if err != nil {
		return 0, err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "removeMessages(java.lang.String)",
		Arguments: []interface{}{filter},
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return 0, err
	}
	return parseExecCount(respBytes, "removeMessages")
}

func parseJolokiaExecBool(respBytes []byte) (bool, bool) {
	var res struct {
		Value interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &res); err != nil || res.Value == nil {
		return false, false
	}
	b, ok := res.Value.(bool)
	return b, ok
}

func parseJolokiaExecInt(respBytes []byte) (int64, bool) {
	var res struct {
		Value interface{} `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &res); err != nil || res.Value == nil {
		return 0, false
	}
	switch v := res.Value.(type) {
	case float64:
		return int64(v), true
	case int64:
		return v, true
	case int:
		return int64(v), true
	case string:
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			return n, true
		}
	}
	return 0, false
}

func (a *ArtemisJolokiaClient) MoveMessage(queueName string, messageID string, destQueue string) error {
	trimmedID := strings.TrimSpace(messageID)
	trimmedDest := strings.TrimSpace(destQueue)
	if trimmedID == "" {
		return fmt.Errorf("message ID cannot be empty")
	}
	if trimmedDest == "" {
		return fmt.Errorf("destination queue cannot be empty")
	}

	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return err
	}

	var primaryErr error
	// Primary (Artemis 2.x QueueControl): moveMessage(long, java.lang.String)
	numID, hasNumID, resolveErr := a.resolveTargetNumericID(queueName, trimmedID)
	if resolveErr != nil {
		return resolveErr
	}
	if hasNumID {
		reqLong := JolokiaRequest{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "moveMessage(long,java.lang.String)",
			Arguments: []interface{}{numID, trimmedDest},
		}
		respBytes, err := a.doRequest(reqLong)
		if err == nil {
			return validateExecAffected(respBytes, "moved", trimmedID, queueName)
		}
		primaryErr = err
	}

	// Fallback using filter for non-numeric IDs or brokers without moveMessage(long,String)
	return a.execSingleMessageFilterFallback(
		queueMBean, "moveMessages(java.lang.String,java.lang.String)", []interface{}{trimmedDest},
		"moved", trimmedID, queueName, "moveMessage", primaryErr,
	)
}

func (a *ArtemisJolokiaClient) resolveNumericMessageID(queueName, targetID string) (int64, error) {
	filter := buildArtemisMessageIDFilter(targetID)

	collectMatches := func(msgs []domain.Message, allowSingleFallback bool) []int64 {
		seen := make(map[int64]struct{})
		var matched []int64
		for _, m := range msgs {
			numID, parseErr := strconv.ParseInt(strings.TrimSpace(m.MessageID), 10, 64)
			if parseErr != nil {
				continue
			}
			isMatch := m.Headers["userID"] == targetID ||
				m.Headers["JMSMessageID"] == targetID ||
				m.Properties["AMQUserID"] == targetID ||
				m.Properties["JMSMessageID"] == targetID ||
				(allowSingleFallback && len(msgs) == 1)
			if isMatch {
				if _, dup := seen[numID]; !dup {
					seen[numID] = struct{}{}
					matched = append(matched, numID)
				}
			}
		}
		return matched
	}

	if msgs, err := a.BrowseQueueViaJolokia(queueName, 50, filter); err == nil {
		matched := collectMatches(msgs, true)
		if len(matched) > 1 {
			return 0, fmt.Errorf("%w: %d messages matched %q on queue %q", errAmbiguousMessageID, len(matched), targetID, queueName)
		}
		if len(matched) == 1 {
			return matched[0], nil
		}
	}

	if msgs, err := a.BrowseQueueViaJolokia(queueName, a.effectiveBrowseLimit(), ""); err == nil {
		matched := collectMatches(msgs, false)
		if len(matched) > 1 {
			return 0, fmt.Errorf("%w: %d messages matched %q on queue %q", errAmbiguousMessageID, len(matched), targetID, queueName)
		}
		if len(matched) == 1 {
			return matched[0], nil
		}
	}

	return 0, fmt.Errorf("artemis could not resolve numeric message ID for %q on queue %q", targetID, queueName)
}

func (a *ArtemisJolokiaClient) CopyMessage(queueName string, messageID string, destQueue string) error {
	trimmedID := strings.TrimSpace(messageID)
	trimmedDest := strings.TrimSpace(destQueue)
	if trimmedID == "" {
		return fmt.Errorf("message ID cannot be empty")
	}
	if trimmedDest == "" {
		return fmt.Errorf("destination queue cannot be empty")
	}

	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return err
	}

	numID, parseErr := strconv.ParseInt(trimmedID, 10, 64)
	if parseErr != nil {
		resolvedID, resolveErr := a.resolveNumericMessageID(queueName, trimmedID)
		if resolveErr != nil {
			return resolveErr
		}
		numID = resolvedID
	}

	// Artemis QueueControl exposes copyMessage(long, java.lang.String) (no filter-based copyMessages).
	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "copyMessage(long,java.lang.String)",
		Arguments: []interface{}{numID, trimmedDest},
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return err
	}
	return validateExecAffected(respBytes, "copied", trimmedID, queueName)
}

func (a *ArtemisJolokiaClient) RetryMessage(queueName string, messageID string) error {
	trimmedID := strings.TrimSpace(messageID)
	if trimmedID == "" {
		return fmt.Errorf("message ID cannot be empty")
	}

	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return err
	}

	var primaryErr error
	numID, hasNumID, resolveErr := a.resolveTargetNumericID(queueName, trimmedID)
	if resolveErr != nil {
		return resolveErr
	}
	if hasNumID {
		reqData := JolokiaRequest{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "retryMessage(long)",
			Arguments: []interface{}{numID},
		}
		respBytes, err := a.doRequest(reqData)
		if err == nil {
			return validateExecAffected(respBytes, "retried", trimmedID, queueName)
		}
		primaryErr = err
	}

	return a.execSingleMessageFilterFallback(
		queueMBean, "retryMessages(java.lang.String)", nil,
		"retried", trimmedID, queueName, "retryMessage", primaryErr,
	)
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
	return parseExecCount(respBytes, "retryMessages")
}

func (a *ArtemisJolokiaClient) MoveAllMessages(queueName string, destQueue string) (int, error) {
	trimmedDest := strings.TrimSpace(destQueue)
	if trimmedDest == "" {
		return 0, fmt.Errorf("destination queue cannot be empty")
	}

	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return 0, err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "moveMessages(java.lang.String,java.lang.String)",
		Arguments: []interface{}{"", trimmedDest},
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return 0, err
	}
	return parseExecCount(respBytes, "moveMessages")
}

// ExpireMessages expires messages matching filter on a queue and returns the number expired.
func (a *ArtemisJolokiaClient) ExpireMessages(queueName, routingType, filter string) (int, error) {
	queueMBean, err := a.findQueueMBeanWithRouting(queueName, routingType)
	if err != nil {
		return 0, err
	}

	reqData := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "expireMessages(java.lang.String)",
		Arguments: []interface{}{filter},
	}

	respBytes, err := a.doRequest(reqData)
	if err != nil {
		return 0, err
	}
	return parseExecCount(respBytes, "expireMessages")
}

// ChangeMessagePriority updates the priority (0-9) of a message on a queue.
func (a *ArtemisJolokiaClient) ChangeMessagePriority(queueName, routingType, messageID string, newPriority int) error {
	trimmedID := strings.TrimSpace(messageID)
	if trimmedID == "" {
		return fmt.Errorf("message ID cannot be empty")
	}
	if newPriority < 0 || newPriority > 9 {
		return fmt.Errorf("priority must be between 0 and 9")
	}

	queueMBean, err := a.findQueueMBeanWithRouting(queueName, routingType)
	if err != nil {
		return err
	}

	var firstErr error
	numID, hasNumID, resolveErr := a.resolveTargetNumericID(queueName, trimmedID)
	if resolveErr != nil {
		return resolveErr
	}
	if hasNumID {
		reqLong := JolokiaRequest{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "changeMessagePriority(long,int)",
			Arguments: []interface{}{numID, newPriority},
		}
		if respBytes, err := a.doRequest(reqLong); err == nil {
			return validateExecAffected(respBytes, "priority changed", trimmedID, queueName)
		} else {
			firstErr = err
		}
	}

	if err := a.execSingleMessageFilterFallback(
		queueMBean, "changeMessagesPriority(java.lang.String,int)", []interface{}{newPriority},
		"priority changed", trimmedID, queueName, "changeMessagePriority", nil,
	); err == nil {
		return nil
	} else {
		if errors.Is(err, errAmbiguousMessageID) {
			return err
		}
		if firstErr == nil {
			firstErr = err
		}
	}

	reqStr := JolokiaRequest{
		Type:      "exec",
		Mbean:     queueMBean,
		Operation: "changeMessagePriority(java.lang.String,int)",
		Arguments: []interface{}{trimmedID, newPriority},
	}
	if respBytes, err := a.doRequest(reqStr); err == nil {
		return validateExecAffected(respBytes, "priority changed", trimmedID, queueName)
	} else if firstErr == nil {
		firstErr = err
	}

	return firstErr
}

func extractBrowseItems(respBytes []byte) ([]map[string]interface{}, error) {
	var raw struct {
		Value json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(respBytes, &raw); err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(raw.Value)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, nil
	}

	// Case 1: direct JSON array of message objects
	if trimmed[0] == '[' {
		var items []map[string]interface{}
		if err := decodeJSONWithUseNumber(trimmed, &items); err != nil {
			return nil, err
		}
		return items, nil
	}

	// Case 2: JSON string containing an array of message objects
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}
		if strings.TrimSpace(s) == "" {
			return nil, nil
		}
		var items []map[string]interface{}
		if err := decodeJSONWithUseNumber([]byte(s), &items); err != nil {
			return nil, err
		}
		return items, nil
	}

	// Case 3: wildcard MBean response map[mbeanKey][]map[string]interface{}
	if trimmed[0] == '{' {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &m); err != nil {
			return nil, err
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			sub := bytes.TrimSpace(m[k])
			if len(sub) > 0 && sub[0] == '[' {
				var items []map[string]interface{}
				if err := decodeJSONWithUseNumber(sub, &items); err == nil {
					return items, nil
				}
			}
		}
	}

	return nil, nil
}

const maxJolokiaBrowseBodyBytes = 64 * 1024

func decodeJolokiaBodyPreview(raw interface{}) string {
	switch v := raw.(type) {
	case string:
		if len(v) > maxJolokiaBrowseBodyBytes {
			return v[:maxJolokiaBrowseBodyBytes] + "... (truncated)"
		}
		return v
	case []interface{}:
		if len(v) == 0 {
			return ""
		}
		truncated := len(v) > maxJolokiaBrowseBodyBytes
		n := len(v)
		if truncated {
			n = maxJolokiaBrowseBodyBytes
		}
		buf := make([]byte, n)
		for i := 0; i < n; i++ {
			// Normalize Java signed bytes (-128..127) into unsigned 0..255 range before conversion.
			val := parseValInt64(v[i])
			if val < 0 && val >= -128 {
				val += 256
			}
			if val >= 0 && val <= 255 {
				// #nosec G115 -- val is explicitly bounded to [0, 255]
				buf[i] = byte(val)
			}
		}
		if truncated {
			return string(buf) + "... (truncated)"
		}
		return string(buf)
	}
	return ""
}

func firstNonEmptyJolokiaScalar(item map[string]interface{}, keys ...string) string {
	for _, k := range keys {
		if v, ok := item[k]; ok && v != nil {
			if s := formatJolokiaScalar(v); s != "" {
				return s
			}
		}
	}
	return ""
}

func populateJolokiaBrowseBody(item map[string]interface{}, msg *domain.Message) {
	for _, k := range []string{"text", "Text", "body", "BodyPreview", "bodyPreview"} {
		v, ok := item[k]
		if !ok || v == nil {
			continue
		}
		if s := decodeJolokiaBodyPreview(v); s != "" {
			msg.Body = s
			return
		}
		if s := formatJolokiaScalar(v); s != "" {
			if len(s) > maxJolokiaBrowseBodyBytes {
				s = s[:maxJolokiaBrowseBodyBytes] + "... (truncated)"
			}
			msg.Body = s
			return
		}
	}
}

func populateJolokiaBrowseHeadersAndProps(item map[string]interface{}, msg *domain.Message) {
	if addr, ok := item["address"]; ok && addr != nil {
		if s := formatJolokiaScalar(addr); s != "" {
			msg.Headers["address"] = s
		}
	}
	if uid, ok := item["userID"]; ok && uid != nil {
		if s := formatJolokiaScalar(uid); s != "" {
			msg.Headers["userID"] = s
		}
	}
	if jmsID, ok := item["JMSMessageID"]; ok && jmsID != nil {
		if s := formatJolokiaScalar(jmsID); s != "" {
			msg.Headers["JMSMessageID"] = s
		}
	}
	if exp, ok := item["expiration"]; ok && exp != nil {
		if ms := parseValInt64(exp); ms > 0 {
			msg.Headers["expiration"] = strconv.FormatInt(ms, 10)
		}
	}

	for _, k := range []string{"Headers", "headers"} {
		if rawMap, ok := item[k].(map[string]interface{}); ok {
			for hk, hv := range rawMap {
				msg.Headers[hk] = formatJolokiaScalar(hv)
			}
		}
	}

	typedPropMaps := []string{
		"StringProperties",
		"IntProperties",
		"LongProperties",
		"BooleanProperties",
		"DoubleProperties",
		"FloatProperties",
		"ShortProperties",
		"ByteProperties",
		"Properties",
		"properties",
	}
	for _, k := range typedPropMaps {
		if rawMap, ok := item[k].(map[string]interface{}); ok {
			for pk, pv := range rawMap {
				msg.Properties[pk] = formatJolokiaScalar(pv)
			}
		}
	}

	// Artemis places STOMP/JMS correlation IDs inside StringProperties["JMSCorrelationID"]
	// and AMQP 1.0 Properties.CorrelationID inside StringProperties["properties.correlationId"].
	if msg.CorrelationID == "" {
		for _, src := range []map[string]string{msg.Properties, msg.Headers} {
			for _, k := range []string{"JMSCorrelationID", "properties.correlationId", "correlationId", "correlation-id", "correlationID"} {
				if v := strings.TrimSpace(src[k]); v != "" {
					msg.CorrelationID = v
					return
				}
			}
		}
	}
}

func mapJolokiaBrowseMessage(item map[string]interface{}) domain.Message {
	msg := domain.Message{
		Headers:       make(map[string]string),
		Properties:    make(map[string]string),
		MessageID:     firstNonEmptyJolokiaScalar(item, "messageID", "JMSMessageID", "userID"),
		CorrelationID: firstNonEmptyJolokiaScalar(item, "correlationID", "correlationId", "JMSCorrelationID"),
		ReplyTo:       firstNonEmptyJolokiaScalar(item, "replyTo", "JMSReplyTo"),
	}

	for _, k := range []string{"priority", "JMSPriority"} {
		if v, ok := item[k]; ok && v != nil {
			msg.Priority = int(parseValInt64(v))
			break
		}
	}
	for _, k := range []string{"type", "JMSType"} {
		if v, ok := item[k]; ok && v != nil {
			msg.Type = formatJolokiaScalar(v)
			break
		}
	}
	for _, k := range []string{"timestamp", "JMSTimestamp"} {
		if v, ok := item[k]; ok && v != nil {
			if ms := parseValInt64(v); ms > 0 {
				msg.Timestamp = time.UnixMilli(ms)
				break
			}
		}
	}
	if v, ok := item["durable"]; ok && v != nil {
		if parseValBool(v) {
			msg.Persistence = "Persistent"
		} else {
			msg.Persistence = "Non-Persistent"
		}
	} else if v, ok := item["persistent"]; ok && v != nil {
		if parseValBool(v) {
			msg.Persistence = "Persistent"
		} else {
			msg.Persistence = "Non-Persistent"
		}
	}
	for _, k := range []string{"redelivered", "JMSRedelivered"} {
		if v, ok := item[k]; ok && v != nil {
			msg.Redelivered = parseValBool(v)
			break
		}
	}

	populateJolokiaBrowseBody(item, &msg)
	populateJolokiaBrowseHeadersAndProps(item, &msg)

	return msg
}

// BrowseQueueViaJolokia browses messages on an Artemis queue via QueueControl JMX browse operations.
func (a *ArtemisJolokiaClient) BrowseQueueViaJolokia(queueName string, limit int, filter string) ([]domain.Message, error) {
	queueMBean, err := a.findQueueMBean(queueName)
	if err != nil {
		return nil, err
	}

	pageSize := limit
	if pageSize <= 0 {
		pageSize = a.effectiveBrowseLimit()
	}

	attempts := []JolokiaRequest{
		{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "browse(int,int,java.lang.String)",
			Arguments: []interface{}{1, pageSize, filter},
		},
		{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "browse(java.lang.String)",
			Arguments: []interface{}{filter},
		},
	}
	if filter == "" {
		attempts = append(attempts, JolokiaRequest{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: "browse()",
		})
	}

	var respBytes []byte
	var lastErr error
	for _, req := range attempts {
		respBytes, lastErr = a.doRequest(req)
		if lastErr == nil {
			break
		}
	}
	if lastErr != nil {
		return nil, lastErr
	}

	items, err := extractBrowseItems(respBytes)
	if err != nil {
		return nil, err
	}

	messages := make([]domain.Message, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		messages = append(messages, mapJolokiaBrowseMessage(item))
		if limit > 0 && len(messages) >= limit {
			break
		}
	}

	return messages, nil
}

// SendMessageViaJolokia sends a text message via Artemis AddressControl or QueueControl sendMessage JMX operation.
// For MULTICAST routing (topics/multicast addresses), AddressControl is attempted first so all subscribers receive
// the publication rather than targeting a single same-named queue; ANYCAST attempts QueueControl first.
func (a *ArtemisJolokiaClient) SendMessageViaJolokia(queueName, routingType, body string, headers map[string]string) error {
	durable := true
	headersMap := make(map[string]interface{}, len(headers))
	for k, v := range headers {
		lowerKey := strings.ToLower(strings.TrimSpace(k))
		if lowerKey == "persistent" || lowerKey == "durable" {
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "false", "0":
				durable = false
			case "true", "1":
				durable = true
			}
			continue
		}
		headersMap[k] = v
	}

	// Artemis Message.TEXT_TYPE = 3.
	// Note: Artemis QueueControl/AddressControl sendMessage requires user/password arguments for
	// broker-side send authorization. Pass nil when credentials are empty, and use HTTPS/TLS for
	// Jolokia endpoints in production to protect request payloads in transit.
	var jmxUser, jmxPass interface{}
	if a.username != "" {
		jmxUser = a.username
	}
	if a.password != "" {
		jmxPass = a.password
	}
	args := []interface{}{headersMap, 3, body, durable, jmxUser, jmxPass}
	const op = "sendMessage(java.util.Map,int,java.lang.String,boolean,java.lang.String,java.lang.String)"

	tryQueueSend := func() error {
		queueMBean, err := a.findQueueMBeanWithRouting(queueName, routingType)
		if err != nil {
			return err
		}
		if queueMBean == "" {
			return fmt.Errorf("queue MBean not found for %q", queueName)
		}
		_, err = a.doRequest(JolokiaRequest{
			Type:      "exec",
			Mbean:     queueMBean,
			Operation: op,
			Arguments: args,
		})
		return err
	}

	tryAddressSend := func() error {
		addrMBean, err := a.findAddressMBean(queueName)
		if err != nil {
			return err
		}
		_, err = a.doRequest(JolokiaRequest{
			Type:      "exec",
			Mbean:     addrMBean,
			Operation: op,
			Arguments: args,
		})
		return err
	}

	firstTry, secondTry := tryQueueSend, tryAddressSend
	if strings.EqualFold(strings.TrimSpace(routingType), "MULTICAST") {
		firstTry, secondTry = tryAddressSend, tryQueueSend
	}

	firstErr := firstTry()
	if firstErr == nil {
		return nil
	}
	if strings.Contains(firstErr.Error(), "HTTP 401") || strings.Contains(firstErr.Error(), "HTTP 403") {
		return firstErr
	}
	if secondErr := secondTry(); secondErr == nil {
		return nil
	}
	return firstErr
}
