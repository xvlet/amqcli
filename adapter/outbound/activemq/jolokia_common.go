package activemq

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	clientPIDRegex       = regexp.MustCompile(`(?:^|[^0-9])([0-9]{4,8})(?:$|[^0-9])`)
	clientTimestampRegex = regexp.MustCompile(`(?:^|[^0-9])([0-9]{10,14})(?:$|[^0-9])`)
)

// parseClientIDMetrics extracts documented [Prefix]-[PID]-[UnixTimestamp] metrics
// from a consumer's ClientID (and optionally ConnectionID on Classic).
// Default ActiveMQ auto-generated IDs starting with "ID:" skip PID extraction so
// ephemeral ports are never misidentified as OS PIDs.
func parseClientIDMetrics(clientID, connectionID string, allowConnFallback bool) (string, string) {
	isDefaultCID := strings.HasPrefix(clientID, "ID:")
	isDefaultConnID := strings.HasPrefix(connectionID, "ID:")

	cleanCID := strings.ReplaceAll(strings.ReplaceAll(clientID, ":", "-"), "_", "-")
	cleanConnID := strings.ReplaceAll(strings.ReplaceAll(connectionID, ":", "-"), "_", "-")

	pid := ""
	if !isDefaultCID {
		if match := clientPIDRegex.FindStringSubmatch(cleanCID); len(match) > 1 {
			pid = match[1]
		}
	}
	if pid == "" && allowConnFallback && !isDefaultConnID {
		if match := clientPIDRegex.FindStringSubmatch(cleanConnID); len(match) > 1 {
			pid = match[1]
		}
	}

	uptime := ""
	if match := clientTimestampRegex.FindStringSubmatch(cleanCID); len(match) > 1 {
		if ts, err := strconv.ParseInt(match[1], 10, 64); err == nil {
			var connectedAt time.Time
			strTS := strconv.FormatInt(ts, 10)
			switch len(strTS) {
			case 10:
				connectedAt = time.Unix(ts, 0)
			case 13:
				connectedAt = time.Unix(ts/1000, (ts%1000)*1e6)
			case 14:
				if t, parseErr := time.Parse("20060102150405", strTS); parseErr == nil {
					connectedAt = t
				}
			}
			if !connectedAt.IsZero() {
				if duration := time.Since(connectedAt); duration > 0 {
					uptime = formatDuration(duration)
				}
			}
		}
	}

	return pid, uptime
}

// buildJolokiaOrigin constructs the Origin header to satisfy Jolokia CORS policies,
// normalizing 127.0.0.1 to localhost while preserving scheme and optional port.
// Empty or malformed/non-HTTP URLs fall back to the default "http://localhost:8161".
func buildJolokiaOrigin(rawURL string) string {
	origin := "http://localhost:8161"
	if parts := strings.Split(rawURL, "/"); len(parts) >= 3 {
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
	return origin
}

func parseMapString(m map[string]interface{}, key string) string {
	if m == nil {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}
