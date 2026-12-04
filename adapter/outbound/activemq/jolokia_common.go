package activemq

import (
	"fmt"
	"io"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/xvlet/amqcli/config"
)

const defaultErrorBodyMaxLen = 512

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
// normalizing 127.0.0.1 and ::1 to localhost while preserving scheme and optional port.
// Empty or malformed/non-HTTP URLs fall back to the default "http://localhost:8161".
func buildJolokiaOrigin(rawURL string) string {
	return jolokiaOriginHeader(rawURL, "")
}

// jolokiaOriginHeader returns override when non-empty; otherwise derives the Origin
// from rawURL via net/url, normalizing loopback IPs (127.0.0.1 / ::1) to localhost.
func jolokiaOriginHeader(rawURL, override string) string {
	if trimmed := strings.TrimSpace(override); trimmed != "" {
		return trimmed
	}
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "http://localhost:8161"
	}
	host := u.Hostname()
	port := u.Port()
	if host == "127.0.0.1" || host == "::1" {
		if port != "" {
			return fmt.Sprintf("%s://localhost:%s", u.Scheme, port)
		}
		return fmt.Sprintf("%s://localhost", u.Scheme)
	}
	return fmt.Sprintf("%s://%s", u.Scheme, u.Host)
}

// applyJolokiaQueryParams merges maxDepth, maxCollectionSize, and maxObjects into rawURL
// without overwriting any explicit query parameters already present on the URL.
func applyJolokiaQueryParams(rawURL string, maxDepth, maxCollectionSize, maxObjects int) string {
	if maxDepth <= 0 {
		maxDepth = 10
	}
	if maxCollectionSize <= 0 {
		maxCollectionSize = 10000
	}
	if maxObjects <= 0 {
		maxObjects = maxCollectionSize
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		if !strings.Contains(rawURL, "?") {
			return fmt.Sprintf("%s?maxDepth=%d&maxCollectionSize=%d&maxObjects=%d", rawURL, maxDepth, maxCollectionSize, maxObjects)
		}
		return rawURL
	}
	q := u.Query()
	if !q.Has("maxDepth") {
		q.Set("maxDepth", strconv.Itoa(maxDepth))
	}
	if !q.Has("maxCollectionSize") {
		q.Set("maxCollectionSize", strconv.Itoa(maxCollectionSize))
	}
	if !q.Has("maxObjects") {
		q.Set("maxObjects", strconv.Itoa(maxObjects))
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// resolveJolokiaBaseURL constructs a default Jolokia endpoint URL honoring
// cfg.Paths.JolokiaURL, cfg.JolokiaURL, cfg.TLS.Enabled, cfg.Ports.Web, and cfg.Paths.JolokiaPath.
func resolveJolokiaBaseURL(cfg config.ActiveMQConfig, defaultPath string) string {
	rawURL := strings.TrimSpace(cfg.Paths.JolokiaURL)
	if rawURL == "" {
		rawURL = strings.TrimSpace(cfg.JolokiaURL)
	}
	if rawURL != "" {
		return rawURL
	}
	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	webPort := strings.TrimSpace(cfg.Ports.Web)
	if webPort == "" {
		webPort = strings.TrimSpace(cfg.WebPort)
	}
	if webPort == "" {
		webPort = "8161"
	}
	path := strings.TrimSpace(cfg.Paths.JolokiaPath)
	if path == "" {
		path = strings.TrimSpace(cfg.JolokiaPath)
	}
	if path == "" {
		path = defaultPath
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	scheme := "http"
	if cfg.TLS.Enabled {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s:%s%s", scheme, host, webPort, path)
}

func resolveJolokiaOriginOverride(cfg config.ActiveMQConfig) string {
	if v := strings.TrimSpace(cfg.Paths.JolokiaOrigin); v != "" {
		return v
	}
	return strings.TrimSpace(cfg.JolokiaOrigin)
}

func resolveJmxLimits(cfg config.JmxConfig) (int, int, int) {
	maxDepth := cfg.MaxDepth
	if maxDepth <= 0 {
		maxDepth = 10
	}
	maxCollectionSize := cfg.MaxCollectionSize
	if maxCollectionSize <= 0 {
		maxCollectionSize = 10000
	}
	maxObjects := cfg.MaxObjects
	if maxObjects <= 0 {
		maxObjects = maxCollectionSize
	}
	return maxDepth, maxCollectionSize, maxObjects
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

func hasUnescapedJMXWildcard(mbean string) bool {
	inQuotes := false
	escaped := false
	for i := 0; i < len(mbean); i++ {
		ch := mbean[i]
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
		if ch == '*' || ch == '?' {
			return true
		}
	}
	return false
}

// readBoundedBody reads at most limit bytes from r (defaulting to config.DefaultJmxMaxResponseBytes).
// Returns an error if the stream exceeds limit so hostile or misconfigured endpoints cannot exhaust memory.
func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	if limit <= 0 {
		limit = config.DefaultJmxMaxResponseBytes
	}
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("jolokia response body exceeded limit of %d bytes (adjust jmx.max_response_bytes if needed)", limit)
	}
	return data, nil
}

// truncateForError trims whitespace and caps error-message body echoes to maxLen bytes.
func truncateForError(s string, maxLen int) string {
	trimmed := strings.TrimSpace(s)
	if maxLen <= 0 {
		maxLen = defaultErrorBodyMaxLen
	}
	if len(trimmed) > maxLen {
		return trimmed[:maxLen] + "..."
	}
	return trimmed
}

// quoteJMXValue applies JMX ObjectName.quote() escaping.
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

// needsJMXQuoting reports whether s contains JMX ObjectName special characters requiring quoting.
func needsJMXQuoting(s string) bool {
	return strings.ContainsAny(s, `\"*?,:=`+"\n")
}

// classicJMXValue quotes Classic MBean property values only when they contain JMX special characters,
// preserving unquoted names (e.g., localhost, TEST.QUEUE) expected by ActiveMQ Classic.
func classicJMXValue(s string) string {
	if needsJMXQuoting(s) {
		return quoteJMXValue(s)
	}
	return s
}

func escapeSQLSelectorValue(v string) string {
	return strings.ReplaceAll(v, "'", "''")
}
