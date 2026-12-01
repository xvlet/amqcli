package activemq

import (
	"fmt"
	"strings"
)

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
