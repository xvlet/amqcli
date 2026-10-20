package ui

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/charmbracelet/lipgloss"
	"github.com/mattn/go-runewidth"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
	"time"
)

type (
	brokerInfoMsg    string
	brokerStatsMsg   domain.BrokerStats
	jvmStatsMsg      domain.JVMStats
	tickMsg          time.Time
	snapshotSavedMsg struct {
		filename string
		err      error
	}
)

func formatFDStats(openFD, maxFD int64) string {
	if maxFD <= 0 {
		if openFD > 0 {
			return fmt.Sprintf("FDs: %s (No OS limit)", formatWithCommas(openFD))
		}
		return "FDs: -"
	}
	pct := safePercent(openFD, maxFD)
	return fmt.Sprintf("FDs: %s / %s (%.1f%%)", formatWithCommas(openFD), formatWithCommas(maxFD), pct)
}

func formatHeapStats(used, max int64) string {
	if max <= 0 {
		if used > 0 {
			return fmt.Sprintf("Heap: %s", formatBytes(used))
		}
		return "Heap: -"
	}
	pct := safePercent(used, max)
	return fmt.Sprintf("Heap: %s / %s (%.1f%%)", formatBytes(used), formatBytes(max), pct)
}

func formatThreadStats(current, peak int) string {
	if current <= 0 && peak <= 0 {
		return "Threads: -"
	}
	if peak > 0 {
		return fmt.Sprintf("Threads: %d / %d (peak)", current, peak)
	}
	return fmt.Sprintf("Threads: %d", current)
}

// FormatJVMStats formats Heap, Threads, and File Descriptors safely for the Classic usage view.
func FormatJVMStats(stats domain.JVMStats) (heapStr, threadStr, fdStr string) {
	heapStr = formatHeapStats(stats.HeapMemoryUsed, stats.HeapMemoryMax)
	threadStr = formatThreadStats(stats.ThreadCount, stats.PeakThreadCount)
	fdStr = formatFDStats(stats.OpenFileDescriptorCount, stats.MaxFileDescriptorCount)
	return heapStr, threadStr, fdStr
}

// renderProgressBar renders an adaptive text progress bar with Lipgloss styling.
// barW specifies the total visual width including bracket delimiters '[' and ']'.
func renderProgressBar(pct float64, barW int) string {
	if barW < 4 {
		return ""
	}
	if math.IsNaN(pct) || math.IsInf(pct, 0) || pct < 0 {
		pct = 0
	}
	if pct > 100 {
		pct = 100
	}

	innerW := barW - 2 // Space inside '[' and ']'
	if innerW < 1 {
		innerW = 1
	}

	filled := int(math.Round((pct / 100.0) * float64(innerW)))
	if filled > innerW {
		filled = innerW
	}
	if filled < 0 {
		filled = 0
	}
	empty := innerW - filled

	isASCII := lipgloss.ColorProfile() == termenv.Ascii
	fillChar := "█"
	emptyChar := "░"
	if isASCII {
		fillChar = "#"
		emptyChar = "-"
	}

	var fillStyle lipgloss.Style
	if pct >= 90.0 {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Error)
	} else if pct >= 75.0 {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Warning)
	} else {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Success)
	}

	emptyStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	bracketStyle := lipgloss.NewStyle().Foreground(AppTheme.Border)

	fillStr := fillStyle.Render(strings.Repeat(fillChar, filled))
	emptyStr := emptyStyle.Render(strings.Repeat(emptyChar, empty))

	return bracketStyle.Render("[") + fillStr + emptyStr + bracketStyle.Render("]")
}

// wrapText manually wraps long strings by breaking words safely using runes if they exceed the width
func wrapText(s string, width int) string {
	if width <= 0 {
		return s
	}
	var result strings.Builder
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		if i > 0 {
			result.WriteString("\n")
		}
		if len(line) == 0 {
			continue
		}

		currentWidth := 0
		var currentLine strings.Builder

		for _, r := range line {
			rw := runewidth.RuneWidth(r)
			if currentWidth+rw > width {
				result.WriteString(currentLine.String())
				result.WriteString("\n")
				currentLine.Reset()
				currentWidth = 0
			}
			currentLine.WriteRune(r)
			currentWidth += rw
		}
		if currentLine.Len() > 0 {
			result.WriteString(currentLine.String())
		}
	}
	return result.String()
}

func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}

func formatWithCommas(n int64) string {
	if n < 0 {
		return "-" + formatWithCommas(-n)
	}
	in := strconv.FormatInt(n, 10)
	numOfDigits := len(in)
	if numOfDigits <= 3 {
		return in
	}
	var b strings.Builder
	for i, c := range in {
		if i > 0 && (numOfDigits-i)%3 == 0 {
			b.WriteRune(',')
		}
		b.WriteRune(c)
	}
	return b.String()
}

func makeUsageBar(percent float64, bytes int64, isASCII bool) string {
	if percent <= 0 && bytes == 0 {
		return "  -"
	}
	if percent < 0 {
		percent = 0
	}
	if percent > 100 {
		percent = 100
	}

	filled := int(percent) / 10
	empty := 10 - filled

	var bar string
	if isASCII {
		bar = strings.Repeat("#", filled) + strings.Repeat("-", empty)
	} else {
		bar = strings.Repeat("█", filled) + strings.Repeat("░", empty)
	}

	var sizeStr string
	if bytes > 1024*1024*1024 {
		sizeStr = fmt.Sprintf("%.1f GB", float64(bytes)/(1024*1024*1024))
	} else if bytes > 1024*1024 {
		sizeStr = fmt.Sprintf("%.1f MB", float64(bytes)/(1024*1024))
	} else if bytes > 1024 {
		sizeStr = fmt.Sprintf("%.1f KB", float64(bytes)/1024)
	} else {
		sizeStr = fmt.Sprintf("%d B", bytes)
	}

	if percent > 0 && percent < 1 {
		return fmt.Sprintf("[%s] %4.2f%% (%s)", bar, percent, sizeStr)
	}
	return fmt.Sprintf("[%s] %3.0f%% (%s)", bar, percent, sizeStr)
}

func truncateStr(s string, max int) string {
	if len(s) > max {
		return s[:max-2] + ".."
	}
	return s
}

func stripProtocol(s string) string {
	s = strings.TrimPrefix(s, "/")
	if strings.HasPrefix(s, "tcp://") {
		return s[6:]
	}
	if strings.HasPrefix(s, "ssl://") {
		return s[6:]
	}
	return s
}

// RenderHtopTabs renders an htop-style tab bar (e.g. "[ Queue ]  [ Topic ]")
// with the active tab highlighted and inactive tabs in muted text.
func RenderHtopTabs(tabs []string, activeIndex int) string {
	var rendered []string
	for i, t := range tabs {
		label := fmt.Sprintf(" %s ", t)
		if i == activeIndex {
			// Highlighted tab (bold white on dark blue/cyan background or active accent)
			style := lipgloss.NewStyle().
				Bold(true).
				Foreground(AppTheme.Background).
				Background(AppTheme.Secondary).
				Padding(0, 1)
			rendered = append(rendered, style.Render(label))
		} else {
			// Inactive tab
			style := lipgloss.NewStyle().
				Foreground(AppTheme.MutedText).
				Background(lipgloss.Color("#24273a")).
				Padding(0, 1)
			rendered = append(rendered, style.Render(label))
		}
	}
	return lipgloss.JoinHorizontal(lipgloss.Top, strings.Join(rendered, "  "))
}

func safePercent(used, max int64) float64 {
	if max <= 0 {
		return 0
	}
	return float64(used) / float64(max) * 100.0
}

// ParseHeaderProperties parses comma-separated key=value pairs into a string map.
func ParseHeaderProperties(headerStr string) map[string]string {
	headerStr = strings.TrimSpace(headerStr)
	if headerStr == "" {
		return nil
	}
	headers := make(map[string]string)
	parts := strings.Split(headerStr, ",")
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		kv := strings.SplitN(p, "=", 2)
		if len(kv) == 2 {
			k := strings.TrimSpace(kv[0])
			v := strings.TrimSpace(kv[1])
			if k != "" {
				headers[k] = v
			}
		}
	}
	if len(headers) == 0 {
		return nil
	}
	return headers
}

// ExtractHeadersAndBody extracts custom headers either from key=val pairs in corrField
// or from an RFC-822 style header block ("Key: Value\n\nBody") in bodyField.
func ExtractHeadersAndBody(corrField, bodyField string) (string, map[string]string, string) {
	corrID := strings.TrimSpace(corrField)
	headers := make(map[string]string)

	if strings.Contains(corrField, "=") {
		kvs := ParseHeaderProperties(corrField)
		for k, v := range kvs {
			lowerK := strings.ToLower(k)
			if lowerK == "correlationid" || lowerK == "correlation-id" || lowerK == "cid" {
				corrID = v
			} else {
				headers[k] = v
			}
		}
	}

	body := bodyField
	if idx := strings.Index(bodyField, "\n\n"); idx != -1 {
		headerSection := bodyField[:idx]
		lines := strings.Split(headerSection, "\n")
		isHeaders := true
		tempHeaders := make(map[string]string)
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 && !strings.Contains(parts[0], " ") && strings.TrimSpace(parts[0]) != "" {
				tempHeaders[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
			} else {
				isHeaders = false
				break
			}
		}
		if isHeaders && len(tempHeaders) > 0 {
			for k, v := range tempHeaders {
				headers[k] = v
			}
			body = bodyField[idx+2:]
		}
	}

	if len(headers) == 0 {
		headers = nil
	}
	return corrID, headers, body
}
