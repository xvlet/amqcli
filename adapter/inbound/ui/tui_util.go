package ui

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/mattn/go-runewidth"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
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
	if maxFD == -1 {
		if openFD >= 0 {
			return fmt.Sprintf("FDs: %s (No OS limit)", formatWithCommas(openFD))
		}
		return "FDs: -"
	}
	if maxFD <= 0 {
		if openFD > 0 {
			return fmt.Sprintf("FDs: %s (limit N/A)", formatWithCommas(openFD))
		}
		return "FDs: -"
	}
	pct := safePercent(openFD, maxFD)
	return fmt.Sprintf("FDs: %s / %s (%.1f%%)", formatWithCommas(openFD), formatWithCommas(maxFD), pct)
}

func formatHeapStats(used, max int64) string {
	if max == -1 {
		if used >= 0 {
			return fmt.Sprintf("Heap: %s / No Limit", formatBytes(used))
		}
		return "Heap: -"
	}
	if max <= 0 {
		if used > 0 {
			return fmt.Sprintf("Heap: %s / N/A", formatBytes(used))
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

	innerW := barW - 2 // Space inside '[' and ']'
	if innerW < 1 {
		innerW = 1
	}

	isASCII := lipgloss.ColorProfile() == termenv.Ascii
	fillChar := "█"
	emptyChar := "░"
	if isASCII {
		fillChar = "#"
		emptyChar = "-"
	}

	emptyStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	bracketStyle := lipgloss.NewStyle().Foreground(AppTheme.Border)

	if math.IsNaN(pct) || math.IsInf(pct, 0) {
		var inner string
		switch {
		case innerW >= 5:
			const lbl = " N/A "
			leftPad := (innerW - len(lbl)) / 2
			rightPad := innerW - len(lbl) - leftPad
			inner = strings.Repeat(emptyChar, leftPad) + lbl + strings.Repeat(emptyChar, rightPad)
		case innerW >= 3:
			const lbl = "N/A"
			leftPad := (innerW - len(lbl)) / 2
			rightPad := innerW - len(lbl) - leftPad
			inner = strings.Repeat(emptyChar, leftPad) + lbl + strings.Repeat(emptyChar, rightPad)
		default:
			inner = strings.Repeat(emptyChar, innerW)
		}
		return bracketStyle.Render("[") + emptyStyle.Render(inner) + bracketStyle.Render("]")
	}

	if pct < 0 {
		pct = 0
	}
	if pct > 100 {
		pct = 100
	}

	filled := int(math.Round((pct / 100.0) * float64(innerW)))
	if filled > innerW {
		filled = innerW
	}
	if filled < 0 {
		filled = 0
	}
	empty := innerW - filled

	warnPct, critPct := GetThresholds()
	var fillStyle lipgloss.Style
	if pct >= critPct {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Error)
	} else if pct >= warnPct {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Warning)
	} else {
		fillStyle = lipgloss.NewStyle().Foreground(AppTheme.Success)
	}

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

	if math.IsNaN(percent) || math.IsInf(percent, 0) {
		emptyBar := strings.Repeat("░", 10)
		if isASCII {
			emptyBar = strings.Repeat("-", 10)
		}
		if bytes > 0 {
			return fmt.Sprintf("[%s] N/A (%s)", emptyBar, sizeStr)
		}
		return fmt.Sprintf("[%s] N/A", emptyBar)
	}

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

	if percent > 0 && percent < 1 {
		return fmt.Sprintf("[%s] %4.2f%% (%s)", bar, percent, sizeStr)
	}
	return fmt.Sprintf("[%s] %3.0f%% (%s)", bar, percent, sizeStr)
}

func truncateStr(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if runewidth.StringWidth(s) <= max {
		return s
	}
	if max <= 2 {
		return runewidth.Truncate(s, max, "")
	}
	return runewidth.Truncate(s, max, "..")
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
		return math.NaN()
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

// ShortcutItem represents a single key-action pair displayed in the bottom shortcut bar.
type ShortcutItem struct {
	Key   string
	Label string
}

// RenderDivider renders a full-width horizontal divider line matching the terminal profile.
func RenderDivider(width int, color lipgloss.Color) string {
	if width < 1 {
		width = 1
	}
	ch := "─"
	if lipgloss.ColorProfile() == termenv.Ascii {
		ch = "-"
	}
	return lipgloss.NewStyle().Foreground(color).Render(strings.Repeat(ch, width))
}

// RenderTableBand wraps a bubbles/table view with full-width primary dividers above
// and below its column header row (aic-style borderless band layout).
func RenderTableBand(tableView string, width int) string {
	div := RenderDivider(width, AppTheme.Primary)
	if tableView == "" {
		return div
	}
	parts := strings.SplitN(tableView, "\n", 2)
	if len(parts) == 1 {
		return div + "\n" + parts[0] + "\n" + div
	}
	return div + "\n" + parts[0] + "\n" + div + "\n" + parts[1]
}

// RenderViewTabs renders an aic-style horizontal tab/view switcher bar with a cyan
// highlight pill on the active item and restrained [Key] Label hints on inactive items.
// When maxWidth > 0, it wraps cleanly onto multiple lines at item boundaries.
func RenderViewTabs(prefix string, items []ShortcutItem, activeIdx int, maxWidth int) string {
	return RenderViewTabsWithZones(prefix, items, activeIdx, maxWidth, 0, 0, "", nil)
}

// RenderViewTabsWithZones renders the tab/view switcher bar identical to RenderViewTabs and,
// when zm != nil, records each tab item's exact bounding box (accounting for line wrapping)
// using IDs "<idPrefix><index>".
func RenderViewTabsWithZones(prefix string, items []ShortcutItem, activeIdx int, maxWidth int, baseX, baseY int, idPrefix string, zm *MouseZoneMap) string {
	prefixStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	activeStyle := lipgloss.NewStyle().
		Bold(true).
		Foreground(AppTheme.Background).
		Background(AppTheme.Info).
		Padding(0, 1)
	inactiveKeyStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)
	inactiveLabelStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	type renderedPart struct {
		text   string
		zoneID string
	}

	var parts []renderedPart
	if prefix != "" {
		parts = append(parts, renderedPart{text: prefixStyle.Render(prefix)})
	}
	for i, item := range items {
		var rendered string
		if i == activeIdx {
			rendered = activeStyle.Render(item.Label)
		} else if item.Key != "" {
			rendered = inactiveKeyStyle.Render("["+item.Key+"]") + " " + inactiveLabelStyle.Render(item.Label)
		} else {
			rendered = inactiveLabelStyle.Render(item.Label)
		}
		parts = append(parts, renderedPart{
			text:   rendered,
			zoneID: fmt.Sprintf("%s%d", idPrefix, i),
		})
	}

	const sep = "  "
	const sepW = 2

	var lines []string
	var currentLine string
	currentWidth := 0
	lineIdx := 0
	for _, part := range parts {
		partW := lipgloss.Width(part.text)
		var itemX int
		if currentLine == "" {
			currentLine = part.text
			itemX = 0
			currentWidth = partW
		} else if maxWidth > 0 && currentWidth+sepW+partW > maxWidth {
			lines = append(lines, currentLine)
			lineIdx++
			currentLine = part.text
			itemX = 0
			currentWidth = partW
		} else {
			itemX = currentWidth + sepW
			currentLine += sep + part.text
			currentWidth += sepW + partW
		}
		if zm != nil && part.zoneID != "" {
			zm.Add(part.zoneID, baseX+itemX, baseY+lineIdx, partW, 1)
		}
	}
	if currentLine != "" {
		lines = append(lines, currentLine)
	}
	return strings.Join(lines, "\n")
}

// FormatRightStatusLines formats the bottom-most right-aligned status bar
// (connection status, last updated timestamp, and version). When the combined
// width exceeds frameW, it splits cleanly into two right-aligned lines so the
// version suffix is never clipped on narrow terminals.
func FormatRightStatusLines(connPart, lastUpdated, versionStr, sep string, frameW int) []string {
	rightAlign := func(s string) string {
		pad := frameW - lipgloss.Width(s)
		if pad < 0 {
			pad = 0
		}
		return strings.Repeat(" ", pad) + s
	}

	var allParts []string
	if connPart != "" {
		allParts = append(allParts, connPart)
	}
	if lastUpdated != "" {
		allParts = append(allParts, lastUpdated)
	}
	if versionStr != "" {
		allParts = append(allParts, versionStr)
	}
	if len(allParts) == 0 {
		return nil
	}

	full := strings.Join(allParts, sep)
	if frameW <= 0 || lipgloss.Width(full) <= frameW || connPart == "" {
		return []string{rightAlign(full)}
	}

	var metaParts []string
	if lastUpdated != "" {
		metaParts = append(metaParts, lastUpdated)
	}
	if versionStr != "" {
		metaParts = append(metaParts, versionStr)
	}
	if len(metaParts) == 0 {
		return []string{rightAlign(connPart)}
	}
	return []string{
		rightAlign(connPart),
		rightAlign(strings.Join(metaParts, sep)),
	}
}

// JoinLeftRight aligns left and right blocks on a single row when width permits,
// or splits cleanly onto two rows (left-aligned, then right-aligned) when narrow.
func JoinLeftRight(left, right string, width int) string {
	if left == "" {
		pad := width - lipgloss.Width(right)
		if pad < 0 {
			pad = 0
		}
		return strings.Repeat(" ", pad) + right
	}
	if right == "" {
		return left
	}
	leftW := lipgloss.Width(left)
	rightW := lipgloss.Width(right)
	if leftW+2+rightW <= width {
		return left + strings.Repeat(" ", width-leftW-rightW) + right
	}
	pad := width - rightW
	if pad < 0 {
		pad = 0
	}
	return left + "\n" + strings.Repeat(" ", pad) + right
}

// FormatShortcutBar formats shortcuts in restrained aic style: "[Key] Label  [Key2] Label2".
// When maxWidth > 0 and adding the next item would exceed maxWidth, it wraps cleanly
// onto a new line at item boundaries.
func FormatShortcutBar(items []ShortcutItem, maxWidth int) string {
	return FormatShortcutBarWithZones(items, maxWidth, 0, 0, nil)
}

// FormatShortcutBarWithZones formats shortcuts identical to FormatShortcutBar and,
// when zm != nil, records each shortcut item's exact bounding box using ID "shortcut:<Key>".
func FormatShortcutBarWithZones(items []ShortcutItem, maxWidth int, baseX, baseY int, zm *MouseZoneMap) string {
	if len(items) == 0 {
		return ""
	}
	keyStyle := lipgloss.NewStyle().Foreground(AppTheme.Text)
	labelStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	const sep = "  "
	const sepW = 2

	var lines []string
	var currentLine string
	currentWidth := 0
	lineIdx := 0

	for _, item := range items {
		part := keyStyle.Render("["+item.Key+"]") + " " + labelStyle.Render(item.Label)
		partW := lipgloss.Width(part)

		var itemX int
		if currentLine == "" {
			currentLine = part
			itemX = 0
			currentWidth = partW
		} else if maxWidth > 0 && currentWidth+sepW+partW > maxWidth {
			lines = append(lines, currentLine)
			lineIdx++
			currentLine = part
			itemX = 0
			currentWidth = partW
		} else {
			itemX = currentWidth + sepW
			currentLine += sep + part
			currentWidth += sepW + partW
		}
		if zm != nil && item.Key != "" {
			zm.Add("shortcut:"+item.Key, baseX+itemX, baseY+lineIdx, partW, 1)
		}
	}
	if currentLine != "" {
		lines = append(lines, currentLine)
	}
	return strings.Join(lines, "\n")
}

// shortcutKeyToMsg converts a shortcut bar key label (e.g. "C", "Enter", "Esc", "Esc/Tab",
// "Space", "/") into the corresponding Bubble Tea KeyMsg so mouse clicks can reuse the
// existing keyboard handler verbatim.
func shortcutKeyToMsg(key string) (tea.KeyMsg, bool) {
	switch key {
	case "Enter", "Enter/Space", "Space/Enter":
		return tea.KeyMsg{Type: tea.KeyEnter}, true
	case "Esc", "Esc/Tab":
		return tea.KeyMsg{Type: tea.KeyEsc}, true
	case "Tab":
		return tea.KeyMsg{Type: tea.KeyTab}, true
	case "Space":
		return tea.KeyMsg{Type: tea.KeySpace, Runes: []rune{' '}}, true
	case "Up":
		return tea.KeyMsg{Type: tea.KeyUp}, true
	case "Down":
		return tea.KeyMsg{Type: tea.KeyDown}, true
	case "Left":
		return tea.KeyMsg{Type: tea.KeyLeft}, true
	case "Right":
		return tea.KeyMsg{Type: tea.KeyRight}, true
	case "PgUp":
		return tea.KeyMsg{Type: tea.KeyPgUp}, true
	case "PgDn":
		return tea.KeyMsg{Type: tea.KeyPgDown}, true
	case "Ctrl+C", "ctrl+c":
		return tea.KeyMsg{Type: tea.KeyCtrlC}, true
	}

	runes := []rune(key)
	if len(runes) == 1 {
		return tea.KeyMsg{Type: tea.KeyRunes, Runes: runes}, true
	}
	return tea.KeyMsg{}, false
}

func safeTruncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	if max <= 2 {
		return string(runes[:max])
	}
	return string(runes[:max-2]) + ".."
}

func sanitizeFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return math.NaN()
	}
	return v
}

func formatMetricValue(v float64, unit string) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "-"
	}
	if unit == "%" {
		return fmt.Sprintf("%.1f%%", v)
	}
	var numStr string
	if math.Abs(v-math.Round(v)) < 1e-9 {
		numStr = formatWithCommas(int64(math.Round(v)))
	} else {
		numStr = fmt.Sprintf("%.1f", v)
	}
	if unit != "" {
		return numStr + " " + unit
	}
	return numStr
}

func formatMetricDelta(delta float64, unit string) string {
	if math.IsNaN(delta) || math.IsInf(delta, 0) {
		return "N/A"
	}
	if math.Abs(delta) < 1e-9 {
		if unit == "%" {
			return "0.0%"
		}
		return "0"
	}
	sign := "+"
	absVal := delta
	if delta < 0 {
		sign = "-"
		absVal = -delta
	}
	if unit == "%" {
		return fmt.Sprintf("%s%.1f%%", sign, absVal)
	}
	if math.Abs(absVal-math.Round(absVal)) < 1e-9 {
		return sign + formatWithCommas(int64(math.Round(absVal)))
	}
	return fmt.Sprintf("%s%.1f", sign, absVal)
}

// RenderSparkline renders a horizontal terminal sparkline for a series of float64 samples.
// Uses 8-level Unicode blocks (▁▂▃▄▅▆▇█) on UTF-8 terminals and 8-level ASCII ramp (._-=+*#@)
// when lipgloss.ColorProfile() == termenv.Ascii.
func RenderSparkline(values []float64, width int) string {
	if width <= 0 {
		return ""
	}
	isASCII := lipgloss.ColorProfile() == termenv.Ascii

	valid := make([]float64, 0, len(values))
	for _, raw := range values {
		if v := sanitizeFloat(raw); !math.IsNaN(v) {
			valid = append(valid, v)
		}
	}
	if len(valid) == 0 {
		emptyCh := "·"
		if isASCII {
			emptyCh = "."
		}
		return lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(strings.Repeat(emptyCh, width))
	}

	display := valid
	if len(display) > width {
		display = display[len(display)-width:]
	}

	levels := []rune("▁▂▃▄▅▆▇█")
	if isASCII {
		levels = []rune("._-=+*#@")
	}

	minVal := display[0]
	maxVal := minVal
	for i := 1; i < len(display); i++ {
		v := display[i]
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
	}

	var sb strings.Builder
	span := maxVal - minVal
	if span == 0 {
		ch := levels[0]
		if maxVal != 0 {
			ch = levels[3]
		}
		for range display {
			sb.WriteRune(ch)
		}
	} else {
		maxIdx := len(levels) - 1
		for _, v := range display {
			idx := int(math.Round(((v - minVal) / span) * float64(maxIdx)))
			if idx < 0 {
				idx = 0
			} else if idx > maxIdx {
				idx = maxIdx
			}
			sb.WriteRune(levels[idx])
		}
	}

	return lipgloss.NewStyle().Foreground(AppTheme.Info).Render(sb.String())
}

// RenderMetricSeriesCard renders a compact metric card displaying the metric title,
// current value, min/max/delta summary, and a live sparkline.
func RenderMetricSeriesCard(title, unit string, values []float64, width int) string {
	cardW := width
	if cardW < 18 {
		cardW = 18
	}
	innerW := cardW - 4
	if innerW < 8 {
		innerW = 8
	}

	isASCII := lipgloss.ColorProfile() == termenv.Ascii
	cardBorder := lipgloss.NormalBorder()
	if isASCII {
		cardBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	valSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	valid := make([]float64, 0, len(values))
	for _, raw := range values {
		if v := sanitizeFloat(raw); !math.IsNaN(v) {
			valid = append(valid, v)
		}
	}

	deltaLabel := "Δ"
	if isASCII {
		deltaLabel = "Delta"
	}

	var body string
	if len(valid) == 0 {
		if len(values) == 0 {
			dash := "—"
			if isASCII {
				dash = "-"
			}
			line1 := titleSt.Render(safeTruncateRunes(title, innerW))
			line2 := mutedSt.Render("Current: " + dash)
			line3 := mutedSt.Render(safeTruncateRunes("Collecting samples...", innerW))
			body = strings.Join([]string{line1, line2, line3}, "\n")
		} else {
			titleBudget := innerW - 3
			if titleBudget < 6 {
				titleBudget = 6
			}
			line1 := JoinLeftRight(
				titleSt.Render(safeTruncateRunes(title, titleBudget)),
				mutedSt.Render("-"),
				innerW,
			)
			line2 := mutedSt.Render(fmt.Sprintf("Min -  Max -  %s N/A", deltaLabel))
			line3 := RenderSparkline(nil, innerW)
			body = strings.Join([]string{line1, line2, line3}, "\n")
		}
	} else {
		cur := valid[len(valid)-1]
		minV, maxV := cur, cur
		for _, v := range valid {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		delta := math.NaN()
		if len(valid) >= 2 {
			delta = cur - valid[len(valid)-2]
		}

		curStr := formatMetricValue(cur, unit)
		titleBudget := innerW - lipgloss.Width(curStr) - 2
		if titleBudget < 6 {
			titleBudget = 6
		}
		line1 := JoinLeftRight(
			titleSt.Render(safeTruncateRunes(title, titleBudget)),
			valSt.Render(curStr),
			innerW,
		)

		deltaStr := formatMetricDelta(delta, unit)
		deltaSt := mutedSt
		if !math.IsNaN(delta) {
			if delta > 1e-9 {
				deltaSt = lipgloss.NewStyle().Foreground(AppTheme.Success)
			} else if delta < -1e-9 {
				deltaSt = lipgloss.NewStyle().Foreground(AppTheme.Warning)
			}
		}

		statsText := mutedSt.Render(fmt.Sprintf("Min %s  Max %s  %s ",
			formatMetricValue(minV, unit),
			formatMetricValue(maxV, unit),
			deltaLabel,
		)) + deltaSt.Render(deltaStr)

		spark := RenderSparkline(valid, innerW)
		body = strings.Join([]string{line1, statsText, spark}, "\n")
	}

	return lipgloss.NewStyle().
		Border(cardBorder).
		BorderForeground(AppTheme.Border).
		Padding(0, 1).
		Width(cardW - 2).
		Render(body)
}

type rgbColor struct {
	r, g, b int
}

func lerpRGB(a, b rgbColor, t float64) string {
	if t < 0 {
		t = 0
	} else if t > 1 {
		t = 1
	}
	r := int(math.Round(float64(a.r) + float64(b.r-a.r)*t))
	g := int(math.Round(float64(a.g) + float64(b.g-a.g)*t))
	bl := int(math.Round(float64(a.b) + float64(b.b-a.b)*t))
	return fmt.Sprintf("#%02X%02X%02X", r, g, bl)
}

func donutGradientEndpoints(percent float64) (rgbColor, rgbColor) {
	warnPct, critPct := GetThresholds()
	switch {
	case percent >= critPct:
		return rgbColor{0xFB, 0x71, 0x85}, rgbColor{0xEF, 0x44, 0x44}
	case percent >= warnPct:
		return rgbColor{0xFB, 0xBF, 0x24}, rgbColor{0xF9, 0x73, 0x16}
	default:
		return rgbColor{0x38, 0xBD, 0xF8}, rgbColor{0x2D, 0xD4, 0xBF}
	}
}

func centerPadLine(s string, width int) string {
	w := lipgloss.Width(s)
	if width <= w {
		return s
	}
	left := (width - w) / 2
	return strings.Repeat(" ", left) + s
}

// RenderDonutChart renders a 2x4 Braille subpixel ring chart with 24-bit TrueColor
// RGB gradient and centered primary/secondary labels. Falls back gracefully to a
// horizontal progress bar when ascii is true or width < 22.
func RenderDonutChart(title string, percent float64, centerPrimary string, centerSecondary string, width int, ascii bool) string {
	pct := sanitizeFloat(percent)
	if math.IsNaN(pct) {
		pct = 0
		if strings.TrimSpace(centerPrimary) == "" {
			centerPrimary = "N/A"
		}
	} else {
		if pct < 0 {
			pct = 0
		} else if pct > 100 {
			pct = 100
		}
	}

	isASCII := ascii || lipgloss.ColorProfile() == termenv.Ascii
	cStart, cEnd := donutGradientEndpoints(pct)
	startHex := fmt.Sprintf("#%02X%02X%02X", cStart.r, cStart.g, cStart.b)
	const freeHex = "#334155"

	titleSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	primarySt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	usedDotSt := lipgloss.NewStyle().Foreground(lipgloss.Color(startHex))
	freeDotSt := lipgloss.NewStyle().Foreground(lipgloss.Color(freeHex))

	if isASCII || width < 22 {
		safeW := width
		if safeW < 12 {
			safeW = 12
		}
		barInnerW := safeW - 2
		if barInnerW < 6 {
			barInnerW = 6
		}
		filled := int(math.Round((pct / 100.0) * float64(barInnerW)))
		if filled > barInnerW {
			filled = barInnerW
		}
		if filled < 0 {
			filled = 0
		}
		empty := barInnerW - filled

		fillCh, emptyCh := "█", "░"
		usedSym, freeSym := "●", "●"
		if isASCII {
			fillCh, emptyCh = "#", "-"
			usedSym, freeSym = "*", "."
		}
		bar := "[" +
			usedDotSt.Render(strings.Repeat(fillCh, filled)) +
			freeDotSt.Render(strings.Repeat(emptyCh, empty)) +
			"]"

		valLine := primarySt.Render(safeTruncateRunes(centerPrimary, safeW))
		if centerSecondary != "" {
			valLine += " " + mutedSt.Render(safeTruncateRunes(centerSecondary, safeW))
		}
		legend := usedDotSt.Render(usedSym) + " " + mutedSt.Render("Used") + "  " +
			freeDotSt.Render(freeSym) + " " + mutedSt.Render("Free")

		return strings.Join([]string{
			titleSt.Render(safeTruncateRunes(title, safeW)),
			"",
			bar,
			valLine,
			legend,
		}, "\n")
	}

	cols := 20
	rows := 8
	if width >= 26 {
		cols = 24
		rows = 9
	}

	pxW := cols * 2
	pxH := rows * 4
	cx := float64(pxW-1) / 2.0
	cy := float64(pxH-1) / 2.0
	rOuter := math.Min(cx, cy) - 0.5
	rInner := rOuter * 0.72

	brailleBits := [4][2]rune{
		{0x01, 0x08},
		{0x02, 0x10},
		{0x04, 0x20},
		{0x40, 0x80},
	}

	filledFrac := pct / 100.0
	primaryRow := rows/2 - 1
	secondaryRow := rows / 2

	// Compute Braille cells and track hollow interior span on text rows.
	type cellData struct {
		mask        rune
		filledCount int
		avgFrac     float64
	}
	grid := make([][]cellData, rows)
	for r := 0; r < rows; r++ {
		grid[r] = make([]cellData, cols)
		for c := 0; c < cols; c++ {
			var mask rune
			var fCount int
			var fracSum float64
			for dy := 0; dy < 4; dy++ {
				for dx := 0; dx < 2; dx++ {
					px := float64(c*2 + dx)
					py := float64(r*4 + dy)
					dist := math.Hypot(px-cx, py-cy)
					if dist >= rInner && dist <= rOuter {
						mask |= brailleBits[dy][dx]
						ang := math.Atan2(px-cx, -(py - cy))
						if ang < 0 {
							ang += 2 * math.Pi
						}
						frac := ang / (2 * math.Pi)
						if pct >= 100.0 || (pct > 0 && frac <= filledFrac) {
							fCount++
							fracSum += frac
						}
					}
				}
			}
			avgF := 0.0
			if fCount > 0 {
				avgF = fracSum / float64(fCount)
			}
			grid[r][c] = cellData{mask: mask, filledCount: fCount, avgFrac: avgF}
		}
	}

	renderCell := func(cd cellData) string {
		if cd.mask == 0 {
			return " "
		}
		ch := string(rune(0x2800) | cd.mask)
		if cd.filledCount > 0 {
			denom := filledFrac
			if denom < 0.01 {
				denom = 0.01
			}
			t := cd.avgFrac / denom
			hex := lerpRGB(cStart, cEnd, t)
			return lipgloss.NewStyle().Foreground(lipgloss.Color(hex)).Render(ch)
		}
		return lipgloss.NewStyle().Foreground(lipgloss.Color(freeHex)).Render(ch)
	}

	overlayTextOnRow := func(r int, text string, st lipgloss.Style) string {
		// Find interior hollow span between left arc and right arc.
		mid := cols / 2
		leftArcEnd := 0
		for c := mid; c >= 0; c-- {
			if grid[r][c].mask != 0 {
				leftArcEnd = c + 1
				break
			}
		}
		rightArcStart := cols
		for c := mid; c < cols; c++ {
			if grid[r][c].mask != 0 {
				rightArcStart = c
				break
			}
		}
		span := rightArcStart - leftArcEnd
		if span < 2 {
			var sb strings.Builder
			for c := 0; c < cols; c++ {
				sb.WriteString(renderCell(grid[r][c]))
			}
			return sb.String()
		}
		lbl := safeTruncateRunes(text, span)
		lblW := lipgloss.Width(lbl)
		padLeft := (span - lblW) / 2
		padRight := span - lblW - padLeft

		var sb strings.Builder
		for c := 0; c < leftArcEnd; c++ {
			sb.WriteString(renderCell(grid[r][c]))
		}
		if padLeft > 0 {
			sb.WriteString(strings.Repeat(" ", padLeft))
		}
		sb.WriteString(st.Render(lbl))
		if padRight > 0 {
			sb.WriteString(strings.Repeat(" ", padRight))
		}
		for c := rightArcStart; c < cols; c++ {
			sb.WriteString(renderCell(grid[r][c]))
		}
		return sb.String()
	}

	lines := make([]string, 0, rows+3)
	lines = append(lines, centerPadLine(titleSt.Render(safeTruncateRunes(title, width)), width))

	for r := 0; r < rows; r++ {
		var rowStr string
		if r == primaryRow && centerPrimary != "" {
			rowStr = overlayTextOnRow(r, centerPrimary, primarySt)
		} else if r == secondaryRow && centerSecondary != "" {
			rowStr = overlayTextOnRow(r, centerSecondary, mutedSt)
		} else {
			var sb strings.Builder
			for c := 0; c < cols; c++ {
				sb.WriteString(renderCell(grid[r][c]))
			}
			rowStr = sb.String()
		}
		lines = append(lines, centerPadLine(rowStr, width))
	}

	legend := usedDotSt.Render("●") + " " + mutedSt.Render("Used") + "   " +
		freeDotSt.Render("●") + " " + mutedSt.Render("Free")
	lines = append(lines, centerPadLine(legend, width))

	return strings.Join(lines, "\n")
}

// FormatProtocolBadge renders an Artemis web-console styled TrueColor badge for a protocol name.
func FormatProtocolBadge(proto string) string {
	clean := strings.TrimSpace(proto)
	if clean == "" {
		return ""
	}
	upper := strings.ToUpper(clean)
	var bg lipgloss.Color
	switch upper {
	case "ARTEMIS":
		bg = lipgloss.Color("#2563EB")
	case "AMQP":
		bg = lipgloss.Color("#0891B2")
	case "MQTT":
		bg = lipgloss.Color("#059669")
	case "STOMP":
		bg = lipgloss.Color("#0D9488")
	case "HORNETQ":
		bg = lipgloss.Color("#D97706")
	default:
		bg = lipgloss.Color("#475569")
	}
	return lipgloss.NewStyle().
		Bold(true).
		Foreground(lipgloss.Color("#FFFFFF")).
		Background(bg).
		Padding(0, 1).
		Render(upper)
}

// detailTableIndent aligns detail sub-table divider lines with section headers
// ("   [ Active ... ]") at col 4, while cell left-padding (1 space) aligns table
// header/cell text with "[ Name ]" under "[ Queue Statistics ]" at col 5.
const detailTableIndent = 4

// RenderIndentedTableBand renders a table with top/bottom header divider bands
// indented by indent spaces and returns the rendered string and effective band width.
func RenderIndentedTableBand(rawTbl string, contentW, indent int) (string, int) {
	tableW := contentW - indent
	if tableW < 20 {
		tableW = 20
	}
	band := RenderTableBand(rawTbl, tableW)
	if indent <= 0 {
		return band, tableW
	}
	pad := strings.Repeat(" ", indent)
	lines := strings.Split(band, "\n")
	for i, ln := range lines {
		lines[i] = pad + ln
	}
	return strings.Join(lines, "\n"), tableW
}

func detailTableMaxWidth(termWidth int) int {
	if termWidth <= 0 {
		return 0
	}
	maxW := termWidth - 4 - detailTableIndent
	if maxW < 40 {
		maxW = 40
	}
	return maxW
}

type detailColSpec struct {
	title    string
	minW     int
	defaultW int
	maxW     int
	flex     bool
}

// fitColumnsToContent sizes each column tightly to max(header, row values) + 1
// (avoiding excess empty gaps while preventing truncation), then proportionally
// shrinks flex columns only when total rendered width exceeds maxTotalW.
func fitColumnsToContent(specs []detailColSpec, rows []table.Row, maxTotalW int) []table.Column {
	widths := make([]int, len(specs))
	for i, s := range specs {
		w := s.defaultW
		if len(rows) > 0 {
			w = runewidth.StringWidth(s.title)
			for _, r := range rows {
				if i < len(r) {
					if cw := runewidth.StringWidth(r[i]); cw > w {
						w = cw
					}
				}
			}
			w++ // 1 char breathing room (+2 cell padding = 3 spaces visual separation)
		}
		if w < s.minW {
			w = s.minW
		}
		if w > s.maxW {
			w = s.maxW
		}
		widths[i] = w
	}

	if maxTotalW > 0 {
		total := 0
		for _, w := range widths {
			total += w + 2 // Padding(0, 1)
		}
		for total > maxTotalW {
			idx := -1
			for i, s := range specs {
				if s.flex && widths[i] > s.minW && (idx == -1 || widths[i] > widths[idx]) {
					idx = i
				}
			}
			if idx == -1 {
				for i, s := range specs {
					if widths[i] > s.minW && (idx == -1 || widths[i] > widths[idx]) {
						idx = i
					}
				}
			}
			if idx == -1 {
				break
			}
			widths[idx]--
			total--
		}
	}

	cols := make([]table.Column, len(specs))
	for i, s := range specs {
		cols[i] = table.Column{Title: s.title, Width: widths[i]}
	}
	return cols
}

func fitDetailProducerColumns(rows []table.Row, maxTotalW int) []table.Column {
	return fitColumnsToContent([]detailColSpec{
		{title: "Producer ID", minW: 18, defaultW: 46, maxW: 56, flex: true},
		{title: "Client ID", minW: 16, defaultW: 40, maxW: 52, flex: true},
		{title: "Remote Address", minW: 14, defaultW: 22, maxW: 22, flex: false},
		{title: "Sent", minW: 6, defaultW: 10, maxW: 12, flex: false},
		{title: "User", minW: 6, defaultW: 10, maxW: 16, flex: false},
	}, rows, maxTotalW)
}

func fitDetailConsumerColumns(rows []table.Row, maxTotalW int) []table.Column {
	return fitColumnsToContent([]detailColSpec{
		{title: "PID", minW: 6, defaultW: 10, maxW: 12, flex: false},
		{title: "Remote Address", minW: 14, defaultW: 22, maxW: 22, flex: false},
		{title: "Client ID", minW: 18, defaultW: 44, maxW: 52, flex: true},
		{title: "Dequeues", minW: 8, defaultW: 10, maxW: 14, flex: false},
		{title: "Uptime", minW: 8, defaultW: 12, maxW: 16, flex: false},
	}, rows, maxTotalW)
}

func fitDetailSubscriberColumns(rows []table.Row, maxTotalW int) []table.Column {
	return fitColumnsToContent([]detailColSpec{
		{title: "Consumer ID", minW: 16, defaultW: 36, maxW: 52, flex: true},
		{title: "Client ID", minW: 16, defaultW: 30, maxW: 48, flex: true},
		{title: "Remote Address", minW: 14, defaultW: 22, maxW: 22, flex: false},
		{title: "Enqueued", minW: 8, defaultW: 10, maxW: 14, flex: false},
		{title: "Dequeued", minW: 8, defaultW: 10, maxW: 14, flex: false},
		{title: "Filter", minW: 8, defaultW: 14, maxW: 24, flex: true},
	}, rows, maxTotalW)
}

func toggleDetailTab(tab *int, primary, secondary *table.Model, hasSecondary bool) {
	if *tab == 0 && hasSecondary {
		*tab = 1
		primary.Blur()
		secondary.Focus()
		return
	}
	*tab = 0
	primary.Focus()
	secondary.Blur()
}

func syncDetailTabWithSecondary(tab *int, primary, secondary *table.Model, hasSecondary bool) {
	if !hasSecondary && *tab != 0 {
		*tab = 0
		primary.Focus()
		secondary.Blur()
	}
}
