package ui

import (
	"strconv"
	"strings"

	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/lipgloss"
	"github.com/mattn/go-runewidth"
	"github.com/muesli/termenv"
)

// Semantic palette extensions complementing AppTheme for table cell highlights.
const (
	colorDLQRose      = lipgloss.Color("#fb7185")
	colorMulticast    = lipgloss.Color("#2dd4bf")
	colorBarEmpty     = lipgloss.Color("#475569")
	colorProtoAMQP    = lipgloss.Color("#38bdf8")
	colorProtoMQTT    = lipgloss.Color("#34d399")
	colorProtoSTOMP   = lipgloss.Color("#22d3ee")
	colorProtoHornetQ = lipgloss.Color("#fbbf24")
	colorProtoCore    = lipgloss.Color("#60a5fa")
)

// TableCellStyler returns the foreground color and bold flag for a single table cell.
// When ok is false, the cell is rendered with default terminal foreground styling.
type TableCellStyler func(row table.Row, colIdx int, val string) (fg lipgloss.Color, bold bool, ok bool)

// TableCellRenderer optionally renders a cell with multi-segment ANSI styling.
// The returned string must fit within width terminal columns (excluding cell padding).
type TableCellRenderer func(row table.Row, colIdx int, val string, width int) (rendered string, ok bool)

// RenderStyledTable renders a bubbles/table view with semantic foreground colors on
// non-selected rows while preserving the header row and the selected cursor row verbatim.
// Under the ASCII color profile, t.View() is returned untouched.
func RenderStyledTable(t table.Model, styler TableCellStyler) string {
	return RenderStyledTableWithRichCells(t, styler, nil)
}

// RenderStyledTableWithRichCells renders a bubbles/table view using rich per-cell
// renderers when available and falling back to styler for standard single-color cells.
func RenderStyledTableWithRichCells(t table.Model, styler TableCellStyler, rich TableCellRenderer) string {
	raw := t.View()
	if lipgloss.ColorProfile() == termenv.Ascii {
		return raw
	}
	if styler == nil && rich == nil {
		return raw
	}
	rows := t.Rows()
	cols := t.Columns()
	if len(rows) == 0 || len(cols) == 0 {
		return raw
	}

	lines := strings.Split(raw, "\n")
	if len(lines) <= 1 {
		return raw
	}

	bodyLines := lines[1:]
	topRow := resolveTableTopRow(t, bodyLines)
	cursor := t.Cursor()

	out := make([]string, len(lines))
	out[0] = lines[0]

	for i, line := range bodyLines {
		rowIdx := topRow + i
		if rowIdx < 0 || rowIdx >= len(rows) || rowIdx == cursor {
			out[i+1] = line
			continue
		}
		if strings.TrimSpace(stripANSICSI(line)) == "" {
			out[i+1] = line
			continue
		}
		out[i+1] = renderStyledTableRow(rows[rowIdx], cols, styler, rich)
	}

	return strings.Join(out, "\n")
}

func renderStyledTableRow(row table.Row, cols []table.Column, styler TableCellStyler, rich TableCellRenderer) string {
	var b strings.Builder
	for i, col := range cols {
		if col.Width <= 0 {
			continue
		}
		val := ""
		if i < len(row) {
			val = row[i]
		}
		if rich != nil {
			if rendered, ok := rich(row, i, val, col.Width); ok {
				b.WriteByte(' ')
				b.WriteString(rendered)
				b.WriteByte(' ')
				continue
			}
		}

		truncated := runewidth.Truncate(val, col.Width, "…")
		padded := padRightDisplayWidth(truncated, col.Width)

		var cell string
		if styler != nil {
			if fg, bold, ok := styler(row, i, val); ok {
				st := lipgloss.NewStyle().Foreground(fg)
				if bold {
					st = st.Bold(true)
				}
				cell = st.Render(padded)
			} else {
				cell = padded
			}
		} else {
			cell = padded
		}

		b.WriteByte(' ')
		b.WriteString(cell)
		b.WriteByte(' ')
	}
	return b.String()
}

func padRightDisplayWidth(s string, width int) string {
	w := runewidth.StringWidth(s)
	if w >= width {
		return s
	}
	return s + strings.Repeat(" ", width-w)
}

func parseTableInt(s string) (int64, bool) {
	cleaned := strings.ReplaceAll(strings.TrimSpace(s), ",", "")
	if cleaned == "" || cleaned == "-" {
		return 0, false
	}
	v, err := strconv.ParseInt(cleaned, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func parseTablePercent(s string) (float64, bool) {
	cleaned := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), "%"))
	if cleaned == "" || cleaned == "-" {
		return 0, false
	}
	v, err := strconv.ParseFloat(cleaned, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func styleQueueName(val string) (lipgloss.Color, bool, bool) {
	upper := strings.ToUpper(val)
	if strings.Contains(upper, "[PAGING]") {
		return AppTheme.Error, false, true
	}
	if strings.Contains(upper, "[PAUSED]") {
		return AppTheme.Warning, false, true
	}
	if strings.Contains(upper, "DLQ") || strings.Contains(upper, "EXPIRYQUEUE") {
		return colorDLQRose, false, true
	}
	return AppTheme.Info, false, true
}

// styleArtemisQueueCell styles the 9-column Artemis queues table:
// 0:Name, 1:Address, 2:Routing Type, 3:Filter, 4:Durable, 5:Max Consumers,
// 6:Purge On No Consumers, 7:Consumer Count, 8:Message Count.
func styleArtemisQueueCell(row table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		return styleQueueName(val)
	case 1, 3, 4, 5, 6:
		return AppTheme.MutedText, false, true
	case 2:
		upper := strings.ToUpper(strings.TrimSpace(val))
		if strings.Contains(upper, "MULTICAST") {
			return colorMulticast, false, true
		}
		if strings.Contains(upper, "ANYCAST") {
			return AppTheme.Secondary, false, true
		}
		return AppTheme.MutedText, false, true
	case 7: // Consumer Count
		cons, ok := parseTableInt(val)
		if !ok {
			return AppTheme.MutedText, false, true
		}
		if cons > 0 {
			return AppTheme.Success, false, true
		}
		if len(row) > 8 {
			if pending, pOk := parseTableInt(row[8]); pOk && pending > 0 {
				return AppTheme.Error, true, true
			}
		}
		return AppTheme.MutedText, false, true
	case 8: // Message Count (Pending)
		pending, ok := parseTableInt(val)
		if ok && pending > 0 {
			return AppTheme.ActiveItem, true, true
		}
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleClassicQueueCell styles the ActiveMQ Classic queues table:
// 0:Name, 1:Pending, 2:Consumers, 3:Enqueued, 4:Dequeued, [5:Memory, 6:Disk].
func styleClassicQueueCell(row table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		return styleQueueName(val)
	case 1: // Pending
		pending, ok := parseTableInt(val)
		if ok && pending > 0 {
			return AppTheme.ActiveItem, true, true
		}
		return AppTheme.MutedText, false, true
	case 2: // Consumers
		cons, ok := parseTableInt(val)
		if !ok {
			return AppTheme.MutedText, false, true
		}
		if cons > 0 {
			return AppTheme.Success, false, true
		}
		if len(row) > 1 {
			if pending, pOk := parseTableInt(row[1]); pOk && pending > 0 {
				return AppTheme.Error, true, true
			}
		}
		return AppTheme.MutedText, false, true
	case 3, 4: // Enqueued / Dequeued
		v, ok := parseTableInt(val)
		if !ok || v == 0 {
			return AppTheme.MutedText, false, true
		}
		return "", false, false
	case 5: // Memory fallback (when rich renderer is not used)
		if strings.TrimSpace(val) == "-" {
			return AppTheme.MutedText, false, true
		}
		pct := extractMemoryBarPercent(val)
		warnPct, critPct := GetThresholds()
		switch {
		case pct >= critPct:
			return AppTheme.Error, true, true
		case pct >= warnPct:
			return AppTheme.Warning, false, true
		default:
			return AppTheme.Info, false, true
		}
	case 6: // Disk fallback (when rich renderer is not used)
		if strings.TrimSpace(val) == "-" {
			return AppTheme.MutedText, false, true
		}
		upper := strings.ToUpper(val)
		if strings.Contains(upper, "GB") || strings.Contains(upper, "TB") {
			return AppTheme.Warning, false, true
		}
		return AppTheme.Info, false, true
	default:
		return "", false, false
	}
}

// renderClassicQueueRichCell renders segment-colored Memory bars (col 5) and Disk cells (col 6)
// for the ActiveMQ Classic queues table when viewStats is enabled.
func renderClassicQueueRichCell(_ table.Row, colIdx int, val string, width int) (string, bool) {
	switch colIdx {
	case 5:
		return renderClassicMemoryCell(val, width)
	case 6:
		return renderClassicDiskCell(val, width)
	default:
		return "", false
	}
}

func extractMemoryBarPercent(val string) float64 {
	closeIdx := strings.IndexByte(val, ']')
	if closeIdx < 0 || closeIdx+1 >= len(val) {
		return 0
	}
	rest := val[closeIdx+1:]
	pctIdx := strings.IndexByte(rest, '%')
	if pctIdx < 0 {
		return 0
	}
	pct, ok := parseTablePercent(rest[:pctIdx])
	if !ok {
		return 0
	}
	return pct
}

func renderClassicMemoryCell(val string, width int) (string, bool) {
	truncated := runewidth.Truncate(val, width, "…")
	padLen := width - runewidth.StringWidth(truncated)
	if padLen < 0 {
		padLen = 0
	}
	trailingPad := strings.Repeat(" ", padLen)

	if strings.TrimSpace(truncated) == "-" {
		return lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(truncated + trailingPad), true
	}

	openIdx := strings.IndexByte(truncated, '[')
	closeIdx := strings.IndexByte(truncated, ']')
	if openIdx < 0 || closeIdx <= openIdx {
		return "", false
	}

	pct := extractMemoryBarPercent(val)
	warnPct, critPct := GetThresholds()
	var fillColor, pctColor lipgloss.Color
	pctBold := false
	switch {
	case pct >= critPct:
		fillColor = AppTheme.Error
		pctColor = AppTheme.Error
		pctBold = true
	case pct >= warnPct:
		fillColor = AppTheme.Warning
		pctColor = AppTheme.Warning
	default:
		fillColor = AppTheme.Info
		pctColor = AppTheme.Info
	}

	bracketSt := lipgloss.NewStyle().Foreground(AppTheme.Border)
	fillSt := lipgloss.NewStyle().Foreground(fillColor)
	emptySt := lipgloss.NewStyle().Foreground(colorBarEmpty)
	pctSt := lipgloss.NewStyle().Foreground(pctColor)
	if pctBold {
		pctSt = pctSt.Bold(true)
	}

	var b strings.Builder
	if openIdx > 0 {
		b.WriteString(truncated[:openIdx])
	}
	b.WriteString(bracketSt.Render("["))

	barContent := truncated[openIdx+1 : closeIdx]
	var fillRunes, emptyRunes strings.Builder
	flushFill := func() {
		if fillRunes.Len() > 0 {
			b.WriteString(fillSt.Render(fillRunes.String()))
			fillRunes.Reset()
		}
	}
	flushEmpty := func() {
		if emptyRunes.Len() > 0 {
			b.WriteString(emptySt.Render(emptyRunes.String()))
			emptyRunes.Reset()
		}
	}
	for _, r := range barContent {
		if r == '█' || r == '#' {
			flushEmpty()
			fillRunes.WriteRune(r)
		} else {
			flushFill()
			emptyRunes.WriteRune(r)
		}
	}
	flushFill()
	flushEmpty()

	b.WriteString(bracketSt.Render("]"))
	if closeIdx+1 < len(truncated) {
		b.WriteString(pctSt.Render(truncated[closeIdx+1:]))
	}
	b.WriteString(trailingPad)
	return b.String(), true
}

func renderClassicDiskCell(val string, width int) (string, bool) {
	truncated := runewidth.Truncate(val, width, "…")
	padLen := width - runewidth.StringWidth(truncated)
	if padLen < 0 {
		padLen = 0
	}
	trailingPad := strings.Repeat(" ", padLen)

	if strings.TrimSpace(truncated) == "-" {
		return lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render(truncated + trailingPad), true
	}

	openIdx := strings.IndexByte(truncated, '[')
	closeIdx := strings.IndexByte(truncated, ']')
	if openIdx < 0 || closeIdx <= openIdx {
		return "", false
	}

	inner := truncated[openIdx+1 : closeIdx]
	upper := strings.ToUpper(val)
	valColor := AppTheme.Info
	if strings.Contains(upper, "GB") || strings.Contains(upper, "TB") {
		valColor = AppTheme.Warning
	}

	bracketSt := lipgloss.NewStyle().Foreground(AppTheme.Border)
	valSt := lipgloss.NewStyle().Foreground(valColor)

	var b strings.Builder
	if openIdx > 0 {
		b.WriteString(truncated[:openIdx])
	}
	b.WriteString(bracketSt.Render("["))
	b.WriteString(valSt.Render(inner))
	b.WriteString(bracketSt.Render("]"))
	if closeIdx+1 < len(truncated) {
		b.WriteString(truncated[closeIdx+1:])
	}
	b.WriteString(trailingPad)
	return b.String(), true
}

// styleTopicCell styles the 4-column Topics table (Artemis & Classic):
// 0:Name, 1:Consumers, 2:Enqueued, 3:Dequeued.
func styleTopicCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		return AppTheme.Info, false, true
	case 1:
		v, ok := parseTableInt(val)
		if ok && v > 0 {
			return AppTheme.Success, false, true
		}
		return AppTheme.MutedText, false, true
	case 2, 3:
		v, ok := parseTableInt(val)
		if !ok || v == 0 {
			return AppTheme.MutedText, false, true
		}
		return "", false, false
	default:
		return "", false, false
	}
}

// styleClassicTopicCell styles the ActiveMQ Classic topics table:
// 0:Name, 1:Consumers, 2:Enqueued, 3:Dequeued, [4:Memory, 5:Disk].
func styleClassicTopicCell(row table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 4: // Memory fallback (when rich renderer is not used)
		if strings.TrimSpace(val) == "-" {
			return AppTheme.MutedText, false, true
		}
		pct := extractMemoryBarPercent(val)
		warnPct, critPct := GetThresholds()
		switch {
		case pct >= critPct:
			return AppTheme.Error, true, true
		case pct >= warnPct:
			return AppTheme.Warning, false, true
		default:
			return AppTheme.Info, false, true
		}
	case 5: // Disk fallback (when rich renderer is not used)
		if strings.TrimSpace(val) == "-" {
			return AppTheme.MutedText, false, true
		}
		upper := strings.ToUpper(val)
		if strings.Contains(upper, "GB") || strings.Contains(upper, "TB") {
			return AppTheme.Warning, false, true
		}
		return AppTheme.Info, false, true
	default:
		return styleTopicCell(row, colIdx, val)
	}
}

// renderClassicTopicRichCell renders segment-colored Memory bars (col 4) and Disk cells (col 5)
// for the ActiveMQ Classic topics table when viewStats is enabled.
func renderClassicTopicRichCell(_ table.Row, colIdx int, val string, width int) (string, bool) {
	switch colIdx {
	case 4:
		return renderClassicMemoryCell(val, width)
	case 5:
		return renderClassicDiskCell(val, width)
	default:
		return "", false
	}
}

// styleArtemisAddressCell styles the 7-column Artemis Addresses table:
// 0:Address, 1:Routing Types, 2:Queue Count, 3:Message Count,
// 4:Address Memory Limit %, 5:Paging, 6:Address Size.
func styleArtemisAddressCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		upper := strings.ToUpper(val)
		if strings.Contains(upper, "[PAUSED]") {
			return AppTheme.Warning, false, true
		}
		if isInternalArtemisName(val) {
			return AppTheme.MutedText, false, true
		}
		return AppTheme.Info, false, true
	case 1:
		upper := strings.ToUpper(val)
		if strings.Contains(upper, "MULTICAST") {
			return colorMulticast, false, true
		}
		if strings.Contains(upper, "ANYCAST") {
			return AppTheme.Secondary, false, true
		}
		return AppTheme.MutedText, false, true
	case 2:
		v, ok := parseTableInt(val)
		if !ok || v == 0 {
			return AppTheme.MutedText, false, true
		}
		return "", false, false
	case 3:
		v, ok := parseTableInt(val)
		if ok && v > 0 {
			return AppTheme.ActiveItem, false, true
		}
		return AppTheme.MutedText, false, true
	case 4:
		pct, ok := parseTablePercent(val)
		if !ok {
			return AppTheme.MutedText, false, true
		}
		warnPct, critPct := GetThresholds()
		switch {
		case pct >= critPct:
			return AppTheme.Error, false, true
		case pct >= warnPct:
			return AppTheme.Warning, false, true
		default:
			return AppTheme.MutedText, false, true
		}
	case 5:
		if strings.EqualFold(strings.TrimSpace(val), "true") {
			return AppTheme.Error, true, true
		}
		return AppTheme.MutedText, false, true
	case 6:
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

func styleProtocolColor(val string) (lipgloss.Color, bool, bool) {
	upper := strings.ToUpper(strings.TrimSpace(val))
	switch {
	case strings.Contains(upper, "AMQP"):
		return colorProtoAMQP, false, true
	case strings.Contains(upper, "MQTT"):
		return colorProtoMQTT, false, true
	case strings.Contains(upper, "STOMP"):
		return colorProtoSTOMP, false, true
	case strings.Contains(upper, "HORNETQ"):
		return colorProtoHornetQ, false, true
	case strings.Contains(upper, "CORE") || strings.Contains(upper, "ARTEMIS"):
		return colorProtoCore, false, true
	default:
		return AppTheme.MutedText, false, true
	}
}

// styleArtemisConnectionCell styles the 6-column Artemis Connections table:
// 0:Connection ID, 1:Remote Address, 2:Creation Time, 3:Protocol, 4:Client ID, 5:Session Count.
// styleArtemisConnectionCell styles the 8-column Artemis Connections table:
// 0:Client ID, 1:Users, 2:Protocol, 3:Session Count, 4:Remote Address, 5:Local Address, 6:Session ID, 7:Creation Time.
func styleArtemisConnectionCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		return AppTheme.Info, false, true
	case 1, 4, 5, 6, 7:
		return AppTheme.MutedText, false, true
	case 2:
		return styleProtocolColor(val)
	case 3:
		v, ok := parseTableInt(val)
		if ok && v > 0 {
			return AppTheme.Success, false, true
		}
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleClassicConnectionCell styles the 4-column Classic Connections table:
// 0:Name, 1:Remote Address, 2:Active, 3:Slow.
func styleClassicConnectionCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		return AppTheme.Info, false, true
	case 1:
		return AppTheme.MutedText, false, true
	case 2:
		if strings.EqualFold(strings.TrimSpace(val), "true") {
			return AppTheme.Success, false, true
		}
		return AppTheme.MutedText, false, true
	case 3:
		if strings.EqualFold(strings.TrimSpace(val), "true") {
			return AppTheme.Error, false, true
		}
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleSessionCell styles the 6-column Artemis Sessions table:
// 0:Session ID, 1:Connection ID, 2:User, 3:Consumers, 4:Producers, 5:Creation Time.
func styleSessionCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		return AppTheme.Info, false, true
	case 1, 2, 5:
		return AppTheme.MutedText, false, true
	case 3, 4:
		v, ok := parseTableInt(val)
		if ok && v > 0 {
			return AppTheme.Success, false, true
		}
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleProducerCell styles the 6-column Artemis All-Producers table:
// 0:Producer ID, 1:Destination, 2:Remote Address, 3:Sent, 4:User, 5:Connection ID.
func styleProducerCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0, 1:
		return AppTheme.Info, false, true
	case 2, 4, 5:
		return AppTheme.MutedText, false, true
	case 3:
		v, ok := parseTableInt(val)
		if !ok || v == 0 {
			return AppTheme.MutedText, false, true
		}
		return "", false, false
	default:
		return "", false, false
	}
}

// styleConsumerCell styles the 6-column Artemis All-Consumers table:
// 0:Consumer ID, 1:Queue Name, 2:Session ID, 3:Creation Time, 4:Filter, 5:Remote Address.
func styleConsumerCell(_ table.Row, colIdx int, _ string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0, 1:
		return AppTheme.Info, false, true
	case 2, 3, 4, 5:
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleDetailConsumerCell styles the 5-column Queue Info Active Consumers table:
// 0:PID, 1:Remote Address, 2:Client ID, 3:Dequeues, 4:Uptime.
func styleDetailConsumerCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 2:
		return AppTheme.Info, false, true
	case 3:
		v, ok := parseTableInt(val)
		if ok && v > 0 {
			return AppTheme.Success, false, true
		}
		return AppTheme.MutedText, false, true
	case 0, 1, 4:
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleDetailProducerCell styles the 5-column Queue/Topic Detail Active Producers table:
// 0:Producer ID, 1:Client ID, 2:Remote Address, 3:Sent, 4:User.
func styleDetailProducerCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0, 1:
		return AppTheme.Info, false, true
	case 2, 4:
		return AppTheme.MutedText, false, true
	case 3:
		v, ok := parseTableInt(val)
		if ok && v > 0 {
			return AppTheme.Success, false, true
		}
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleDetailSubscriberCell styles the 6-column Topic Detail Active Subscribers table:
// 0:Consumer ID, 1:Client ID, 2:Remote Address, 3:Enqueued, 4:Dequeued, 5:Filter.
func styleDetailSubscriberCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0, 1:
		return AppTheme.Info, false, true
	case 2, 5:
		return AppTheme.MutedText, false, true
	case 3, 4:
		v, ok := parseTableInt(val)
		if !ok || v == 0 {
			return AppTheme.MutedText, false, true
		}
		return "", false, false
	default:
		return "", false, false
	}
}

// styleMessageCell styles the Messages table (Artemis & Classic):
// 0:SEQ, 1:Message ID, 2:Correlation ID, 3:Persistence, 4:Priority, 5:Redelivered, 6:Timestamp, 7:Action.
func styleMessageCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		if strings.Contains(val, "[*]") {
			return AppTheme.ActiveItem, true, true
		}
		return AppTheme.MutedText, false, true
	case 1:
		return AppTheme.Info, false, true
	case 5:
		if strings.EqualFold(strings.TrimSpace(val), "true") {
			return AppTheme.Warning, false, true
		}
		return AppTheme.MutedText, false, true
	case 6:
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleJMXOpCell styles the 4-column JMX Operations table:
// 0:Operation, 1:Parameters, 2:Return Type, 3:Description.
func styleJMXOpCell(_ table.Row, colIdx int, _ string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		return AppTheme.Info, false, true
	case 1, 2:
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleSysPropCell styles the 2-column System Properties table:
// 0:Key, 1:Value.
func styleSysPropCell(_ table.Row, colIdx int, _ string) (lipgloss.Color, bool, bool) {
	if colIdx == 0 {
		return AppTheme.Info, false, true
	}
	return "", false, false
}

// styleThreadCell styles the 6-column Runtime Threads table:
// 0:ID, 1:Name, 2:State, 3:Blocked, 4:Waited, 5:Lock.
func styleThreadCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0, 5:
		return AppTheme.MutedText, false, true
	case 1:
		return AppTheme.Info, false, true
	case 2:
		switch strings.ToUpper(strings.TrimSpace(val)) {
		case "RUNNABLE":
			return AppTheme.Success, false, true
		case "BLOCKED":
			return AppTheme.Error, true, true
		case "WAITING", "TIMED_WAITING":
			return AppTheme.Warning, false, true
		default:
			return AppTheme.MutedText, false, true
		}
	case 3:
		v, ok := parseTableInt(val)
		if ok && v > 0 {
			return AppTheme.Error, false, true
		}
		return AppTheme.MutedText, false, true
	case 4:
		v, ok := parseTableInt(val)
		if !ok || v == 0 {
			return AppTheme.MutedText, false, true
		}
		return "", false, false
	default:
		return "", false, false
	}
}

// styleTopologyResourceCell styles the 5-column Topology Resources table:
// 0:Kind, 1:Name, 2:State, 3:Address / Target, 4:Summary.
func styleTopologyResourceCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0:
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "clusterconnection":
			return AppTheme.Secondary, true, true
		case "bridge":
			return colorProtoAMQP, false, true
		case "divert":
			return colorMulticast, false, true
		case "broadcastgroup", "discoverygroup":
			return AppTheme.ActiveItem, false, true
		default:
			return AppTheme.Info, false, true
		}
	case 1:
		return AppTheme.Info, false, true
	case 2:
		upper := strings.ToUpper(strings.TrimSpace(val))
		if upper == "STARTED" || upper == "ACTIVE" || upper == "TRUE" {
			return AppTheme.Success, true, true
		}
		return AppTheme.Warning, false, true
	case 3, 4:
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleSessionDetailConsumerCell styles the 5-column Session Detail Consumers table:
// 0:Consumer ID, 1:Queue Name, 2:Filter, 3:Remote Address, 4:Creation Time.
func styleSessionDetailConsumerCell(_ table.Row, colIdx int, _ string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0, 1:
		return AppTheme.Info, false, true
	case 2, 3, 4:
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}

// styleSessionDetailProducerCell styles the 5-column Session Detail Producers table:
// 0:Producer ID, 1:Destination, 2:Remote Address, 3:Sent, 4:User.
func styleSessionDetailProducerCell(_ table.Row, colIdx int, val string) (lipgloss.Color, bool, bool) {
	switch colIdx {
	case 0, 1:
		return AppTheme.Info, false, true
	case 2, 4:
		return AppTheme.MutedText, false, true
	case 3:
		v, ok := parseTableInt(val)
		if ok && v > 0 {
			return AppTheme.Success, false, true
		}
		return AppTheme.MutedText, false, true
	default:
		return "", false, false
	}
}
