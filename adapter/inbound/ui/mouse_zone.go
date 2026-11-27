package ui

import (
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
)

const doubleClickWindow = 400 * time.Millisecond

// MouseZone represents a clickable rectangular region in 0-based terminal coordinates.
// X1, Y1 are inclusive; X2, Y2 are exclusive.
type MouseZone struct {
	ID string
	X1 int
	Y1 int
	X2 int
	Y2 int
}

// MouseZoneMap stores clickable UI regions collected during View() rendering.
type MouseZoneMap struct {
	zones []MouseZone
}

// Reset clears all recorded zones for the next frame.
func (m *MouseZoneMap) Reset() {
	m.zones = m.zones[:0]
}

// Add registers a rectangular hit zone starting at (x, y) with the given width and height.
func (m *MouseZoneMap) Add(id string, x, y, width, height int) {
	if id == "" || width <= 0 || height <= 0 {
		return
	}
	m.zones = append(m.zones, MouseZone{
		ID: id,
		X1: x,
		Y1: y,
		X2: x + width,
		Y2: y + height,
	})
}

// Hit returns the ID of the topmost (most recently added) zone containing (x, y).
func (m *MouseZoneMap) Hit(x, y int) (string, bool) {
	for i := len(m.zones) - 1; i >= 0; i-- {
		z := m.zones[i]
		if x >= z.X1 && x < z.X2 && y >= z.Y1 && y < z.Y2 {
			return z.ID, true
		}
	}
	return "", false
}

// Find returns the first recorded zone matching id.
func (m *MouseZoneMap) Find(id string) (MouseZone, bool) {
	for _, z := range m.zones {
		if z.ID == id {
			return z, true
		}
	}
	return MouseZone{}, false
}

// Zones returns a copy of all currently registered zones.
func (m *MouseZoneMap) Zones() []MouseZone {
	if len(m.zones) == 0 {
		return nil
	}
	out := make([]MouseZone, len(m.zones))
	copy(out, m.zones)
	return out
}

// clickTracker detects double-clicks on the same target and row within doubleClickWindow.
type clickTracker struct {
	target string
	row    int
	at     time.Time
}

// Record registers a left click on (target, row) at now and returns true if it is a double-click.
func (c *clickTracker) Record(target string, row int, now time.Time) bool {
	if c.target == target && c.row == row && !c.at.IsZero() && now.Sub(c.at) <= doubleClickWindow {
		c.Reset()
		return true
	}
	c.target = target
	c.row = row
	c.at = now
	return false
}

// Reset clears the last recorded click.
func (c *clickTracker) Reset() {
	c.target = ""
	c.row = -1
	c.at = time.Time{}
}

// tableRegion tracks the rendered screen area of a bubbles/table's visible data rows.
// Y1 is the Y coordinate of the first visible data row (below header and any divider lines).
type tableRegion struct {
	ID string
	X1 int
	Y1 int
	X2 int
	Y2 int
}

// Contains reports whether (x, y) lies inside the table's visible data-row area.
func (r tableRegion) Contains(x, y int) bool {
	return x >= r.X1 && x < r.X2 && y >= r.Y1 && y < r.Y2
}

// countLines returns the number of terminal lines occupied by s.
func countLines(s string) int {
	if s == "" {
		return 0
	}
	return strings.Count(s, "\n") + 1
}

// stripANSICSI removes ANSI CSI escape sequences from s without external dependencies.
func stripANSICSI(s string) string {
	if !strings.ContainsRune(s, '\x1b') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\x1b' && i+1 < len(s) && s[i+1] == '[' {
			i += 2
			for i < len(s) && (s[i] < 0x40 || s[i] > 0x7E) {
				i++
			}
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// rowLineMatchScore scores how well a rendered plain-text table line matches a bubbles/table Row.
func rowLineMatchScore(plainLine string, row table.Row) int {
	trimmed := strings.TrimSpace(plainLine)
	if trimmed == "" {
		return 0
	}
	score := 0
	searchFrom := 0
	for _, cell := range row {
		c := strings.TrimSpace(cell)
		if c == "" {
			continue
		}
		// Match full cell or truncated prefix (bubbles/table truncates long cells with "…").
		if idx := strings.Index(plainLine[searchFrom:], c); idx >= 0 {
			score += 4 + len(c)
			searchFrom += idx + len(c)
			continue
		}
		// Try prefix match for truncated cells (at least first 3 runes or full rune len).
		runes := []rune(c)
		prefixLen := len(runes)
		if prefixLen > 6 {
			prefixLen = 6
		}
		if prefixLen >= 2 {
			prefix := string(runes[:prefixLen])
			if idx := strings.Index(plainLine[searchFrom:], prefix); idx >= 0 {
				score += 2 + prefixLen
				searchFrom += idx + len(prefix)
			}
		}
	}
	return score
}

// resolveTableTopRow determines the 0-based index in tbl.Rows() corresponding to bodyLines[0],
// compensating for bubbles/table's internal viewport scroll offset.
func resolveTableTopRow(tbl table.Model, bodyLines []string) int {
	rows := tbl.Rows()
	visibleCount := len(bodyLines)
	if len(rows) == 0 || visibleCount == 0 {
		return 0
	}

	plainLines := make([]string, visibleCount)
	for i, l := range bodyLines {
		plainLines[i] = stripANSICSI(l)
	}

	cursor := tbl.Cursor()
	if cursor < 0 {
		cursor = 0
	}
	if cursor >= len(rows) {
		cursor = len(rows) - 1
	}

	// Candidate topRow values where cursor is visible in [topRow, topRow+visibleCount-1].
	minTop := cursor - visibleCount + 1
	if minTop < 0 {
		minTop = 0
	}
	maxTop := cursor
	if maxTop >= len(rows) {
		maxTop = len(rows) - 1
	}

	evalRange := func(lo, hi int) (bestTop, bestScore int) {
		bestTop = lo
		bestScore = -1 << 30
		for top := lo; top <= hi; top++ {
			score := 0
			for i := 0; i < visibleCount; i++ {
				rowIdx := top + i
				if rowIdx < len(rows) {
					if strings.TrimSpace(plainLines[i]) == "" {
						score -= 10
					} else {
						score += rowLineMatchScore(plainLines[i], rows[rowIdx])
					}
				} else if strings.TrimSpace(plainLines[i]) != "" {
					// Extra non-empty line beyond len(rows) means top is too large.
					score -= 20
				}
			}
			// Prefer top == 0 on ties when cursor fits on the first page.
			if score > bestScore || (score == bestScore && top == 0 && cursor < visibleCount) {
				bestScore = score
				bestTop = top
			}
		}
		return bestTop, bestScore
	}

	bestTop, bestScore := evalRange(minTop, maxTop)
	if bestScore <= 0 && (minTop > 0 || maxTop < len(rows)-1) {
		altTop, altScore := evalRange(0, len(rows)-1)
		if altScore > bestScore {
			bestTop = altTop
		}
	}
	return bestTop
}

// resolveTableClickedRow maps a 0-based visible data-row offset (relY) inside tbl.View()
// to the underlying row index in tbl.Rows(), compensating for bubbles/table's internal
// viewport scroll offset.
func resolveTableClickedRow(tbl table.Model, relY int) (int, bool) {
	rows := tbl.Rows()
	if len(rows) == 0 || relY < 0 {
		return 0, false
	}

	view := tbl.View()
	lines := strings.Split(view, "\n")
	if len(lines) <= 1 {
		return 0, false
	}
	bodyLines := lines[1:]
	if relY >= len(bodyLines) {
		return 0, false
	}
	if strings.TrimSpace(stripANSICSI(bodyLines[relY])) == "" {
		return 0, false
	}

	bestTop := resolveTableTopRow(tbl, bodyLines)
	clickedRow := bestTop + relY
	if clickedRow < 0 || clickedRow >= len(rows) {
		return 0, false
	}
	return clickedRow, true
}
