package ui

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/domain"
)

var ansiEscapeRe = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)

func stripANSI(s string) string {
	return ansiEscapeRe.ReplaceAllString(s, "")
}

func isDividerLine(line string) bool {
	trimmed := strings.TrimSpace(line)
	if len(trimmed) < 20 {
		return false
	}
	allDash := strings.Trim(trimmed, "-") == ""
	allBoxH := strings.Trim(trimmed, "─") == ""
	return allDash || allBoxH
}

func TestFormatShortcutBar(t *testing.T) {
	items := []ShortcutItem{
		{Key: "Enter", Label: "Browse"},
		{Key: "C", Label: "Create"},
		{Key: "D", Label: "Delete"},
		{Key: "q", Label: "Quit"},
	}

	t.Run("single line when width is sufficient", func(t *testing.T) {
		out := stripANSI(FormatShortcutBar(items, 120))
		if strings.Contains(out, "\n") {
			t.Errorf("expected single line for width 120, got:\n%s", out)
		}
		for _, want := range []string{"[Enter] Browse", "[C] Create", "[D] Delete", "[q] Quit"} {
			if !strings.Contains(out, want) {
				t.Errorf("expected shortcut bar to contain %q, got: %s", want, out)
			}
		}
	})

	t.Run("wraps cleanly onto multiple lines when width is narrow", func(t *testing.T) {
		out := stripANSI(FormatShortcutBar(items, 30))
		lines := strings.Split(out, "\n")
		if len(lines) < 2 {
			t.Fatalf("expected wrapped multi-line output for width 30, got %d line(s): %s", len(lines), out)
		}
		for _, want := range []string{"[Enter] Browse", "[C] Create", "[D] Delete", "[q] Quit"} {
			if !strings.Contains(out, want) {
				t.Errorf("wrapped shortcut bar missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("empty items returns empty string", func(t *testing.T) {
		if out := FormatShortcutBar(nil, 100); out != "" {
			t.Errorf("expected empty string, got %q", out)
		}
	})
}

func TestRenderDividerAndTableBand(t *testing.T) {
	div := stripANSI(RenderDivider(40, AppTheme.Primary))
	if !isDividerLine(div) {
		t.Errorf("expected valid divider line, got %q", div)
	}

	band := stripANSI(RenderTableBand("Name    Count\nDLQ     0", 40))
	lines := strings.Split(band, "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 lines (div, header, div, row), got %d:\n%s", len(lines), band)
	}
	if !isDividerLine(lines[0]) || !isDividerLine(lines[2]) {
		t.Errorf("expected full-width dividers on lines 0 and 2, got:\n%s", band)
	}
	if !strings.Contains(lines[1], "Name") || !strings.Contains(lines[3], "DLQ") {
		t.Errorf("expected table header and row preserved, got:\n%s", band)
	}
}

func TestRenderViewTabs(t *testing.T) {
	items := []ShortcutItem{
		{Key: "Esc", Label: "Queues"},
		{Key: "T", Label: "Topics"},
		{Key: "A", Label: "Addresses"},
	}
	out := stripANSI(RenderViewTabs("Views [Tab]:", items, 0, 120))
	if !strings.Contains(out, "Views [Tab]:") || !strings.Contains(out, "Queues") || !strings.Contains(out, "[T] Topics") || !strings.Contains(out, "[A] Addresses") {
		t.Errorf("unexpected view tabs output: %s", out)
	}
	if strings.Contains(out, "[Esc] Queues") {
		t.Errorf("active item should render label pill without [Key] prefix, got: %s", out)
	}

	wrapped := stripANSI(RenderViewTabs("Views [Tab]:", items, 0, 32))
	if !strings.Contains(wrapped, "\n") {
		t.Errorf("expected RenderViewTabs to wrap on narrow width 32, got: %s", wrapped)
	}
}

func TestNarrowTerminalNoTruncation(t *testing.T) {
	uc := newMockM3UseCase()

	for _, width := range []int{100, 90} {
		t.Run("Artemis_narrow", func(t *testing.T) {
			model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61613", "DEV", false)
			m, _ := model.Update(tea.WindowSizeMsg{Width: width, Height: 40})
			m, _ = m.Update(brokerInfoMsg("Apache ActiveMQ Artemis 2.55.0"))
			app := m.(*ArtemisAppModel)

			view := stripANSI(app.View())
			lines := strings.Split(strings.TrimSpace(view), "\n")
			lastLine := lines[len(lines)-1]
			footerTail := strings.Join(lines[len(lines)-3:], "\n")

			if !strings.Contains(lastLine, "amqcli (") || !strings.Contains(lastLine, ")") {
				t.Errorf("width %d: expected complete amqcli version on bottom-most line, got: %s", width, lastLine)
			}
			if !strings.Contains(footerTail, "[DEV] 127.0.0.1:61613 Connected [Apache ActiveMQ Artemis 2.55.0]") {
				t.Errorf("width %d: expected intact connection status in bottom lines:\n%s", width, footerTail)
			}
			// Every status line's visible content must fit within terminal width (2 margin + frameW = width - 2)
			for _, ln := range lines[len(lines)-2:] {
				visibleEnd := lipgloss.Width(strings.TrimRight(ln, " "))
				if visibleEnd > width {
					t.Errorf("width %d: bottom status line overflowed width (%d > %d): %q", width, visibleEnd, width, strings.TrimRight(ln, " "))
				}
			}
		})
	}
}

func TestUltraWideTableColumnCaps(t *testing.T) {
	uc := newMockM3UseCase()

	artemis := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false)
	m, _ := artemis.Update(tea.WindowSizeMsg{Width: 260, Height: 45})
	artApp := m.(*ArtemisAppModel)

	qCols := artApp.queueTable.Columns()
	if qCols[0].Width > 32 || qCols[1].Width > 32 {
		t.Errorf("Artemis queueTable Name/Address exceeded cap 32 on ultrawide terminal: Name=%d, Address=%d", qCols[0].Width, qCols[1].Width)
	}
	if artApp.addressesTable.Columns()[0].Width > 46 {
		t.Errorf("Artemis addressesTable exceeded cap 46: %d", artApp.addressesTable.Columns()[0].Width)
	}
	if artApp.connectionsTable.Columns()[0].Width > 36 {
		t.Errorf("Artemis connectionsTable exceeded cap 36: %d", artApp.connectionsTable.Columns()[0].Width)
	}
	if artApp.allConsumersTable.Columns()[0].Width > 36 {
		t.Errorf("Artemis allConsumersTable exceeded cap 36: %d", artApp.allConsumersTable.Columns()[0].Width)
	}
	if artApp.allProducersTable.Columns()[0].Width > 36 {
		t.Errorf("Artemis allProducersTable exceeded cap 36: %d", artApp.allProducersTable.Columns()[0].Width)
	}
	if artApp.sessionsTable.Columns()[0].Width > 36 {
		t.Errorf("Artemis sessionsTable exceeded cap 36: %d", artApp.sessionsTable.Columns()[0].Width)
	}

	classic := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:61613", "DEV", false)
	cm, _ := classic.Update(tea.WindowSizeMsg{Width: 260, Height: 45})
	clsApp := cm.(*ClassicAppModel)
	if clsApp.queueTable.Columns()[0].Width > 46 {
		t.Errorf("Classic queueTable Name exceeded cap 46: %d", clsApp.queueTable.Columns()[0].Width)
	}
	if clsApp.topicProducersTable.Columns()[0].Width > 56 || clsApp.topicProducersTable.Columns()[1].Width > 52 {
		t.Errorf("Classic topicProducersTable exceeded cap (56/52): ProducerID=%d ClientID=%d",
			clsApp.topicProducersTable.Columns()[0].Width, clsApp.topicProducersTable.Columns()[1].Width)
	}
}

func TestHeaderAndFooterLayoutPlacement(t *testing.T) {
	uc := newMockM3UseCase()

	t.Run("ClassicAppModel aic 4-line layout", func(t *testing.T) {
		model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:61613", "DEV", false)
		m, _ := model.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
		// Before any broker response, Classic shows Connecting and Last Updated: -
		preView := stripANSI(m.(*ClassicAppModel).View())
		if !strings.Contains(preView, "127.0.0.1:61613 Connecting") || !strings.Contains(preView, "Last Updated: -") {
			t.Errorf("expected initial Classic view to show Connecting and Last Updated: -, got:\n%s", preView)
		}
		m, _ = m.Update(classicBrokerInfoMsg{info: "Apache ActiveMQ 6.2.0"})
		app := m.(*ClassicAppModel)

		view := stripANSI(app.View())
		lines := strings.Split(strings.TrimSpace(view), "\n")
		if len(lines) < 7 {
			t.Fatalf("expected at least 7 lines in rendered view, got %d", len(lines))
		}

		firstLine := lines[0]
		shortcutLine := lines[len(lines)-3]
		statusDivider := lines[len(lines)-2]
		lastLine := lines[len(lines)-1]

		// Extract Lower Band 1 (lines strictly between divider #3 and divider #4)
		var divIndices []int
		for i, ln := range lines {
			if isDividerLine(ln) {
				divIndices = append(divIndices, i)
			}
		}
		if len(divIndices) != 5 {
			t.Fatalf("expected 5 full-width horizontal dividers, got %d:\n%s", len(divIndices), view)
		}
		if !isDividerLine(statusDivider) {
			t.Errorf("expected divider directly above bottom status line, got: %s", statusDivider)
		}
		tabBand := strings.Join(lines[divIndices[2]+1:divIndices[3]], "\n")

		// 1. Top line: title + logo, NO connection status or shortcuts
		if strings.Contains(firstLine, "Connected") || strings.Contains(firstLine, "127.0.0.1") {
			t.Errorf("expected first line NOT to contain connection status, got: %s", firstLine)
		}
		if strings.Contains(firstLine, "Command:") || strings.Contains(firstLine, "[C] Create") {
			t.Errorf("expected first line NOT to contain shortcuts, got: %s", firstLine)
		}
		if !strings.Contains(firstLine, "ActiveMQ Classic") || !strings.Contains(firstLine, "A M Q C L I") {
			t.Errorf("expected first line to contain title and logo, got: %s", firstLine)
		}

		// 2. Borderless aic band layout (no outer box borders)
		if strings.Contains(view, "┌") || strings.Contains(view, "└") {
			t.Errorf("expected borderless aic band layout without box corners")
		}

		// 3. Lower band 1 (between dividers 3 and 4): Tabs ONLY (no connection info colliding)
		if !strings.Contains(tabBand, "Tabs [Tab]:") || !strings.Contains(tabBand, "Queue") || !strings.Contains(tabBand, "Topic") {
			t.Errorf("expected bottom tab band to contain Tabs [Tab]:, got:\n%s", tabBand)
		}
		if strings.Contains(tabBand, "Connected") || strings.Contains(tabBand, "amqcli") {
			t.Errorf("expected connection info moved out of tab band to bottom-most row, got:\n%s", tabBand)
		}

		// 4. Shortcut line sits directly below divider 4
		for _, want := range []string{"[C] Create", "[S] Send", "[P] Purge", "[D] Delete", "[Enter] Browse", "[I] Info", "[n] Connections", "[U] Usage", "[o] Snapshot(Full)", "[q] Quit"} {
			if !strings.Contains(shortcutLine, want) {
				t.Errorf("expected shortcut line to contain %q, got: %s", want, shortcutLine)
			}
		}

		// 5. Bottom-most line: connection info + Last Updated + amqcli version
		if !strings.Contains(lastLine, "[DEV]") || !strings.Contains(lastLine, "127.0.0.1:61613 Connected [Apache ActiveMQ 6.2.0]") {
			t.Errorf("expected connection info on bottom-most line, got: %s", lastLine)
		}
		if !strings.Contains(lastLine, "Last Updated:") || !strings.Contains(lastLine, "amqcli") {
			t.Errorf("expected Last Updated and amqcli version on bottom-most line, got: %s", lastLine)
		}
	})

	t.Run("ArtemisAppModel aic 4-line layout", func(t *testing.T) {
		model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false)
		m, _ := model.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
		// Before any broker response, Artemis shows Connecting... and Last Updated: -
		preView := stripANSI(m.(*ArtemisAppModel).View())
		if !strings.Contains(preView, "127.0.0.1:61616 Connecting...") || !strings.Contains(preView, "Last Updated: -") {
			t.Errorf("expected initial Artemis view to show Connecting... and Last Updated: -, got:\n%s", preView)
		}
		m, _ = m.Update(brokerInfoMsg("Apache ActiveMQ Artemis 2.39.0"))
		app := m.(*ArtemisAppModel)

		view := stripANSI(app.View())
		lines := strings.Split(strings.TrimSpace(view), "\n")
		if len(lines) < 8 {
			t.Fatalf("expected at least 8 lines in rendered view, got %d", len(lines))
		}

		firstLine := lines[0]
		secondLine := lines[1]
		shortcutLine := lines[len(lines)-3]
		statusDivider := lines[len(lines)-2]
		lastLine := lines[len(lines)-1]

		// Extract Lower Band 1 (lines strictly between divider #3 and divider #4)
		var divIndices []int
		for i, ln := range lines {
			if isDividerLine(ln) {
				divIndices = append(divIndices, i)
			}
		}
		if len(divIndices) != 5 {
			t.Fatalf("expected 5 full-width horizontal dividers, got %d:\n%s", len(divIndices), view)
		}
		if !isDividerLine(statusDivider) {
			t.Errorf("expected divider directly above bottom status line, got: %s", statusDivider)
		}
		viewsBand := strings.Join(lines[divIndices[2]+1:divIndices[3]], "\n")

		// 1. Top line is single-row global header: topNav + logo, NO connection status
		if strings.Contains(firstLine, "Connected") || strings.Contains(firstLine, "127.0.0.1") {
			t.Errorf("expected first line NOT to contain connection status, got: %s", firstLine)
		}
		if !strings.Contains(firstLine, "[1] Artemis") || !strings.Contains(firstLine, "A M Q C L I") {
			t.Errorf("expected first line to contain [1] Artemis and logo, got: %s", firstLine)
		}
		if !isDividerLine(secondLine) {
			t.Errorf("expected full-width divider directly below single-row top header, got: %s", secondLine)
		}

		// 2. Legacy clutter (<E>essions, <O>roducers, Action:, Sub-tabs:) must be completely gone
		for _, banned := range []string{"<E>essions", "<O>roducers", "Action:", "Sub-tabs:"} {
			if strings.Contains(view, banned) {
				t.Errorf("expected legacy clutter %q to be removed from Artemis view", banned)
			}
		}

		// 3. Lower band 1 (between dividers 3 and 4): Views switcher ONLY (9-view web-console order)
		for _, want := range []string{"Views [Tab]:", "[H] Status", "[N] Connections", "[E] Sessions", "[O] Producers", "[U] Consumers", "[A] Addresses", "Queues", "[T] Topics", "[B] Broker Diagram"} {
			if !strings.Contains(viewsBand, want) {
				t.Errorf("expected bottom Views band to contain %q, got:\n%s", want, viewsBand)
			}
		}
		if strings.Contains(viewsBand, "Connected") || strings.Contains(viewsBand, "amqcli") {
			t.Errorf("expected connection info moved out of Views band to bottom-most row, got:\n%s", viewsBand)
		}

		// 4. Shortcut line sits directly below divider 4 (no duplicate nav keys)
		for _, want := range []string{"[Enter] Browse", "[I] Info", "[C] Create", "[S] Send", "[D] Delete", "[q] Quit"} {
			if !strings.Contains(shortcutLine, want) {
				t.Errorf("expected shortcut line to contain %q, got: %s", want, shortcutLine)
			}
		}
		for _, dup := range []string{"[A] Addrs", "[N] Conns", "[K] Consumers", "[T] Topics"} {
			if strings.Contains(shortcutLine, dup) {
				t.Errorf("expected duplicate nav key %q removed from shortcut line, got: %s", dup, shortcutLine)
			}
		}

		// 5. Bottom-most line: connection info + Last Updated + amqcli version
		if !strings.Contains(lastLine, "[DEV]") || !strings.Contains(lastLine, "127.0.0.1:61616 Connected [Apache ActiveMQ Artemis 2.39.0]") {
			t.Errorf("expected connection info on bottom-most line, got: %s", lastLine)
		}
		if !strings.Contains(lastLine, "Last Updated:") || !strings.Contains(lastLine, "amqcli") {
			t.Errorf("expected Last Updated and amqcli version on bottom-most line, got: %s", lastLine)
		}

		// 6. Across all tabs and sub-states: single-row header never leaks connection info; bottom-most line holds connection info
		statesToTest := []struct {
			name         string
			state        artemisState
			tab          ArtemisTab
			wantShortcut string
		}{
			{"Status State", artemisStateStatus, TabArtemis, "[v] Toggle Network"},
			{"Topics Tab", artemisStateTopics, TabArtemis, "[Enter] View Sub/Prod"},
			{"Connections State", artemisStateConnections, TabArtemis, "[d/x] Disconnect"},
			{"Producers State", artemisStateProducers, TabArtemis, "[Esc] Back"},
			{"Sessions State", artemisStateSessions, TabArtemis, "[Esc] Back"},
			{"Broker Diagram State", artemisStateBrokerDiagram, TabArtemis, "[x] Internal"},
			{"Artemis JMX Tab", artemisStateList, TabArtemisJMX, "[R] Refresh"},
			{"Broker JMX Tab", artemisStateList, TabJMX, "[o] Snapshot(Full)"},
			{"Runtime Tab", artemisStateList, TabRuntime, "[R] Refresh"},
		}

		for _, tc := range statesToTest {
			t.Run(tc.name, func(t *testing.T) {
				app.currentState = tc.state
				app.activeTab = tc.tab
				subView := stripANSI(app.View())
				subLines := strings.Split(strings.TrimSpace(subView), "\n")
				if len(subLines) < 6 {
					t.Fatalf("state %s rendered too few lines: %d", tc.name, len(subLines))
				}
				subFirstLine := subLines[0]
				subShortcutLine := subLines[len(subLines)-3]
				subStatusDivider := subLines[len(subLines)-2]
				subLastLine := subLines[len(subLines)-1]

				if strings.Contains(subFirstLine, "Connected") || strings.Contains(subFirstLine, "127.0.0.1") {
					t.Errorf("state %s: header illegally contains connection info: %s", tc.name, subFirstLine)
				}
				if !isDividerLine(subStatusDivider) {
					t.Errorf("state %s: expected divider directly above status line, got: %s", tc.name, subStatusDivider)
				}
				if !strings.Contains(subShortcutLine, tc.wantShortcut) || !strings.Contains(subShortcutLine, "[q] Quit") {
					t.Errorf("state %s: shortcut line missing %q or [q] Quit: %s", tc.name, tc.wantShortcut, subShortcutLine)
				}
				if !strings.Contains(subLastLine, "127.0.0.1:61616 Connected [Apache ActiveMQ Artemis 2.39.0]") {
					t.Errorf("state %s: bottom-most line missing connection info: %s", tc.name, subLastLine)
				}
			})
		}
	})

	t.Run("ClassicAppModel usage stats (key 'u') right-aligned footer layout", func(t *testing.T) {
		model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:61613", "DEV", false)
		model.brokerInfo = "Apache ActiveMQ 6.2.5"
		model.brokerStats = domain.BrokerStats{
			CPUUsage:           1.5,
			MemoryPercentUsage: 12,
			StorePercentUsage:  5,
			TempPercentUsage:   0,
		}
		model.jvmStats = domain.JVMStats{
			HeapMemoryUsed:          133 * 1024 * 1024,
			HeapMemoryMax:           4 * 1024 * 1024 * 1024,
			ThreadCount:             45,
			PeakThreadCount:         47,
			OpenFileDescriptorCount: 166,
			MaxFileDescriptorCount:  1048576,
		}

		m, _ := model.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
		app := m.(*ClassicAppModel)

		// Toggle viewStats on via 'u'
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'u'}})
		app = m.(*ClassicAppModel)
		if !app.viewStats {
			t.Fatalf("expected viewStats to be true after pressing 'u'")
		}

		view := stripANSI(app.View())
		lines := strings.Split(strings.TrimSpace(view), "\n")
		if len(lines) < 9 {
			t.Fatalf("expected at least 9 lines in rendered view with usage stats, got %d", len(lines))
		}

		// Footer layout with usage stats enabled:
		// Row -7: Tabs [Tab]:  Queue   Topic
		// Row -6: ────────────────────────────────────────────────────────────────────────────────────
		// Row -5: [C] Create  [S] Send  ...  [q] Quit
		// Row -4: ────────────────────────────────────────────────────────────────────────────────────
		// Row -3:                             System Usage: CPU 1.5% | Memory 12% | Store 5% | Temp 0%
		// Row -2:                             JVM Runtime: Heap: ... | Threads: ... | FDs: ...
		// Row -1:             [DEV] 127.0.0.1:61613 Connected ... | Last Updated: ... | amqcli
		rowTabs := lines[len(lines)-7]
		rowDivider := lines[len(lines)-6]
		rowShortcuts := lines[len(lines)-5]
		rowStatusDivider := lines[len(lines)-4]
		rowSystemUsage := lines[len(lines)-3]
		rowJVMRuntime := lines[len(lines)-2]
		rowStatus := lines[len(lines)-1]

		if !strings.Contains(rowTabs, "Tabs [Tab]:") || !strings.Contains(rowTabs, "Queue") {
			t.Errorf("expected row -7 to contain Tabs [Tab]:, got: %s", rowTabs)
		}
		if !isDividerLine(rowDivider) {
			t.Errorf("expected row -6 to be full-width divider, got: %s", rowDivider)
		}
		if !strings.Contains(rowShortcuts, "[C] Create") || !strings.Contains(rowShortcuts, "[q] Quit") {
			t.Errorf("expected row -5 to contain bottom shortcuts and [q] Quit, got: %s", rowShortcuts)
		}
		if !isDividerLine(rowStatusDivider) {
			t.Errorf("expected row -4 to be full-width divider above usage stats/status, got: %s", rowStatusDivider)
		}
		if !strings.Contains(rowSystemUsage, "System Usage: CPU 1.5%") || !strings.Contains(rowSystemUsage, "Memory 12%") {
			t.Errorf("expected row -3 to contain System Usage, got: %s", rowSystemUsage)
		}
		if !strings.Contains(rowJVMRuntime, "JVM Runtime: Heap:") || !strings.Contains(rowJVMRuntime, "Threads:") || !strings.Contains(rowJVMRuntime, "FDs:") {
			t.Errorf("expected row -2 to contain JVM Runtime, got: %s", rowJVMRuntime)
		}
		if !strings.Contains(rowStatus, "[DEV]") || !strings.Contains(rowStatus, "Apache ActiveMQ 6.2.5") || !strings.Contains(rowStatus, "amqcli") {
			t.Errorf("expected row -1 to contain connection info and version, got: %s", rowStatus)
		}
	})
}

func TestArtemis_MainViews_TabCycleAndDirectShortcutNavigation(t *testing.T) {
	uc := newMockM3UseCase()
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
	app := m.(*ArtemisAppModel)

	expectedOrder := []artemisState{
		artemisStateStatus,
		artemisStateConnections,
		artemisStateSessions,
		artemisStateProducers,
		artemisStateConsumers,
		artemisStateAddresses,
		artemisStateList,
		artemisStateTopics,
		artemisStateBrokerDiagram,
	}

	// Start from Status (index 0) and cycle through all 9 views
	app.currentState = artemisStateStatus

	// 1. Forward Tab cycles across all 9 main views and wraps back to Status
	for i := 1; i <= len(expectedOrder); i++ {
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
		app = m.(*ArtemisAppModel)
		want := expectedOrder[i%len(expectedOrder)]
		if app.currentState != want {
			t.Fatalf("Tab step %d: expected state %v, got %v", i, want, app.currentState)
		}
	}

	// 2. Shift+Tab cycles backward across all 9 main views
	for i := len(expectedOrder) - 1; i >= 0; i-- {
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyShiftTab})
		app = m.(*ArtemisAppModel)
		want := expectedOrder[i]
		if app.currentState != want {
			t.Fatalf("Shift+Tab step %d: expected state %v, got %v", i, want, app.currentState)
		}
	}

	// 3. From EVERY main view, every direct shortcut must jump immediately
	shortcutTargets := []struct {
		key   string
		state artemisState
	}{
		{"h", artemisStateStatus},
		{"t", artemisStateTopics},
		{"a", artemisStateAddresses},
		{"n", artemisStateConnections},
		{"e", artemisStateSessions},
		{"o", artemisStateProducers},
		{"u", artemisStateConsumers},
		{"b", artemisStateBrokerDiagram},
	}

	for _, startState := range expectedOrder {
		for _, target := range shortcutTargets {
			app.currentState = startState
			app.err = nil
			key := target.key
			// On Status and Broker Diagram, lowercase 't' toggles Topology Resources,
			// while uppercase 'T' jumps directly to Topics.
			if key == "t" && (startState == artemisStateStatus || startState == artemisStateBrokerDiagram) {
				key = "T"
			}
			m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
			app = m.(*ArtemisAppModel)
			if app.currentState != target.state {
				t.Errorf("from state %v pressing %q: expected %v, got %v", startState, key, target.state, app.currentState)
			}
			if app.err != nil {
				t.Errorf("from state %v pressing %q triggered unexpected err: %v", startState, key, app.err)
			}
		}
	}

	// 4. Lowercase 'k' must NOT hijack Vim up-navigation in Queues or Connections
	for _, st := range []artemisState{artemisStateList, artemisStateConnections, artemisStateAddresses} {
		app.currentState = st
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("k")})
		app = m.(*ArtemisAppModel)
		if app.currentState != st {
			t.Errorf("lowercase 'k' in state %v hijacked navigation to %v (should stay in %v for Vim up)", st, app.currentState, st)
		}
	}

	// 4. Esc returns to Queues from any non-drilldown main view
	for _, startState := range expectedOrder {
		if startState == artemisStateList {
			continue
		}
		app.currentState = startState
		app.selectedConnectionID = ""
		app.diagramFilter = ""
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
		app = m.(*ArtemisAppModel)
		if app.currentState != artemisStateList {
			t.Errorf("Esc from state %v: expected artemisStateList, got %v", startState, app.currentState)
		}
	}

	// 5. Detail views (e.g. QueueInfo) must keep their own Tab handler and not jump main views
	app.currentState = artemisStateQueueInfo
	app.selectedQueueDetail = &domain.QueueDetail{
		Name:      "Q1",
		Producers: []domain.Producer{{ProducerID: "p1", ClientID: "c1"}},
	}
	app.queueDetailTab = 0
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = m.(*ArtemisAppModel)
	if app.currentState != artemisStateQueueInfo || app.queueDetailTab != 1 {
		t.Errorf("QueueInfo Tab should toggle detail sub-tab when producers exist, got state=%v tab=%d", app.currentState, app.queueDetailTab)
	}
}

func TestArtemisTableHeaders_NoTruncation(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false, 0, false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	app := m.(*ArtemisAppModel)

	for _, tc := range []struct {
		name string
		cols []table.Column
	}{
		{"queueTable", app.queueTable.Columns()},
		{"addressesTable", app.addressesTable.Columns()},
		{"connectionsTable", app.connectionsTable.Columns()},
	} {
		for _, col := range tc.cols {
			if len([]rune(col.Title)) > col.Width {
				t.Errorf("%s header %q (len %d) exceeds column Width %d", tc.name, col.Title, len([]rune(col.Title)), col.Width)
			}
			if strings.Contains(col.Title, "...") {
				t.Errorf("%s header %q should not be hardcoded truncated with '...'", tc.name, col.Title)
			}
		}
	}
}

func TestTableDynamicHeight_FillsTallTerminal(t *testing.T) {
	// Artemis: tall terminal (55 rows) expands tables beyond bubbles/table default 20
	artUC := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	artModel := NewArtemisAppModel(artUC, 5*time.Second, "127.0.0.1:61616", "DEV", false, 0, false)
	m, _ := artModel.Update(tea.WindowSizeMsg{Width: 160, Height: 55})
	artApp := m.(*ArtemisAppModel)

	// Note: bubbles/table.Height() returns the data-row viewport height (SetHeight(h) - 1 header row).
	if artApp.queueTable.Height() != 42 {
		t.Errorf("Artemis queueTable data-row height on 55-row terminal = %d, want 42", artApp.queueTable.Height())
	}
	if artApp.threadsTable.Height() != 40 {
		t.Errorf("Artemis threadsTable data-row height on 55-row terminal = %d, want 40", artApp.threadsTable.Height())
	}
	if artApp.consumersTable.Height() != 14 {
		t.Errorf("Artemis dual consumersTable data-row height on 55-row terminal = %d, want 14", artApp.consumersTable.Height())
	}

	// Narrow height clamp (SetHeight min 8/8/6 -> viewport data rows 7/7/5)
	m, _ = artApp.Update(tea.WindowSizeMsg{Width: 120, Height: 16})
	artApp = m.(*ArtemisAppModel)
	if artApp.queueTable.Height() < 7 || artApp.threadsTable.Height() < 7 || artApp.consumersTable.Height() < 5 {
		t.Errorf("Artemis min height clamp violated: q=%d th=%d dual=%d",
			artApp.queueTable.Height(), artApp.threadsTable.Height(), artApp.consumersTable.Height())
	}

	// Classic: tall terminal + viewStats toggle adjusts height by 2 rows
	clUC := &mockAdaptiveE2EUseCase{brokerType: "classic"}
	clModel := NewClassicAppModel(clUC, 5*time.Second, "127.0.0.1:61613", "DEV", false, 0, false)
	cm, _ := clModel.Update(tea.WindowSizeMsg{Width: 160, Height: 55})
	clApp := cm.(*ClassicAppModel)
	if clApp.queueTable.Height() != 42 {
		t.Errorf("Classic queueTable height (viewStats=false) = %d, want 42", clApp.queueTable.Height())
	}
	cm, _ = clApp.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("u")})
	clApp = cm.(*ClassicAppModel)
	if clApp.queueTable.Height() != 40 {
		t.Errorf("Classic queueTable height (viewStats=true) = %d, want 40", clApp.queueTable.Height())
	}
}

func TestArtemisConnectionsTable_CompactFitOn120ColTerminal(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false, 0, false)
	m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	app := m.(*ArtemisAppModel)

	totalW := 0
	for _, col := range app.connectionsTable.Columns() {
		if len([]rune(col.Title)) > col.Width {
			t.Errorf("compact connections header %q exceeds Width %d", col.Title, col.Width)
		}
		totalW += col.Width + 2 // Padding(0, 1)
	}
	frameW := 120 - 4
	if totalW > frameW {
		t.Errorf("120-col connectionsTable rendered width %d exceeds frameW %d", totalW, frameW)
	}
}

func assertHeaderHasDividerBand(t *testing.T, label, rendered, headerToken string) {
	t.Helper()
	lines := strings.Split(stripANSI(rendered), "\n")
	for i, line := range lines {
		if !strings.Contains(line, headerToken) {
			continue
		}
		if i == 0 || !isDividerLine(lines[i-1]) {
			t.Errorf("%s: missing top divider line directly above header %q (line %d)", label, headerToken, i)
		}
		if i+1 >= len(lines) || !isDividerLine(lines[i+1]) {
			t.Errorf("%s: missing bottom divider line directly below header %q (line %d)", label, headerToken, i)
		}
		return
	}
	t.Errorf("%s: header containing %q not found in rendered output:\n%s", label, headerToken, stripANSI(rendered))
}

func TestDetailSubTables_RenderHeaderDividerBands(t *testing.T) {
	// 1. Classic Queue Info (Active Consumers + Active Producers) & blank PID/Uptime -> "-"
	clUC := &mockAdaptiveE2EUseCase{brokerType: "classic"}
	clApp := NewClassicAppModel(clUC, 5*time.Second, "127.0.0.1:61613", "DEV", false, 0, false)
	m, _ := clApp.Update(tea.WindowSizeMsg{Width: 140, Height: 45})
	clApp = m.(*ClassicAppModel)
	m, _ = clApp.Update(&domain.QueueDetail{
		Name:          "APIRCV.A.LQ",
		ConsumerCount: 1,
		ProducerCount: 1,
		Consumers: []domain.Consumer{
			{ClientID: "ID:DIR-N-0200-41131-1796104464257-3:1", RemoteAddress: "tcp://127.0.0.1:12217", Dequeues: 2},
		},
		Producers: []domain.Producer{
			{ProducerID: "ID:prod-1", ClientID: "cli-1", RemoteAddress: "tcp://127.0.0.1:12218", SentCount: 5, User: "admin"},
		},
	})
	clApp = m.(*ClassicAppModel)
	if rows := clApp.consumersTable.Rows(); len(rows) != 1 || rows[0][0] != "-" || rows[0][4] != "-" {
		t.Fatalf("Classic blank PID/Uptime should normalize to '-', got %+v", rows)
	}
	clQueueOut := clApp.renderQueueInfo(136, 2, 4)
	assertHeaderHasDividerBand(t, "Classic QueueInfo Consumers", clQueueOut, "Remote Address")
	assertHeaderHasDividerBand(t, "Classic QueueInfo Producers", clQueueOut, "Producer ID")

	// 2. Classic Topic Detail (Active Subscribers + Active Producers)
	m, _ = clApp.Update(&domain.TopicDetail{
		Name:          "ORDERS.T",
		ConsumerCount: 1,
		Subscribers: []domain.Consumer{
			{ConsumerID: "sub-1", ClientID: "cli-sub", RemoteAddress: "tcp://127.0.0.1:12219", Dequeues: 1},
		},
		Producers: []domain.Producer{
			{ProducerID: "ID:prod-t1", ClientID: "cli-p", RemoteAddress: "tcp://127.0.0.1:12220", SentCount: 3},
		},
	})
	clApp = m.(*ClassicAppModel)
	clTopicOut := clApp.renderTopicDetail(136, 2, 4)
	assertHeaderHasDividerBand(t, "Classic TopicDetail Subscribers", clTopicOut, "Consumer ID")
	assertHeaderHasDividerBand(t, "Classic TopicDetail Producers", clTopicOut, "Producer ID")

	// 3. Artemis Queue Info & Topic Detail & Session Detail (6 detail sub-tables)
	artUC := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	artApp := NewArtemisAppModel(artUC, 5*time.Second, "127.0.0.1:61616", "DEV", false, 0, false)
	am, _ := artApp.Update(tea.WindowSizeMsg{Width: 140, Height: 45})
	artApp = am.(*ArtemisAppModel)

	am, _ = artApp.Update(&domain.QueueDetail{
		Name:          "ORDERS.Q",
		ConsumerCount: 1,
		ProducerCount: 1,
		Consumers: []domain.Consumer{
			{ClientID: "art-cli-1", RemoteAddress: "127.0.0.1:33001", Dequeues: 4},
		},
		Producers: []domain.Producer{
			{ProducerID: "art-prod-1", ClientID: "art-p-1", RemoteAddress: "127.0.0.1:33002", SentCount: 7},
		},
	})
	artApp = am.(*ArtemisAppModel)
	artQueueOut := artApp.renderQueueInfoAt(136, 2, 4)
	assertHeaderHasDividerBand(t, "Artemis QueueInfo Consumers", artQueueOut, "Remote Address")
	assertHeaderHasDividerBand(t, "Artemis QueueInfo Producers", artQueueOut, "Producer ID")

	am, _ = artApp.Update(&domain.TopicDetail{
		Name:          "EVENTS.T",
		ConsumerCount: 1,
		Subscribers: []domain.Consumer{
			{ConsumerID: "art-sub-1", ClientID: "art-s-1", RemoteAddress: "127.0.0.1:33003", Dequeues: 2},
		},
		Producers: []domain.Producer{
			{ProducerID: "art-prod-t1", ClientID: "art-pt-1", RemoteAddress: "127.0.0.1:33004", SentCount: 8},
		},
	})
	artApp = am.(*ArtemisAppModel)
	artTopicOut := artApp.renderTopicDetail(136, 2, 4)
	assertHeaderHasDividerBand(t, "Artemis TopicDetail Subscribers", artTopicOut, "Consumer ID")
	assertHeaderHasDividerBand(t, "Artemis TopicDetail Producers", artTopicOut, "Producer ID")

	artApp.selectedSession = &domain.Session{ID: "sess-1", ConnectionID: "conn-1", User: "admin"}
	artApp.sessionConsumersTable.SetRows([]table.Row{{"c-1", "ORDERS.Q", "-", "127.0.0.1:33005", "2026-12-01"}})
	artApp.sessionProducersTable.SetRows([]table.Row{{"p-1", "ORDERS.Q", "127.0.0.1:33006", "10", "admin"}})
	artSessOut := artApp.renderSessionDetail(136, 2, 4)
	assertHeaderHasDividerBand(t, "Artemis SessionDetail Consumers", artSessOut, "Consumer ID")
	assertHeaderHasDividerBand(t, "Artemis SessionDetail Producers", artSessOut, "Producer ID")
}

func TestDetailSubTables_HideActiveProducersWhenEmpty(t *testing.T) {
	clUC := &mockAdaptiveE2EUseCase{brokerType: "classic"}
	clApp := NewClassicAppModel(clUC, 5*time.Second, "127.0.0.1:61613", "DEV", false, 0, false)
	m, _ := clApp.Update(tea.WindowSizeMsg{Width: 140, Height: 45})
	clApp = m.(*ClassicAppModel)
	m, _ = clApp.Update(&domain.QueueDetail{
		Name:          "APIRCV.S.LQ",
		ConsumerCount: 1,
		Consumers:     []domain.Consumer{{ClientID: "cli-1", RemoteAddress: "127.0.0.1:51000"}},
	})
	clApp = m.(*ClassicAppModel)
	if out := stripANSI(clApp.renderQueueInfo(136, 2, 4)); strings.Contains(out, "Active Producers") || strings.Contains(out, "No active producers") {
		t.Errorf("Classic QueueInfo should hide Active Producers section when empty:\n%s", out)
	}

	m, _ = clApp.Update(&domain.TopicDetail{
		Name:        "EMPTY.PROD.T",
		Subscribers: []domain.Consumer{{ConsumerID: "sub-1", ClientID: "cli-1"}},
	})
	clApp = m.(*ClassicAppModel)
	if out := stripANSI(clApp.renderTopicDetail(136, 2, 4)); strings.Contains(out, "Active Producers") || strings.Contains(out, "No active producers") {
		t.Errorf("Classic TopicDetail should hide Active Producers section when empty:\n%s", out)
	}

	artUC := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	artApp := NewArtemisAppModel(artUC, 5*time.Second, "127.0.0.1:61616", "DEV", false, 0, false)
	am, _ := artApp.Update(tea.WindowSizeMsg{Width: 140, Height: 45})
	artApp = am.(*ArtemisAppModel)
	am, _ = artApp.Update(&domain.QueueDetail{
		Name:      "EMPTY.PROD.Q",
		Consumers: []domain.Consumer{{ClientID: "art-cli-1", RemoteAddress: "127.0.0.1:51001"}},
	})
	artApp = am.(*ArtemisAppModel)
	if out := stripANSI(artApp.renderQueueInfoAt(136, 2, 4)); strings.Contains(out, "Active Producers") || strings.Contains(out, "No active producers") {
		t.Errorf("Artemis QueueInfo should hide Active Producers section when empty:\n%s", out)
	}

	am, _ = artApp.Update(&domain.TopicDetail{
		Name:        "EMPTY.PROD.T",
		Subscribers: []domain.Consumer{{ConsumerID: "art-sub-1", ClientID: "art-cli-1"}},
	})
	artApp = am.(*ArtemisAppModel)
	if out := stripANSI(artApp.renderTopicDetail(136, 2, 4)); strings.Contains(out, "Active Producers") || strings.Contains(out, "No active producers") {
		t.Errorf("Artemis TopicDetail should hide Active Producers section when empty:\n%s", out)
	}
}

func TestDetailTables_ContentFittedWidthsAndIndentation(t *testing.T) {
	clUC := &mockAdaptiveE2EUseCase{brokerType: "classic"}
	clApp := NewClassicAppModel(clUC, 5*time.Second, "127.0.0.1:61613", "DEV", false, 0, false)
	m, _ := clApp.Update(tea.WindowSizeMsg{Width: 180, Height: 45})
	clApp = m.(*ClassicAppModel)

	// 1. Short Client ID (30 chars) on wide 180-col terminal: fits tightly (no bloated 52-char gap).
	m, _ = clApp.Update(&domain.QueueDetail{
		Name: "APIRCV.A.LQ",
		Consumers: []domain.Consumer{
			{PID: "", RemoteAddress: "tcp://127.0.0.1:51078", ClientID: "ID:DIR-N-0200-41131-1796104464257-3:1", Dequeues: 120, Uptime: "56m"},
		},
		Producers: []domain.Producer{
			{ProducerID: "ID:DIR-N-0200-41131-1796104464257-3:100:-1:1", ClientID: "radt-2098605-1796101119848-432", RemoteAddress: "tcp://127.0.0.1:51976", SentCount: 120},
		},
	})
	clApp = m.(*ClassicAppModel)
	pCols := clApp.queueProducersTable.Columns()
	if pCols[0].Width != 45 || pCols[1].Width != 31 || pCols[2].Width != 16 || pCols[3].Width != 6 || pCols[4].Width != 6 {
		t.Errorf("expected tightly content-fitted producer columns [45,31,16,6,6], got [%d,%d,%d,%d,%d]",
			pCols[0].Width, pCols[1].Width, pCols[2].Width, pCols[3].Width, pCols[4].Width)
	}

	// Verify 4-space indentation on both [ Active Consumers ] and [ Active Producers ] bands.
	rendered := stripANSI(clApp.renderQueueInfo(176, 2, 4))
	wantPrefix := strings.Repeat(" ", detailTableIndent)
	foundConsIndent, foundProdIndent := false, false
	for _, ln := range strings.Split(rendered, "\n") {
		if strings.Contains(ln, "Remote Address") && strings.Contains(ln, "Uptime") {
			if !strings.HasPrefix(ln, wantPrefix) {
				t.Errorf("Consumers table header not indented by %d spaces: %q", detailTableIndent, ln)
			}
			foundConsIndent = true
		}
		if strings.Contains(ln, "Producer ID") && strings.Contains(ln, "Sent") {
			if !strings.HasPrefix(ln, wantPrefix) {
				t.Errorf("Producers table header not indented by %d spaces: %q", detailTableIndent, ln)
			}
			foundProdIndent = true
		}
	}
	if !foundConsIndent || !foundProdIndent {
		t.Fatalf("expected both indented Consumers and Producers headers in:\n%s", rendered)
	}

	// 2. Longer Client ID (39 chars): automatically expands to 40 (no truncation, no excess).
	m, _ = clApp.Update(&domain.QueueDetail{
		Name: "APIRCV.RTN.A.LQ",
		Producers: []domain.Producer{
			{ProducerID: "ID:DIR-N-0200-41131-1796104464257-3:241:-1:1", ClientID: "ID:DIR-N-0200-41131-1796104464257-3:241", RemoteAddress: "127.0.0.1:45610", SentCount: 61},
		},
	})
	clApp = m.(*ClassicAppModel)
	pCols = clApp.queueProducersTable.Columns()
	if pCols[0].Width != 45 || pCols[1].Width != 40 {
		t.Errorf("expected auto-expanded producer ID columns [45,40], got [%d,%d]", pCols[0].Width, pCols[1].Width)
	}

	// 3. Narrow terminal (120 cols): total rendered width + indent fits within frameW (116).
	m, _ = clApp.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	clApp = m.(*ClassicAppModel)
	totalW := detailTableIndent
	for _, col := range clApp.queueProducersTable.Columns() {
		totalW += col.Width + 2
	}
	if totalW > 116 {
		t.Errorf("120-col indented queueProducersTable width %d exceeds frameW 116", totalW)
	}

	// 4. Blank RemoteAddress / User normalize to "-" in Classic buildProducerRows.
	rows := clApp.buildProducerRows([]domain.Producer{
		{ProducerID: "ID:DIR-N-0200-41131-1796104464257-3:241:-1:1", ClientID: "ID:DIR-N-0200-41131-1796104464257-3:241", SentCount: 61},
	})
	if len(rows) != 1 || rows[0][2] != "-" || rows[0][4] != "-" {
		t.Errorf("expected blank RemoteAddress/User to normalize to '-', got %+v", rows)
	}
}

func TestDetailSubTables_TabFocusGuardWhenProducersEmpty(t *testing.T) {
	// Classic QueueInfo & TopicDetail: Tab must stay on tab 0 when Producers is empty,
	// and live refresh dropping Producers to 0 must auto-reset tab 1 back to 0.
	clUC := &mockAdaptiveE2EUseCase{brokerType: "classic"}
	clModel := NewClassicAppModel(clUC, 5*time.Second, "127.0.0.1:6161", "DEV", false, 0, false)
	m, _ := clModel.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	cl := m.(*ClassicAppModel)

	cl.currentState = classicStateQueueInfo
	m, _ = cl.Update(&domain.QueueDetail{
		Name:      "Q.EMPTY.PROD",
		Consumers: []domain.Consumer{{ClientID: "c1", RemoteAddress: "127.0.0.1:5001"}},
	})
	cl = m.(*ClassicAppModel)
	m, _ = cl.Update(tea.KeyMsg{Type: tea.KeyTab})
	cl = m.(*ClassicAppModel)
	if cl.queueDetailTab != 0 || !cl.consumersTable.Focused() {
		t.Errorf("Classic QueueInfo Tab with 0 producers should stay on tab 0, got tab=%d focused=%v", cl.queueDetailTab, cl.consumersTable.Focused())
	}

	cl.queueDetailTab = 1
	m, _ = cl.Update(&domain.QueueDetail{Name: "Q.EMPTY.PROD"})
	cl = m.(*ClassicAppModel)
	if cl.queueDetailTab != 0 {
		t.Errorf("Classic QueueInfo refresh with 0 producers should reset tab to 0, got %d", cl.queueDetailTab)
	}

	cl.currentState = classicStateTopicDetail
	cl.topicDetailTab = 1
	m, _ = cl.Update(&domain.TopicDetail{Name: "T.EMPTY.PROD"})
	cl = m.(*ClassicAppModel)
	if cl.topicDetailTab != 0 {
		t.Errorf("Classic TopicDetail refresh with 0 producers should reset tab to 0, got %d", cl.topicDetailTab)
	}
	m, _ = cl.Update(tea.KeyMsg{Type: tea.KeyTab})
	cl = m.(*ClassicAppModel)
	if cl.topicDetailTab != 0 {
		t.Errorf("Classic TopicDetail Tab with 0 producers should stay on tab 0, got %d", cl.topicDetailTab)
	}

	// Artemis QueueInfo & TopicDetail
	artUC := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	artModel := NewArtemisAppModel(artUC, 5*time.Second, "127.0.0.1:61616", "DEV", false, 0, false)
	m, _ = artModel.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	art := m.(*ArtemisAppModel)

	art.currentState = artemisStateQueueInfo
	art.queueDetailTab = 1
	m, _ = art.Update(&domain.QueueDetail{Name: "AQ.EMPTY.PROD"})
	art = m.(*ArtemisAppModel)
	if art.queueDetailTab != 0 {
		t.Errorf("Artemis QueueInfo refresh with 0 producers should reset tab to 0, got %d", art.queueDetailTab)
	}
	m, _ = art.Update(tea.KeyMsg{Type: tea.KeyTab})
	art = m.(*ArtemisAppModel)
	if art.queueDetailTab != 0 {
		t.Errorf("Artemis QueueInfo Tab with 0 producers should stay on tab 0, got %d", art.queueDetailTab)
	}

	art.currentState = artemisStateTopicDetail
	art.topicDetailTab = 1
	m, _ = art.Update(&domain.TopicDetail{Name: "AT.EMPTY.PROD"})
	art = m.(*ArtemisAppModel)
	if art.topicDetailTab != 0 {
		t.Errorf("Artemis TopicDetail refresh with 0 producers should reset tab to 0, got %d", art.topicDetailTab)
	}
	m, _ = art.Update(tea.KeyMsg{Type: tea.KeyTab})
	art = m.(*ArtemisAppModel)
	if art.topicDetailTab != 0 {
		t.Errorf("Artemis TopicDetail Tab with 0 producers should stay on tab 0, got %d", art.topicDetailTab)
	}
}
