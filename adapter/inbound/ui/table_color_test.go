package ui

import (
	"fmt"
	"strings"
	"testing"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/mattn/go-runewidth"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

func buildTestQueueTable(height int, rows []table.Row) table.Model {
	cols := []table.Column{
		{Title: "Name", Width: 24},
		{Title: "Address", Width: 18},
		{Title: "Routing Type", Width: 12},
		{Title: "Filter", Width: 6},
		{Title: "Durable", Width: 7},
		{Title: "Max Consumers", Width: 13},
		{Title: "Purge", Width: 6},
		{Title: "Consumers", Width: 9},
		{Title: "Pending", Width: 9},
	}
	tbl := table.New(
		table.WithColumns(cols),
		table.WithRows(rows),
		table.WithFocused(true),
		table.WithHeight(height),
	)
	tbl.SetStyles(DefaultTableStyles())
	return tbl
}

func TestRenderStyledTable_TrueColorPreservesHeaderAndSelectedRow(t *testing.T) {
	orig := lipgloss.ColorProfile()
	defer lipgloss.SetColorProfile(orig)
	lipgloss.SetColorProfile(termenv.TrueColor)

	rows := []table.Row{
		{"orders.queue", "orders.queue", "ANYCAST", "-", "true", "-1", "false", "2", "0"},
		{"DLQ", "DLQ", "ANYCAST", "-", "true", "-1", "false", "0", "42"},
		{"events.topic [PAUSED]", "events", "MULTICAST", "-", "true", "-1", "false", "1", "5"},
	}
	tbl := buildTestQueueTable(5, rows)
	tbl.SetCursor(1)

	rawLines := strings.Split(tbl.View(), "\n")
	styled := RenderStyledTable(tbl, styleArtemisQueueCell)
	styledLines := strings.Split(styled, "\n")

	if len(styledLines) != len(rawLines) {
		t.Fatalf("line count mismatch: got %d, want %d", len(styledLines), len(rawLines))
	}
	// Header row must be verbatim.
	if styledLines[0] != rawLines[0] {
		t.Errorf("header row modified:\ngot:  %q\nwant: %q", styledLines[0], rawLines[0])
	}
	// Selected cursor row (row 1 -> line index 2) must be verbatim.
	if styledLines[2] != rawLines[2] {
		t.Errorf("selected row modified:\ngot:  %q\nwant: %q", styledLines[2], rawLines[2])
	}
	// Non-selected rows (row 0 -> line 1, row 2 -> line 3) must contain ANSI sequences.
	if !strings.Contains(styledLines[1], "\x1b[") {
		t.Errorf("expected ANSI color codes on non-selected row 0, got %q", styledLines[1])
	}
	if !strings.Contains(styledLines[3], "\x1b[") {
		t.Errorf("expected ANSI color codes on non-selected row 2, got %q", styledLines[3])
	}
	// SelectedRow() must stay pure unstyled text.
	sel := tbl.SelectedRow()
	for i, cell := range sel {
		if strings.Contains(cell, "\x1b") {
			t.Errorf("SelectedRow()[%d] contains ANSI escape: %q", i, cell)
		}
	}
	if sel[0] != "DLQ" {
		t.Errorf("SelectedRow()[0] = %q, want %q", sel[0], "DLQ")
	}
}

func TestRenderStyledTable_ASCIIProfileFallback(t *testing.T) {
	orig := lipgloss.ColorProfile()
	defer lipgloss.SetColorProfile(orig)
	lipgloss.SetColorProfile(termenv.Ascii)

	rows := []table.Row{
		{"orders.queue", "orders.queue", "ANYCAST", "-", "true", "-1", "false", "2", "0"},
		{"DLQ", "DLQ", "ANYCAST", "-", "true", "-1", "false", "0", "42"},
	}
	tbl := buildTestQueueTable(4, rows)
	raw := tbl.View()
	styled := RenderStyledTable(tbl, styleArtemisQueueCell)

	if styled != raw {
		t.Errorf("ASCII profile should return raw view untouched")
	}
	if strings.Contains(styled, "\x1b[") {
		t.Errorf("ASCII output must not contain ANSI escape codes, got %q", styled)
	}
}

func TestRenderStyledTable_ScrolledViewportAlignment(t *testing.T) {
	orig := lipgloss.ColorProfile()
	defer lipgloss.SetColorProfile(orig)
	lipgloss.SetColorProfile(termenv.TrueColor)

	rows := make([]table.Row, 12)
	for i := range rows {
		name := fmt.Sprintf("queue-%02d", i)
		pending := "0"
		if i == 9 {
			name = "DLQ-09"
			pending = "100"
		}
		rows[i] = table.Row{name, name, "ANYCAST", "-", "true", "-1", "false", "0", pending}
	}

	tbl := buildTestQueueTable(4, rows)
	// Scroll down past first page so topRow > 0.
	for i := 0; i < 10; i++ {
		tbl.MoveDown(1)
	}
	if tbl.Cursor() != 10 {
		t.Fatalf("expected cursor at 10, got %d", tbl.Cursor())
	}

	rawLines := strings.Split(tbl.View(), "\n")
	styled := RenderStyledTable(tbl, styleArtemisQueueCell)
	styledLines := strings.Split(styled, "\n")

	if len(styledLines) != len(rawLines) {
		t.Fatalf("scrolled line count mismatch: got %d, want %d", len(styledLines), len(rawLines))
	}

	// Verify plain text of every visible line matches rawLines (same row order & no drift).
	foundDLQ := false
	foundCursorLineVerbatim := false
	for i := 1; i < len(styledLines); i++ {
		plainRaw := strings.TrimSpace(stripANSICSI(rawLines[i]))
		plainStyled := strings.TrimSpace(stripANSICSI(styledLines[i]))
		if plainRaw != plainStyled {
			t.Errorf("scrolled row line %d text drift:\ngot:  %q\nwant: %q", i, plainStyled, plainRaw)
		}
		if strings.Contains(plainStyled, "DLQ-09") {
			foundDLQ = true
			if !strings.Contains(styledLines[i], "\x1b[") {
				t.Errorf("expected ANSI color on scrolled non-selected DLQ-09 row")
			}
		}
		if strings.Contains(plainStyled, "queue-10") && styledLines[i] == rawLines[i] {
			foundCursorLineVerbatim = true
		}
	}
	if !foundDLQ {
		t.Errorf("expected DLQ-09 to be visible in scrolled viewport")
	}
	if !foundCursorLineVerbatim {
		t.Errorf("expected selected cursor row queue-10 to be preserved verbatim")
	}
}

func TestRenderClassicMemoryAndDiskRichCells(t *testing.T) {
	orig := lipgloss.ColorProfile()
	defer lipgloss.SetColorProfile(orig)
	lipgloss.SetColorProfile(termenv.TrueColor)

	memCases := []struct {
		name string
		val  string
	}{
		{"empty dash", "  -"},
		{"low unicode", "[███░░░░░░░]  30% (12.3 MB)"},
		{"warn unicode", "[███████░░░]  75% (64.0 MB)"},
		{"crit unicode", "[█████████░]  92% (1.2 GB)"},
		{"ascii bar", "[####------]  40% (8.0 MB)"},
	}
	const memW = 26
	for _, tc := range memCases {
		t.Run("mem/"+tc.name, func(t *testing.T) {
			rendered, ok := renderClassicMemoryCell(tc.val, memW)
			if !ok {
				t.Fatalf("renderClassicMemoryCell(%q) returned ok=false", tc.val)
			}
			if !strings.Contains(rendered, "\x1b[") {
				t.Errorf("expected ANSI styling in %q", rendered)
			}
			plain := stripANSICSI(rendered)
			if gotW := runewidth.StringWidth(plain); gotW != memW {
				t.Errorf("plain display width = %d, want %d (plain=%q)", gotW, memW, plain)
			}
			wantTrunc := runewidth.Truncate(tc.val, memW, "…")
			if !strings.HasPrefix(plain, wantTrunc) {
				t.Errorf("plain %q does not start with truncated %q", plain, wantTrunc)
			}
		})
	}

	diskCases := []struct {
		name string
		val  string
	}{
		{"empty dash", "  -"},
		{"mb", "[ 12.3 MB ]"},
		{"gb", "[ 2.5 GB ]"},
	}
	const diskW = 12
	for _, tc := range diskCases {
		t.Run("disk/"+tc.name, func(t *testing.T) {
			rendered, ok := renderClassicDiskCell(tc.val, diskW)
			if !ok {
				t.Fatalf("renderClassicDiskCell(%q) returned ok=false", tc.val)
			}
			if !strings.Contains(rendered, "\x1b[") {
				t.Errorf("expected ANSI styling in %q", rendered)
			}
			plain := stripANSICSI(rendered)
			if gotW := runewidth.StringWidth(plain); gotW != diskW {
				t.Errorf("plain display width = %d, want %d (plain=%q)", gotW, diskW, plain)
			}
		})
	}
}

func TestSemanticStylers(t *testing.T) {
	t.Run("ArtemisQueues", func(t *testing.T) {
		rowNormal := table.Row{"orders.q", "orders.q", "ANYCAST", "-", "true", "-1", "false", "3", "0"}
		if fg, _, ok := styleArtemisQueueCell(rowNormal, 0, rowNormal[0]); !ok || fg != AppTheme.Info {
			t.Errorf("normal queue name: got (%q, %v), want Cyan", fg, ok)
		}
		if fg, _, ok := styleArtemisQueueCell(rowNormal, 2, rowNormal[2]); !ok || fg != AppTheme.Secondary {
			t.Errorf("ANYCAST routing: got (%q, %v), want Secondary", fg, ok)
		}
		if fg, _, ok := styleArtemisQueueCell(rowNormal, 7, rowNormal[7]); !ok || fg != AppTheme.Success {
			t.Errorf("consumers > 0: got (%q, %v), want Success", fg, ok)
		}

		rowWarn := table.Row{"DLQ", "DLQ", "MULTICAST", "-", "true", "-1", "false", "0", "15"}
		if fg, _, ok := styleArtemisQueueCell(rowWarn, 0, rowWarn[0]); !ok || fg != colorDLQRose {
			t.Errorf("DLQ name: got (%q, %v), want Rose", fg, ok)
		}
		if fg, _, ok := styleArtemisQueueCell(rowWarn, 2, rowWarn[2]); !ok || fg != colorMulticast {
			t.Errorf("MULTICAST routing: got (%q, %v), want Multicast purple", fg, ok)
		}
		if fg, bold, ok := styleArtemisQueueCell(rowWarn, 7, rowWarn[7]); !ok || fg != AppTheme.Error || !bold {
			t.Errorf("0 consumers with pending > 0: got (%q, bold=%v, ok=%v), want Error bold", fg, bold, ok)
		}
		if fg, bold, ok := styleArtemisQueueCell(rowWarn, 8, rowWarn[8]); !ok || fg != AppTheme.ActiveItem || !bold {
			t.Errorf("pending > 0: got (%q, bold=%v, ok=%v), want ActiveItem bold", fg, bold, ok)
		}

		if fg, _, _ := styleArtemisQueueCell(table.Row{"q [PAUSED]"}, 0, "q [PAUSED]"); fg != AppTheme.Warning {
			t.Errorf("[PAUSED] queue: got %q, want Warning", fg)
		}
		if fg, _, _ := styleArtemisQueueCell(table.Row{"q [PAGING]"}, 0, "q [PAGING]"); fg != AppTheme.Error {
			t.Errorf("[PAGING] queue: got %q, want Error", fg)
		}
	})

	t.Run("ClassicQueues", func(t *testing.T) {
		row := table.Row{"ExpiryQueue", "25", "0", "100", "75", "[█████████░]  90% (50.0 MB)", "[ 1.5 GB ]"}
		if fg, _, _ := styleClassicQueueCell(row, 0, row[0]); fg != colorDLQRose {
			t.Errorf("ExpiryQueue: got %q, want Rose", fg)
		}
		if fg, bold, _ := styleClassicQueueCell(row, 1, row[1]); fg != AppTheme.ActiveItem || !bold {
			t.Errorf("Pending > 0: got (%q, bold=%v)", fg, bold)
		}
		if fg, bold, _ := styleClassicQueueCell(row, 2, row[2]); fg != AppTheme.Error || !bold {
			t.Errorf("Consumers == 0 with Pending > 0: got (%q, bold=%v)", fg, bold)
		}
		if fg, bold, _ := styleClassicQueueCell(row, 5, row[5]); fg != AppTheme.Error || !bold {
			t.Errorf("Memory >= 85%% fallback: got (%q, bold=%v)", fg, bold)
		}
		if fg, _, _ := styleClassicQueueCell(row, 6, row[6]); fg != AppTheme.Warning {
			t.Errorf("Disk GB fallback: got %q, want Warning", fg)
		}
	})

	t.Run("Topics", func(t *testing.T) {
		row := table.Row{"events.topic", "4", "0", "10"}
		if fg, _, _ := styleTopicCell(row, 0, row[0]); fg != AppTheme.Info {
			t.Errorf("topic name: got %q", fg)
		}
		if fg, _, _ := styleTopicCell(row, 1, row[1]); fg != AppTheme.Success {
			t.Errorf("topic consumers > 0: got %q", fg)
		}
		if fg, _, _ := styleTopicCell(row, 2, row[2]); fg != AppTheme.MutedText {
			t.Errorf("topic enqueued == 0: got %q", fg)
		}
		if _, _, ok := styleTopicCell(row, 3, row[3]); ok {
			t.Errorf("topic dequeued > 0 should use default text")
		}

		// Classic 6-column Topic table with Memory (col 4) and Disk (col 5)
		row6 := table.Row{"events.topic", "4", "0", "10", "[█████████ ] 90% (9.0 MB)", "[ 1.5 GB ]"}
		if fg, bold, _ := styleClassicTopicCell(row6, 4, row6[4]); fg != AppTheme.Error || !bold {
			t.Errorf("classic topic Memory >= 85%%: got (%q, bold=%v)", fg, bold)
		}
		if fg, _, _ := styleClassicTopicCell(row6, 5, row6[5]); fg != AppTheme.Warning {
			t.Errorf("classic topic Disk GB: got %q, want Warning", fg)
		}
		if rendered, ok := renderClassicTopicRichCell(row6, 4, row6[4], 26); !ok || !strings.Contains(stripANSI(rendered), "90%") {
			t.Errorf("renderClassicTopicRichCell col 4 failed: ok=%v rendered=%q", ok, rendered)
		}
		if rendered, ok := renderClassicTopicRichCell(row6, 5, row6[5], 12); !ok || !strings.Contains(stripANSI(rendered), "1.5 GB") {
			t.Errorf("renderClassicTopicRichCell col 5 failed: ok=%v rendered=%q", ok, rendered)
		}
	})

	t.Run("Addresses", func(t *testing.T) {
		rowSys := table.Row{"$sys.mqtt.sessions", "MULTICAST", "1", "5", "88%", "true", "12 MB"}
		if fg, _, _ := styleArtemisAddressCell(rowSys, 0, rowSys[0]); fg != AppTheme.MutedText {
			t.Errorf("internal address: got %q, want MutedText", fg)
		}
		if fg, _, _ := styleArtemisAddressCell(rowSys, 1, rowSys[1]); fg != colorMulticast {
			t.Errorf("multicast address: got %q", fg)
		}
		if fg, _, _ := styleArtemisAddressCell(rowSys, 3, rowSys[3]); fg != AppTheme.ActiveItem {
			t.Errorf("address msg count > 0: got %q", fg)
		}
		if fg, _, _ := styleArtemisAddressCell(rowSys, 4, rowSys[4]); fg != AppTheme.Error {
			t.Errorf("address mem >= 85%%: got %q", fg)
		}
		if fg, bold, _ := styleArtemisAddressCell(rowSys, 5, rowSys[5]); fg != AppTheme.Error || !bold {
			t.Errorf("address paging true: got (%q, bold=%v)", fg, bold)
		}
		if fg, _, _ := styleArtemisAddressCell(table.Row{"app.addr [PAUSED]"}, 0, "app.addr [PAUSED]"); fg != AppTheme.Warning {
			t.Errorf("paused address: got %q", fg)
		}
	})

	t.Run("Connections", func(t *testing.T) {
		protos := map[string]lipgloss.Color{
			"AMQP":    colorProtoAMQP,
			"MQTT":    colorProtoMQTT,
			"STOMP":   colorProtoSTOMP,
			"HORNETQ": colorProtoHornetQ,
			"CORE":    colorProtoCore,
			"ARTEMIS": colorProtoCore,
		}
		for proto, want := range protos {
			row := table.Row{"client-1", "admin", proto, "2", "127.0.0.1:5672", "127.0.0.1:6161", "-", "Fri Nov 27 13:50:02 KST 2026"}
			if fg, _, _ := styleArtemisConnectionCell(row, 2, proto); fg != want {
				t.Errorf("protocol %s: got %q, want %q", proto, fg, want)
			}
		}

		cRow := table.Row{"ID:host-1", "tcp://127.0.0.1", "true", "true"}
		if fg, _, _ := styleClassicConnectionCell(cRow, 2, "true"); fg != AppTheme.Success {
			t.Errorf("classic active true: got %q", fg)
		}
		if fg, _, _ := styleClassicConnectionCell(cRow, 3, "true"); fg != AppTheme.Error {
			t.Errorf("classic slow true: got %q", fg)
		}
	})

	t.Run("Messages", func(t *testing.T) {
		row := table.Row{"[*] 1", "ID:msg-1", "", "Persistent", "4", "true", "2026-01-01 12:00:00", ""}
		if fg, bold, _ := styleMessageCell(row, 0, row[0]); fg != AppTheme.ActiveItem || !bold {
			t.Errorf("selected msg SEQ: got (%q, bold=%v)", fg, bold)
		}
		if fg, _, _ := styleMessageCell(row, 1, row[1]); fg != AppTheme.Info {
			t.Errorf("msg ID: got %q", fg)
		}
		if fg, _, _ := styleMessageCell(row, 5, row[5]); fg != AppTheme.Warning {
			t.Errorf("redelivered true: got %q", fg)
		}
		if fg, _, _ := styleMessageCell(row, 6, row[6]); fg != AppTheme.MutedText {
			t.Errorf("timestamp: got %q", fg)
		}
	})

	t.Run("Threads", func(t *testing.T) {
		cases := []struct {
			state string
			color lipgloss.Color
			bold  bool
		}{
			{"RUNNABLE", AppTheme.Success, false},
			{"BLOCKED", AppTheme.Error, true},
			{"WAITING", AppTheme.Warning, false},
			{"TIMED_WAITING", AppTheme.Warning, false},
			{"NEW", AppTheme.MutedText, false},
		}
		for _, tc := range cases {
			row := table.Row{"42", "worker-1", tc.state, "3", "0", "lock-obj"}
			if fg, bold, _ := styleThreadCell(row, 2, tc.state); fg != tc.color || bold != tc.bold {
				t.Errorf("thread state %s: got (%q, bold=%v), want (%q, bold=%v)", tc.state, fg, bold, tc.color, tc.bold)
			}
		}
		if fg, _, _ := styleThreadCell(table.Row{"42", "w", "BLOCKED", "3", "0", ""}, 3, "3"); fg != AppTheme.Error {
			t.Errorf("thread blocked > 0: got %q", fg)
		}
	})
}

func TestArtemisAndClassicViewIntegration(t *testing.T) {
	orig := lipgloss.ColorProfile()
	defer lipgloss.SetColorProfile(orig)
	lipgloss.SetColorProfile(termenv.TrueColor)

	t.Run("ArtemisStatusAndQueues", func(t *testing.T) {
		uc := &mockAdaptiveE2EUseCase{
			queues: []domain.Queue{
				{Name: "orders.q", Address: "orders.q", RoutingType: "ANYCAST", Consumers: 2, Pending: 0},
				{Name: "DLQ", Address: "DLQ", RoutingType: "ANYCAST", Consumers: 0, Pending: 11},
			},
		}
		m := NewArtemisAppModel(uc, 0, "localhost", "DEV", false)
		m.Update(tea.WindowSizeMsg{Width: 120, Height: 36})
		m = drainSubTabCmd(m, m.fetchQueues())
		m.currentState = artemisStateList

		view := m.View()
		plain := stripANSICSI(view)
		if !strings.Contains(plain, "orders.q") || !strings.Contains(plain, "DLQ") {
			t.Errorf("Artemis queue view missing queue names")
		}
		if !strings.Contains(view, "\x1b[") {
			t.Errorf("expected styled ANSI output in Artemis queue view")
		}

		// Verify Status view (Broker Info + expanded Broker Network) renders cleanly.
		m.brokerStatus = domain.BrokerStatus{
			Version:         "2.39.0",
			Uptime:          "2 days",
			Started:         true,
			Clustered:       true,
			Backup:          false,
			ReplicaSync:     true,
			ConnectionCount: 12,
		}
		m.statusNetworkExpanded = true
		m.currentState = artemisStateStatus
		statusView := m.View()
		statusPlain := stripANSICSI(statusView)
		for _, want := range []string{"Broker Info", "2.39.0", "Started", "true", "Broker Network"} {
			if !strings.Contains(statusPlain, want) {
				t.Errorf("Artemis status view missing %q", want)
			}
		}
	})

	t.Run("ClassicQueuesWithStats", func(t *testing.T) {
		uc := &mockAdaptiveE2EUseCase{
			queues: []domain.Queue{
				{Name: "orders.q", Pending: 0, Consumers: 3, Enqueued: 100, Dequeued: 100, MemoryPercentUsage: 35, MemoryUsageBytes: 12 * 1024 * 1024, StoreMessageSize: 4 * 1024 * 1024},
				{Name: "ActiveMQ.DLQ", Pending: 9, Consumers: 0, Enqueued: 9, Dequeued: 0, MemoryPercentUsage: 90, MemoryUsageBytes: 256 * 1024 * 1024, StoreMessageSize: 2 * 1024 * 1024 * 1024},
			},
		}
		m := NewClassicAppModel(uc, 0, "localhost", "DEV", false, true)
		m.Update(tea.WindowSizeMsg{Width: 140, Height: 36})
		m = drainClassicCmd(m, m.fetchQueues())
		m.currentState = classicStateList

		view := m.View()
		plain := stripANSICSI(view)
		if !strings.Contains(plain, "orders.q") || !strings.Contains(plain, "ActiveMQ.DLQ") {
			t.Errorf("Classic queue view missing queue names")
		}
		if !strings.Contains(view, "\x1b[") {
			t.Errorf("expected styled ANSI output in Classic queue view")
		}
	})
}
