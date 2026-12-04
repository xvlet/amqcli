package ui

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

func TestZeroFake_UtilFormattersAndCharts(t *testing.T) {
	origProfile := lipgloss.ColorProfile()
	t.Cleanup(func() { lipgloss.SetColorProfile(origProfile) })
	lipgloss.SetColorProfile(termenv.TrueColor)

	t.Run("formatFDStats distinguishes unknown(0) from unlimited(-1)", func(t *testing.T) {
		if got := formatFDStats(128, 0); got != "FDs: 128 (limit N/A)" {
			t.Errorf("formatFDStats(128, 0) = %q, want %q", got, "FDs: 128 (limit N/A)")
		}
		if got := formatFDStats(0, 0); got != "FDs: -" {
			t.Errorf("formatFDStats(0, 0) = %q, want %q", got, "FDs: -")
		}
		if got := formatFDStats(128, -1); got != "FDs: 128 (No OS limit)" {
			t.Errorf("formatFDStats(128, -1) = %q, want %q", got, "FDs: 128 (No OS limit)")
		}
		if got := formatFDStats(50, 100); got != "FDs: 50 / 100 (50.0%)" {
			t.Errorf("formatFDStats(50, 100) = %q, want %q", got, "FDs: 50 / 100 (50.0%%)")
		}
	})

	t.Run("formatHeapStats distinguishes unknown(0) from unlimited(-1)", func(t *testing.T) {
		if got := formatHeapStats(1024*1024, 0); !strings.Contains(got, "/ N/A") || strings.Contains(got, "No Limit") {
			t.Errorf("formatHeapStats(1MiB, 0) = %q, want '/ N/A'", got)
		}
		if got := formatHeapStats(0, 0); got != "Heap: -" {
			t.Errorf("formatHeapStats(0, 0) = %q, want %q", got, "Heap: -")
		}
		if got := formatHeapStats(1024*1024, -1); !strings.Contains(got, "/ No Limit") {
			t.Errorf("formatHeapStats(1MiB, -1) = %q, want '/ No Limit'", got)
		}
	})

	t.Run("safePercent returns NaN when max <= 0", func(t *testing.T) {
		if !math.IsNaN(safePercent(10, 0)) {
			t.Errorf("expected NaN for safePercent(10, 0)")
		}
		if !math.IsNaN(safePercent(10, -1)) {
			t.Errorf("expected NaN for safePercent(10, -1)")
		}
	})

	t.Run("progress bar, usage bar, delta, donut, and metric card never fake 0 on NaN/Inf", func(t *testing.T) {
		bar := stripANSI(renderProgressBar(math.NaN(), 20))
		if !strings.Contains(bar, "N/A") || strings.Contains(bar, "█") {
			t.Errorf("renderProgressBar(NaN) = %q, want N/A without filled blocks", bar)
		}
		usage := stripANSI(makeUsageBar(math.NaN(), 2048, true))
		if !strings.Contains(usage, "N/A") || !strings.Contains(usage, "2.0 KB") {
			t.Errorf("makeUsageBar(NaN, 2048) = %q, want N/A (2.0 KB)", usage)
		}
		if delta := formatMetricDelta(math.NaN(), "%"); delta != "N/A" {
			t.Errorf("formatMetricDelta(NaN) = %q, want 'N/A'", delta)
		}
		if delta := formatMetricDelta(math.Inf(1), ""); delta != "N/A" {
			t.Errorf("formatMetricDelta(+Inf) = %q, want 'N/A'", delta)
		}
		donut := stripANSI(RenderDonutChart("CPU", math.NaN(), "", "", 30, true))
		if !strings.Contains(donut, "N/A") {
			t.Errorf("RenderDonutChart(NaN) expected N/A, got:\n%s", donut)
		}
		card := stripANSI(RenderMetricSeriesCard("Mem", "%", []float64{math.NaN(), math.Inf(-1)}, 40))
		if strings.Contains(card, "0.0%") {
			t.Errorf("RenderMetricSeriesCard(all NaN/Inf) must not fabricate 0.0%%, got:\n%s", card)
		}
	})
}

func TestZeroFake_InitialConnectingAndFetchErrorPreservesCache(t *testing.T) {
	t.Run("Artemis starts Connecting and preserves cached stats on fetch error", func(t *testing.T) {
		uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
		app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false)
		m, _ := app.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
		app = m.(*ArtemisAppModel)

		if app.hasConnected || !app.lastUpdated.IsZero() {
			t.Fatalf("expected initial hasConnected=false and zero lastUpdated, got hasConnected=%v lastUpdated=%v", app.hasConnected, app.lastUpdated)
		}
		initialView := stripANSI(app.View())
		if !strings.Contains(initialView, "Connecting...") || !strings.Contains(initialView, "Last Updated: -") {
			t.Errorf("expected initial Connecting... and Last Updated: -, got:\n%s", initialView)
		}

		// Deliver a valid broker stats snapshot
		validStats := domain.BrokerStats{
			BrokerName:         "prod-broker",
			Active:             true,
			TotalMessageCount:  777,
			TotalConsumerCount: 12,
		}
		m, _ = app.Update(brokerStatsMsg(validStats))
		app = m.(*ArtemisAppModel)
		if !app.hasConnected || !app.brokerStatsValid || app.lastUpdated.IsZero() {
			t.Fatalf("expected connected & valid stats after brokerStatsMsg")
		}
		prevUpdated := app.lastUpdated
		prevChartLen := len(app.brokerChartHistory.TotalMessageCount)

		// Now inject a fetch error — must NOT wipe cached stats, bump lastUpdated, or push 0 into chart
		time.Sleep(2 * time.Millisecond)
		m, _ = app.Update(fmt.Errorf("connection refused"))
		app = m.(*ArtemisAppModel)

		if !app.brokerStatsValid || app.brokerStats.TotalMessageCount != 777 {
			t.Errorf("fetch error overwrote cached brokerStats: valid=%v stats=%+v", app.brokerStatsValid, app.brokerStats)
		}
		if !app.lastUpdated.Equal(prevUpdated) {
			t.Errorf("fetch error bumped lastUpdated from %v to %v", prevUpdated, app.lastUpdated)
		}
		if len(app.brokerChartHistory.TotalMessageCount) != prevChartLen {
			t.Errorf("fetch error polluted chart history: before=%d after=%d", prevChartLen, len(app.brokerChartHistory.TotalMessageCount))
		}
	})

	t.Run("Classic starts Connecting and preserves cached stats on fetch error", func(t *testing.T) {
		uc := &mockAdaptiveE2EUseCase{brokerType: "classic"}
		app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:61613", "DEV", false)
		m, _ := app.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
		app = m.(*ClassicAppModel)

		if app.connectionStatusLabel() != "Connecting" || !app.lastUpdated.IsZero() {
			t.Fatalf("expected initial Connecting and zero lastUpdated, got status=%q lastUpdated=%v", app.connectionStatusLabel(), app.lastUpdated)
		}

		validStats := domain.BrokerStats{
			MemoryPercentUsage: 45,
			StorePercentUsage:  18,
		}
		m, _ = app.Update(classicBrokerStatsMsg{stats: validStats})
		app = m.(*ClassicAppModel)
		if app.connectionStatusLabel() != "Connected" || !app.brokerStatsValid {
			t.Fatalf("expected Connected & valid stats after classicBrokerStatsMsg")
		}
		prevUpdated := app.lastUpdated

		time.Sleep(2 * time.Millisecond)
		m, _ = app.Update(classicBrokerStatsMsg{err: fmt.Errorf("jolokia timeout")})
		app = m.(*ClassicAppModel)

		if app.connectionStatusLabel() != "Disconnected" {
			t.Errorf("expected Disconnected after fetch error, got %q", app.connectionStatusLabel())
		}
		if app.brokerStats.MemoryPercentUsage != 45 || app.brokerStats.StorePercentUsage != 18 {
			t.Errorf("fetch error overwrote cached Classic brokerStats: %+v", app.brokerStats)
		}
		if !app.lastUpdated.Equal(prevUpdated) {
			t.Errorf("fetch error bumped Classic lastUpdated from %v to %v", prevUpdated, app.lastUpdated)
		}
	})
}

func TestZeroFake_TopologyStartedTriStateAndLoadStates(t *testing.T) {
	uc := &parityMockUseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	app := newParityTestApp(uc, false)
	app.topologyExpanded = true

	// 1. Loading state (before response)
	loadingView := stripANSI(app.renderTopologySection(120))
	if !strings.Contains(loadingView, "Loading topology resources...") {
		t.Errorf("expected loading state before fetch completes, got:\n%s", loadingView)
	}

	// 2. Error state
	m, _ := app.Update(topologyResourcesErrMsg{err: fmt.Errorf("jolokia 500")})
	app = m.(*ArtemisAppModel)
	errView := stripANSI(app.renderTopologySection(120))
	if !strings.Contains(errView, "Failed to load topology resources: jolokia 500") {
		t.Errorf("expected error state message, got:\n%s", errView)
	}

	// 3. Empty loaded state
	m, _ = app.Update(topologyResourcesMsg{})
	app = m.(*ArtemisAppModel)
	emptyView := stripANSI(app.renderTopologySection(120))
	if !strings.Contains(emptyView, "No topology resources configured") {
		t.Errorf("expected empty state message, got:\n%s", emptyView)
	}

	// 4. Tri-state Started (*bool): nil -> Active, &true -> Started, &false -> Stopped
	rows := app.buildTopologyRows([]domain.TopologyResource{
		{Kind: "Divert", Name: "div-1", Started: nil, Address: "a", ForwardingAddress: "b"},
		{Kind: "Bridge", Name: "br-1", Started: boolPtr(true), Address: "c", ForwardingAddress: "d"},
		{Kind: "ClusterConnection", Name: "cc-1", Started: boolPtr(false), Address: "e"},
	})
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}
	if rows[0][2] != "Active" {
		t.Errorf("nil Started rendered %q, want Active", rows[0][2])
	}
	if rows[1][2] != "Started" {
		t.Errorf("&true Started rendered %q, want Started", rows[1][2])
	}
	if rows[2][2] != "Stopped" {
		t.Errorf("&false Started rendered %q, want Stopped", rows[2][2])
	}
}

func TestZeroFake_ArtemisBrokerJMXNoFabrication(t *testing.T) {
	uc := &parityMockUseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
	app := newParityTestApp(uc, false)
	app.activeTab = TabJMX
	app.brokerJMXSubTab = jmxSubAttributes

	// Broker stats loaded, but optional pointers nil and Architecture/Uptime empty
	m, _ := app.Update(brokerStatsMsg(domain.BrokerStats{
		BrokerName:           "real-broker",
		Active:               true,
		Uptime:               "3d 4h",
		TotalConnectionCount: 99,
		TotalMessageCount:    1234,
		TotalEnqueueCount:    5000,
		TotalDequeueCount:    1000,
	}))
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(jvmStatsMsg(domain.JVMStats{
		Arch: "ppc64",
	}))
	app = m.(*ArtemisAppModel)

	_, rows := app.buildBrokerJMXAttributeRows()
	attrMap := make(map[string]string, len(rows))
	for _, r := range rows {
		attrMap[r[0]] = r[1]
	}

	checks := map[string]string{
		"TotalConnectionCount":       "99",
		"TotalMessageCount":          "1234",
		"Uptime":                     "3d 4h",
		"Architecture":               "ppc64",
		"FailoverOnServerShutdown":   "-",
		"MessageCounterMaxDayCount":  "-",
		"MessageCounterSamplePeriod": "-",
	}
	for k, want := range checks {
		if got := attrMap[k]; got != want {
			t.Errorf("broker JMX attr %s = %q, want %q", k, got, want)
		}
	}

	// Attempting to edit nil/unloaded writable attribute must be blocked
	for i, r := range rows {
		if r[0] == "MessageCounterSamplePeriod" {
			app.brokerJMXAttrCursor = i
			break
		}
	}
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("e")})
	app = m.(*ArtemisAppModel)
	if app.currentState == artemisStateJMXAttrEdit {
		t.Fatalf("expected edit to be blocked when MessageCounterSamplePeriod is nil ('-')")
	}
	if app.err == nil || !strings.Contains(app.err.Error(), "not loaded") {
		t.Errorf("expected not-loaded error when editing nil attr, got %v", app.err)
	}
}

func TestZeroFake_ArtemisFilteredConnCursor_NoSyntheticDiagram_UnknownRoutingBlocked(t *testing.T) {
	t.Run("selectedConnectionIDAtCursor maps through filtered displayedConnIDs", func(t *testing.T) {
		uc := &parityMockUseCase{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "artemis",
				connections: []domain.Connection{
					{Name: "conn-alpha", ClientID: "alpha-cli", Protocol: "CORE", RemoteAddress: "10.0.0.1:1001", CreationTime: 0},
					{Name: "conn-beta", ClientID: "beta-cli", Protocol: "AMQP", RemoteAddress: "10.0.0.2:1002", CreationTime: 1700000000000},
				},
			},
		}
		app := newParityTestApp(uc, false)
		app.currentState = artemisStateConnections
		m, _ := app.Update(connectionsWithMetaMsg{connections: uc.connections, total: 2, truncated: true, known: false})
		app = m.(*ArtemisAppModel)

		// Verify CreationTime==0 renders "-" while non-zero renders formatted time
		rows := app.connectionsTable.Rows()
		if len(rows) != 2 {
			t.Fatalf("expected 2 connection rows, got %d", len(rows))
		}
		if rows[0][7] != "-" {
			t.Errorf("expected CreationTime=0 to render '-', got %q", rows[0][7])
		}
		if rows[1][7] == "-" || strings.TrimSpace(rows[1][7]) == "" {
			t.Errorf("expected non-zero CreationTime to render formatted time, got %q", rows[1][7])
		}

		// Filter to only "beta" using real inline filter ('/' -> "beta" -> Enter)
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
		m, _ = typeString(m, "beta")
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = m.(*ArtemisAppModel)
		app.connectionsTable.SetCursor(0)

		connID, ok := app.selectedConnectionIDAtCursor()
		if !ok || connID != "conn-beta" {
			t.Fatalf("selectedConnectionIDAtCursor() = (%q, %v), want (\"conn-beta\", true)", connID, ok)
		}

		// When known=false, truncation badge must not be shown
		view := stripANSI(app.View())
		if strings.Contains(view, "Partial/Capped") {
			t.Errorf("expected no truncation badge when meta known=false, got:\n%s", view)
		}
	})

	t.Run("renderBrokerDiagramView does not synthesize fake addresses from queues", func(t *testing.T) {
		uc := &mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORPHAN.Q", Address: "SYNTHETIC.ADDR", RoutingType: "ANYCAST", Pending: 3},
			},
			addresses: nil,
		}
		app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false)
		m, _ := app.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
		m, _ = m.Update(uc.queues)
		app = m.(*ArtemisAppModel)
		app.currentState = artemisStateBrokerDiagram

		diagram := stripANSI(app.renderBrokerDiagramView(136, 2, 2))
		if strings.Contains(diagram, "SYNTHETIC.ADDR") {
			t.Errorf("diagram must not synthesize fake Address nodes from queues when m.addresses is empty:\n%s", diagram)
		}
	})

	t.Run("unknown queue routing type blocks pause/resume instead of ANYCAST fallback", func(t *testing.T) {
		uc := newMockM2UseCase()
		app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false)
		app.queues = []domain.Queue{{Name: "NO.RT.Q", RoutingType: "", Paused: false}}
		app.queueTable.SetRows(app.buildQueueRows(app.queues))
		app.queueTable.SetCursor(0)

		m, _ := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'P'}})
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = m.(*ArtemisAppModel)
		if app.err == nil || !strings.Contains(app.err.Error(), "routing type is unknown") {
			t.Errorf("expected routing-type-unknown error, got %v", app.err)
		}
		if len(uc.pausedQueues) != 0 {
			t.Errorf("expected 0 PauseQueue calls when RoutingType is empty, got %+v", uc.pausedQueues)
		}
	})
}

func TestZeroFake_ClassicModelInvariants(t *testing.T) {
	t.Run("msgTable has 7 columns without blank Action column", func(t *testing.T) {
		uc := &mockAdaptiveE2EUseCase{brokerType: "classic"}
		app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:61613", "DEV", false, 250)
		if app.browseLimit != 250 {
			t.Errorf("expected injected browseLimit=250, got %d", app.browseLimit)
		}
		cols := app.msgTable.Columns()
		if len(cols) != 7 {
			t.Fatalf("expected 7 msgTable columns, got %d: %+v", len(cols), cols)
		}
		for _, c := range cols {
			if strings.EqualFold(strings.TrimSpace(c.Title), "Action") {
				t.Errorf("unexpected blank Action column present in msgTable: %+v", cols)
			}
		}

		artApp := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false, 333)
		if artApp.browseLimit != 333 {
			t.Errorf("expected injected Artemis browseLimit=333, got %d", artApp.browseLimit)
		}
	})

	t.Run("parseClassicTTLInput rejects invalid strings instead of defaulting", func(t *testing.T) {
		const defTTL = 30 * time.Second
		if got, err := parseClassicTTLInput("", defTTL); err != nil || got != defTTL {
			t.Errorf("empty TTL = (%v, %v), want (%v, nil)", got, err, defTTL)
		}
		if got, err := parseClassicTTLInput("0", defTTL); err != nil || got != 0 {
			t.Errorf("'0' TTL = (%v, %v), want (0, nil)", got, err)
		}
		if got, err := parseClassicTTLInput("45", defTTL); err != nil || got != 45*time.Second {
			t.Errorf("'45' TTL = (%v, %v), want (45s, nil)", got, err)
		}
		for _, bad := range []string{"abc", "-5", "10s", "1.5"} {
			if _, err := parseClassicTTLInput(bad, defTTL); err == nil {
				t.Errorf("expected validation error for invalid TTL %q, got nil", bad)
			}
		}
	})

	t.Run("Classic connections render Active/Slow only when ActiveSet/SlowSet are true", func(t *testing.T) {
		uc := &mockAdaptiveE2EUseCase{brokerType: "classic"}
		app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:61613", "DEV", false)
		conns := []domain.Connection{
			{Name: "c-unknown", RemoteAddress: "tcp://10.0.0.1:1111"},
			{Name: "c-known", RemoteAddress: "tcp://10.0.0.2:2222", Active: true, ActiveSet: true, Slow: false, SlowSet: true},
		}
		m, _ := app.Update(conns)
		app = m.(*ClassicAppModel)
		rows := app.connectionsTable.Rows()
		if len(rows) != 2 {
			t.Fatalf("expected 2 rows, got %d", len(rows))
		}
		if rows[0][2] != "-" || rows[0][3] != "-" {
			t.Errorf("expected unset Active/Slow to render '-', got Active=%q Slow=%q", rows[0][2], rows[0][3])
		}
		if rows[1][2] != "true" || rows[1][3] != "false" {
			t.Errorf("expected set Active/Slow to render true/false, got Active=%q Slow=%q", rows[1][2], rows[1][3])
		}
	})
}

func TestZeroFake_CreateAddressInvalidRoutingIndexRejected(t *testing.T) {
	t.Run("out-of-bounds routingIndex returns empty string and renders <invalid>", func(t *testing.T) {
		for _, badIdx := range []int{-1, len(addressRoutingTypeOptions), 99} {
			form := newCreateAddressForm()
			form.routingIndex = badIdx
			if got := form.routingTypes(); got != "" {
				t.Errorf("routingTypes() with routingIndex=%d = %q, want empty string", badIdx, got)
			}
			view := stripANSI(form.View())
			if !strings.Contains(view, "<invalid>") {
				t.Errorf("View() with routingIndex=%d expected '<invalid>', got:\n%s", badIdx, view)
			}
			if strings.Contains(view, "[ ANYCAST ]") {
				t.Errorf("View() with routingIndex=%d must not silently fall back to ANYCAST:\n%s", badIdx, view)
			}
		}
	})

	t.Run("submitting artemisStateCreateAddress with out-of-bounds routingIndex sets error and skips CreateAddress", func(t *testing.T) {
		for _, badIdx := range []int{-1, 99} {
			uc := &parityMockUseCase{mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "artemis"}}
			app := newParityTestApp(uc, false)
			app.currentState = artemisStateCreateAddress
			app.createAddressForm = newCreateAddressForm()
			app.createAddressForm.nameInput.SetValue("bad.routing.addr")
			app.createAddressForm.routingIndex = badIdx
			app.createAddressForm.focusIndex = 2 // OK button

			m, _ := app.Update(tea.KeyMsg{Type: tea.KeyEnter})
			app = m.(*ArtemisAppModel)

			if app.err == nil || !strings.Contains(app.err.Error(), "invalid routing type selection") {
				t.Errorf("routingIndex=%d: expected error containing 'invalid routing type selection', got %v", badIdx, app.err)
			}
			if len(uc.createdAddresses) != 0 {
				t.Errorf("routingIndex=%d: expected 0 CreateAddress calls, got %+v", badIdx, uc.createdAddresses)
			}
		}
	})
}
