package ui

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

func TestPhase12_PaletteNoPurpleAndUnifiedThresholds(t *testing.T) {
	// Ensure zero purple/violet/indigo hexes in palette constants & badges
	banned := []string{"#9333EA", "#c084fc", "#a78bfa", "#7C3AED", "#6366F1"}
	for _, c := range []string{string(colorMulticast), string(colorProtoSTOMP)} {
		for _, b := range banned {
			if strings.EqualFold(c, b) {
				t.Errorf("banned purple/violet hex %q still present in table_color.go", c)
			}
		}
	}
	_, endRGB := donutGradientEndpoints(20)
	if endRGB == (rgbColor{0x63, 0x66, 0xF1}) {
		t.Errorf("donutGradientEndpoints still uses banned indigo #6366F1")
	}

	// Verify unified thresholds across table_color and tui_util
	defer SetThresholds(70, 85)
	SetThresholds(50, 75)

	qRow := []string{"Q1", "0", "1", "1", "1", "[██████    ] 60% (6.0 MB)", "-"}
	if fg, _, _ := styleClassicQueueCell(qRow, 5, qRow[5]); fg != AppTheme.Warning {
		t.Errorf("expected Warning at 60%% with warn=50, got %q", fg)
	}
	qRowCrit := []string{"Q1", "0", "1", "1", "1", "[████████  ] 80% (8.0 MB)", "-"}
	if fg, bold, _ := styleClassicQueueCell(qRowCrit, 5, qRowCrit[5]); fg != AppTheme.Error || !bold {
		t.Errorf("expected bold Error at 80%% with crit=75, got (%q, %v)", fg, bold)
	}
	addrRow := []string{"ADDR", "ANYCAST", "1", "0", "76%", "false", "1 KB"}
	if fg, _, _ := styleArtemisAddressCell(addrRow, 4, addrRow[4]); fg != AppTheme.Error {
		t.Errorf("expected Error on address 76%% with crit=75, got %q", fg)
	}
	startCrit, _ := donutGradientEndpoints(76)
	if startCrit != (rgbColor{0xFB, 0x71, 0x85}) {
		t.Errorf("expected critical donut gradient at 76%% with crit=75")
	}
}

func TestPhase12_DynamicColumnWidths_ArtemisAndClassicConnections(t *testing.T) {
	longQueue := "ENTERPRISE.ORDER.PROCESSING.DEADLETTER.QUEUE.V2"
	longAddr := "enterprise.order.processing.address.notifications.v2"
	longTopic := "ActiveMQ.Advisory.Consumer.Queue.ENTERPRISE.ORDER.V2"
	longConn := "ID:enterprise-app-worker-node-001.internal-44219-1700000000000-1:1"

	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		queues:     []domain.Queue{{Name: longQueue, Address: longAddr, RoutingType: "ANYCAST", Paging: true}},
		addresses:  []domain.Address{{Name: longAddr, RoutingTypes: []string{"ANYCAST", "MULTICAST"}}},
		topics:     []domain.Topic{{Name: longTopic, ConsumerCount: 1}},
		connections: []domain.Connection{
			{Name: longConn, ClientID: longConn, RemoteAddress: "10.20.30.40:51234", Active: true, ActiveSet: true},
		},
	}

	art := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	m, _ := art.Update(tea.WindowSizeMsg{Width: 240, Height: 40})
	art = m.(*ArtemisAppModel)
	m, _ = art.Update(uc.queues)
	art = m.(*ArtemisAppModel)
	m, _ = art.Update(uc.addresses)
	art = m.(*ArtemisAppModel)
	m, _ = art.Update(uc.topics)
	art = m.(*ArtemisAppModel)
	m, _ = art.Update(uc.connections)
	art = m.(*ArtemisAppModel)

	if w := art.queueTable.Columns()[0].Width; w <= 32 {
		t.Errorf("Artemis queue Name width should exceed old 32-char cap, got %d", w)
	}
	if w := art.addressesTable.Columns()[0].Width; w <= 46 {
		t.Errorf("Artemis Address width should exceed old 46-char cap, got %d", w)
	}
	if w := art.topicTable.Columns()[0].Width; w <= 46 {
		t.Errorf("Artemis Topic Name width should exceed old 46-char cap, got %d", w)
	}
	if w := art.connectionsTable.Columns()[0].Width; w <= 36 {
		t.Errorf("Artemis Connections Client ID width should exceed old 36-char cap, got %d", w)
	}

	// Classic connectionsTable must resize dynamically too
	cls := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	cm, _ := cls.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	cls = cm.(*ClassicAppModel)
	cm, _ = cls.Update(uc.connections)
	cls = cm.(*ClassicAppModel)
	if w := cls.connectionsTable.Columns()[0].Width; w <= 46 {
		t.Errorf("Classic connectionsTable Name width should expand past 46 on wide terminal, got %d", w)
	}
}

func TestPhase12_ClassicInfiniteScrollSmallLimitAndUnlimitedForm(t *testing.T) {
	// 1. FormModel no longer truncates Message Body at 120 chars
	form := NewFormModel("Send Message", []string{"Message Body"})
	payload := strings.Repeat("X", 220)
	form.inputs[0].SetValue(payload)
	if got := form.inputs[0].Value(); len(got) != 220 {
		t.Errorf("FormModel truncated input to %d chars, want 220", len(got))
	}

	// 2. Classic infinite scroll works when browse_limit < 100 (e.g. 20)
	msgs := make([]domain.Message, 20)
	for i := range msgs {
		msgs[i] = domain.Message{MessageID: fmt.Sprintf("ID:%d", i+1), Body: "b"}
	}
	uc := &mockAdaptiveE2EUseCase{
		queues:   []domain.Queue{{Name: "Q.SMALL", Pending: 50}},
		messages: msgs,
	}
	cls := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false, 20)
	cm, _ := cls.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	cls = cm.(*ClassicAppModel)
	cm, _ = cls.Update(uc.queues)
	cls = cm.(*ClassicAppModel)
	cls.selectedQueue = "Q.SMALL"
	cls.currentState = classicStateMessageList
	cm, _ = cls.Update(msgs)
	cls = cm.(*ClassicAppModel)

	cls.msgTable.SetCursor(18) // within last 5 rows of 20
	if cmd := cls.maybeLoadMoreMessages(); cmd == nil {
		t.Fatalf("expected maybeLoadMoreMessages to trigger fetch when browse_limit=20 (< 100)")
	}
}

func TestPhase12_RuntimeOptions_SnapshotDangerTimeDeleteAndNoColor(t *testing.T) {
	outDir := filepath.Join(t.TempDir(), "snapshots")
	dangerTrue := true
	rt := RuntimeOptions{
		MaxBrowseWindow:      2500,
		SnapshotOutputDir:    outDir,
		SnapshotPreviewLimit: 7,
		DefaultTimeDelete:    "12h",
		DangerEnv:            &dangerTrue,
		ASCIIMode:            true,
	}

	uc := &mockAdaptiveE2EUseCase{
		brokerType: "classic",
		queues:     []domain.Queue{{Name: "Q1", Pending: 1}},
		messages:   []domain.Message{{MessageID: "ID:1", Body: "hello"}},
	}

	// Classic model options
	cls := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "staging", false, rt)
	if cls.classicMaxWindow() != 2500 {
		t.Errorf("Classic maxBrowseWindow = %d, want 2500", cls.classicMaxWindow())
	}
	if !isDangerEnvName(cls.env, cls.dangerEnv) {
		t.Errorf("expected explicit DangerEnv=true to mark non-prod env as danger")
	}
	cls.selectedQueue = "Q1"
	cls.currentState = classicStateMessageList
	cm, _ := cls.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	cls = cm.(*ClassicAppModel)
	if cls.timeDeleteVal != "12" || cls.timeDeleteUnit != "h" {
		t.Errorf("Classic timeDelete default = (%q, %q), want (12, h)", cls.timeDeleteVal, cls.timeDeleteUnit)
	}

	// Snapshot writes to configured output_dir
	snapCmd := cls.takeFullSnapshot()
	snapMsg := snapCmd().(snapshotSavedMsg)
	if snapMsg.err != nil {
		t.Fatalf("Classic snapshot into custom dir failed: %v", snapMsg.err)
	}
	if !strings.HasPrefix(snapMsg.filename, outDir) {
		t.Errorf("snapshot filename %q not under %q", snapMsg.filename, outDir)
	}
	if _, err := os.Stat(snapMsg.filename); err != nil {
		t.Errorf("expected snapshot file to exist at %q: %v", snapMsg.filename, err)
	}

	// Artemis unified default time-delete is "3d" when unset, or "12h" when configured
	artDefault := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	artDefault.selectedQueue = "Q1"
	artDefault.currentState = artemisStateMessageList
	am, _ := artDefault.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("p")})
	artDefault = am.(*ArtemisAppModel)
	if artDefault.timeDeleteVal != "3" || artDefault.timeDeleteUnit != "d" {
		t.Errorf("Artemis unified default timeDelete = (%q, %q), want (3, d)", artDefault.timeDeleteVal, artDefault.timeDeleteUnit)
	}

	// NO_COLOR disables ANSI profile without forcing ASCII glyphs on UTF-8 terminals
	origProfile := lipgloss.ColorProfile()
	origASCII := isASCIIOutput()
	defer func() {
		lipgloss.SetColorProfile(origProfile)
		setTerminalASCIIMode(origASCII)
	}()
	lipgloss.SetColorProfile(termenv.TrueColor)
	t.Setenv("TERM", "xterm-256color")
	t.Setenv("LANG", "en_US.UTF-8")
	t.Setenv("NO_COLOR", "1")
	if DetectTerminalCapabilities(false, false) {
		t.Errorf("expected DetectTerminalCapabilities to keep ascii=false on UTF-8 terminal when only NO_COLOR=1 is set")
	}
	if lipgloss.ColorProfile() != termenv.Ascii {
		t.Errorf("expected lipgloss profile Ascii when NO_COLOR=1, got %v", lipgloss.ColorProfile())
	}
	if appBorder != lipgloss.NormalBorder() {
		t.Errorf("expected Unicode NormalBorder preserved when only NO_COLOR=1 is set")
	}
	if bar := renderProgressBar(50, 10); !strings.Contains(bar, "█") {
		t.Errorf("expected Unicode progress bar preserved under NO_COLOR=1 on UTF-8 terminal, got %q", bar)
	}
	if sp := RenderSparkline([]float64{1, 5, 10}, 6); !strings.ContainsAny(sp, "▁▂▃▄▅▆▇█") {
		t.Errorf("expected Unicode sparkline preserved under NO_COLOR=1 on UTF-8 terminal, got %q", sp)
	}

	// Standalone --ascii forces ASCII borders, bars, and sparklines even on a TrueColor terminal
	t.Setenv("NO_COLOR", "")
	lipgloss.SetColorProfile(termenv.TrueColor)
	if !DetectTerminalCapabilities(true, false) {
		t.Errorf("expected DetectTerminalCapabilities(forceASCII=true) to return ascii=true")
	}
	if appBorder != asciiBoxBorder || !isASCIIOutput() {
		t.Errorf("expected appBorder=asciiBoxBorder and isASCIIOutput()=true when forceASCII=true")
	}
	if bar := renderProgressBar(50, 10); strings.ContainsAny(bar, "█░") {
		t.Errorf("renderProgressBar still rendered Unicode glyphs under --ascii: %q", bar)
	}
	if sp := RenderSparkline([]float64{1, 5, 10}, 6); strings.ContainsAny(sp, "▁▂▃▄▅▆▇█") {
		t.Errorf("RenderSparkline still rendered Unicode blocks under --ascii: %q", sp)
	}
	artASCII := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false, 30*time.Second, false, 100, RuntimeOptions{ASCIIMode: true})
	rtView := artASCII.renderRuntimeDashboard(100)
	if strings.ContainsAny(rtView, "┌┐└┘─│█░") {
		t.Errorf("renderRuntimeDashboard still rendered Unicode glyphs under --ascii")
	}
	tdView := artASCII.viewTimeDeletePopup()
	if strings.ContainsAny(tdView, "┌┐└┘─│") {
		t.Errorf("Artemis viewTimeDeletePopup still rendered Unicode borders under --ascii")
	}
	clsASCII := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false, 30*time.Second, false, 100, RuntimeOptions{ASCIIMode: true})
	clsTDView := clsASCII.viewTimeDeletePopup()
	if strings.ContainsAny(clsTDView, "┌┐└┘─│") {
		t.Errorf("Classic viewTimeDeletePopup still rendered Unicode borders under --ascii")
	}
	chartCard := RenderMetricSeriesCard("Test Metric", "msg", []float64{1, 2, 3}, 40)
	if strings.ContainsAny(chartCard, "┌┐└┘─│▁▂▃▄▅▆▇█") {
		t.Errorf("JMX chart card still rendered Unicode glyphs under --ascii")
	}

	// TERM=dumb enables ASCII mode and does not promote Ascii profile to ANSI
	lipgloss.SetColorProfile(termenv.Ascii)
	t.Setenv("TERM", "dumb")
	if !DetectTerminalCapabilities(false, false) {
		t.Errorf("expected DetectTerminalCapabilities to return ascii=true for TERM=dumb")
	}
	if lipgloss.ColorProfile() != termenv.Ascii {
		t.Errorf("expected TERM=dumb to keep Ascii color profile, got %v", lipgloss.ColorProfile())
	}
}

func TestDynamicColumns_ShrinkToFitAndClassicMemoryNoTruncation(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "classic",
		queues: []domain.Queue{
			{Name: "AMQP.IN.Q", MemoryPercentUsage: 100, MemoryUsageBytes: 1024*1024 - 102, StoreMessageSize: 128 * 1024 * 1024},
			{Name: "STOMP.OUT.Q"},
		},
		topics: []domain.Topic{
			{Name: "T.SHORT", MemoryPercentUsage: 50, MemoryUsageBytes: 256 * 1024, StoreMessageSize: 64 * 1024},
		},
		addresses: []domain.Address{
			{Name: "ADDR.1", RoutingTypes: []string{"ANYCAST"}},
		},
		connections: []domain.Connection{
			{Name: "c-1", ClientID: "c-1", RemoteAddress: "127.0.0.1:5000", Active: true, ActiveSet: true},
		},
	}

	// Classic: short queue & topic names shrink neatly below old 46-char baseline
	cls := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false, 30*time.Second, true, 100)
	cm, _ := cls.Update(tea.WindowSizeMsg{Width: 160, Height: 40})
	cls = cm.(*ClassicAppModel)
	cm, _ = cls.Update(uc.queues)
	cls = cm.(*ClassicAppModel)
	cm, _ = cls.Update(uc.topics)
	cls = cm.(*ClassicAppModel)

	qCols := cls.queueTable.Columns()
	if qCols[0].Width != len("STOMP.OUT.Q")+2 {
		t.Errorf("Classic queue Name width = %d, want %d (shrink-to-fit)", qCols[0].Width, len("STOMP.OUT.Q")+2)
	}
	if len(qCols) != 7 {
		t.Fatalf("expected 7 Classic queue columns with viewStats=true, got %d", len(qCols))
	}
	// Memory bar "[██████████] 100% (1023.9 KB)" is 29 chars -> width must be >= 31 so it never truncates with "..."
	if qCols[5].Width < 31 {
		t.Errorf("Classic queue Memory width = %d, want >= 31 to prevent ellipsis truncation", qCols[5].Width)
	}
	tCols := cls.topicTable.Columns()
	if tCols[0].Width != 10 {
		t.Errorf("Classic topic Name width = %d, want 10 (minW for short 'T.SHORT')", tCols[0].Width)
	}
	if len(tCols) != 6 || tCols[4].Width < 28 {
		t.Errorf("Classic topic Memory width = %d, want >= 28", tCols[4].Width)
	}

	// Artemis: short names shrink neatly below old 32/36/46 baselines across list tables
	uc.brokerType = "artemis"
	art := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	am, _ := art.Update(tea.WindowSizeMsg{Width: 180, Height: 40})
	art = am.(*ArtemisAppModel)
	am, _ = art.Update(uc.queues)
	art = am.(*ArtemisAppModel)
	am, _ = art.Update(uc.addresses)
	art = am.(*ArtemisAppModel)
	am, _ = art.Update(uc.topics)
	art = am.(*ArtemisAppModel)
	am, _ = art.Update(uc.connections)
	art = am.(*ArtemisAppModel)

	if w := art.queueTable.Columns()[0].Width; w >= 32 {
		t.Errorf("Artemis queue Name should shrink below 32 for short names, got %d", w)
	}
	if w := art.addressesTable.Columns()[0].Width; w >= 46 {
		t.Errorf("Artemis Address should shrink below 46 for short names, got %d", w)
	}
	if w := art.topicTable.Columns()[0].Width; w >= 46 {
		t.Errorf("Artemis Topic Name should shrink below 46 for short names, got %d", w)
	}
	if w := art.connectionsTable.Columns()[0].Width; w >= 36 {
		t.Errorf("Artemis Connections Client ID should shrink below 36 for short IDs, got %d", w)
	}

	// Artemis Sessions, AllConsumers, AllProducers (including secondary columns) and Messages shrink-to-fit
	art.sessions = []domain.Session{{ID: "s-1", ConnectionID: "c-1", User: "ops"}}
	art.globalConsumers = []domain.Consumer{{ConsumerID: "con-1", DestinationName: "Q1", SessionID: "s-1", Filter: "", RemoteAddress: "127.0.0.1:1"}}
	art.globalProducers = []domain.Producer{{ProducerID: "p-1", DestinationName: "Q1", RemoteAddress: "127.0.0.1:1", ConnectionID: "c-1"}}
	art.messages = []domain.Message{{MessageID: "101", CorrelationID: "k1"}}
	art.recalculateTableWidths()

	sessCols := art.sessionsTable.Columns()
	if sessCols[0].Width >= 36 || sessCols[1].Width >= 28 || sessCols[2].Width >= 14 {
		t.Errorf("Artemis sessionsTable did not shrink primary/secondary columns: %+v", sessCols)
	}
	consCols := art.allConsumersTable.Columns()
	if consCols[0].Width >= 36 || consCols[1].Width >= 24 || consCols[2].Width >= 32 || consCols[4].Width >= 18 {
		t.Errorf("Artemis allConsumersTable did not shrink primary/secondary columns: %+v", consCols)
	}
	prodCols := art.allProducersTable.Columns()
	if prodCols[0].Width >= 36 || prodCols[1].Width >= 26 || prodCols[5].Width >= 28 {
		t.Errorf("Artemis allProducersTable did not shrink primary/secondary columns: %+v", prodCols)
	}
	msgCols := art.msgTable.Columns()
	if msgCols[1].Width >= 46 || msgCols[2].Width >= 36 {
		t.Errorf("Artemis msgTable did not shrink MessageID/CorrelationID: %+v", msgCols)
	}

	// Empty list falls back to baseline (clamped to maxW)
	if emptyW := computeDynamicColumnWidth(160, 58, 46, 10, nil); emptyW != 46 {
		t.Errorf("empty list dynamic width = %d, want baseline 46", emptyW)
	}
}
