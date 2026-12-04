package ui

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

type jmxListCall struct {
	targetType  string
	queueName   string
	routingType string
}

type jmxExecCall struct {
	targetType  string
	queueName   string
	routingType string
	operation   string
	args        []interface{}
}

type mockSubTabsUseCase struct {
	mockAdaptiveE2EUseCase
	queueOps      []domain.JMXOperation
	brokerOps     []domain.JMXOperation
	listOpsCalls  []jmxListCall
	execOpsCalls  []jmxExecCall
	sysPropsCalls int
	threadsCalls  int
	execRes       string
	execErr       error
}

func (m *mockSubTabsUseCase) GetSystemProperties() ([]domain.SystemProperty, error) {
	m.sysPropsCalls++
	return m.sysProps, m.err
}

func (m *mockSubTabsUseCase) GetThreads() ([]domain.ThreadInfo, error) {
	m.threadsCalls++
	return m.threads, m.err
}

func (m *mockSubTabsUseCase) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	m.listOpsCalls = append(m.listOpsCalls, jmxListCall{
		targetType:  targetType,
		queueName:   queueName,
		routingType: routingType,
	})
	if m.err != nil {
		return nil, m.err
	}
	if targetType == "queue" && len(m.queueOps) > 0 {
		return m.queueOps, nil
	}
	if targetType == "broker" && len(m.brokerOps) > 0 {
		return m.brokerOps, nil
	}
	return m.jmxOps, nil
}

func (m *mockSubTabsUseCase) ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error) {
	copied := make([]interface{}, len(args))
	copy(copied, args)
	m.execOpsCalls = append(m.execOpsCalls, jmxExecCall{
		targetType:  targetType,
		queueName:   queueName,
		routingType: routingType,
		operation:   operation,
		args:        copied,
	})
	if m.execErr != nil {
		return "", m.execErr
	}
	if m.execRes != "" {
		return m.execRes, nil
	}
	return m.jmxExecRes, m.err
}

func drainSubTabCmd(m *ArtemisAppModel, cmd tea.Cmd) *ArtemisAppModel {
	if cmd == nil {
		return m
	}
	msg := cmd()
	if msg == nil {
		return m
	}
	if batch, ok := msg.(tea.BatchMsg); ok {
		for _, subCmd := range batch {
			m = drainSubTabCmd(m, subCmd)
		}
		return m
	}
	if _, isTick := msg.(tickMsg); isTick {
		return m
	}
	next, nextCmd := m.Update(msg)
	m = next.(*ArtemisAppModel)
	if nextCmd != nil {
		return drainSubTabCmd(m, nextCmd)
	}
	return m
}

func newTestSubTabModel(uc *mockSubTabsUseCase, readOnly bool) *ArtemisAppModel {
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", readOnly)
	model.brokerInfo = "Apache ActiveMQ Artemis 2.39.0"
	m, _ := model.Update(tea.WindowSizeMsg{Width: 160, Height: 42})
	app := m.(*ArtemisAppModel)
	if len(uc.queues) > 0 {
		m, _ = app.Update(uc.queues)
		app = m.(*ArtemisAppModel)
	}
	return app
}

func TestRenderSparkline_UTF8AndASCIIAndEdgeCases(t *testing.T) {
	origProfile := lipgloss.ColorProfile()
	origASCII := isASCIIOutput()
	t.Cleanup(func() {
		lipgloss.SetColorProfile(origProfile)
		setTerminalASCIIMode(origASCII)
	})

	t.Run("UTF-8 8-level blocks", func(t *testing.T) {
		lipgloss.SetColorProfile(termenv.TrueColor)
		setTerminalASCIIMode(false)
		out := stripANSI(RenderSparkline([]float64{0, 1, 2, 3, 4, 5, 6, 7}, 8))
		want := "▁▂▃▄▅▆▇█"
		if out != want {
			t.Errorf("UTF-8 sparkline = %q, want %q", out, want)
		}
	})

	t.Run("ASCII fallback ramp", func(t *testing.T) {
		lipgloss.SetColorProfile(termenv.Ascii)
		setTerminalASCIIMode(true)
		out := stripANSI(RenderSparkline([]float64{0, 1, 2, 3, 4, 5, 6, 7}, 8))
		want := "._-=+*#@"
		if out != want {
			t.Errorf("ASCII sparkline = %q, want %q", out, want)
		}
		for _, r := range out {
			if r > 127 {
				t.Errorf("ASCII sparkline leaked non-ASCII rune %q in %q", r, out)
			}
		}
	})

	t.Run("width <= 0 returns empty", func(t *testing.T) {
		lipgloss.SetColorProfile(termenv.TrueColor)
		setTerminalASCIIMode(false)
		if got := RenderSparkline([]float64{1, 2, 3}, 0); got != "" {
			t.Errorf("width=0 expected empty, got %q", got)
		}
		if got := RenderSparkline([]float64{1, 2, 3}, -5); got != "" {
			t.Errorf("width=-5 expected empty, got %q", got)
		}
	})

	t.Run("empty slice returns dim placeholder", func(t *testing.T) {
		lipgloss.SetColorProfile(termenv.TrueColor)
		setTerminalASCIIMode(false)
		out := stripANSI(RenderSparkline(nil, 6))
		if len([]rune(out)) != 6 {
			t.Errorf("empty UTF-8 placeholder rune len = %d, want 6 (%q)", len([]rune(out)), out)
		}

		lipgloss.SetColorProfile(termenv.Ascii)
		setTerminalASCIIMode(true)
		outASCII := stripANSI(RenderSparkline([]float64{}, 6))
		if outASCII != "......" {
			t.Errorf("empty ASCII placeholder = %q, want %q", outASCII, "......")
		}
	})

	t.Run("single value and flat series without NaN", func(t *testing.T) {
		lipgloss.SetColorProfile(termenv.TrueColor)
		setTerminalASCIIMode(false)
		single := stripANSI(RenderSparkline([]float64{42}, 10))
		if single != "▄" {
			t.Errorf("single non-zero value = %q, want %q", single, "▄")
		}
		flatZero := stripANSI(RenderSparkline([]float64{0, 0, 0, 0}, 10))
		if flatZero != "▁▁▁▁" {
			t.Errorf("flat zero series = %q, want %q", flatZero, "▁▁▁▁")
		}
		flatConst := stripANSI(RenderSparkline([]float64{5, 5, 5}, 10))
		if flatConst != "▄▄▄" {
			t.Errorf("flat constant series = %q, want %q", flatConst, "▄▄▄")
		}
	})

	t.Run("tail-slicing when len(values) > width", func(t *testing.T) {
		lipgloss.SetColorProfile(termenv.TrueColor)
		vals := []float64{100, 100, 100, 1, 2, 3, 4}
		out := stripANSI(RenderSparkline(vals, 4))
		if len([]rune(out)) != 4 {
			t.Fatalf("expected 4 runes after tail-slicing, got %d (%q)", len([]rune(out)), out)
		}
		// Tail [1,2,3,4] should start at lowest block and end at highest block
		runes := []rune(out)
		if runes[0] != '▁' || runes[3] != '█' {
			t.Errorf("expected tail [1,2,3,4] to span ▁..█, got %q", out)
		}
	})

	t.Run("NaN and Inf values filtered safely without faking zeros", func(t *testing.T) {
		lipgloss.SetColorProfile(termenv.TrueColor)
		out := stripANSI(RenderSparkline([]float64{math.NaN(), math.Inf(1), 10, math.Inf(-1)}, 4))
		if len([]rune(out)) != 1 {
			t.Errorf("expected 1 rune (only finite value 10) for NaN/Inf input, got %d (%q)", len([]rune(out)), out)
		}
		allInvalid := stripANSI(RenderSparkline([]float64{math.NaN(), math.Inf(1), math.Inf(-1)}, 4))
		if allInvalid != "····" {
			t.Errorf("expected empty placeholder '····' for all-NaN/Inf input, got %q", allInvalid)
		}
	})
}

func TestRenderMetricSeriesCard(t *testing.T) {
	origProfile := lipgloss.ColorProfile()
	origASCII := isASCIIOutput()
	t.Cleanup(func() {
		lipgloss.SetColorProfile(origProfile)
		setTerminalASCIIMode(origASCII)
	})
	lipgloss.SetColorProfile(termenv.TrueColor)
	setTerminalASCIIMode(false)

	t.Run("empty series shows collecting placeholder", func(t *testing.T) {
		card := stripANSI(RenderMetricSeriesCard("MessageCount", "", nil, 44))
		if !strings.Contains(card, "MessageCount") || !strings.Contains(card, "Collecting samples...") {
			t.Errorf("expected title and collecting samples placeholder, got:\n%s", card)
		}
	})

	t.Run("populated series shows current min max delta and sparkline", func(t *testing.T) {
		cardPos := stripANSI(RenderMetricSeriesCard("MessageCount", "", []float64{10, 22}, 48))
		for _, want := range []string{"MessageCount", "22", "Min 10", "Max 22", "Δ +12", "▁█"} {
			if !strings.Contains(cardPos, want) {
				t.Errorf("positive delta card missing %q:\n%s", want, cardPos)
			}
		}

		cardNeg := stripANSI(RenderMetricSeriesCard("CPUUsage", "%", []float64{25.5, 22.5}, 48))
		for _, want := range []string{"CPUUsage", "22.5%", "Min 22.5%", "Max 25.5%", "Δ -3.0%"} {
			if !strings.Contains(cardNeg, want) {
				t.Errorf("negative delta card missing %q:\n%s", want, cardNeg)
			}
		}

		cardZero := stripANSI(RenderMetricSeriesCard("ConsumerCount", "", []float64{4, 4}, 48))
		if !strings.Contains(cardZero, "Δ 0") {
			t.Errorf("zero delta card missing 'Δ 0':\n%s", cardZero)
		}
	})

	t.Run("narrow width does not panic", func(t *testing.T) {
		for _, w := range []int{0, 8, 16, 24, 32} {
			out := RenderMetricSeriesCard("TotalMessagesAcknowledged", "", []float64{1, 2, 3}, w)
			if out == "" {
				t.Errorf("width %d returned empty card", w)
			}
		}
	})
}

func TestArtemisSubTabs_NavigationAndBottomBand(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.IN", Address: "ORDERS.IN", RoutingType: "ANYCAST", Pending: 5}},
			sysProps:   []domain.SystemProperty{{Key: "java.version", Value: "21.0.2"}},
			threads:    []domain.ThreadInfo{{ID: 1, Name: "main", State: "RUNNABLE"}},
		},
		queueOps:  []domain.JMXOperation{{Name: "countMessages", ReturnType: "long", Desc: "Count msgs"}},
		brokerOps: []domain.JMXOperation{{Name: "getVersion", ReturnType: "java.lang.String", Desc: "Version"}},
	}
	app := newTestSubTabModel(uc, false)

	// Switch to [2] Artemis JMX
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.activeTab != TabArtemisJMX || app.artemisJMXSubTab != jmxSubAttributes {
		t.Fatalf("expected TabArtemisJMX / jmxSubAttributes, got tab=%v sub=%v", app.activeTab, app.artemisJMXSubTab)
	}
	view := stripANSI(app.View())
	if !strings.Contains(view, "Section [Tab]:") || !strings.Contains(view, "Attributes") || !strings.Contains(view, "Operations") || !strings.Contains(view, "Chart") {
		t.Errorf("TabArtemisJMX missing Section [Tab]: bar:\n%s", view)
	}

	// Tab -> Operations (lazy loads queue ops)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.artemisJMXSubTab != jmxSubOperations {
		t.Fatalf("expected jmxSubOperations, got %v", app.artemisJMXSubTab)
	}
	if len(uc.listOpsCalls) != 1 || uc.listOpsCalls[0].targetType != "queue" || uc.listOpsCalls[0].queueName != "ORDERS.IN" {
		t.Errorf("expected lazy ListJMXOperations for queue ORDERS.IN, got %+v", uc.listOpsCalls)
	}

	// Right -> Chart
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyRight})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.artemisJMXSubTab != jmxSubChart {
		t.Fatalf("expected jmxSubChart after Right, got %v", app.artemisJMXSubTab)
	}

	// Left -> back to Operations
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyLeft})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.artemisJMXSubTab != jmxSubOperations {
		t.Fatalf("expected jmxSubOperations after Left, got %v", app.artemisJMXSubTab)
	}

	// Shift+Tab -> back to Attributes
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyShiftTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.artemisJMXSubTab != jmxSubAttributes {
		t.Fatalf("expected jmxSubAttributes after Shift+Tab, got %v", app.artemisJMXSubTab)
	}

	// Verify [3] JMX has independent sub-tab state
	app.artemisJMXSubTab = jmxSubChart
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("3")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.activeTab != TabJMX || app.brokerJMXSubTab != jmxSubAttributes {
		t.Fatalf("expected independent TabJMX starting on Attributes, got tab=%v sub=%v", app.activeTab, app.brokerJMXSubTab)
	}

	// Tab -> Broker Operations (lazy loads broker ops)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.brokerJMXSubTab != jmxSubOperations {
		t.Fatalf("expected brokerJMXSubTab == jmxSubOperations, got %v", app.brokerJMXSubTab)
	}
	lastCall := uc.listOpsCalls[len(uc.listOpsCalls)-1]
	if lastCall.targetType != "broker" {
		t.Errorf("expected broker ListJMXOperations call, got %+v", lastCall)
	}
	if app.artemisJMXSubTab != jmxSubChart {
		t.Errorf("switching broker sub-tab mutated artemisJMXSubTab to %v", app.artemisJMXSubTab)
	}

	// Switch to [4] Runtime and cycle Metrics -> System Properties -> Threads -> Metrics
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("4")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.activeTab != TabRuntime || app.runtimeSubTab != runtimeSubMetrics {
		t.Fatalf("expected TabRuntime / runtimeSubMetrics, got tab=%v sub=%v", app.activeTab, app.runtimeSubTab)
	}

	// Verify redundant hardcoded subTabs line was removed from renderRuntimeDashboard
	runtimeView := stripANSI(app.View())
	if strings.Contains(runtimeView, "System properties | [Metrics] | Threads") {
		t.Errorf("expected duplicate hardcoded Runtime sub-tabs line to be removed, found it in:\n%s", runtimeView)
	}
	if !strings.Contains(runtimeView, "Section [Tab]:") || !strings.Contains(runtimeView, "System Properties") || !strings.Contains(runtimeView, "Threads") {
		t.Errorf("TabRuntime missing Section [Tab]: bar:\n%s", runtimeView)
	}

	// Tab -> System Properties (lazy loads)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.runtimeSubTab != runtimeSubSysProps {
		t.Fatalf("expected runtimeSubSysProps, got %v", app.runtimeSubTab)
	}
	if uc.sysPropsCalls == 0 {
		t.Errorf("expected GetSystemProperties lazy load when entering System Properties")
	}

	// Tab -> Threads (lazy loads)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.runtimeSubTab != runtimeSubThreads {
		t.Fatalf("expected runtimeSubThreads, got %v", app.runtimeSubTab)
	}
	if uc.threadsCalls == 0 {
		t.Errorf("expected GetThreads lazy load when entering Threads")
	}

	// Shift+Tab -> back to System Properties
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyShiftTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.runtimeSubTab != runtimeSubSysProps {
		t.Fatalf("expected runtimeSubSysProps after Shift+Tab, got %v", app.runtimeSubTab)
	}
}

func TestArtemisSubTabs_JMXOperations_ZeroArgAndParameterizedAndReadOnlyGuard(t *testing.T) {
	ops := []domain.JMXOperation{
		{
			Name:       "countMessages",
			ReturnType: "long",
			Desc:       "Count messages in queue",
			Args:       nil,
		},
		{
			Name:       "listMessagesAsJSON",
			ReturnType: "java.lang.String",
			Desc:       "List messages with typed parameters",
			Args: []domain.JMXOperationArg{
				{Name: "limit", Type: "int", Desc: "max count"},
				{Name: "offset", Type: "long", Desc: "start offset"},
				{Name: "includeBody", Type: "boolean", Desc: "include body"},
				{Name: "weight", Type: "double", Desc: "threshold"},
				{Name: "filter", Type: "java.lang.String", Desc: "SQL filter"},
			},
		},
		{
			Name:       "pause",
			ReturnType: "void",
			Desc:       "Pause queue delivery",
			Args:       nil,
		},
	}

	t.Run("zero-arg direct execution and Esc close", func(t *testing.T) {
		uc := &mockSubTabsUseCase{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "artemis",
				queues:     []domain.Queue{{Name: "ORDERS.IN", RoutingType: "ANYCAST"}},
			},
			queueOps: ops,
			execRes:  "42",
		}
		app := newTestSubTabModel(uc, false)

		// Enter [2] Artemis JMX -> Tab to Operations
		m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
		m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

		opsView := stripANSI(app.View())
		if !strings.Contains(opsView, "countMessages") || !strings.Contains(opsView, "listMessagesAsJSON") {
			t.Fatalf("Operations table missing listed operations:\n%s", opsView)
		}

		// Press Enter on row 0 (countMessages - 0 args)
		m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

		if len(uc.execOpsCalls) != 1 {
			t.Fatalf("expected 1 ExecuteJMXOperation call, got %d", len(uc.execOpsCalls))
		}
		call := uc.execOpsCalls[0]
		if call.targetType != "queue" || call.queueName != "ORDERS.IN" || call.routingType != "ANYCAST" || call.operation != "countMessages()" || len(call.args) != 0 {
			t.Errorf("unexpected zero-arg exec call: %+v", call)
		}
		if !app.jmxOpResultOpen {
			t.Fatalf("expected jmxOpResultOpen == true after execution")
		}
		resView := stripANSI(app.View())
		if !strings.Contains(resView, "Operation Result:") || !strings.Contains(resView, "42") {
			t.Errorf("result viewport missing title or payload:\n%s", resView)
		}

		// Esc closes result viewport and remains on Operations sub-tab
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
		app = m.(*ArtemisAppModel)
		if app.jmxOpResultOpen {
			t.Errorf("expected Esc to close jmxOpResultOpen")
		}
		if app.activeTab != TabArtemisJMX || app.artemisJMXSubTab != jmxSubOperations {
			t.Errorf("expected to remain on TabArtemisJMX Operations, got tab=%v sub=%v", app.activeTab, app.artemisJMXSubTab)
		}
	})

	t.Run("parameterized operation popup form with typed arg conversion", func(t *testing.T) {
		uc := &mockSubTabsUseCase{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "artemis",
				queues:     []domain.Queue{{Name: "ORDERS.IN", RoutingType: "MULTICAST"}},
			},
			queueOps: ops,
			execRes:  `[{"messageID":101}]`,
		}
		app := newTestSubTabModel(uc, false)

		// Enter [2] Artemis JMX -> Tab to Operations
		m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
		m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

		// Move down to row 1 (listMessagesAsJSON - 5 typed args)
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyDown})
		app = m.(*ArtemisAppModel)

		// Enter opens dynamic popupForm
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = m.(*ArtemisAppModel)
		if app.currentState != artemisStateJMXOpExec {
			t.Fatalf("expected artemisStateJMXOpExec, got %v", app.currentState)
		}
		if len(app.popupForm.FieldLabels) != 5 {
			t.Fatalf("expected 5 form fields, got %d (%v)", len(app.popupForm.FieldLabels), app.popupForm.FieldLabels)
		}

		// Fill 5 typed fields: int=10, long=9000000000, bool=true, double=3.5, string="priority>4"
		fieldValues := []string{"10", "9000000000", "true", "3.5", "priority>4"}
		var cur tea.Model = app
		for i, val := range fieldValues {
			cur, _ = typeString(cur, val)
			if i < len(fieldValues)-1 {
				cur, _ = cur.Update(tea.KeyMsg{Type: tea.KeyTab})
			}
		}
		// Enter focuses OK button, second Enter submits
		cur, _ = cur.Update(tea.KeyMsg{Type: tea.KeyEnter})
		cur, cmd = cur.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = drainSubTabCmd(cur.(*ArtemisAppModel), cmd)

		if app.currentState != artemisStateList {
			t.Fatalf("expected popup closed to artemisStateList, got %v", app.currentState)
		}
		if app.err != nil {
			t.Fatalf("unexpected error on typed arg submission: %v", app.err)
		}
		if len(uc.execOpsCalls) != 1 {
			t.Fatalf("expected 1 ExecuteJMXOperation call, got %d", len(uc.execOpsCalls))
		}
		if uc.execOpsCalls[0].operation != "listMessagesAsJSON(int,long,boolean,double,java.lang.String)" {
			t.Errorf("operation signature = %q, want %q", uc.execOpsCalls[0].operation, "listMessagesAsJSON(int,long,boolean,double,java.lang.String)")
		}
		gotArgs := uc.execOpsCalls[0].args
		if len(gotArgs) != 5 {
			t.Fatalf("expected 5 args, got %d", len(gotArgs))
		}
		if v, ok := gotArgs[0].(int); !ok || v != 10 {
			t.Errorf("arg[0] = %T(%v), want int(10)", gotArgs[0], gotArgs[0])
		}
		if v, ok := gotArgs[1].(int64); !ok || v != 9000000000 {
			t.Errorf("arg[1] = %T(%v), want int64(9000000000)", gotArgs[1], gotArgs[1])
		}
		if v, ok := gotArgs[2].(bool); !ok || !v {
			t.Errorf("arg[2] = %T(%v), want bool(true)", gotArgs[2], gotArgs[2])
		}
		if v, ok := gotArgs[3].(float64); !ok || v != 3.5 {
			t.Errorf("arg[3] = %T(%v), want float64(3.5)", gotArgs[3], gotArgs[3])
		}
		if v, ok := gotArgs[4].(string); !ok || v != "priority>4" {
			t.Errorf("arg[4] = %T(%v), want string(priority>4)", gotArgs[4], gotArgs[4])
		}
		if !app.jmxOpResultOpen || !strings.Contains(stripANSI(app.View()), `[{"messageID":101}]`) {
			t.Errorf("expected result viewport open with JSON response")
		}
	})

	t.Run("invalid typed arg sets error and skips execution", func(t *testing.T) {
		uc := &mockSubTabsUseCase{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "artemis",
				queues:     []domain.Queue{{Name: "ORDERS.IN", RoutingType: "ANYCAST"}},
			},
			queueOps: ops,
		}
		app := newTestSubTabModel(uc, false)
		m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
		m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyDown})
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})

		// Enter non-integer in first field (limit: int)
		cur, _ := typeString(m, "not-an-int")
		cur, _ = cur.Update(tea.KeyMsg{Type: tea.KeyEnter})
		cur, cmd = cur.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = drainSubTabCmd(cur.(*ArtemisAppModel), cmd)

		if app.err == nil || !strings.Contains(app.err.Error(), "invalid argument") {
			t.Errorf("expected invalid argument error, got %v", app.err)
		}
		if len(uc.execOpsCalls) != 0 {
			t.Errorf("expected 0 ExecuteJMXOperation calls on invalid arg, got %d", len(uc.execOpsCalls))
		}
	})

	t.Run("readOnly guard allows get/list/is/count and blocks mutating ops", func(t *testing.T) {
		if !isReadOnlyJMXOperation("getAddress") || !isReadOnlyJMXOperation("listConsumersAsJSON") ||
			!isReadOnlyJMXOperation("isPaused") || !isReadOnlyJMXOperation("countMessages") {
			t.Errorf("expected get/list/is/count prefixes to be allowed in read-only mode")
		}
		if isReadOnlyJMXOperation("pause") || isReadOnlyJMXOperation("removeMessages") || isReadOnlyJMXOperation("expireMessage") {
			t.Errorf("expected mutating operations to be rejected in read-only mode")
		}

		uc := &mockSubTabsUseCase{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "artemis",
				queues:     []domain.Queue{{Name: "ORDERS.IN", RoutingType: "ANYCAST"}},
			},
			queueOps: ops,
			execRes:  "7",
		}
		app := newTestSubTabModel(uc, true) // readOnly == true

		m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
		m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

		// Row 0 (countMessages) -> ALLOWED in read-only mode
		m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
		if len(uc.execOpsCalls) != 1 || uc.execOpsCalls[0].operation != "countMessages()" {
			t.Fatalf("expected read-only countMessages() to execute, calls=%+v", uc.execOpsCalls)
		}
		// Close result viewport
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
		app = m.(*ArtemisAppModel)

		// Move to Row 2 (pause) -> BLOCKED in read-only mode
		m, _ = app.Update(tea.KeyMsg{Type: tea.KeyDown})
		m, _ = m.Update(tea.KeyMsg{Type: tea.KeyDown})
		m, cmd = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
		app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

		if len(uc.execOpsCalls) != 1 {
			t.Fatalf("mutating operation 'pause' must NOT call ExecuteJMXOperation in read-only mode, calls=%+v", uc.execOpsCalls)
		}
		if app.err == nil || !strings.Contains(strings.ToLower(app.err.Error()), "read-only") {
			t.Errorf("expected read-only warning error, got %v", app.err)
		}
		// Must still show Connected (not Disconnected) for read-only warning
		if strings.Contains(stripANSI(app.View()), "Disconnected") {
			t.Errorf("read-only notice should not mark connection as Disconnected")
		}
	})
}

func TestArtemisSubTabs_ChartRingBufferAndClear(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.IN", RoutingType: "ANYCAST"}},
		},
	}
	app := newTestSubTabModel(uc, false)
	app.selectedQueue = "ORDERS.IN"

	// Push 75 queue samples -> ring buffer caps at 60 and keeps latest 60
	for i := 1; i <= 75; i++ {
		m, _ := app.Update(&domain.QueueDetail{
			Name:            "ORDERS.IN",
			QueueSize:       int64(i),
			ConsumerCount:   int64(i % 5),
			EnqueueCount:    int64(i * 10),
			DequeueCount:    int64(i * 9),
			DeliveringCount: int64(i % 3),
		})
		app = m.(*ArtemisAppModel)
	}
	if len(app.queueChartHistory.MessageCount) != chartHistoryMax {
		t.Fatalf("queue chart ring buffer len = %d, want %d", len(app.queueChartHistory.MessageCount), chartHistoryMax)
	}
	if app.queueChartHistory.MessageCount[0] != 16 || app.queueChartHistory.MessageCount[59] != 75 {
		t.Errorf("expected ring buffer window [16..75], got [%v..%v]",
			app.queueChartHistory.MessageCount[0], app.queueChartHistory.MessageCount[59])
	}

	// Render [2] Artemis JMX -> Chart sub-tab
	app.activeTab = TabArtemisJMX
	app.artemisJMXSubTab = jmxSubChart
	qChartView := stripANSI(app.View())
	for _, metric := range []string{"MessageCount", "ConsumerCount", "MessagesAdded", "MessagesAcknowledged", "DeliveringCount", "Samples: 60/60"} {
		if !strings.Contains(qChartView, metric) {
			t.Errorf("queue chart view missing %q:\n%s", metric, qChartView)
		}
	}

	// Press 'c' to clear queue chart history
	m, _ := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	app = m.(*ArtemisAppModel)
	if len(app.queueChartHistory.MessageCount) != 0 {
		t.Errorf("expected queue chart history cleared after 'c', got len=%d", len(app.queueChartHistory.MessageCount))
	}
	if strings.Contains(stripANSI(app.View()), "Disconnected") {
		t.Errorf("clearing chart history should not mark connection Disconnected")
	}

	// Switching inspected queue target resets queueChartHistory cleanly
	m, _ = app.Update(&domain.QueueDetail{Name: "ORDERS.IN", QueueSize: 10})
	app = m.(*ArtemisAppModel)
	m, _ = app.Update(&domain.QueueDetail{Name: "ORDERS.OUT", QueueSize: 99})
	app = m.(*ArtemisAppModel)
	if app.queueChartTarget != "ORDERS.OUT" || len(app.queueChartHistory.MessageCount) != 1 || app.queueChartHistory.MessageCount[0] != 99 {
		t.Errorf("expected queue target switch to reset history to [99], got target=%q series=%v", app.queueChartTarget, app.queueChartHistory.MessageCount)
	}

	// Broker chart ring buffer (70 samples -> capped at 60) + 'c' clear
	for i := 1; i <= 70; i++ {
		m, _ = app.Update(brokerStatsMsg(domain.BrokerStats{
			TotalEnqueueCount:  int64(i * 100),
			TotalDequeueCount:  int64(i * 80),
			TotalConsumerCount: int64(i),
			CPUUsage:           float64(i % 50),
			MemoryPercentUsage: i % 80,
		}))
		app = m.(*ArtemisAppModel)
	}
	if len(app.brokerChartHistory.TotalMessageCount) != chartHistoryMax {
		t.Fatalf("broker chart ring buffer len = %d, want %d", len(app.brokerChartHistory.TotalMessageCount), chartHistoryMax)
	}

	app.activeTab = TabJMX
	app.brokerJMXSubTab = jmxSubChart
	bChartView := stripANSI(app.View())
	for _, metric := range []string{"TotalMessageCount", "TotalMessagesAdded", "TotalMessagesAcknowledged", "TotalConsumerCount", "CPUUsage", "MemoryPercentUsage", "Samples: 60/60"} {
		if !strings.Contains(bChartView, metric) {
			t.Errorf("broker chart view missing %q:\n%s", metric, bChartView)
		}
	}

	// Narrow terminal rendering does not panic
	m, _ = app.Update(tea.WindowSizeMsg{Width: 50, Height: 30})
	app = m.(*ArtemisAppModel)
	if narrow := stripANSI(app.View()); !strings.Contains(narrow, "CPUUsage") {
		t.Errorf("narrow broker chart view missing CPUUsage:\n%s", narrow)
	}

	// Press 'c' clears broker chart history
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("c")})
	app = m.(*ArtemisAppModel)
	if len(app.brokerChartHistory.TotalMessageCount) != 0 {
		t.Errorf("expected broker chart history cleared after 'c', got len=%d", len(app.brokerChartHistory.TotalMessageCount))
	}
}

func TestArtemisSubTabs_SystemProperties_FilterAndTwoStepEsc(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			sysProps: []domain.SystemProperty{
				{Key: "user.timezone", Value: "Asia/Seoul"},
				{Key: "artemis.instance", Value: "/var/lib/artemis"},
				{Key: "java.version", Value: "21.0.4"},
			},
		},
	}
	app := newTestSubTabModel(uc, false)

	// Switch to [4] Runtime -> Tab to System Properties
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("4")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

	if app.runtimeSubTab != runtimeSubSysProps {
		t.Fatalf("expected runtimeSubSysProps, got %v", app.runtimeSubTab)
	}
	// Verify sorted order
	if len(app.sysProps) != 3 || app.sysProps[0].Key != "artemis.instance" || app.sysProps[2].Key != "user.timezone" {
		t.Fatalf("expected system properties sorted by Key, got %+v", app.sysProps)
	}

	// Press '/' to activate live filter
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	app = m.(*ArtemisAppModel)
	if !app.sysPropsFiltering {
		t.Fatalf("expected sysPropsFiltering == true after '/'")
	}

	// Type "seoul" (matches Value case-insensitively) — includes 'q'? test typing 'q' too then backspace!
	var cur tea.Model = app
	cur, _ = typeString(cur, "seoul")
	app = cur.(*ArtemisAppModel)
	if app.sysPropsFilter != "seoul" {
		t.Fatalf("expected filter 'seoul', got %q", app.sysPropsFilter)
	}
	filtered := app.getFilteredSysProps()
	if len(filtered) != 1 || filtered[0].Key != "user.timezone" {
		t.Fatalf("expected 1 filtered property (user.timezone), got %+v", filtered)
	}
	view := stripANSI(app.View())
	if !strings.Contains(view, "(1 / 3)") || !strings.Contains(view, "Asia/Seoul") {
		t.Errorf("filtered view missing count or matched row:\n%s", view)
	}

	// Verify pressing 'q' while filtering appends 'q' instead of quitting!
	m, quitCmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("q")})
	app = m.(*ArtemisAppModel)
	if quitCmd != nil {
		t.Errorf("expected 'q' during sysPropsFiltering NOT to emit tea.Quit")
	}
	if app.sysPropsFilter != "seoulq" {
		t.Errorf("expected 'q' appended to filter, got %q", app.sysPropsFilter)
	}
	// Backspace removes 'q'
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	app = m.(*ArtemisAppModel)
	if app.sysPropsFilter != "seoul" {
		t.Errorf("expected backspace to restore 'seoul', got %q", app.sysPropsFilter)
	}

	// Enter locks filter
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if app.sysPropsFiltering {
		t.Errorf("expected Enter to lock filter (sysPropsFiltering == false)")
	}
	if app.sysPropsFilter != "seoul" {
		t.Errorf("expected filter value preserved after Enter, got %q", app.sysPropsFilter)
	}

	// First Esc clears filter first and stays on Runtime -> System Properties
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	app = m.(*ArtemisAppModel)
	if app.sysPropsFilter != "" {
		t.Errorf("expected first Esc to clear filter, got %q", app.sysPropsFilter)
	}
	if app.activeTab != TabRuntime || app.runtimeSubTab != runtimeSubSysProps {
		t.Errorf("expected first Esc to stay on TabRuntime System Properties, got tab=%v sub=%v", app.activeTab, app.runtimeSubTab)
	}
	if len(app.getFilteredSysProps()) != 3 {
		t.Errorf("expected all 3 properties restored after clearing filter")
	}

	// Second Esc returns to [1] Artemis
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.activeTab != TabArtemis {
		t.Errorf("expected second Esc to return to TabArtemis, got %v", app.activeTab)
	}
}

func TestArtemisSubTabs_Threads_SummaryAndStackTraceDetail(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			threads: []domain.ThreadInfo{
				{
					ID:           1,
					Name:         "artemis-worker-1",
					State:        "RUNNABLE",
					BlockedCount: 2,
					WaitedCount:  15,
					LockName:     "",
					InNative:     true,
					StackTrace: []string{
						"org.apache.activemq.artemis.core.server.QueueImpl.deliver(QueueImpl.java:1420)",
						"java.base/java.lang.Thread.run(Thread.java:1583)",
					},
				},
				{ID: 2, Name: "gc-monitor", State: "WAITING", WaitedCount: 100, LockName: "java.lang.Object@1a2b"},
				{ID: 3, Name: "heartbeat-timer", State: "TIMED_WAITING", WaitedCount: 42},
				{ID: 4, Name: "tx-committer", State: "BLOCKED", BlockedCount: 9, LockName: "JournalLock@9f8e"},
				{ID: 5, Name: "netty-epoll-1", State: "RUNNABLE"},
			},
		},
	}
	app := newTestSubTabModel(uc, false)

	// Switch to [4] Runtime -> Tab twice to Threads
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("4")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

	if app.runtimeSubTab != runtimeSubThreads {
		t.Fatalf("expected runtimeSubThreads, got %v", app.runtimeSubTab)
	}

	view := stripANSI(app.View())
	for _, want := range []string{
		"JVM Threads (5)",
		"RUNNABLE: 2",
		"WAITING: 1",
		"TIMED_WAITING: 1",
		"BLOCKED: 1",
		"artemis-worker-1",
		"tx-committer",
		"JournalLock@9f8e",
	} {
		if !strings.Contains(view, want) {
			t.Errorf("Threads view missing %q:\n%s", want, view)
		}
	}

	// Press Enter on thread 0 -> opens stack trace detail viewport
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if !app.threadDetailOpen {
		t.Fatalf("expected threadDetailOpen == true after Enter")
	}
	detailView := stripANSI(app.View())
	for _, want := range []string{
		"Thread #1: artemis-worker-1",
		"State:         RUNNABLE",
		"In Native:     true",
		"QueueImpl.deliver(QueueImpl.java:1420)",
		"Thread.run(Thread.java:1583)",
	} {
		if !strings.Contains(detailView, want) {
			t.Errorf("Thread detail viewport missing %q:\n%s", want, detailView)
		}
	}

	// Esc closes detail viewport and stays on Threads sub-tab
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	app = m.(*ArtemisAppModel)
	if app.threadDetailOpen {
		t.Errorf("expected Esc to close threadDetailOpen")
	}
	if app.activeTab != TabRuntime || app.runtimeSubTab != runtimeSubThreads {
		t.Errorf("expected to stay on TabRuntime Threads after closing detail, got tab=%v sub=%v", app.activeTab, app.runtimeSubTab)
	}

	// Move to thread without stack trace (row 1) and verify empty stack trace message
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyDown})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = m.(*ArtemisAppModel)
	if !strings.Contains(stripANSI(app.View()), "(no stack trace frames)") {
		t.Errorf("expected '(no stack trace frames)' for thread with empty stack trace:\n%s", stripANSI(app.View()))
	}
}

func TestFormatJMXOperationSignature_AndOverloadedExecution(t *testing.T) {
	zeroArg := domain.JMXOperation{Name: "pause", ReturnType: "void"}
	if got := formatJMXOperationSignature(zeroArg); got != "pause()" {
		t.Errorf("zero-arg signature = %q, want %q", got, "pause()")
	}

	overloaded := domain.JMXOperation{
		Name:       "countMessages",
		ReturnType: "long",
		Args: []domain.JMXOperationArg{
			{Name: "filter", Type: "java.lang.String"},
		},
	}
	if got := formatJMXOperationSignature(overloaded); got != "countMessages(java.lang.String)" {
		t.Errorf("overloaded signature = %q, want %q", got, "countMessages(java.lang.String)")
	}

	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.IN", RoutingType: "ANYCAST"}},
		},
		queueOps: []domain.JMXOperation{overloaded, zeroArg},
		execRes:  "12",
	}
	app := newTestSubTabModel(uc, false)

	// Switch to [2] Artemis JMX -> Operations
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyTab})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

	// Execute overloaded countMessages(java.lang.String)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEnter})
	cur, _ := typeString(m, "priority>4")
	cur, _ = cur.Update(tea.KeyMsg{Type: tea.KeyEnter})
	cur, cmd = cur.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = drainSubTabCmd(cur.(*ArtemisAppModel), cmd)

	if len(uc.execOpsCalls) != 1 || uc.execOpsCalls[0].operation != "countMessages(java.lang.String)" {
		t.Fatalf("expected countMessages(java.lang.String) call, got %+v", uc.execOpsCalls)
	}
	if app.jmxOpResultTitle != "countMessages(priority>4)" {
		t.Errorf("expected readable result title 'countMessages(priority>4)', got %q", app.jmxOpResultTitle)
	}

	// Close overlay, move to pause() (mutating 0-arg op requires explicit 'y' confirmation), confirm & execute
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyDown})
	m, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if !m.(*ArtemisAppModel).jmxOpConfirmPending {
		t.Fatalf("expected mutating 0-arg pause() to prompt for confirmation")
	}
	m, cmd = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)

	if len(uc.execOpsCalls) != 2 || uc.execOpsCalls[1].operation != "pause()" {
		t.Fatalf("expected pause() call, got %+v", uc.execOpsCalls)
	}
	if app.jmxOpResultTitle != "pause()" {
		t.Errorf("expected readable result title 'pause()', got %q", app.jmxOpResultTitle)
	}
}

func TestArtemisJMX_QueueCursorSyncAndCacheClearOnTab2(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues: []domain.Queue{
				{Name: "ORDERS.IN", RoutingType: "ANYCAST", Pending: 5},
				{Name: "PAYMENTS.OUT", RoutingType: "ANYCAST", Paused: true, Pending: 9},
			},
		},
		queueOps: []domain.JMXOperation{{Name: "countMessages", ReturnType: "long"}},
	}
	app := newTestSubTabModel(uc, false)

	// Press '2' with cursor on row 0 -> ORDERS.IN
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.selectedQueue != "ORDERS.IN" {
		t.Fatalf("expected selectedQueue=ORDERS.IN, got %q", app.selectedQueue)
	}
	// Populate cached queueOps and selectedQueueDetail
	app.queueOps = []domain.JMXOperation{{Name: "staleOp", ReturnType: "void"}}
	app.queueOpsTable.SetRows(app.buildJMXOpsRows(app.queueOps))
	app.selectedQueueDetail = &domain.QueueDetail{Name: "ORDERS.IN", QueueSize: 5}

	// Return to [1] Artemis, move cursor down to row 1 ([PAUSED] PAYMENTS.OUT), press '2'
	m, cmd = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("1")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyDown})
	app = m.(*ArtemisAppModel)

	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("2")})
	app = m.(*ArtemisAppModel)
	if app.selectedQueue != "PAYMENTS.OUT" {
		t.Fatalf("expected selectedQueue synced to PAYMENTS.OUT (stripped [PAUSED]), got %q", app.selectedQueue)
	}
	if app.queueOps != nil {
		t.Errorf("expected stale queueOps cleared on queue change, got %+v", app.queueOps)
	}
	if len(app.queueOpsTable.Rows()) != 0 {
		t.Errorf("expected queueOpsTable rows cleared on queue change, got %d", len(app.queueOpsTable.Rows()))
	}
	if app.selectedQueueDetail != nil {
		t.Errorf("expected stale selectedQueueDetail cleared on queue change, got %+v", app.selectedQueueDetail)
	}
}

func TestArtemisOverlays_QuitWithQ(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.IN", RoutingType: "ANYCAST"}},
			threads:    []domain.ThreadInfo{{ID: 1, Name: "main", State: "RUNNABLE"}},
		},
	}

	t.Run("jmxOpResultOpen quits on q", func(t *testing.T) {
		app := newTestSubTabModel(uc, false)
		app.activeTab = TabArtemisJMX
		app.jmxOpResultOpen = true

		_, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("q")})
		if cmd == nil {
			t.Fatalf("expected tea.Quit cmd on 'q' in jmxOpResultOpen overlay, got nil")
		}
		if _, ok := cmd().(tea.QuitMsg); !ok {
			t.Errorf("expected tea.QuitMsg from cmd(), got %T", cmd())
		}
	})

	t.Run("threadDetailOpen quits on q", func(t *testing.T) {
		app := newTestSubTabModel(uc, false)
		app.activeTab = TabRuntime
		app.threadDetailOpen = true

		_, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("q")})
		if cmd == nil {
			t.Fatalf("expected tea.Quit cmd on 'q' in threadDetailOpen overlay, got nil")
		}
		if _, ok := cmd().(tea.QuitMsg); !ok {
			t.Errorf("expected tea.QuitMsg from cmd(), got %T", cmd())
		}
	})
}

func TestArtemisTransientUIErrors_KeepConnectedStatus(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			queues:     []domain.Queue{{Name: "ORDERS.IN", RoutingType: "ANYCAST"}},
		},
	}
	app := newTestSubTabModel(uc, false)

	transientCases := []struct {
		err        error
		wantSymbol string
	}{
		{errors.New("invalid argument limit: expected int"), "⚠"},
		{errors.New("payload copied to clipboard"), "✔"},
		{errors.New("failed to copy to clipboard: no xclip"), "⚠"},
		{errors.New("operation failed: timeout"), "⚠"},
		{errors.New("snapshot saved to artemis_snapshot.txt"), "✔"},
	}

	for _, tc := range transientCases {
		app.err = tc.err
		view := stripANSI(app.View())
		if strings.Contains(view, "Disconnected") {
			t.Errorf("transient error %q must keep Connected status, got Disconnected:\n%s", tc.err, view)
		}
		if !strings.Contains(view, "Connected") {
			t.Errorf("transient error %q missing Connected status:\n%s", tc.err, view)
		}
		if !strings.Contains(view, tc.wantSymbol) {
			t.Errorf("transient error %q expected footer symbol %q:\n%s", tc.err, tc.wantSymbol, view)
		}
	}

	// Non-transient connection error must show Disconnected
	app.err = errors.New("dial tcp 127.0.0.1:8161: connection refused")
	if view := stripANSI(app.View()); !strings.Contains(view, "Disconnected") {
		t.Errorf("connection error should show Disconnected:\n%s", view)
	}
}

func TestConvertJMXArg_ShortAndByte(t *testing.T) {
	t.Run("short valid and invalid", func(t *testing.T) {
		for _, typ := range []string{"short", "java.lang.Short"} {
			v, err := convertJMXArg("32767", typ)
			if err != nil {
				t.Fatalf("convertJMXArg(32767, %s) unexpected err: %v", typ, err)
			}
			if s, ok := v.(int16); !ok || s != 32767 {
				t.Errorf("convertJMXArg(32767, %s) = %T(%v), want int16(32767)", typ, v, v)
			}
			if _, err := convertJMXArg("40000", typ); err == nil {
				t.Errorf("convertJMXArg(40000, %s) expected overflow error, got nil", typ)
			}
			if _, err := convertJMXArg("abc", typ); err == nil {
				t.Errorf("convertJMXArg(abc, %s) expected parse error, got nil", typ)
			}
		}
	})

	t.Run("byte valid and invalid", func(t *testing.T) {
		for _, typ := range []string{"byte", "java.lang.Byte"} {
			v, err := convertJMXArg("-128", typ)
			if err != nil {
				t.Fatalf("convertJMXArg(-128, %s) unexpected err: %v", typ, err)
			}
			if b, ok := v.(int8); !ok || b != -128 {
				t.Errorf("convertJMXArg(-128, %s) = %T(%v), want int8(-128)", typ, v, v)
			}
			if _, err := convertJMXArg("200", typ); err == nil {
				t.Errorf("convertJMXArg(200, %s) expected overflow error, got nil", typ)
			}
			if _, err := convertJMXArg("xyz", typ); err == nil {
				t.Errorf("convertJMXArg(xyz, %s) expected parse error, got nil", typ)
			}
		}
	})
}

func TestRenderDonutChart_GradientThresholdsAndFallbacks(t *testing.T) {
	origProfile := lipgloss.ColorProfile()
	origASCII := isASCIIOutput()
	t.Cleanup(func() {
		lipgloss.SetColorProfile(origProfile)
		setTerminalASCIIMode(origASCII)
	})
	lipgloss.SetColorProfile(termenv.TrueColor)
	setTerminalASCIIMode(false)

	containsBraille := func(s string) bool {
		for _, r := range s {
			if r >= 0x2800 && r <= 0x28FF {
				return true
			}
		}
		return false
	}

	t.Run("normal warning and danger TrueColor Braille donuts", func(t *testing.T) {
		cases := []struct {
			name      string
			pct       float64
			primary   string
			secondary string
		}{
			{"normal <70%", 22.91, "22.91%", "Disk Used"},
			{"warning 70-85%", 78.5, "78.50 MiB", "Used"},
			{"danger >=85%", 92.0, "92.00%", "Disk Used"},
		}
		for _, tc := range cases {
			raw := RenderDonutChart("Usage", tc.pct, tc.primary, tc.secondary, 34, false)
			plain := stripANSI(raw)
			if !containsBraille(plain) {
				t.Errorf("%s: expected Braille subpixel runes in donut:\n%s", tc.name, plain)
			}
			for _, want := range []string{"Usage", tc.primary, tc.secondary, "Used", "Free"} {
				if !strings.Contains(plain, want) {
					t.Errorf("%s: donut missing %q:\n%s", tc.name, want, plain)
				}
			}
		}
	})

	t.Run("clamping out-of-range and NaN percents does not panic", func(t *testing.T) {
		for _, pct := range []float64{-25, 0, 100, 150, math.NaN(), math.Inf(1)} {
			out := stripANSI(RenderDonutChart("Clamp", pct, "0.00 MiB", "Used", 30, false))
			if !strings.Contains(out, "Clamp") || !strings.Contains(out, "0.00 MiB") {
				t.Errorf("pct=%v rendered unexpectedly:\n%s", pct, out)
			}
		}
	})

	t.Run("ASCII fallback produces pure ASCII progress bar", func(t *testing.T) {
		out := stripANSI(RenderDonutChart("Disk Used", 50.0, "50.00%", "Disk Used", 32, true))
		if containsBraille(out) {
			t.Errorf("ASCII fallback must not contain Braille runes:\n%s", out)
		}
		for _, r := range out {
			if r > 127 {
				t.Errorf("ASCII fallback leaked non-ASCII rune %q in:\n%s", r, out)
			}
		}
		for _, want := range []string{"Disk Used", "50.00%", "Used", "Free", "["} {
			if !strings.Contains(out, want) {
				t.Errorf("ASCII fallback missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("narrow width < 22 falls back gracefully without panic", func(t *testing.T) {
		for _, w := range []int{0, 10, 18, 21} {
			out := stripANSI(RenderDonutChart("Address Memory Used", 40.0, "4.00 MiB", "Used", w, false))
			if containsBraille(out) {
				t.Errorf("width=%d should use progress bar fallback, not Braille:\n%s", w, out)
			}
			if !strings.Contains(out, "4.00 MiB") || !strings.Contains(out, "Free") {
				t.Errorf("width=%d fallback missing expected labels:\n%s", w, out)
			}
		}
	})
}

func TestFormatProtocolBadge(t *testing.T) {
	origProfile := lipgloss.ColorProfile()
	t.Cleanup(func() {
		lipgloss.SetColorProfile(origProfile)
	})
	lipgloss.SetColorProfile(termenv.TrueColor)

	for _, proto := range []string{"ARTEMIS", "AMQP", "MQTT", "STOMP", "HORNETQ", "CORE"} {
		out := stripANSI(FormatProtocolBadge(strings.ToLower(proto)))
		if !strings.Contains(out, proto) {
			t.Errorf("FormatProtocolBadge(%q) = %q, expected %q", proto, out, proto)
		}
	}
	if got := FormatProtocolBadge("   "); got != "" {
		t.Errorf("FormatProtocolBadge(blank) = %q, want empty", got)
	}
}

func TestArtemisStatusView_DashboardCardsAcceptorsAndNetworkToggle(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			brokerInfo: "Apache ActiveMQ Artemis 2.55.0",
			brokerStats: domain.BrokerStats{
				BrokerName: "0.0.0.0",
				Uptime:     "2 days, 4 hours",
			},
			brokerStatus: domain.BrokerStatus{
				Version:                   "2.55.0",
				Uptime:                    "2 days, 4 hours",
				Started:                   true,
				HAPolicy:                  "LiveOnlyPolicy",
				Backup:                    false,
				Clustered:                 false,
				ReplicaSync:               false,
				ConnectionCount:           12,
				AddressMemoryUsageBytes:   15 * 1024 * 1024,
				AddressMemoryUsagePercent: 18,
				GlobalMaxSizeBytes:        100 * 1024 * 1024,
				DiskStoreUsagePercent:     22.91,
			},
			acceptors: []domain.Acceptor{
				{
					Name:      "amqp",
					Started:   true,
					Scheme:    "tcp",
					Host:      "0.0.0.0",
					Port:      "5672",
					Protocols: "AMQP",
					Parameters: map[string]string{
						"port":      "5672",
						"protocols": "AMQP",
						"useEpoll":  "true",
					},
				},
				{
					Name:      "artemis",
					Started:   true,
					Scheme:    "tcp",
					Host:      "0.0.0.0",
					Port:      "61616",
					Protocols: "CORE,AMQP,STOMP,HORNETQ,MQTT",
					Parameters: map[string]string{
						"port": "61616",
						"host": "0.0.0.0",
					},
				},
				{
					Name:      "stomp",
					Started:   false,
					Scheme:    "tcp",
					Host:      "0.0.0.0",
					Port:      "61613",
					Protocols: "STOMP",
					Parameters: map[string]string{
						"port": "61613",
					},
				},
			},
		},
	}

	app := newTestSubTabModel(uc, false)

	// Switch to Status via 'h' shortcut
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("h")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.currentState != artemisStateStatus {
		t.Fatalf("expected artemisStateStatus on 'h', got %v", app.currentState)
	}

	// Ensure tall enough viewport to inspect all sections
	m, _ = app.Update(tea.WindowSizeMsg{Width: 160, Height: 60})
	app = m.(*ArtemisAppModel)

	view := stripANSI(app.View())
	for _, want := range []string{
		"Broker Info",
		"2.55.0",
		"2 days, 4 hours",
		"LiveOnlyPolicy",
		"Address Memory Used",
		"15.00 MiB",
		"Disk Used",
		"22.91%",
		"Acceptors (3)",
		"amqp (TCP):",
		"artemis (TCP):",
		"stomp (TCP):",
		"AMQP",
		"STOMP",
		"MQTT",
		"HORNETQ",
		"useEpoll",
		"Broker Network",
	} {
		if !strings.Contains(view, want) {
			t.Errorf("Status view missing %q:\n%s", want, view)
		}
	}
	if strings.Contains(view, "Standalone broker") {
		t.Errorf("expected Broker Network to start collapsed, but found expanded standalone note")
	}

	// Press 'v' to expand Broker Network
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("v")})
	app = m.(*ArtemisAppModel)
	if !app.statusNetworkExpanded {
		t.Fatalf("expected statusNetworkExpanded == true after 'v'")
	}
	expandedView := stripANSI(app.View())
	if !strings.Contains(expandedView, "Standalone broker") {
		t.Errorf("expected expanded Broker Network to contain standalone note:\n%s", expandedView)
	}

	// Responsive widths (medium 2-col and narrow 1-col) render without panic
	for _, w := range []int{90, 56} {
		m, _ = app.Update(tea.WindowSizeMsg{Width: w, Height: 45})
		app = m.(*ArtemisAppModel)
		if out := stripANSI(app.View()); !strings.Contains(out, "Broker Info") {
			t.Errorf("width=%d Status view missing Broker Info", w)
		}
	}
}

func TestArtemisBrokerDiagram_HierarchyTogglesAndLiveFilter(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			brokerStats: domain.BrokerStats{
				BrokerName: "broker-01",
			},
			brokerStatus: domain.BrokerStatus{
				Version:         "2.55.0",
				ConnectionCount: 4,
			},
			addresses: []domain.Address{
				{Name: "DLQ", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1, Messages: 3},
				{Name: "ORDERS.ADDR", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1, Messages: 12},
				{Name: "activemq.notifications", RoutingTypes: []string{"MULTICAST"}, BoundQueues: 1, Messages: 0},
				{Name: "$sys.mqtt.sessions", RoutingTypes: []string{"ANYCAST"}, BoundQueues: 1, Messages: 0},
			},
			queues: []domain.Queue{
				{Name: "DLQ", Address: "DLQ", Pending: 3, Consumers: 0},
				{Name: "ORDERS.Q", Address: "ORDERS.ADDR", Pending: 12, Consumers: 2, Paused: true},
				{Name: "activemq.notifications.q", Address: "activemq.notifications", Pending: 0, Consumers: 1},
			},
		},
	}

	app := newTestSubTabModel(uc, false)

	// Switch to Broker Diagram via 'b' shortcut
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("b")})
	app = drainSubTabCmd(m.(*ArtemisAppModel), cmd)
	if app.currentState != artemisStateBrokerDiagram {
		t.Fatalf("expected artemisStateBrokerDiagram on 'b', got %v", app.currentState)
	}

	// Default: Internal OFF, Queues ON -> shows DLQ & ORDERS.ADDR + ORDERS.Q, hides activemq.* and $sys.*
	view := stripANSI(app.View())
	for _, want := range []string{"Broker", "broker-01", "Address", "DLQ", "ORDERS.ADDR", "Queue", "ORDERS.Q", "[PAUSED]"} {
		if !strings.Contains(view, want) {
			t.Errorf("Broker Diagram missing %q:\n%s", want, view)
		}
	}
	for _, hidden := range []string{"activemq.notifications", "$sys.mqtt.sessions"} {
		if strings.Contains(view, hidden) {
			t.Errorf("Broker Diagram should hide internal %q by default:\n%s", hidden, view)
		}
	}

	// Press 'x' -> toggles Internal ON
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	app = m.(*ArtemisAppModel)
	if !app.diagramShowInternal {
		t.Fatalf("expected diagramShowInternal == true after 'x'")
	}
	viewWithInternal := stripANSI(app.View())
	if !strings.Contains(viewWithInternal, "activemq.notifications") || !strings.Contains(viewWithInternal, "$sys.mqtt.sessions") {
		t.Errorf("expected internal addresses visible after 'x':\n%s", viewWithInternal)
	}

	// Press 'd' -> toggles Queues OFF
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("d")})
	app = m.(*ArtemisAppModel)
	if app.diagramShowQueues {
		t.Fatalf("expected diagramShowQueues == false after 'd'")
	}
	viewNoQueues := stripANSI(app.View())
	if strings.Contains(viewNoQueues, "ORDERS.Q") {
		t.Errorf("expected queue nodes hidden after 'd':\n%s", viewNoQueues)
	}

	// Press '/' -> activates live Address Filter; typing 'q' must append 'q' and NOT quit
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	app = m.(*ArtemisAppModel)
	if !app.diagramFilterActive {
		t.Fatalf("expected diagramFilterActive == true after '/'")
	}
	m, quitCmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("q")})
	app = m.(*ArtemisAppModel)
	if quitCmd != nil {
		t.Fatalf("typing 'q' during diagram filter must not quit")
	}
	if app.diagramFilter != "q" {
		t.Fatalf("expected diagramFilter='q', got %q", app.diagramFilter)
	}
	// Backspace and type "orders"
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyBackspace})
	cur := m
	cur, _ = typeString(cur, "orders")
	cur, _ = cur.Update(tea.KeyMsg{Type: tea.KeyEnter})
	app = cur.(*ArtemisAppModel)
	if app.diagramFilterActive {
		t.Errorf("expected Enter to lock diagramFilterActive=false")
	}
	filteredView := stripANSI(app.View())
	if !strings.Contains(filteredView, "ORDERS.ADDR") || strings.Contains(filteredView, "DLQ") {
		t.Errorf("expected filter 'orders' to show ORDERS.ADDR and hide DLQ:\n%s", filteredView)
	}

	// First Esc clears filter and stays on Broker Diagram
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEsc})
	app = m.(*ArtemisAppModel)
	if app.diagramFilter != "" || app.currentState != artemisStateBrokerDiagram {
		t.Errorf("first Esc should clear filter and remain on Broker Diagram, got filter=%q state=%v", app.diagramFilter, app.currentState)
	}

	// Non-matching filter shows helpful empty message
	app.diagramFilter = "nonexistent-addr-xyz"
	emptyView := stripANSI(app.View())
	if !strings.Contains(emptyView, "No addresses match filter") {
		t.Errorf("expected empty filter message, got:\n%s", emptyView)
	}
}

func TestArtemisSetStartOnStatus_InitAndView(t *testing.T) {
	uc := &mockSubTabsUseCase{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
			brokerType: "artemis",
			brokerStatus: domain.BrokerStatus{
				Version: "2.55.0",
				Started: true,
			},
			acceptors: []domain.Acceptor{
				{Name: "artemis", Started: true, Scheme: "tcp", Protocols: "ARTEMIS"},
			},
		},
	}

	// Default NewArtemisAppModel stays on artemisStateList for backwards compatibility
	defaultModel := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false)
	if defaultModel.currentState != artemisStateList {
		t.Fatalf("expected default NewArtemisAppModel state artemisStateList, got %v", defaultModel.currentState)
	}

	// SetStartOnStatus switches initial state to artemisStateStatus and Init loads status + acceptors
	defaultModel.SetStartOnStatus()
	if defaultModel.currentState != artemisStateStatus {
		t.Fatalf("expected artemisStateStatus after SetStartOnStatus, got %v", defaultModel.currentState)
	}
	initCmd := defaultModel.Init()
	app := drainSubTabCmd(defaultModel, initCmd)
	if app.brokerStatus.Version != "2.55.0" {
		t.Errorf("expected Init() on Status to populate brokerStatus.Version=2.55.0, got %q", app.brokerStatus.Version)
	}
	if len(app.acceptors) != 1 || app.acceptors[0].Name != "artemis" {
		t.Errorf("expected Init() on Status to populate acceptors, got %+v", app.acceptors)
	}
}

func TestArtemisStatusView_EqualizedCardBoxHeightsAndWidth(t *testing.T) {
	// Verify remainder distribution hits exact frameW for every remainder case (0, 1, 2).
	for _, frameW := range []int{120, 121, 122, 160, 161, 162} {
		ws := distributeColumnWidths(frameW, 3, 2)
		if len(ws) != 3 {
			t.Fatalf("expected 3 widths, got %d", len(ws))
		}
		total := ws[0] + ws[1] + ws[2] + 4
		if total != frameW {
			t.Errorf("frameW=%d: sum(colWidths)+gaps = %d, want %d (widths=%v)", frameW, total, frameW, ws)
		}
	}

	// Render a 3-column grid with uneven content heights (3 lines, 9 lines, 5 lines) at odd frameW=121.
	grid := stripANSI(renderEqualizedCardGrid(
		[]string{
			"Short\nLine2\nLine3",
			"Tall\n2\n3\n4\n5\n6\n7\n8\n9",
			"Medium\n2\n3\n4\n5",
		},
		3,
		121,
		2,
		lipgloss.NormalBorder(),
	))
	lines := strings.Split(grid, "\n")
	// Height must be 9 content lines + 2 border lines = 11 lines.
	if len(lines) != 11 {
		t.Fatalf("expected uniform row height 11, got %d:\n%s", len(lines), grid)
	}
	// Top border line must have 3 top-left corners and 3 top-right corners; bottom border line must match.
	if strings.Count(lines[0], "┌") != 3 || strings.Count(lines[0], "┐") != 3 {
		t.Errorf("top border missing 3 aligned boxes: %q", lines[0])
	}
	if strings.Count(lines[len(lines)-1], "└") != 3 || strings.Count(lines[len(lines)-1], "┘") != 3 {
		t.Errorf("bottom border missing 3 aligned boxes (heights not equalized): %q", lines[len(lines)-1])
	}
	if gotW := lipgloss.Width(lines[0]); gotW != 121 {
		t.Errorf("grid width = %d, want exact frameW 121", gotW)
	}
}
