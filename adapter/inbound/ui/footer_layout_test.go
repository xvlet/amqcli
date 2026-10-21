package ui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

func TestHeaderAndFooterLayoutPlacement(t *testing.T) {
	uc := newMockM3UseCase()

	t.Run("ClassicAppModel header and footer layout", func(t *testing.T) {
		model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:61613", "DEV", false)
		model.brokerInfo = "Apache ActiveMQ 6.2.0"
		m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
		app := m.(*ClassicAppModel)

		view := app.View()
		lines := strings.Split(strings.TrimSpace(view), "\n")
		if len(lines) < 4 {
			t.Fatalf("expected at least 4 lines in rendered view, got %d", len(lines))
		}

		firstLine := lines[0]
		lastLine := lines[len(lines)-1]

		// 1. First line should contain tabs and logo, NOT connection status
		if strings.Contains(firstLine, "Connected") || strings.Contains(firstLine, "127.0.0.1") {
			t.Errorf("expected first line NOT to contain connection status, got: %s", firstLine)
		}
		if !strings.Contains(firstLine, "Queue") || !strings.Contains(firstLine, "Topic") {
			t.Errorf("expected first line to contain Queue/Topic tabs, got: %s", firstLine)
		}
		if !strings.Contains(firstLine, "A M Q C L I") {
			t.Errorf("expected first line to contain logo A M Q C L I, got: %s", firstLine)
		}

		// 2. Last line (footer) should contain quit, connection info, last updated, and amqcli version
		if !strings.Contains(lastLine, "Quit") {
			t.Errorf("expected footer to contain Quit, got: %s", lastLine)
		}
		if !strings.Contains(lastLine, "[DEV]") || !strings.Contains(lastLine, "127.0.0.1:61613 Connected [Apache ActiveMQ 6.2.0]") {
			t.Errorf("expected footer to contain connection info with broker info in brackets, got: %s", lastLine)
		}
		if !strings.Contains(lastLine, "Last Updated:") {
			t.Errorf("expected footer to contain Last Updated, got: %s", lastLine)
		}
		if !strings.Contains(lastLine, "amqcli") {
			t.Errorf("expected footer to contain amqcli version, got: %s", lastLine)
		}
	})

	t.Run("ArtemisAppModel header and footer layout", func(t *testing.T) {
		model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false)
		model.brokerInfo = "Apache ActiveMQ Artemis 2.39.0"
		m, _ := model.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
		app := m.(*ArtemisAppModel)

		view := app.View()
		lines := strings.Split(strings.TrimSpace(view), "\n")
		if len(lines) < 4 {
			t.Fatalf("expected at least 4 lines in rendered view, got %d", len(lines))
		}

		firstLine := lines[0]
		lastLine := lines[len(lines)-1]

		// 1. First line should contain topNav tabs and logo, NOT connection status
		if strings.Contains(firstLine, "Connected") || strings.Contains(firstLine, "127.0.0.1") {
			t.Errorf("expected first line NOT to contain connection status, got: %s", firstLine)
		}
		if !strings.Contains(firstLine, "[1] Artemis") {
			t.Errorf("expected first line to contain [1] Artemis topNav, got: %s", firstLine)
		}
		if !strings.Contains(firstLine, "A M Q C L I") {
			t.Errorf("expected first line to contain logo A M Q C L I, got: %s", firstLine)
		}

		// 2. Last line (footer) should contain quit, connection info, last updated, and amqcli version
		if !strings.Contains(lastLine, "Quit") {
			t.Errorf("expected footer to contain Quit, got: %s", lastLine)
		}
		if !strings.Contains(lastLine, "[DEV]") || !strings.Contains(lastLine, "127.0.0.1:61616 Connected [Apache ActiveMQ Artemis 2.39.0]") {
			t.Errorf("expected footer to contain connection info with broker info in brackets, got: %s", lastLine)
		}
		if !strings.Contains(lastLine, "Last Updated:") {
			t.Errorf("expected footer to contain Last Updated, got: %s", lastLine)
		}
		if !strings.Contains(lastLine, "amqcli") {
			t.Errorf("expected footer to contain amqcli version, got: %s", lastLine)
		}

		// 3. Across all tabs and sub-states, connection status must consistently stay in footer and never leak into top header
		statesToTest := []struct {
			name  string
			state artemisState
			tab   ArtemisTab
		}{
			{"Topics Tab", artemisStateTopics, TabArtemis},
			{"Connections State", artemisStateConnections, TabArtemis},
			{"Producers State", artemisStateProducers, TabArtemis},
			{"Sessions State", artemisStateSessions, TabArtemis},
			{"Artemis JMX Tab", artemisStateList, TabArtemisJMX},
			{"Broker JMX Tab", artemisStateList, TabJMX},
			{"Runtime Tab", artemisStateList, TabRuntime},
		}

		for _, tc := range statesToTest {
			t.Run(tc.name, func(t *testing.T) {
				app.currentState = tc.state
				app.activeTab = tc.tab
				subView := app.View()
				subLines := strings.Split(strings.TrimSpace(subView), "\n")
				if len(subLines) < 4 {
					t.Fatalf("state %s rendered too few lines: %d", tc.name, len(subLines))
				}
				subFirstLine := subLines[0]
				subLastLine := subLines[len(subLines)-1]

				if strings.Contains(subFirstLine, "Connected") || strings.Contains(subFirstLine, "127.0.0.1") {
					t.Errorf("state %s: header illegally contains connection info: %s", tc.name, subFirstLine)
				}
				if !strings.Contains(subLastLine, "127.0.0.1:61616 Connected [Apache ActiveMQ Artemis 2.39.0]") {
					t.Errorf("state %s: footer missing connection info: %s", tc.name, subLastLine)
				}
			})
		}
	})

	t.Run("ClassicAppModel usage stats (key 'u') 3-row footer layout", func(t *testing.T) {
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

		view := app.View()
		lines := strings.Split(strings.TrimSpace(view), "\n")
		if len(lines) < 6 {
			t.Fatalf("expected at least 6 lines in rendered view with usage stats, got %d", len(lines))
		}

		// The footer should end with 3 distinct rows:
		// Row -3: System Usage: CPU ... | Memory ... | Store ... | Temp ...
		// Row -2: JVM Runtime: Heap: ... | Threads: ... | FDs: ...
		// Row -1: q : Quit ... [DEV] 127.0.0.1:61613 Connected ... | Last Updated: ... | amqcli (v0.0.1)
		rowSystemUsage := lines[len(lines)-3]
		rowJVMRuntime := lines[len(lines)-2]
		rowBottomLine := lines[len(lines)-1]

		if !strings.Contains(rowSystemUsage, "System Usage: CPU 1.5%") {
			t.Errorf("expected row -3 to contain System Usage: CPU 1.5%%, got: %s", rowSystemUsage)
		}
		if !strings.Contains(rowSystemUsage, "Memory 12%") || !strings.Contains(rowSystemUsage, "Store 5%") || !strings.Contains(rowSystemUsage, "Temp 0%") {
			t.Errorf("expected row -3 to contain Memory, Store, Temp, got: %s", rowSystemUsage)
		}
		// rowSystemUsage must NOT contain JVM Runtime or Quit or Last Updated
		if strings.Contains(rowSystemUsage, "JVM Runtime") || strings.Contains(rowSystemUsage, "Quit") || strings.Contains(rowSystemUsage, "Last Updated") {
			t.Errorf("row -3 contaminated with lower row info: %s", rowSystemUsage)
		}

		if !strings.Contains(rowJVMRuntime, "JVM Runtime: Heap:") {
			t.Errorf("expected row -2 to contain JVM Runtime: Heap:, got: %s", rowJVMRuntime)
		}
		if !strings.Contains(rowJVMRuntime, "Threads:") || !strings.Contains(rowJVMRuntime, "FDs:") {
			t.Errorf("expected row -2 to contain Threads and FDs, got: %s", rowJVMRuntime)
		}
		// rowJVMRuntime must NOT contain Quit or Last Updated or [DEV]
		if strings.Contains(rowJVMRuntime, "Quit") || strings.Contains(rowJVMRuntime, "Last Updated") || strings.Contains(rowJVMRuntime, "Connected") {
			t.Errorf("row -2 contaminated with bottom row info: %s", rowJVMRuntime)
		}

		if !strings.Contains(rowBottomLine, "Quit") {
			t.Errorf("expected row -1 to contain Quit, got: %s", rowBottomLine)
		}
		if !strings.Contains(rowBottomLine, "[DEV]") || !strings.Contains(rowBottomLine, "127.0.0.1:61613 Connected") || !strings.Contains(rowBottomLine, "Apache ActiveMQ 6.2.5") {
			t.Errorf("expected row -1 to contain connection info, got: %s", rowBottomLine)
		}
		if !strings.Contains(rowBottomLine, "Last Updated:") || !strings.Contains(rowBottomLine, "amqcli") {
			t.Errorf("expected row -1 to contain Last Updated and amqcli, got: %s", rowBottomLine)
		}
	})
}
