package ui

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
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
	})
}
