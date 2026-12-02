//go:build live

package live

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"

	"github.com/xvlet/amqcli/adapter/inbound/ui"
)

func runL22ArtemisTUIMainViewsAndJMXLive(t *testing.T, e *liveEnv) {
	t.Helper()
	var model tea.Model = ui.NewArtemisAppModel(e.uc, time.Second, e.cfg.Host, "dev", false, 30*time.Second, false, 1000)
	model, _ = model.Update(tea.WindowSizeMsg{Width: 160, Height: 45})
	model = runLiveTeaCmds(t, model, model.Init(), 6)

	// Traverse [1] Artemis main views, [2] Artemis JMX (Queue/Address/Acceptor), and [4] Runtime.
	viewKeys := []struct {
		name string
		key  tea.KeyMsg
		want string
	}{
		{"Status", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'h'}}, "Broker"},
		{"Diagram", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'b'}}, "Broker"},
		{"Addresses", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'a'}}, "Addresses"},
		{"Topics", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'T'}}, "Topics"},
		{"Connections", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'n'}}, "Connections"},
		{"Sessions", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'e'}}, "Sessions"},
		{"Consumers", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'u'}}, "Consumers"},
		{"Producers", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'o'}}, "Producers"},
		{"Tab2_ArtemisJMX", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'2'}}, "Attributes"},
		{"Tab2_SwitchTarget", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'t'}}, "Attributes"},
		{"Tab4_Runtime", tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'4'}}, "JVM"},
	}

	for _, step := range viewKeys {
		var cmd tea.Cmd
		model, cmd = model.Update(step.key)
		model = runLiveTeaCmds(t, model, cmd, 6)
		plain := stripLiveANSI(model.View())
		if strings.Contains(plain, "Disconnected") {
			t.Errorf("view %s falsely displayed Disconnected:\n%s", step.name, plain)
		}
		if !strings.Contains(plain, step.want) {
			t.Errorf("view %s missing expected marker %q", step.name, step.want)
		}
	}
}

func runL23MessageListInfiniteScrollFilterAndTimeDelete(t *testing.T, e *liveEnv) {
	t.Helper()
	qScroll := e.name("Q.TUI.SCROLL")
	if err := e.uc.CreateQueue(qScroll); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qScroll, err)
	}
	// Enqueue 115 messages (browseLimit=100 -> first page loads 100, infinite scroll loads remaining 15).
	for i := 1; i <= 115; i++ {
		corr := fmt.Sprintf("batch-a-%03d", i)
		if i > 110 {
			corr = fmt.Sprintf("needle-%03d", i)
		}
		if err := e.jol.SendMessageViaJolokia(qScroll, "ANYCAST", fmt.Sprintf("scroll-msg-%03d", i), map[string]string{
			"JMSCorrelationID": corr,
		}); err != nil {
			t.Fatalf("SendMessageViaJolokia #%d: %v", i, err)
		}
	}
	eventually(t, 8*time.Second, "115 scroll messages ready", func() (bool, string) {
		n := queueSize(e, qScroll)
		return n == 115, fmt.Sprintf("size=%d", n)
	})

	var model tea.Model = ui.NewArtemisAppModel(e.uc, time.Second, e.cfg.Host, "dev", false, 30*time.Second, false, 100)
	model, _ = model.Update(tea.WindowSizeMsg{Width: 160, Height: 45})
	var cmd tea.Cmd
	model = runLiveTeaCmds(t, model, model.Init(), 8)

	// Filter Queues list to qScroll and press Enter to open MessageList.
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'/'}})
	for _, r := range qScroll {
		model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
	}
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})
	model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyEnter})
	model = runLiveTeaCmds(t, model, cmd, 8)

	v1 := stripLiveANSI(model.View())
	if !strings.Contains(v1, qScroll) || !strings.Contains(v1, "100") {
		t.Fatalf("expected MessageList for %s with initial 100 messages:\n%s", qScroll, v1)
	}

	// Scroll down past row 96 to trigger infinite scroll fetchMoreMessages -> loads all 115.
	for i := 0; i < 98; i++ {
		model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyDown})
		if cmd != nil {
			model = runLiveTeaCmds(t, model, cmd, 6)
		}
	}
	v2 := stripLiveANSI(model.View())
	if !strings.Contains(v2, "115") {
		t.Errorf("expected infinite scroll to expand MessageList to 115 messages:\n%s", v2)
	}

	// Test server/client filter via '/' for "needle-" (5 messages) then Esc to clear.
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'/'}})
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyTab}) // Radio -> Keyword
	for _, r := range "needle-" {
		model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
	}
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})   // Keyword -> OK button
	model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyEnter}) // Submit OK
	model = runLiveTeaCmds(t, model, cmd, 6)
	vFiltered := stripLiveANSI(model.View())
	if !strings.Contains(vFiltered, "needle-115") {
		t.Errorf("expected filtered MessageList to contain needle-115:\n%s", vFiltered)
	}
	model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyEscape})
	_ = runLiveTeaCmds(t, model, cmd, 6)

	// Test time-based delete via UseCase on the live queue (verifying AMQTimestamp deletion).
	time.Sleep(150 * time.Millisecond)
	if err := e.uc.DeleteMessagesByTime(qScroll, "0.001m"); err != nil {
		t.Fatalf("DeleteMessagesByTime(%s): %v", qScroll, err)
	}
	eventually(t, 5*time.Second, "scroll queue emptied by time delete", func() (bool, string) {
		n := queueSize(e, qScroll)
		return n == 0, fmt.Sprintf("size=%d", n)
	})
}

func runL24LiveSnapshotsAndReadOnlyEnforcement(t *testing.T, e *liveEnv) {
	t.Helper()
	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	qSnap := e.name("Q.TUI.SNAP")
	if err := e.uc.CreateQueue(qSnap); err != nil {
		t.Fatalf("CreateQueue(%s): %v", qSnap, err)
	}
	if err := e.jol.SendMessageViaJolokia(qSnap, "ANYCAST", "snap-preview-body", map[string]string{
		"JMSCorrelationID": "snap-corr-1",
	}); err != nil {
		t.Fatalf("SendMessageViaJolokia: %v", err)
	}
	eventually(t, 5*time.Second, "snap message ready", func() (bool, string) {
		return queueSize(e, qSnap) == 1, "waiting"
	})

	// 1. Live Full snapshot ('W') from [1] Artemis main view.
	var model tea.Model = ui.NewArtemisAppModel(e.uc, time.Second, e.cfg.Host, "dev", false, 30*time.Second, false, 1000)
	model, _ = model.Update(tea.WindowSizeMsg{Width: 160, Height: 45})
	var cmd tea.Cmd
	model = runLiveTeaCmds(t, model, model.Init(), 8)

	model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'W'}})
	model = runLiveTeaCmds(t, model, cmd, 6)

	fullMatches, _ := filepath.Glob(filepath.Join(tmpDir, "artemis_snapshot_*.txt"))
	if len(fullMatches) != 1 {
		t.Fatalf("expected 1 live full snapshot file, got %v", fullMatches)
	}
	info, err := os.Stat(fullMatches[0])
	if err != nil {
		t.Fatalf("stat full snapshot: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("full snapshot mode = %04o, want 0600", perm)
	}
	fullRaw, err := os.ReadFile(fullMatches[0])
	if err != nil {
		t.Fatalf("read full snapshot: %v", err)
	}
	fullText := string(fullRaw)
	for _, want := range []string{"JVM Health", "Queues", "Addresses", "Topics", "Acceptors", qSnap} {
		if !strings.Contains(fullText, want) {
			t.Errorf("live full snapshot missing %q", want)
		}
	}

	// 2. Live Queue snapshot ('o') from QueueInfo.
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'/'}})
	for _, r := range qSnap {
		model, _ = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}})
	}
	model, _ = model.Update(tea.KeyMsg{Type: tea.KeyEnter})
	model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'i'}})
	model = runLiveTeaCmds(t, model, cmd, 6)
	model, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'o'}})
	_ = runLiveTeaCmds(t, model, cmd, 6)

	qMatches, _ := filepath.Glob(filepath.Join(tmpDir, "artemis_snapshot_*Q.TUI.SNAP*.txt"))
	if len(qMatches) != 1 {
		allFiles, _ := os.ReadDir(tmpDir)
		t.Fatalf("expected 1 live queue snapshot matching %s, dir=%v", qSnap, allFiles)
	}
	qInfo, err := os.Stat(qMatches[0])
	if err != nil {
		t.Fatalf("stat queue snapshot: %v", err)
	}
	if perm := qInfo.Mode().Perm(); perm != 0o600 {
		t.Errorf("queue snapshot mode = %04o, want 0600", perm)
	}
	qRaw, err := os.ReadFile(qMatches[0])
	if err != nil {
		t.Fatalf("read queue snapshot: %v", err)
	}
	qText := string(qRaw)
	for _, want := range []string{qSnap, "Messages Preview", "snap-corr-1"} {
		if !strings.Contains(qText, want) {
			t.Errorf("live queue snapshot missing %q", want)
		}
	}

	// 3. --readonly enforcement: header badge + mutating keys blocked without touching broker.
	var roModel tea.Model = ui.NewArtemisAppModel(e.uc, time.Second, e.cfg.Host, "dev", true, 30*time.Second, false, 1000)
	roModel, _ = roModel.Update(tea.WindowSizeMsg{Width: 160, Height: 45})
	roModel = runLiveTeaCmds(t, roModel, roModel.Init(), 8)
	roView := stripLiveANSI(roModel.View())
	if !strings.Contains(roView, "READ-ONLY") {
		t.Errorf("expected READ-ONLY badge in read-only Artemis header:\n%s", roView)
	}
	for _, k := range []rune{'c', 'd', 'p', 'S', 'E'} {
		roModel, _ = roModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{k}})
		if v := stripLiveANSI(roModel.View()); !strings.Contains(strings.ToLower(v), "read-only") {
			t.Errorf("read-only key %q did not surface read-only block message", string(k))
		}
	}
	if sz := queueSize(e, qSnap); sz != 1 {
		t.Errorf("queue %s mutated under read-only mode (size=%d, want 1)", qSnap, sz)
	}
}
