package ui

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/mattn/go-runewidth"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

type classicSnapshotMockUC struct {
	mockAdaptiveE2EUseCase
	jvmStats     domain.JVMStats
	jvmErr       error
	brokerStats  domain.BrokerStats
	brokerInfo   string
	queues       []domain.Queue
	topics       []domain.Topic
	consumers    []domain.Consumer
	producers    []domain.Producer
	connections  []domain.Connection
	queueDetail  *domain.QueueDetail
	browseMsgs   []domain.Message
	browseErr    error
	lastLimit    int
	lastSelector string
}

func (m *classicSnapshotMockUC) GetJVMStats() (domain.JVMStats, error) {
	return m.jvmStats, m.jvmErr
}
func (m *classicSnapshotMockUC) GetBrokerStats() (domain.BrokerStats, error) {
	return m.brokerStats, nil
}
func (m *classicSnapshotMockUC) GetBrokerInfo() (string, error) {
	return m.brokerInfo, nil
}
func (m *classicSnapshotMockUC) GetQueues() ([]domain.Queue, error) {
	return m.queues, nil
}
func (m *classicSnapshotMockUC) GetTopics() ([]domain.Topic, error) {
	return m.topics, nil
}
func (m *classicSnapshotMockUC) GetAllConsumers() ([]domain.Consumer, error) {
	return m.consumers, nil
}
func (m *classicSnapshotMockUC) GetAllProducers() ([]domain.Producer, error) {
	return m.producers, nil
}
func (m *classicSnapshotMockUC) GetConnections() ([]domain.Connection, error) {
	return m.connections, nil
}
func (m *classicSnapshotMockUC) GetQueueDetail(string) (*domain.QueueDetail, error) {
	return m.queueDetail, nil
}
func (m *classicSnapshotMockUC) BrowseQueueWithPagination(_ string, limit int, selector string) ([]domain.Message, error) {
	m.lastLimit = limit
	m.lastSelector = selector
	if m.browseErr != nil {
		return nil, m.browseErr
	}
	if limit > 0 && len(m.browseMsgs) > limit {
		return m.browseMsgs[:limit], nil
	}
	return m.browseMsgs, nil
}

func TestClassicFullSnapshot_ContainsAllDiagnosticSections(t *testing.T) {
	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	uc := &classicSnapshotMockUC{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "classic"},
		jvmStats: domain.JVMStats{
			HeapMemoryUsed:          128 * 1024 * 1024,
			HeapMemoryMax:           512 * 1024 * 1024,
			NonHeapMemoryUsed:       64 * 1024 * 1024,
			ThreadCount:             42,
			PeakThreadCount:         55,
			OpenFileDescriptorCount: 120,
			MaxFileDescriptorCount:  4096,
		},
		brokerStats: domain.BrokerStats{
			Uptime:             "3 hours 15 minutes",
			MemoryPercentUsage: 12,
			StorePercentUsage:  4,
			TempPercentUsage:   1,
			TotalEnqueueCount:  12000,
			TotalDequeueCount:  11950,
			TotalConsumerCount: 80,
			TotalProducerCount: 100,
		},
		brokerInfo: "Apache ActiveMQ 6.2.0",
		queues: []domain.Queue{
			{Name: "APIRCV.A.LQ", Pending: 50, Consumers: 50, Enqueued: 6000, Dequeued: 5950, InFlightCount: 5, ExpiredCount: 0, MemoryPercentUsage: 2, StoreMessageSize: 4096},
		},
		topics: []domain.Topic{
			{Name: "EVENTS.T", ConsumerCount: 3, EnqueueCount: 500, DequeueCount: 500},
		},
		consumers: []domain.Consumer{
			{ClientID: "radt-2098605-1796101119848-435", DestinationName: "APIRCV.A.LQ", RemoteAddress: "tcp://127.0.0.1:52004", PID: "2098605", Uptime: "1h 41m", DispatchedQueueSize: 10, PendingQueueSize: 0, PrefetchSize: 1000},
		},
		producers: []domain.Producer{
			{ProducerID: "ID:prod-1", ClientID: "radt-2098605-1796101119848-435", DestinationName: "APIRCV.RTN.A.LQ", RemoteAddress: "127.0.0.1:51976", SentCount: 120},
			{ProducerID: "ID:idle-notset", ClientID: "idle-1", DestinationName: "", SentCount: 0},
		},
		connections: []domain.Connection{
			{Name: "radt-2098605-1796101119848-435", RemoteAddress: "tcp://127.0.0.1:52004", Active: true, ActiveSet: true, Slow: false, SlowSet: true},
		},
	}

	app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:6161", "DEV", false, 0, false)
	app.hasConnected = true
	cmd := app.takeFullSnapshot()
	msg, ok := cmd().(snapshotSavedMsg)
	if !ok || msg.err != nil {
		t.Fatalf("takeFullSnapshot failed: ok=%v msg=%+v", ok, msg)
	}
	if !strings.HasPrefix(msg.filename, "amqcli_full_snapshot_") {
		t.Errorf("unexpected full snapshot filename: %q", msg.filename)
	}

	snapshotPath := filepath.Join(tmpDir, msg.filename)
	info, err := os.Stat(snapshotPath)
	if err != nil {
		t.Fatalf("stat snapshot: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("snapshot file permissions = %04o, want 0600", perm)
	}
	raw, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	content := string(raw)
	for _, want := range []string{
		"A M Q C L I   D I A G N O S T I C   S N A P S H O T",
		config.Version,
		"Apache ActiveMQ 6.2.0",
		"3 hours 15 minutes",
		"[ 1. System & JVM Health ]",
		"[ 2. Broker Usage & Global Metrics ]",
		"[ 3. Queues Statistics (1 total) ]",
		"[ 4. Topics Statistics (1 total) ]",
		"[ 5. Consumers (All Queues & Topics: 1 total) ]",
		"[ 6. Active Producers (1 active) ]",
		"[ 7. Active Connections (1 total) ]",
		"APIRCV.A.LQ",
		"EVENTS.T",
		"2098605",
		"ID:prod-1",
		"127.0.0.1:51976",
	} {
		if !strings.Contains(content, want) {
			t.Errorf("full snapshot missing %q", want)
		}
	}
	if strings.Contains(content, "ID:idle-notset") {
		t.Errorf("full snapshot should exclude idle NOTSET producers with empty destination")
	}
}

func TestClassicQueueSnapshot_ContainsQueueDetailConsumersProducersAndMessages(t *testing.T) {
	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	uc := &classicSnapshotMockUC{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "classic"},
		jvmErr:                 errors.New("jmx timeout"),
		brokerStats:            domain.BrokerStats{Uptime: "2 hours"},
		brokerInfo:             "Apache ActiveMQ 6.2.0",
		queueDetail: &domain.QueueDetail{
			Name:               "APIRCV.RTN.A.LQ",
			QueueSize:          2,
			ConsumerCount:      1,
			ProducerCount:      1,
			EnqueueCount:       6000,
			DequeueCount:       5998,
			MemoryPercentUsage: 5,
			MemoryUsageBytes:   2048,
			StoreMessageSize:   1024,
			Consumers: []domain.Consumer{
				{ClientID: "radt-2098605-1796101119848-435", RemoteAddress: "tcp://127.0.0.1:52004", PID: "2098605", Uptime: "1h 41m", Dequeues: 200},
			},
			Producers: []domain.Producer{
				{ProducerID: "ID:prod-241", ClientID: "ID:cli-241", RemoteAddress: "127.0.0.1:45610", SentCount: 61},
			},
		},
		browseMsgs: []domain.Message{
			{MessageID: "ID:msg-1", CorrelationID: "corr-1", Timestamp: time.Date(2026, 12, 1, 16, 0, 0, 0, time.UTC)},
		},
	}

	app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:6161", "DEV", false, 0, false)
	app.currentState = classicStateQueueInfo
	app.selectedQueue = "APIRCV.RTN.A.LQ"

	// Trigger Queue Snapshot via 'O' key inside Queue Info screen
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("O")})
	app = m.(*ClassicAppModel)
	if app.statusNotice == "" || cmd == nil {
		t.Fatalf("expected takeQueueSnapshot command and notice on 'O' key in Queue Info (notice=%q, cmd=%v)", app.statusNotice, cmd)
	}
	msg, ok := cmd().(snapshotSavedMsg)
	if !ok || msg.err != nil {
		t.Fatalf("takeQueueSnapshot failed: ok=%v msg=%+v", ok, msg)
	}
	if !strings.HasPrefix(msg.filename, "amqcli_snapshot_APIRCV.RTN.A.LQ_") {
		t.Errorf("unexpected queue snapshot filename: %q", msg.filename)
	}

	snapshotPath := filepath.Join(tmpDir, msg.filename)
	info, err := os.Stat(snapshotPath)
	if err != nil {
		t.Fatalf("stat snapshot: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("snapshot file permissions = %04o, want 0600", perm)
	}
	raw, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatalf("read queue snapshot: %v", err)
	}
	content := string(raw)
	for _, want := range []string{
		"Q U E U E   S N A P S H O T : APIRCV.RTN.A.LQ",
		"[ 1. System & JVM Health ]",
		"(unavailable: jmx timeout)",
		"[ 2. Target Queue Metrics ]",
		"[ 3. Connected Consumers (1 total) ]",
		"[ 4. Active Producers (1 total) ]",
		"[ 5. Messages Preview (Top 20) ]",
		"2098605",
		"ID:prod-241",
		"ID:msg-1",
		"corr-1",
	} {
		if !strings.Contains(content, want) {
			t.Errorf("queue snapshot missing %q", want)
		}
	}
}

func TestClassicMessageList_InfiniteScrollFetchMoreMessages(t *testing.T) {
	allMsgs := make([]domain.Message, 150)
	for i := range allMsgs {
		allMsgs[i] = domain.Message{
			MessageID: fmt.Sprintf("ID:msg-%03d", i+1),
			Timestamp: time.Now(),
		}
	}

	uc := &classicSnapshotMockUC{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "classic"},
		browseMsgs:             allMsgs,
	}

	app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:6161", "DEV", false, 50, false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app = m.(*ClassicAppModel)
	app.queues = []domain.Queue{{Name: "BIG.Q", Pending: 150}}
	app.selectedQueue = "BIG.Q"
	app.currentState = classicStateMessageList
	app.messages = append([]domain.Message(nil), allMsgs[:100]...)
	app.updateMessageTableRows()
	app.msgTable.SetCursor(97) // within last 5 items (total=100, pending=150)

	// Pressing down near bottom triggers fetchMoreMessages (limit = 100 + 50 = 150)
	m, cmd := app.Update(tea.KeyMsg{Type: tea.KeyDown})
	app = m.(*ClassicAppModel)
	if !app.isLoadingMore || cmd == nil {
		t.Fatalf("expected infinite scroll to trigger fetchMoreMessages (isLoadingMore=%v, cmd=%v)", app.isLoadingMore, cmd)
	}

	// Execute returned cmd/batch and deliver classicMoreMessagesMsg
	var moreMsg classicMoreMessagesMsg
	var foundMore bool
	switch res := cmd().(type) {
	case classicMoreMessagesMsg:
		moreMsg, foundMore = res, true
	case tea.BatchMsg:
		for _, sub := range res {
			if sub == nil {
				continue
			}
			if mm, ok := sub().(classicMoreMessagesMsg); ok {
				moreMsg, foundMore = mm, true
			}
		}
	}
	if !foundMore {
		t.Fatal("expected classicMoreMessagesMsg from infinite scroll command")
	}

	m, _ = app.Update(moreMsg)
	app = m.(*ClassicAppModel)
	if app.isLoadingMore {
		t.Errorf("expected isLoadingMore=false after merge")
	}
	if len(app.messages) != 150 {
		t.Errorf("expected deduplicated merged message count 150, got %d", len(app.messages))
	}

	// Periodic tick fetchMessages() must preserve the loaded infinite-scroll window (>= 150),
	// not truncate back down to browseLimit (50).
	uc.lastLimit = 0
	refreshCmd := app.fetchMessages()
	refreshMsg, ok := refreshCmd().([]domain.Message)
	if !ok {
		t.Fatalf("expected []domain.Message from fetchMessages")
	}
	if uc.lastLimit != 150 {
		t.Errorf("fetchMessages after infinite scroll requested limit=%d, want 150", uc.lastLimit)
	}
	m, _ = app.Update(refreshMsg)
	app = m.(*ClassicAppModel)
	if len(app.messages) != 150 {
		t.Errorf("expected 150 messages preserved after tick refresh, got %d", len(app.messages))
	}

	// Stale response for a different queue must be ignored
	app.isLoadingMore = true
	m, _ = app.Update(classicMoreMessagesMsg{queue: "OTHER.Q", msgs: []domain.Message{{MessageID: "ID:stale"}}})
	app = m.(*ClassicAppModel)
	if app.isLoadingMore || len(app.messages) != 150 {
		t.Errorf("stale queue moreMessagesMsg should reset flag and not mutate messages: loading=%v len=%d", app.isLoadingMore, len(app.messages))
	}

	// Error response must reset isLoadingMore and report m.err
	app.isLoadingMore = true
	m, _ = app.Update(classicMoreMessagesMsg{queue: "BIG.Q", err: errors.New("browse failed")})
	app = m.(*ClassicAppModel)
	if app.isLoadingMore || app.err == nil {
		t.Errorf("error moreMessagesMsg should reset isLoadingMore and set err: loading=%v err=%v", app.isLoadingMore, app.err)
	}
}

func TestClassicQueueSnapshot_BrowseErrorOmitsOrphanHeader(t *testing.T) {
	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	uc := &classicSnapshotMockUC{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "classic"},
		queueDetail:            &domain.QueueDetail{Name: "ERR.Q"},
		browseErr:              errors.New("browse timeout"),
	}
	app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:6161", "DEV", false, 0, false)
	app.selectedQueue = "ERR.Q"

	msg, ok := app.takeQueueSnapshot()().(snapshotSavedMsg)
	if !ok || msg.err != nil {
		t.Fatalf("takeQueueSnapshot failed: ok=%v msg=%+v", ok, msg)
	}
	snapshotPath := filepath.Join(tmpDir, msg.filename)
	info, err := os.Stat(snapshotPath)
	if err != nil {
		t.Fatalf("stat snapshot: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("snapshot file permissions = %04o, want 0600", perm)
	}
	raw, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	content := string(raw)
	if !strings.Contains(content, "(unavailable: browse timeout)") {
		t.Errorf("expected unavailable error message in Section 5")
	}
	if strings.Contains(content, "Message ID") && strings.Contains(content, "Correlation ID") {
		t.Errorf("Section 5 must not print orphan column headers on browse error")
	}
}

func TestSanitizeSnapshotFileToken(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"APIRCV.RTN.A.LQ", "APIRCV.RTN.A.LQ"},
		{"../etc/passwd", "__etc_passwd"},
		{"a:b*c?d\"e<f>g|h", "a_b_c_d_e_f_g_h"},
		{"  ", "queue"},
		{"...", "queue"},
		{"///", "queue"},
	}
	for _, tc := range cases {
		got := sanitizeSnapshotFileToken(tc.in)
		if got != tc.want {
			t.Errorf("sanitizeSnapshotFileToken(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if strings.Contains(got, "..") || strings.ContainsAny(got, `/\:*?"<>|`) {
			t.Errorf("sanitizeSnapshotFileToken(%q) produced unsafe token %q", tc.in, got)
		}
	}
}

func TestTruncateStr_UTF8SafeAndBoundaries(t *testing.T) {
	if got := truncateStr("ABCDEFGHIJ", 10); got != "ABCDEFGHIJ" {
		t.Errorf("exact ASCII fit changed: %q", got)
	}
	if got := truncateStr("ABCDEFGHIJK", 10); got != "ABCDEFGH.." {
		t.Errorf("ASCII truncation = %q, want ABCDEFGH..", got)
	}
	if got := truncateStr("abcdef", 0); got != "" {
		t.Errorf("max=0 got %q, want empty", got)
	}
	if got := truncateStr("abcdef", 2); got != "ab" {
		t.Errorf("max=2 got %q, want ab", got)
	}
	kor := truncateStr("가나다라마바사아자차", 10)
	if !utf8.ValidString(kor) {
		t.Errorf("UTF-8 corrupted: %q", kor)
	}
	if w := runewidth.StringWidth(kor); w > 10 {
		t.Errorf("display width %d exceeds max 10 for %q", w, kor)
	}
	if !strings.HasSuffix(kor, "..") {
		t.Errorf("expected '..' suffix for truncated Korean string, got %q", kor)
	}
}

func TestClassicFetchMessages_ConsistentFilterSelectorAndWindowCap(t *testing.T) {
	uc := &classicSnapshotMockUC{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "classic"},
		browseMsgs: []domain.Message{
			{MessageID: "ID:msg-1", CorrelationID: "CORR-1"},
		},
	}

	app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:6161", "DEV", false, 50, false)
	app.selectedQueue = "FILTER.Q"
	app.currentState = classicStateMessageList
	app.isFiltered = true
	app.filterType = SearchTypeCorrelationID
	app.filterKeyword = "O'Brien"

	// 1. fetchMessages() uses the same selector as fetchMoreMessages() when filtered
	_ = app.fetchMessages()()
	wantSel := "JMSCorrelationID LIKE '%O''Brien%'"
	if uc.lastSelector != wantSel {
		t.Errorf("fetchMessages selector = %q, want %q", uc.lastSelector, wantSel)
	}

	// 2. Window cap enforces classicMaxBrowseWindow (10000) in fetchMessages() and maybeLoadMoreMessages()
	oversized := make([]domain.Message, classicMaxBrowseWindow+250)
	for i := range oversized {
		oversized[i] = domain.Message{MessageID: fmt.Sprintf("ID:cap-%d", i)}
	}
	app.isFiltered = false
	app.filterKeyword = ""
	app.queues = []domain.Queue{{Name: "FILTER.Q", Pending: int64(classicMaxBrowseWindow + 5000)}}
	app.messages = oversized
	app.updateMessageTableRows()
	app.msgTable.SetCursor(len(app.msgTable.Rows()) - 1)

	_ = app.fetchMessages()()
	if uc.lastLimit != classicMaxBrowseWindow {
		t.Errorf("fetchMessages limit = %d, want capped %d", uc.lastLimit, classicMaxBrowseWindow)
	}
	if cmd := app.maybeLoadMoreMessages(); cmd != nil {
		t.Errorf("maybeLoadMoreMessages should stop once classicMaxBrowseWindow is reached")
	}
}

func TestClassicMessageList_InfiniteScrollExhaustedStopsRefetch(t *testing.T) {
	filteredMsgs := make([]domain.Message, 120)
	for i := range filteredMsgs {
		filteredMsgs[i] = domain.Message{
			MessageID:     fmt.Sprintf("ID:flt-%03d", i+1),
			CorrelationID: "ERR-BATCH",
			Timestamp:     time.Now(),
		}
	}

	uc := &classicSnapshotMockUC{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "classic"},
		browseMsgs:             filteredMsgs,
	}

	app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:6161", "DEV", false, 50, false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app = m.(*ClassicAppModel)
	app.queues = []domain.Queue{{Name: "FILTER.Q", Pending: 500}}
	app.selectedQueue = "FILTER.Q"
	app.currentState = classicStateMessageList
	app.isFiltered = true
	app.filterType = SearchTypeCorrelationID
	app.filterKeyword = "ERR-BATCH"
	app.messages = append([]domain.Message(nil), filteredMsgs...)
	app.updateMessageTableRows()
	app.msgTable.SetCursor(117) // within last 5 rows while Pending(500) > len(120)

	// First attempt near bottom triggers fetchMoreMessages; server returns same 120 (added == 0)
	cmd := app.maybeLoadMoreMessages()
	if cmd == nil {
		t.Fatal("expected initial load-more attempt when not exhausted")
	}
	moreMsg, ok := cmd().(classicMoreMessagesMsg)
	if !ok {
		t.Fatalf("expected classicMoreMessagesMsg")
	}
	m, _ = app.Update(moreMsg)
	app = m.(*ClassicAppModel)
	if !app.moreExhausted {
		t.Fatalf("expected moreExhausted=true after added==0 response")
	}

	// Subsequent key presses near bottom must NOT trigger repeated fetches
	if nextCmd := app.maybeLoadMoreMessages(); nextCmd != nil {
		t.Fatalf("expected no refetch once moreExhausted is set")
	}

	// Stable tick refresh with same count keeps moreExhausted=true
	m, _ = app.Update(filteredMsgs)
	app = m.(*ClassicAppModel)
	if !app.moreExhausted {
		t.Errorf("stable tick refresh should keep moreExhausted=true")
	}

	// Incoming new messages on tick automatically reset moreExhausted=false
	expanded := append(append([]domain.Message(nil), filteredMsgs...), domain.Message{
		MessageID:     "ID:flt-121",
		CorrelationID: "ERR-BATCH",
	})
	m, _ = app.Update(expanded)
	app = m.(*ClassicAppModel)
	if app.moreExhausted {
		t.Errorf("tick delivering additional messages should reset moreExhausted=false")
	}

	// Manual refresh ('r') and clearing filter ('esc') also reset moreExhausted
	app.moreExhausted = true
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("r")})
	app = m.(*ClassicAppModel)
	if app.moreExhausted {
		t.Errorf("manual refresh 'r' should reset moreExhausted=false")
	}

	app.moreExhausted = true
	m, _ = app.Update(tea.KeyMsg{Type: tea.KeyEscape})
	app = m.(*ClassicAppModel)
	if app.moreExhausted || app.isFiltered {
		t.Errorf("clearing filter with Esc should reset moreExhausted and isFiltered (exhausted=%v filtered=%v)", app.moreExhausted, app.isFiltered)
	}
}

func TestClassicFetchMessages_ExhaustedProbeResetsOnNewMessage(t *testing.T) {
	makeMsgs := func(n int) []domain.Message {
		out := make([]domain.Message, n)
		for i := range out {
			out[i] = domain.Message{MessageID: fmt.Sprintf("ID:probe-%03d", i+1)}
		}
		return out
	}

	uc := &classicSnapshotMockUC{
		mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{brokerType: "classic"},
		browseMsgs:             makeMsgs(120),
	}
	app := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1:6161", "DEV", false, 50, false)
	m, _ := app.Update(tea.WindowSizeMsg{Width: 140, Height: 40})
	app = m.(*ClassicAppModel)
	app.queues = []domain.Queue{{Name: "PROBE.Q", Pending: 500}}
	app.selectedQueue = "PROBE.Q"
	app.currentState = classicStateMessageList
	app.messages = makeMsgs(120)
	app.updateMessageTableRows()
	app.moreExhausted = true

	// 1. Exhausted tick probes len+1 rows; no new message -> flag stays set, list unchanged.
	res, ok := app.fetchMessages()().([]domain.Message)
	if !ok {
		t.Fatalf("expected []domain.Message from fetchMessages")
	}
	if uc.lastLimit != 121 {
		t.Errorf("exhausted tick probe limit = %d, want 121 (len+1)", uc.lastLimit)
	}
	m, _ = app.Update(res)
	app = m.(*ClassicAppModel)
	if !app.moreExhausted || len(app.messages) != 120 {
		t.Errorf("no new message: moreExhausted=%v len=%d, want true/120", app.moreExhausted, len(app.messages))
	}

	// 2. A new message arrives on the broker -> probe returns 121 rows -> flag cleared.
	uc.browseMsgs = makeMsgs(121)
	res, _ = app.fetchMessages()().([]domain.Message)
	m, _ = app.Update(res)
	app = m.(*ClassicAppModel)
	if app.moreExhausted || len(app.messages) != 121 {
		t.Errorf("new message: moreExhausted=%v len=%d, want false/121", app.moreExhausted, len(app.messages))
	}

	// 3. Messages consumed (list shrinks) -> flag preserved, list shrinks without error.
	app.moreExhausted = true
	uc.browseMsgs = makeMsgs(80)
	res, _ = app.fetchMessages()().([]domain.Message)
	m, _ = app.Update(res)
	app = m.(*ClassicAppModel)
	if !app.moreExhausted || len(app.messages) != 80 {
		t.Errorf("shrunk list: moreExhausted=%v len=%d, want true/80", app.moreExhausted, len(app.messages))
	}

	// 4. Non-exhausted state never probes beyond the window.
	app.moreExhausted = false
	_ = app.fetchMessages()()
	if uc.lastLimit != 80 {
		t.Errorf("non-exhausted tick limit = %d, want 80 (window)", uc.lastLimit)
	}
}

func TestArtemisSnapshot_FilePermissions0600(t *testing.T) {
	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	app := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1:61616", "DEV", false, 0, false)
	msg, ok := app.takeSnapshot()().(snapshotSavedMsg)
	if !ok || msg.err != nil {
		t.Fatalf("Artemis takeSnapshot failed: ok=%v msg=%+v", ok, msg)
	}
	info, err := os.Stat(filepath.Join(tmpDir, msg.filename))
	if err != nil {
		t.Fatalf("stat Artemis snapshot: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("Artemis snapshot file permissions = %04o, want 0600", perm)
	}
}
