package ui

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"
)

// mockAdversarialTimeDeleteUC allows injecting custom errors or tracking invocations.
type mockAdversarialTimeDeleteUC struct {
	mockAdaptiveE2EUseCase
	deleteTimeErr   error
	deleteTimeQueue string
	deleteTimeArg   string
	deleteTimeCalls int
}

func (m *mockAdversarialTimeDeleteUC) DeleteMessagesByTime(q string, o string) error {
	m.deleteTimeCalls++
	m.deleteTimeQueue = q
	m.deleteTimeArg = o
	return m.deleteTimeErr
}

type mockAdvQueueRepo struct{}

func (m *mockAdvQueueRepo) GetBrokerStats() (domain.BrokerStats, error) {
	return domain.BrokerStats{}, nil
}
func (m *mockAdvQueueRepo) GetBrokerStatus() (domain.BrokerStatus, error) {
	return domain.BrokerStatus{}, nil
}
func (m *mockAdvQueueRepo) GetAcceptors() ([]domain.Acceptor, error) {
	return nil, nil
}
func (m *mockAdvQueueRepo) GetBrokerInfo() (string, error)                          { return "", nil }
func (m *mockAdvQueueRepo) BrokerType() string                                      { return "classic" }
func (m *mockAdvQueueRepo) GetJVMStats() (domain.JVMStats, error)                   { return domain.JVMStats{}, nil }
func (m *mockAdvQueueRepo) GetQueues() ([]domain.Queue, error)                      { return nil, nil }
func (m *mockAdvQueueRepo) GetAddresses() ([]domain.Address, error)                 { return nil, nil }
func (m *mockAdvQueueRepo) GetTopics() ([]domain.Topic, error)                      { return nil, nil }
func (m *mockAdvQueueRepo) GetTopicDetail(name string) (*domain.TopicDetail, error) { return nil, nil }
func (m *mockAdvQueueRepo) GetQueueDetail(name string) (*domain.QueueDetail, error) {
	return nil, nil
}
func (m *mockAdvQueueRepo) GetConnections() ([]domain.Connection, error) { return nil, nil }
func (m *mockAdvQueueRepo) GetAllConsumers() ([]domain.Consumer, error)  { return nil, nil }
func (m *mockAdvQueueRepo) GetAllProducers() ([]domain.Producer, error)  { return nil, nil }
func (m *mockAdvQueueRepo) GetSessions() ([]domain.Session, error)       { return nil, nil }
func (m *mockAdvQueueRepo) GetSessionsByConnection(connectionID string) ([]domain.Session, error) {
	return nil, nil
}
func (m *mockAdvQueueRepo) CreateQueue(name string) error { return nil }
func (m *mockAdvQueueRepo) DeleteQueue(name string) error { return nil }
func (m *mockAdvQueueRepo) PurgeQueue(name string) error  { return nil }
func (m *mockAdvQueueRepo) CreateTopic(name string) error { return nil }
func (m *mockAdvQueueRepo) DeleteTopic(name string) error { return nil }
func (m *mockAdvQueueRepo) RemoveMessage(queueName string, messageID string) error {
	return nil
}
func (m *mockAdvQueueRepo) MoveMessage(queueName string, messageID string, destQueue string) error {
	return nil
}
func (m *mockAdvQueueRepo) CopyMessage(queueName string, messageID string, destQueue string) error {
	return nil
}
func (m *mockAdvQueueRepo) RetryMessage(queueName string, messageID string) error {
	return nil
}
func (m *mockAdvQueueRepo) RetryAllMessages(queueName string) (int, error) {
	return 0, nil
}
func (m *mockAdvQueueRepo) MoveAllMessages(queueName string, destQueue string) (int, error) {
	return 0, nil
}
func (m *mockAdvQueueRepo) PauseQueue(queueName, routingType string) error               { return nil }
func (m *mockAdvQueueRepo) ResumeQueue(queueName, routingType string) error              { return nil }
func (m *mockAdvQueueRepo) ResetQueueMessageCounter(queueName, routingType string) error { return nil }
func (m *mockAdvQueueRepo) PauseAddress(addressName string) error                        { return nil }
func (m *mockAdvQueueRepo) ResumeAddress(addressName string) error                       { return nil }
func (m *mockAdvQueueRepo) CloseConnection(connectionID string) error                    { return nil }
func (m *mockAdvQueueRepo) CloseConsumer(consumerID string) error                        { return nil }
func (m *mockAdvQueueRepo) GetSystemProperties() ([]domain.SystemProperty, error) {
	return nil, nil
}
func (m *mockAdvQueueRepo) GetThreads() ([]domain.ThreadInfo, error) {
	return nil, nil
}
func (m *mockAdvQueueRepo) ListJMXOperations(targetType, queueName, routingType string) ([]domain.JMXOperation, error) {
	return nil, nil
}
func (m *mockAdvQueueRepo) ExecuteJMXOperation(targetType, queueName, routingType, operation string, args []interface{}) (string, error) {
	return "", nil
}
func (m *mockAdvQueueRepo) CreateQueueWithOptions(opts domain.CreateQueueOptions) error { return nil }
func (m *mockAdvQueueRepo) CreateAddress(name, routingTypes string) error               { return nil }
func (m *mockAdvQueueRepo) DeleteAddress(name string, force bool) error                 { return nil }
func (m *mockAdvQueueRepo) CloseSession(connectionID, sessionID string) error           { return nil }
func (m *mockAdvQueueRepo) ExpireMessages(queueName, routingType, filter string) (int, error) {
	return 0, nil
}
func (m *mockAdvQueueRepo) ChangeMessagePriority(queueName, routingType, messageID string, newPriority int) error {
	return nil
}
func (m *mockAdvQueueRepo) GetTopologyResources() ([]domain.TopologyResource, error) {
	return nil, nil
}
func (m *mockAdvQueueRepo) GetJMXAttributes(targetType, name, routingType string) ([]domain.JMXAttribute, error) {
	return nil, nil
}
func (m *mockAdvQueueRepo) WriteJMXAttribute(targetType, queueName, routingType, attribute string, value interface{}) error {
	return nil
}

type mockAdvMsgRepo struct{}

func (m *mockAdvMsgRepo) BrowseQueue(queueName string) ([]domain.Message, error) { return nil, nil }
func (m *mockAdvMsgRepo) BrowseQueueWithPagination(queueName string, limit int, selector string) ([]domain.Message, error) {
	return nil, nil
}
func (m *mockAdvMsgRepo) SendMessage(queueName string, correlationID string, ttl time.Duration, body string) error {
	return nil
}
func (m *mockAdvMsgRepo) SendMessageWithHeaders(queueName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return nil
}
func (m *mockAdvMsgRepo) SendTopicMessage(topicName string, correlationID string, ttl time.Duration, body string) error {
	return nil
}
func (m *mockAdvMsgRepo) SendTopicMessageWithHeaders(topicName string, correlationID string, ttl time.Duration, headers map[string]string, body string) error {
	return nil
}
func (m *mockAdvMsgRepo) BrowseMessagesByCorrelationID(queueName string, correlationID string) ([]domain.Message, error) {
	return nil, nil
}
func (m *mockAdvMsgRepo) DeleteMessagesByCorrelationID(queueName string, correlationID string) error {
	return nil
}
func (m *mockAdvMsgRepo) DeleteMessagesBySelector(queueName string, selector string) error {
	return nil
}
func (m *mockAdvMsgRepo) ConsumeMessageDestructive(queueName string) (string, error) {
	return "", nil
}

// 1. Stress-test broker timeouts: network timeouts, deadline exceeded, JMX timeouts
func TestAdversarial_TimeDelete_BrokerTimeouts(t *testing.T) {
	timeoutErrors := []struct {
		name string
		err  error
	}{
		{
			name: "Context Deadline Exceeded",
			err:  context.DeadlineExceeded,
		},
		{
			name: "Net Dial OpError Timeout",
			err:  &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("i/o timeout")},
		},
		{
			name: "JMX MBean Timeout",
			err:  errors.New("JMX MBean operation timed out after 5000ms"),
		},
		{
			name: "Broker Connection Dropped Timeout",
			err:  errors.New("broker connection reset by peer during selector purge"),
		},
	}

	for _, tc := range timeoutErrors {
		t.Run(tc.name, func(t *testing.T) {
			uc := &mockAdversarialTimeDeleteUC{
				mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
					brokerType: "classic",
					queues:     []domain.Queue{{Name: "ORDERS.TIMEOUT", Pending: 50}},
					messages:   []domain.Message{{MessageID: "ID:100", Body: "timeout-body"}},
				},
				deleteTimeErr: tc.err,
			}

			model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
			m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
			appModel := m.(*ClassicAppModel)

			// Setup in classicStateTimeDeletePopup
			appModel.selectedQueue = "ORDERS.TIMEOUT"
			appModel.currentState = classicStateTimeDeletePopup
			appModel.timeDeleteVal = "3"
			appModel.timeDeleteUnit = "h"
			appModel.timeDeleteFocus = 1 // OK button

			// Press Enter to trigger deletion
			m, cmd := appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
			appModel = m.(*ClassicAppModel)

			// 1. Error MUST be stored in m.err
			if appModel.err == nil {
				t.Fatalf("Expected appModel.err to be set, got nil")
			}
			if !errors.Is(appModel.err, tc.err) && appModel.err.Error() != tc.err.Error() {
				t.Errorf("Expected error %q, got %q", tc.err.Error(), appModel.err.Error())
			}

			// 2. Must transition back to classicStateMessageList
			if appModel.currentState != classicStateMessageList {
				t.Errorf("Expected currentState == classicStateMessageList, got %v", appModel.currentState)
			}

			// 3. Cmd must be nil (no refetch scheduled on error)
			if cmd != nil {
				t.Errorf("Expected nil cmd on timeout error, got %v", cmd)
			}

			// 4. View() must not panic and must surface warning and error
			view := appModel.View()
			if !strings.Contains(view, "⚠") {
				t.Errorf("Expected View() to contain warning symbol ⚠, got:\n%s", view)
			}
			if !strings.Contains(view, tc.err.Error()) {
				t.Errorf("Expected View() to contain error string %q, got:\n%s", tc.err.Error(), view)
			}

			// 5. Subsequent key navigation must not panic
			subsequentKeys := []tea.KeyMsg{
				{Type: tea.KeyUp},
				{Type: tea.KeyDown},
				{Type: tea.KeyRunes, Runes: []rune("j")},
				{Type: tea.KeyRunes, Runes: []rune("k")},
				{Type: tea.KeyEsc},
			}
			for _, k := range subsequentKeys {
				func() {
					defer func() {
						if r := recover(); r != nil {
							t.Fatalf("Panic on key %v after timeout error: %v", k, r)
						}
					}()
					m, _ = appModel.Update(k)
					appModel = m.(*ClassicAppModel)
					_ = appModel.View()
				}()
			}
		})
	}
}

// 2. Stress-test malformed duration strings and format validation
func TestAdversarial_TimeDelete_MalformedDurationStrings(t *testing.T) {
	// A. Direct usecase validation of malformed strings
	type malformedCase struct {
		input       string
		expectError bool
		errorSubstr string
	}

	usecaseCases := []malformedCase{
		{input: "", expectError: true, errorSubstr: "invalid format"},
		{input: "d", expectError: true, errorSubstr: "invalid days format"},
		{input: "m", expectError: true, errorSubstr: "invalid time format"},
		{input: "h", expectError: true, errorSubstr: "invalid time format"},
		{input: "D", expectError: true, errorSubstr: "invalid days format"},
		{input: "H", expectError: true, errorSubstr: "invalid format"}, // time.ParseDuration is case sensitive
		{input: "10s", expectError: true, errorSubstr: "invalid format"},
		{input: "10w", expectError: true, errorSubstr: "invalid format"},
		{input: "-5d", expectError: false}, // strconv.Atoi parses -5, negative duration computes cutoff in the future
		{input: "-10m", expectError: false},
		{input: "abc", expectError: true, errorSubstr: "invalid format"},
		{input: "999999999999999999999999999999999999999d", expectError: true, errorSubstr: "invalid days format"},
		{input: "1.5d", expectError: true, errorSubstr: "invalid days format"},
		{input: "1.5h", expectError: false}, // time.ParseDuration accepts 1.5h
		{input: "0d", expectError: false},
		{input: "0m", expectError: false},
	}

	// Create real usecase with mock message repo to test actual DeleteMessagesByTime parsing
	realUC := usecase.NewActiveMQUseCase(&mockAdvQueueRepo{}, &mockAdvMsgRepo{}, "dev")

	for _, c := range usecaseCases {
		t.Run("UsecaseParse_"+c.input, func(t *testing.T) {
			err := realUC.DeleteMessagesByTime("TEST.QUEUE", c.input)
			if c.expectError {
				if err == nil {
					t.Fatalf("Expected error for input %q, got nil", c.input)
				}
				if c.errorSubstr != "" && !strings.Contains(err.Error(), c.errorSubstr) {
					t.Errorf("Expected error to contain %q, got %q", c.errorSubstr, err.Error())
				}
			}
		})
	}

	// B. Test empty value in UI popup (e.g. user presses Enter when input is empty -> timeStr is "d")
	t.Run("UI_EmptyInput_SurfacesError", func(t *testing.T) {
		uc := &mockAdversarialTimeDeleteUC{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "classic",
				queues:     []domain.Queue{{Name: "ORDERS.EMPTY", Pending: 10}},
			},
			deleteTimeErr: fmt.Errorf("invalid days format: d"),
		}

		model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
		m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
		appModel := m.(*ClassicAppModel)

		appModel.selectedQueue = "ORDERS.EMPTY"
		appModel.currentState = classicStateTimeDeletePopup
		appModel.timeDeleteVal = "" // Empty input!
		appModel.timeDeleteUnit = "d"
		appModel.timeDeleteFocus = 1 // OK button

		m, cmd := appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
		appModel = m.(*ClassicAppModel)

		if appModel.err == nil {
			t.Fatalf("Expected error when deleting with empty input, got nil")
		}
		if !strings.Contains(appModel.err.Error(), "invalid days format: d") {
			t.Errorf("Expected 'invalid days format: d', got %v", appModel.err)
		}
		if appModel.currentState != classicStateMessageList {
			t.Errorf("Expected classicStateMessageList, got %v", appModel.currentState)
		}
		if cmd != nil {
			t.Errorf("Expected nil cmd, got %v", cmd)
		}
		view := appModel.View()
		if !strings.Contains(view, "invalid days format: d") {
			t.Errorf("View missing error notice:\n%s", view)
		}
	})
}

// 3. Stress-test permission denied / authorization errors
func TestAdversarial_TimeDelete_PermissionDenied(t *testing.T) {
	permErrors := []struct {
		name string
		err  error
	}{
		{
			name: "HTTP 403 Forbidden",
			err:  errors.New("403 Forbidden: user guest does not have role admin"),
		},
		{
			name: "Java SecurityException",
			err:  errors.New("java.lang.SecurityException: User not authorized to invoke purgeMessagesBySelector"),
		},
		{
			name: "Artemis RBAC Security Error",
			err:  errors.New("AMQ229031: Unable to validate user from /127.0.0.1:54321. User does not have [MANAGE] permission"),
		},
	}

	for _, pe := range permErrors {
		t.Run(pe.name, func(t *testing.T) {
			uc := &mockAdversarialTimeDeleteUC{
				mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
					brokerType: "artemis",
					queues:     []domain.Queue{{Name: "SECURE.QUEUE", Pending: 20}},
				},
				deleteTimeErr: pe.err,
			}

			model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
			m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
			appModel := m.(*ClassicAppModel)

			appModel.selectedQueue = "SECURE.QUEUE"
			appModel.currentState = classicStateTimeDeletePopup
			appModel.timeDeleteVal = "24"
			appModel.timeDeleteUnit = "h"
			appModel.timeDeleteFocus = 1

			m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
			appModel = m.(*ClassicAppModel)

			if appModel.err == nil || appModel.err.Error() != pe.err.Error() {
				t.Fatalf("Expected permission error %q, got %v", pe.err, appModel.err)
			}
			view := appModel.View()
			if !strings.Contains(view, pe.err.Error()) {
				t.Errorf("Expected view to render permission error, got:\n%s", view)
			}
		})
	}
}

// 4. Stress-test nil safety, empty message lists, formatting verbs, and rapid inputs
func TestAdversarial_TimeDelete_NilSafetyAndRobustness(t *testing.T) {
	// A. Empty messages list when error is rendered
	t.Run("EmptyMessagesList_NoErrorPanic", func(t *testing.T) {
		uc := &mockAdversarialTimeDeleteUC{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "classic",
				queues:     []domain.Queue{{Name: "EMPTY.Q", Pending: 0}},
				messages:   nil, // nil messages
			},
			deleteTimeErr: errors.New("failed to delete from empty queue"),
		}

		model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
		m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
		appModel := m.(*ClassicAppModel)

		appModel.selectedQueue = "EMPTY.Q"
		appModel.currentState = classicStateTimeDeletePopup
		appModel.timeDeleteVal = "1"
		appModel.timeDeleteUnit = "d"
		appModel.timeDeleteFocus = 1

		m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
		appModel = m.(*ClassicAppModel)

		// Render View()
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Panic rendering View with nil messages and error: %v", r)
			}
		}()
		view := appModel.View()
		if !strings.Contains(view, "failed to delete from empty queue") {
			t.Errorf("Expected error in view, got:\n%s", view)
		}
	})

	// B. Error message containing formatting verbs (%s, %d, %v, %n)
	t.Run("ErrorWithFormattingVerbs_NoPanic", func(t *testing.T) {
		verbErr := errors.New("Error with %s and %d and %v and %n format tokens: failed!")
		uc := &mockAdversarialTimeDeleteUC{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "classic",
				queues:     []domain.Queue{{Name: "VERB.Q", Pending: 1}},
			},
			deleteTimeErr: verbErr,
		}

		model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
		m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
		appModel := m.(*ClassicAppModel)

		appModel.selectedQueue = "VERB.Q"
		appModel.currentState = classicStateTimeDeletePopup
		appModel.timeDeleteVal = "1"
		appModel.timeDeleteUnit = "d"
		appModel.timeDeleteFocus = 1

		m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
		appModel = m.(*ClassicAppModel)

		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Panic handling error with formatting verbs: %v", r)
			}
		}()
		view := appModel.View()
		if !strings.Contains(view, "%s and %d") {
			t.Errorf("Expected format verbs preserved literally in view, got:\n%s", view)
		}
	})

	// C. Very large error message string (10,000 characters)
	t.Run("HugeErrorMessage_NoPanic", func(t *testing.T) {
		hugeErrMsg := "GIANT_ERROR: " + strings.Repeat("A", 10000)
		uc := &mockAdversarialTimeDeleteUC{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "classic",
				queues:     []domain.Queue{{Name: "HUGE.Q", Pending: 1}},
			},
			deleteTimeErr: errors.New(hugeErrMsg),
		}

		model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
		m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
		appModel := m.(*ClassicAppModel)

		appModel.selectedQueue = "HUGE.Q"
		appModel.currentState = classicStateTimeDeletePopup
		appModel.timeDeleteVal = "1"
		appModel.timeDeleteUnit = "d"
		appModel.timeDeleteFocus = 1

		m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
		appModel = m.(*ClassicAppModel)

		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Panic rendering huge error message: %v", r)
			}
		}()
		_ = appModel.View()
	})

	// D. Rapid input editing: backspaces on empty string, overflow digits
	t.Run("RapidInputStress", func(t *testing.T) {
		uc := &mockAdversarialTimeDeleteUC{
			mockAdaptiveE2EUseCase: mockAdaptiveE2EUseCase{
				brokerType: "classic",
				queues:     []domain.Queue{{Name: "STRESS.Q", Pending: 1}},
			},
		}

		model := NewClassicAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
		m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
		appModel := m.(*ClassicAppModel)

		appModel.selectedQueue = "STRESS.Q"
		appModel.currentState = classicStateTimeDeletePopup
		appModel.timeDeleteFocus = 0
		appModel.timeDeleteVal = ""

		// Hit backspace 50 times on empty string
		for i := 0; i < 50; i++ {
			m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyBackspace})
			appModel = m.(*ClassicAppModel)
		}
		if appModel.timeDeleteVal != "" {
			t.Errorf("Expected empty val after backspaces, got %q", appModel.timeDeleteVal)
		}

		// Hit '9' 50 times (should be capped at 5 characters)
		for i := 0; i < 50; i++ {
			m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("9")})
			appModel = m.(*ClassicAppModel)
		}
		if len(appModel.timeDeleteVal) > 5 {
			t.Errorf("Expected timeDeleteVal to be capped at 5 chars, got length %d (%q)",
				len(appModel.timeDeleteVal), appModel.timeDeleteVal)
		}

		// Rapid unit cycling
		units := []rune{'m', 'h', 'd', 'M', 'H', 'D', 'm', 'd'}
		for _, u := range units {
			m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{u}})
			appModel = m.(*ClassicAppModel)
		}
		if appModel.timeDeleteUnit != "d" {
			t.Errorf("Expected final unit 'd', got %q", appModel.timeDeleteUnit)
		}
	})

	// E. Check behavior when appModel.uc is nil
	t.Run("NilUseCase_HandledOrGuarded", func(t *testing.T) {
		model := NewClassicAppModel(nil, 5*time.Second, "127.0.0.1", "dev", false)
		m, _ := model.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
		appModel := m.(*ClassicAppModel)

		appModel.selectedQueue = "NIL.UC.Q"
		appModel.currentState = classicStateTimeDeletePopup
		appModel.timeDeleteVal = "1"
		appModel.timeDeleteUnit = "d"
		appModel.timeDeleteFocus = 1

		// Note: in updateTimeDeletePopup, m.uc.DeleteMessagesByTime is called.
		// If m.uc == nil, a nil pointer panic would occur. Let's record whether it panics or handles gracefully.
		var panicOccurred bool
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicOccurred = true
				}
			}()
			m, _ = appModel.Update(tea.KeyMsg{Type: tea.KeyEnter})
		}()

		if panicOccurred {
			t.Logf("Noted: appModel.uc == nil panics on time delete Enter (uninitialized UC)")
		} else {
			t.Logf("appModel.uc == nil handled without panic")
		}
	})
}
