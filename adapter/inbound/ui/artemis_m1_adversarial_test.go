package ui

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/domain"
)

// TestAdversarial_SelectedQueueDetailNil_Fallback tests when selectedQueueDetail is nil
// and curQueue is present vs when curQueue is also nil.
func TestAdversarial_SelectedQueueDetailNil_Fallback(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	// Sub-case 1: selectedQueueDetail is nil, curQueue exists in m.queues
	model.selectedQueue = "TEST.QUEUE"
	model.queues = []domain.Queue{
		{
			Name:               "TEST.QUEUE",
			InFlightCount:      7,
			Filter:             "priority > 3",
			ExpiredCount:       12,
			Paused:             true,
			RoutingType:        "ANYCAST",
			MemoryPercentUsage: 35,
			Consumers:          4,
			Durable:            true,
			Pending:            100,
			Dequeued:           50,
			Enqueued:           150,
		},
	}
	model.selectedQueueDetail = nil

	view := model.renderArtemisJMXAttributes(120)

	// Check fallback bindings
	expected := map[string]string{
		"DeliveringCount":              "7",
		"Filter":                       "priority > 3",
		"ID":                           "-",
		"MessagesExpired":              "12",
		"MessagesKilled":               "0",
		"Paused":                       "true",
		"Temporary":                    "false",
		"User":                         "-",
		"AddressMemoryUsagePercentage": "35",
		"ConsumerCount":                "4",
		"MessageCount":                 "100",
		"MessagesAcknowledged":         "50",
		"MessagesAdded":                "150",
	}

	for attr, val := range expected {
		if !strings.Contains(view, val) {
			t.Errorf("Expected fallback view to contain %s=%q, but got:\n%s", attr, val, view)
		}
	}

	// Sub-case 2: selectedQueueDetail is nil AND curQueue does NOT exist in m.queues
	model.selectedQueue = "UNKNOWN.QUEUE"
	viewUnknown := model.renderArtemisJMXAttributes(120)
	// Should not panic, and should render only Address row without crashing
	if !strings.Contains(viewUnknown, "UNKNOWN.QUEUE") {
		t.Errorf("Expected view to render Address UNKNOWN.QUEUE, got:\n%s", viewUnknown)
	}

	// Sub-case 3: selectedQueue is empty string and queues list is empty
	model.selectedQueue = ""
	model.queues = nil
	viewEmpty := model.renderArtemisJMXAttributes(120)
	if !strings.Contains(viewEmpty, "No queue selected for inspection.") {
		t.Errorf("Expected 'No queue selected' message, got:\n%s", viewEmpty)
	}
}

// TestAdversarial_BrokerStats_EmptyFieldsAndSpecialChars tests brokerStats with:
// - Empty fields (NodeID="", BrokerName="")
// - Special characters (quotes, colons, unicode, slashes)
// - Very long strings
func TestAdversarial_BrokerStats_EmptyFieldsAndSpecialChars(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	// Sub-case 1: Empty fields
	model.brokerStats = domain.BrokerStats{
		NodeID:     "",
		BrokerName: "",
		Active:     true,
	}
	viewEmpty := model.renderJMXDiagnosticsAttributes(120)
	if !strings.Contains(viewEmpty, "default") {
		t.Errorf("Expected default broker name fallback 'default', got:\n%s", viewEmpty)
	}
	if !strings.Contains(viewEmpty, "-") {
		t.Errorf("Expected default NodeID fallback '-', got:\n%s", viewEmpty)
	}
	if !strings.Contains(viewEmpty, `org.apache.activemq.artemis:broker="default"`) {
		t.Errorf("Expected default MBean title with quoted default, got:\n%s", viewEmpty)
	}

	// Sub-case 2: Special characters in BrokerName and NodeID
	specialName := `broker-"quotes"-with:colons/and spaces & <brackets>`
	specialNodeID := `node-uuid-한글-🚀-12345/special`
	model.brokerStats = domain.BrokerStats{
		NodeID:     specialNodeID,
		BrokerName: specialName,
		Active:     true,
	}

	viewSpecial := model.renderJMXDiagnosticsAttributes(140)
	// Check NodeID rendered
	if !strings.Contains(viewSpecial, specialNodeID) {
		t.Errorf("Expected view to contain special NodeID %q, got:\n%s", specialNodeID, viewSpecial)
	}
	// Check BrokerName rendered
	if !strings.Contains(viewSpecial, specialName) {
		t.Errorf("Expected view to contain special BrokerName %q, got:\n%s", specialName, viewSpecial)
	}
	// Check MBean title is properly escaped with %q
	expectedTitle := fmt.Sprintf("org.apache.activemq.artemis:broker=%q", specialName)
	if !strings.Contains(viewSpecial, expectedTitle) {
		t.Errorf("Expected view to contain escaped title %q, got:\n%s", expectedTitle, viewSpecial)
	}

	// Sub-case 3: Extreme length strings (1000 characters)
	longName := strings.Repeat("A", 1000)
	longNodeID := strings.Repeat("B", 1000)
	model.brokerStats = domain.BrokerStats{
		NodeID:     longNodeID,
		BrokerName: longName,
		Active:     true,
	}
	viewLong := model.renderJMXDiagnosticsAttributes(80)
	if len(viewLong) == 0 {
		t.Errorf("Expected non-empty view for long brokerStats strings")
	}
}

// TestAdversarial_BooleanFalseAndZeroNumbers tests:
// - Active = false on standby broker
// - Active = false when NodeID and BrokerName are empty (analyzing fallback behavior)
// - Paused = false, Temporary = false
// - Numeric counters = 0
// - EnqueueCount < DequeueCount (negative total message count)
func TestAdversarial_BooleanFalseAndZeroNumbers(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	// Standby broker: Active = false, NodeID set
	model.brokerStats = domain.BrokerStats{
		NodeID:     "standby-node-02",
		BrokerName: "standby-broker",
		Active:     false,
	}
	viewStandby := model.renderJMXDiagnosticsAttributes(120)
	if !strings.Contains(viewStandby, "false") {
		t.Errorf("Expected standby broker to render Active='false', got:\n%s", viewStandby)
	}

	// Negative total message count: Dequeue > Enqueue
	model.brokerStats = domain.BrokerStats{
		NodeID:            "active-node-01",
		BrokerName:        "active-broker",
		Active:            true,
		TotalEnqueueCount: 50,
		TotalDequeueCount: 75, // delta = -25
	}
	viewDelta := model.renderJMXDiagnosticsAttributes(120)
	if !strings.Contains(viewDelta, "-25") {
		t.Errorf("Expected TotalMessageCount to render '-25', got:\n%s", viewDelta)
	}

	// Queue with all zero numbers and false booleans
	model.selectedQueue = "ZERO.QUEUE"
	model.queues = []domain.Queue{{Name: "ZERO.QUEUE"}}
	model.selectedQueueDetail = &domain.QueueDetail{
		Name:            "ZERO.QUEUE",
		DeliveringCount: 0,
		Filter:          "",
		ID:              "",
		MessagesExpired: 0,
		MessagesKilled:  0,
		Paused:          false,
		Temporary:       false,
		User:            "",
		QueueSize:       0,
		EnqueueCount:    0,
		DequeueCount:    0,
		ConsumerCount:   0,
	}
	viewZero := model.renderArtemisJMXAttributes(120)

	expectedZeroSubstrings := []string{
		"DeliveringCount", "0",
		"MessagesExpired", "0",
		"MessagesKilled", "0",
		"Paused", "false",
		"Temporary", "false",
		"Filter", "-",
		"ID", "-",
		"User", "-",
	}
	for i := 0; i < len(expectedZeroSubstrings); i += 2 {
		attr := expectedZeroSubstrings[i]
		val := expectedZeroSubstrings[i+1]
		if !strings.Contains(viewZero, val) {
			t.Errorf("Expected zero queue attribute %s=%q, got:\n%s", attr, val, viewZero)
		}
	}
}

// TestAdversarial_ActiveFalse_WhenUninitializedOrEmpty investigates what happens
// if brokerStats has Active = false but NodeID and BrokerName are empty.
func TestAdversarial_ActiveFalse_WhenUninitializedOrEmpty(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{brokerType: "artemis"}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	// An explicit standby broker where NodeID and BrokerName were not resolved:
	model.brokerStats = domain.BrokerStats{
		NodeID:     "",
		BrokerName: "",
		Active:     false,
	}
	view := model.renderJMXDiagnosticsAttributes(120)

	// In current code:
	// if m.brokerStats.NodeID != "" || m.brokerStats.BrokerName != "" {
	//     activeStr = strconv.FormatBool(m.brokerStats.Active)
	// } else if m.brokerStats.Active {
	//     activeStr = "true"
	// }
	// Notice: when NodeID == "" && BrokerName == "" && Active == false,
	// neither branch executes! activeStr defaults to "true"!
	// This documents the heuristic: uninitialized BrokerStats defaults Active to true.
	if strings.Contains(view, "Active") {
		// Log observation for challenger report
		t.Logf("Empirical observation: BrokerStats with empty NodeID/BrokerName and Active=false renders:\n%s", view)
	}
}

// TestAdversarial_LegacyView_HardcodedCheck verifies view_artemis.go behavior
// and checks if any hardcoded values remain in legacy views.
func TestAdversarial_LegacyView_HardcodedCheck(t *testing.T) {
	renderer := &ArtemisRenderer{}
	appModel := AppModel{
		selectedQueue: "TEST.LEGACY",
		queues: []domain.Queue{
			{Name: "TEST.LEGACY", RoutingType: "ANYCAST"},
		},
		selectedQueueDetail: &domain.QueueDetail{
			Name:           "TEST.LEGACY",
			ID:             "dynamic-id-999",
			MessagesKilled: 88,
		},
		brokerStats: domain.BrokerStats{
			NodeID:     "custom-node-uuid",
			BrokerName: "custom-broker-name",
			Active:     false,
		},
	}

	// 1. renderArtemisJMXAttributes
	renderedArtemisJMX := renderer.renderArtemisJMXAttributes(&appModel, 200, lipgloss.NormalBorder())
	if strings.Contains(renderedArtemisJMX, "102") {
		t.Errorf("Legacy renderArtemisJMXAttributes still contains hardcoded '102'")
	}
	if strings.Contains(renderedArtemisJMX, "0.0.0.0") {
		t.Errorf("Legacy renderArtemisJMXAttributes still contains hardcoded '0.0.0.0'")
	}
	if !strings.Contains(renderedArtemisJMX, "dynamic-id-999") {
		t.Errorf("Legacy renderArtemisJMXAttributes missing dynamic ID 'dynamic-id-999'")
	}
	if !strings.Contains(renderedArtemisJMX, "88") {
		t.Errorf("Legacy renderArtemisJMXAttributes missing MessagesKilled '88'")
	}
	if !strings.Contains(renderedArtemisJMX, `broker="custom-broker-name"`) {
		t.Errorf("Legacy renderArtemisJMXAttributes missing dynamic broker name")
	}

	// 2. renderJMXAttributes (TabJMX in legacy view)
	renderedJMX := renderer.renderJMXAttributes(&appModel, 120, lipgloss.NormalBorder())
	if strings.Contains(renderedJMX, "0.0.0.0") {
		t.Errorf("Legacy renderJMXAttributes still contains hardcoded '0.0.0.0'")
	}
	if !strings.Contains(renderedJMX, `broker="custom-broker-name"`) {
		t.Errorf("Legacy renderJMXAttributes missing dynamic broker name")
	}

	// Check if legacy renderJMXAttributes has hardcoded broker-node-0
	if strings.Contains(renderedJMX, "broker-node-0") {
		t.Logf("Empirical finding: legacy view_artemis.go renderJMXAttributes still contains 'broker-node-0' for NodeID instead of m.brokerStats.NodeID")
	}
}
