package ui

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/domain"
)

// TestArtemisJMXAttributes_DynamicDataBinding verifies that renderArtemisJMXAttributes
// binds all dynamic fields from selectedQueueDetail without displaying dummy placeholder values.
func TestArtemisJMXAttributes_DynamicDataBinding(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		queues: []domain.Queue{
			{Name: "ORDERS.FIFO", RoutingType: "ANYCAST", InFlightCount: 0},
		},
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "prod", false)
	model.selectedQueue = "ORDERS.FIFO"
	model.queues = uc.queues
	model.selectedQueueDetail = &domain.QueueDetail{
		Name:            "ORDERS.FIFO",
		DeliveringCount: 42,
		Filter:          "type = 'vip' AND priority > 3",
		ID:              "queue-node-9988",
		MessagesExpired: 17,
		MessagesKilled:  9,
		Paused:          true,
		Temporary:       true,
		User:            "alice_admin",
	}

	rendered := model.renderArtemisJMXAttributes(120)

	// Verify all dynamic values appear in the output table
	expectedSubstrings := []string{
		"DeliveringCount", "42",
		"Filter", "type = 'vip' AND priority > 3",
		"ID", "queue-node-9988",
		"MessagesExpired", "17",
		"MessagesKilled", "9",
		"Paused", "true",
		"Temporary", "true",
		"User", "alice_admin",
	}
	for _, expected := range expectedSubstrings {
		if !strings.Contains(rendered, expected) {
			t.Errorf("Expected rendered attributes to contain %q, but got:\n%s", expected, rendered)
		}
	}

	// Verify no hardcoded legacy placeholder strings remain
	forbiddenSubstrings := []string{
		"artemis-node-01",
		"0.0.0.0",
		"102",
	}
	for _, forbidden := range forbiddenSubstrings {
		if strings.Contains(rendered, forbidden) {
			t.Errorf("Rendered output contains forbidden placeholder string %q:\n%s", forbidden, rendered)
		}
	}
}

// TestArtemisJMXAttributes_FallbackToCurQueue verifies fallback to curQueue
// when selectedQueueDetail is nil.
func TestArtemisJMXAttributes_FallbackToCurQueue(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		queues: []domain.Queue{
			{
				Name:          "FALLBACK.QUEUE",
				InFlightCount: 23,
				Filter:        "priority > 5",
				ExpiredCount:  11,
				Paused:        true,
				RoutingType:   "MULTICAST",
			},
		},
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	model.selectedQueue = "FALLBACK.QUEUE"
	model.queues = uc.queues
	model.selectedQueueDetail = nil // explicitly nil detail

	rendered := model.renderArtemisJMXAttributes(120)

	expectedSubstrings := []string{
		"DeliveringCount", "23",
		"Filter", "priority > 5",
		"MessagesExpired", "11",
		"Paused", "true",
		"ID", "-",
		"User", "-",
		"RoutingType", "MULTICAST",
	}
	for _, expected := range expectedSubstrings {
		if !strings.Contains(rendered, expected) {
			t.Errorf("Expected fallback attributes to contain %q, but got:\n%s", expected, rendered)
		}
	}
}

// TestArtemisJMXAttributes_ZeroAndEmptyDefaults verifies that empty string fields
// fallback to "-" and numeric zero fields format cleanly to "0".
func TestArtemisJMXAttributes_ZeroAndEmptyDefaults(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		queues: []domain.Queue{
			{Name: "EMPTY.QUEUE"},
		},
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	model.selectedQueue = "EMPTY.QUEUE"
	model.queues = uc.queues
	model.selectedQueueDetail = &domain.QueueDetail{
		Name:            "EMPTY.QUEUE",
		DeliveringCount: 0,
		Filter:          "",
		ID:              "",
		MessagesExpired: 0,
		MessagesKilled:  0,
		Paused:          false,
		Temporary:       false,
		User:            "",
	}

	rendered := model.renderArtemisJMXAttributes(120)

	expectedSubstrings := []string{
		"DeliveringCount", "0",
		"Filter", "-",
		"ID", "-",
		"MessagesExpired", "0",
		"MessagesKilled", "0",
		"Paused", "false",
		"Temporary", "false",
		"User", "-",
	}
	for _, expected := range expectedSubstrings {
		if !strings.Contains(rendered, expected) {
			t.Errorf("Expected zero/empty defaults to contain %q, but got:\n%s", expected, rendered)
		}
	}
}

// TestArtemisJMXAttributes_NilGuards verifies that rendering does not panic
// when no queue is selected or queues list is empty.
func TestArtemisJMXAttributes_NilGuards(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		queues:     []domain.Queue{},
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	model.selectedQueue = ""
	model.queues = nil
	model.selectedQueueDetail = nil

	rendered := model.renderArtemisJMXAttributes(100)
	if !strings.Contains(rendered, "No queue selected for inspection.") {
		t.Errorf("Expected 'No queue selected' message when queues empty, got:\n%s", rendered)
	}
}

// TestJMXDiagnosticsAttributes_DynamicDataBinding verifies that broker diagnostics
// dynamically bind NodeID, BrokerName, Active, and dynamic MBean title.
func TestJMXDiagnosticsAttributes_DynamicDataBinding(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	model.brokerInfo = "Artemis/2.33.0"
	model.brokerStats = domain.BrokerStats{
		NodeID:     "artemis-custom-uuid-42",
		BrokerName: "artemis-prod-broker",
		Active:     true,
	}

	rendered := model.renderJMXDiagnosticsAttributes(120)

	expectedSubstrings := []string{
		"NodeID", "artemis-custom-uuid-42",
		"Name", "artemis-prod-broker",
		"Active", "true",
		`org.apache.activemq.artemis:broker="artemis-prod-broker"`,
	}
	for _, expected := range expectedSubstrings {
		if !strings.Contains(rendered, expected) {
			t.Errorf("Expected diagnostics to contain %q, but got:\n%s", expected, rendered)
		}
	}

	// Verify hardcoded default values are replaced
	if strings.Contains(rendered, "artemis-node-01") {
		t.Errorf("Diagnostics output contains legacy hardcoded 'artemis-node-01':\n%s", rendered)
	}
	if strings.Contains(rendered, `org.apache.activemq.artemis:broker="default"`) {
		t.Errorf("Diagnostics output contains static default broker MBean name:\n%s", rendered)
	}
	if strings.Contains(rendered, "amd64") {
		t.Errorf("Diagnostics output contains unproven 'amd64' architecture:\n%s", rendered)
	}
}

// TestJMXDiagnosticsAttributes_StandbyBroker verifies that an inactive HA standby broker
// accurately renders Active = false.
func TestJMXDiagnosticsAttributes_StandbyBroker(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	model.brokerStats = domain.BrokerStats{
		NodeID:     "standby-uuid-99",
		BrokerName: "standby-node",
		Active:     false,
	}

	rendered := model.renderJMXDiagnosticsAttributes(120)

	expectedSubstrings := []string{
		"NodeID", "standby-uuid-99",
		"Name", "standby-node",
		"Active", "false",
		`org.apache.activemq.artemis:broker="standby-node"`,
	}
	for _, expected := range expectedSubstrings {
		if !strings.Contains(rendered, expected) {
			t.Errorf("Expected standby broker attributes to contain %q, but got:\n%s", expected, rendered)
		}
	}
}

// TestJMXDiagnosticsAttributes_DefaultFallback verifies graceful defaults when brokerStats
// has not been populated yet.
func TestJMXDiagnosticsAttributes_DefaultFallback(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	model.brokerStats = domain.BrokerStats{} // zero value

	rendered := model.renderJMXDiagnosticsAttributes(120)

	expectedSubstrings := []string{
		"Active", "true",
		"Name", "default",
		"NodeID", "-",
		`org.apache.activemq.artemis:broker="default"`,
	}
	for _, expected := range expectedSubstrings {
		if !strings.Contains(rendered, expected) {
			t.Errorf("Expected default diagnostics to contain %q, but got:\n%s", expected, rendered)
		}
	}
}

// TestLegacyViewArtemis_EliminateHardcodedPlaceholders verifies that renderArtemisJMXAttributes
// in view_artemis.go has eliminated hardcoded "102" and "0.0.0.0".
func TestLegacyViewArtemis_EliminateHardcodedPlaceholders(t *testing.T) {
	renderer := &ArtemisRenderer{}
	appModel := AppModel{
		selectedQueue: "LEGACY.QUEUE",
		queues: []domain.Queue{
			{Name: "LEGACY.QUEUE", RoutingType: "ANYCAST"},
		},
		selectedQueueDetail: &domain.QueueDetail{
			Name:           "LEGACY.QUEUE",
			ID:             "dynamic-id-777",
			MessagesKilled: 15,
		},
		brokerStats: domain.BrokerStats{
			BrokerName: "artemis-cluster-node-1",
		},
	}

	rendered := renderer.renderArtemisJMXAttributes(&appModel, 200, lipgloss.NormalBorder())

	// Dynamic values must be present
	expectedSubstrings := []string{
		"dynamic-id-777",
		"15",
		`broker="artemis-cluster-node-1"`,
	}
	for _, expected := range expectedSubstrings {
		if !strings.Contains(rendered, expected) {
			t.Errorf("Expected legacy view to contain %q, but got:\n%s", expected, rendered)
		}
	}

	// Forbidden dummy values must NOT be present
	forbiddenSubstrings := []string{
		"102",
		"0.0.0.0",
	}
	for _, forbidden := range forbiddenSubstrings {
		if strings.Contains(rendered, forbidden) {
			t.Errorf("Legacy view contains forbidden placeholder string %q:\n%s", forbidden, rendered)
		}
	}
}

// TestLegacyViewArtemis_BrokerDiagnosticsNoZeroZeroZeroZero verifies that
// renderJMXAttributes in view_artemis.go does not contain hardcoded "0.0.0.0".
func TestLegacyViewArtemis_BrokerDiagnosticsNoZeroZeroZeroZero(t *testing.T) {
	renderer := &ArtemisRenderer{}
	appModel := AppModel{
		brokerStats: domain.BrokerStats{
			BrokerName: "artemis-core",
		},
	}

	rendered := renderer.renderJMXAttributes(&appModel, 120, lipgloss.NormalBorder())

	if strings.Contains(rendered, "0.0.0.0") {
		t.Errorf("Legacy broker diagnostics contains hardcoded '0.0.0.0':\n%s", rendered)
	}
	if !strings.Contains(rendered, `broker="artemis-core"`) {
		t.Errorf("Legacy broker diagnostics should contain dynamic broker name, got:\n%s", rendered)
	}
}

// TestDomainModels_NewFieldsIntegration verifies the new domain model fields maintain real state.
func TestDomainModels_NewFieldsIntegration(t *testing.T) {
	q := domain.Queue{
		Name:   "Q.TEST",
		Paused: true,
	}
	if !q.Paused {
		t.Errorf("Expected q.Paused to be true")
	}

	qd := domain.QueueDetail{
		Name:            "Q.DETAIL",
		ID:              "4294967295",
		Paused:          true,
		DeliveringCount: 100,
		MessagesExpired: 20,
		MessagesKilled:  5,
	}
	if qd.ID != "4294967295" || !qd.Paused || qd.DeliveringCount != 100 || qd.MessagesExpired != 20 || qd.MessagesKilled != 5 {
		t.Errorf("Unexpected QueueDetail field values: %+v", qd)
	}

	bs := domain.BrokerStats{
		NodeID:     "node-guid-1",
		BrokerName: "broker-alpha",
		Active:     true,
	}
	if bs.NodeID != "node-guid-1" || bs.BrokerName != "broker-alpha" || !bs.Active {
		t.Errorf("Unexpected BrokerStats field values: %+v", bs)
	}
	if strconv.FormatBool(bs.Active) != "true" {
		t.Errorf("Expected strconv.FormatBool(bs.Active) to be 'true'")
	}
}

// TestArtemisJMXAttributes_MismatchedQueueDetailFallback verifies that a stale
// selectedQueueDetail belonging to a different queue does not bleed into the selected queue.
func TestArtemisJMXAttributes_MismatchedQueueDetailFallback(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		queues: []domain.Queue{
			{
				Name:          "ACTIVE.Q",
				InFlightCount: 5,
				Filter:        "category = 'hardware'",
				Paused:        false,
			},
			{
				Name:          "OLD.Q",
				InFlightCount: 99,
				Paused:        true,
			},
		},
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	model.selectedQueue = "ACTIVE.Q"
	model.queues = uc.queues
	// Stale detail from OLD.Q
	model.selectedQueueDetail = &domain.QueueDetail{
		Name:            "OLD.Q",
		DeliveringCount: 99,
		Filter:          "stale-filter",
		ID:              "old-id",
		Paused:          true,
	}

	rendered := model.renderArtemisJMXAttributes(120)

	// Must reflect ACTIVE.Q, not OLD.Q
	if strings.Contains(rendered, "stale-filter") {
		t.Errorf("Rendered output contains stale filter from mismatched queue detail:\n%s", rendered)
	}
	if strings.Contains(rendered, "old-id") {
		t.Errorf("Rendered output contains stale ID from mismatched queue detail:\n%s", rendered)
	}
	// Must contain ACTIVE.Q values
	if !strings.Contains(rendered, "category = 'hardware'") {
		t.Errorf("Expected ACTIVE.Q filter to appear in fallback, got:\n%s", rendered)
	}
}

// TestArtemisJMXAttributes_QueueDetailPrecedence verifies that selectedQueueDetail
// overrides curQueue values when both are present and matching.
func TestArtemisJMXAttributes_QueueDetailPrecedence(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
		queues: []domain.Queue{
			{
				Name:          "PRECEDENCE.Q",
				InFlightCount: 1,
				Filter:        "old-filter",
				ExpiredCount:  2,
				Paused:        false,
			},
		},
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)
	model.selectedQueue = "PRECEDENCE.Q"
	model.queues = uc.queues
	model.selectedQueueDetail = &domain.QueueDetail{
		Name:            "PRECEDENCE.Q",
		DeliveringCount: 50,
		Filter:          "new-filter",
		ExpiredCount:    25,
		MessagesExpired: 25,
		Paused:          true,
		ID:              "prec-id-100",
		User:            "admin-user",
	}

	rendered := model.renderArtemisJMXAttributes(120)

	if !strings.Contains(rendered, "50") {
		t.Errorf("Expected DeliveringCount 50 from detail, got:\n%s", rendered)
	}
	if !strings.Contains(rendered, "new-filter") {
		t.Errorf("Expected Filter new-filter from detail, got:\n%s", rendered)
	}
	if !strings.Contains(rendered, "prec-id-100") {
		t.Errorf("Expected ID prec-id-100 from detail, got:\n%s", rendered)
	}
	if !strings.Contains(rendered, "admin-user") {
		t.Errorf("Expected User admin-user from detail, got:\n%s", rendered)
	}
}

// TestJMXDiagnosticsAttributes_ArchitectureAndMetricsNoFabrication verifies that:
// 1. Unproven "amd64" architecture is never fabricated; "-" is rendered instead.
// 2. Unavailable processors, load averages, and class counts render "-" instead of hardcoded 8, 0.59, or 8990.
// 3. Authoritative live metrics are faithfully displayed when provided.
func TestJMXDiagnosticsAttributes_ArchitectureAndMetricsNoFabrication(t *testing.T) {
	uc := &mockAdaptiveE2EUseCase{
		brokerType: "artemis",
	}
	model := NewArtemisAppModel(uc, 5*time.Second, "127.0.0.1", "dev", false)

	// Scenario 1: Zero stats (unpopulated) -> must render neutral "-"
	model.jvmStats = domain.JVMStats{}
	model.brokerStats = domain.BrokerStats{
		BrokerName: "live-broker",
		NodeID:     "node-123",
		Active:     true,
	}

	diagOut := model.renderJMXDiagnosticsAttributes(120)
	if strings.Contains(diagOut, "amd64") {
		t.Errorf("renderJMXDiagnosticsAttributes must not contain fabricated 'amd64':\n%s", diagOut)
	}

	runtimeOut := model.renderRuntimeDashboard(120)
	forbiddenDefaults := []string{"0.59", "8990"}
	for _, forbidden := range forbiddenDefaults {
		if strings.Contains(runtimeOut, forbidden) {
			t.Errorf("renderRuntimeTab contains forbidden default %q when stats are zero:\n%s", forbidden, runtimeOut)
		}
	}

	// Scenario 2: Populated authoritative stats -> must render live values
	model.jvmStats = domain.JVMStats{
		AvailableProcessors: 16,
		SystemLoadAverage:   2.45,
		LoadedClassCount:    10420,
	}

	diagOut2 := model.renderJMXDiagnosticsAttributes(120)
	if !strings.Contains(diagOut2, "16") {
		t.Errorf("Expected AvailableProcessors 16 in diagnostics, got:\n%s", diagOut2)
	}

	runtimeOut2 := model.renderRuntimeDashboard(120)
	expectedLive := []string{"16", "2.45", "10420"}
	for _, exp := range expectedLive {
		if !strings.Contains(runtimeOut2, exp) {
			t.Errorf("Expected live metric %q in runtime tab, got:\n%s", exp, runtimeOut2)
		}
	}
}

