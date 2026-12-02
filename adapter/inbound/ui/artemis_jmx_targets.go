package ui

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/domain"
)

type artemisJMXAttrsMsg struct {
	targetType string
	name       string
	attrs      []domain.JMXAttribute
}

type brokerJMXAttrsMsg []domain.JMXAttribute

func (m *ArtemisAppModel) currentArtemisJMXTargetType() string {
	switch m.artemisJMXTargetType {
	case "address", "acceptor":
		return m.artemisJMXTargetType
	default:
		return "queue"
	}
}

func (m *ArtemisAppModel) inspectedAddressName() string {
	if strings.TrimSpace(m.artemisJMXAddress) != "" {
		return strings.TrimSpace(m.artemisJMXAddress)
	}
	if addr, ok := m.selectedAddressAtCursor(); ok && strings.TrimSpace(addr.Name) != "" {
		return strings.TrimSpace(addr.Name)
	}
	if len(m.addresses) > 0 {
		return m.addresses[0].Name
	}
	return ""
}

func (m *ArtemisAppModel) inspectedAcceptorName() string {
	if strings.TrimSpace(m.artemisJMXAcceptor) != "" {
		return strings.TrimSpace(m.artemisJMXAcceptor)
	}
	if len(m.acceptors) > 0 {
		return m.acceptors[0].Name
	}
	return ""
}

func (m *ArtemisAppModel) currentArtemisJMXTarget() (string, string, string) {
	tt := m.currentArtemisJMXTargetType()
	switch tt {
	case "address":
		return "address", m.inspectedAddressName(), ""
	case "acceptor":
		return "acceptor", m.inspectedAcceptorName(), ""
	default:
		qName := m.inspectedQueueName()
		return "queue", qName, m.inspectedQueueRoutingType(qName)
	}
}

func (m *ArtemisAppModel) cycleArtemisJMXTargetType() tea.Cmd {
	switch m.currentArtemisJMXTargetType() {
	case "queue":
		m.artemisJMXTargetType = "address"
	case "address":
		m.artemisJMXTargetType = "acceptor"
	default:
		m.artemisJMXTargetType = "queue"
	}
	m.resetArtemisJMXTargetCache()

	var cmds []tea.Cmd
	switch m.artemisJMXTargetType {
	case "address":
		if len(m.addresses) == 0 {
			cmds = append(cmds, m.fetchAddresses())
		} else if m.artemisJMXAddress == "" {
			m.artemisJMXAddress = m.addresses[0].Name
		}
	case "acceptor":
		if len(m.acceptors) == 0 {
			cmds = append(cmds, m.fetchAcceptors())
		} else if m.artemisJMXAcceptor == "" {
			m.artemisJMXAcceptor = m.acceptors[0].Name
		}
	default:
		if len(m.queues) == 0 {
			cmds = append(cmds, m.fetchQueues())
		}
	}
	if cmd := m.lazyLoadArtemisJMXSubTab(); cmd != nil {
		cmds = append(cmds, cmd)
	}
	return tea.Batch(cmds...)
}

func (m *ArtemisAppModel) cycleArtemisJMXTargetItem(delta int) tea.Cmd {
	switch m.currentArtemisJMXTargetType() {
	case "address":
		if len(m.addresses) == 0 {
			return m.fetchAddresses()
		}
		idx := findNamedIndex(len(m.addresses), func(i int) string { return m.addresses[i].Name }, m.inspectedAddressName())
		next := (idx + delta + len(m.addresses)) % len(m.addresses)
		m.artemisJMXAddress = m.addresses[next].Name
	case "acceptor":
		if len(m.acceptors) == 0 {
			return m.fetchAcceptors()
		}
		idx := findNamedIndex(len(m.acceptors), func(i int) string { return m.acceptors[i].Name }, m.inspectedAcceptorName())
		next := (idx + delta + len(m.acceptors)) % len(m.acceptors)
		m.artemisJMXAcceptor = m.acceptors[next].Name
	default:
		if len(m.queues) == 0 {
			return m.fetchQueues()
		}
		idx := findNamedIndex(len(m.queues), func(i int) string { return m.queues[i].Name }, m.inspectedQueueName())
		next := (idx + delta + len(m.queues)) % len(m.queues)
		m.selectedQueue = m.queues[next].Name
		m.selectedQueueDetail = nil
	}
	m.resetArtemisJMXTargetCache()
	return m.lazyLoadArtemisJMXSubTab()
}

func findNamedIndex(n int, nameAt func(int) string, current string) int {
	for i := 0; i < n; i++ {
		if nameAt(i) == current {
			return i
		}
	}
	return 0
}

func (m *ArtemisAppModel) resetArtemisJMXTargetCache() {
	m.jmxAttrCursor = 0
	m.artemisJMXTargetAttrs = nil
	m.queueOps = nil
	m.queueOpsTable.SetRows(nil)
}

func (m *ArtemisAppModel) fetchArtemisJMXAttributes() tea.Cmd {
	targetType, name, routingType := m.currentArtemisJMXTarget()
	if name == "" {
		return nil
	}
	if targetType == "queue" && strings.TrimSpace(routingType) == "" {
		return nil
	}
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		attrs, err := uc.GetJMXAttributes(targetType, name, routingType)
		if err != nil {
			if errors.Is(err, domain.ErrUnsupported) {
				return artemisJMXAttrsMsg{targetType: targetType, name: name}
			}
			return artemisFetchErrMsg{err: err}
		}
		return artemisJMXAttrsMsg{targetType: targetType, name: name, attrs: attrs}
	}
}

func (m *ArtemisAppModel) fetchBrokerJMXAttributes() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		attrs, err := uc.GetJMXAttributes("broker", "", "")
		if err != nil {
			if errors.Is(err, domain.ErrUnsupported) {
				return brokerJMXAttrsMsg(nil)
			}
			return artemisFetchErrMsg{err: err}
		}
		return brokerJMXAttrsMsg(attrs)
	}
}

func (m *ArtemisAppModel) fetchArtemisJMXOps() tea.Cmd {
	targetType, name, routingType := m.currentArtemisJMXTarget()
	if name == "" {
		return nil
	}
	if targetType == "queue" {
		return m.fetchQueueJMXOps(name, routingType)
	}
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return artemisFetchErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		ops, err := uc.ListJMXOperations(targetType, name, routingType)
		if err != nil {
			return artemisFetchErrMsg{err: err}
		}
		return artemisJMXOpsMsg{targetType: targetType, name: name, ops: ops}
	}
}

func (m *ArtemisAppModel) handleJMXAttrFilterKey(msg tea.KeyMsg) (tea.Model, tea.Cmd, bool) {
	if m.activeTab == TabArtemisJMX && m.artemisJMXSubTab == jmxSubAttributes && m.artemisJMXAttrFilterActive {
		m.artemisJMXAttrFilter, m.artemisJMXAttrFilterActive = applyInlineFilterKey(msg, m.artemisJMXAttrFilter)
		m.jmxAttrCursor = 0
		return m, nil, true
	}
	if m.activeTab == TabJMX && m.brokerJMXSubTab == jmxSubAttributes && m.brokerJMXAttrFilterActive {
		m.brokerJMXAttrFilter, m.brokerJMXAttrFilterActive = applyInlineFilterKey(msg, m.brokerJMXAttrFilter)
		m.brokerJMXAttrCursor = 0
		return m, nil, true
	}
	return m, nil, false
}

func applyInlineFilterKey(msg tea.KeyMsg, current string) (string, bool) {
	switch msg.Type {
	case tea.KeyEnter:
		return current, false
	case tea.KeyEsc:
		return "", false
	case tea.KeyBackspace:
		runes := []rune(current)
		if len(runes) > 0 {
			return string(runes[:len(runes)-1]), true
		}
		return current, true
	case tea.KeySpace:
		return current + " ", true
	case tea.KeyRunes:
		return current + string(msg.Runes), true
	default:
		return current, true
	}
}

func filterJMXAttributeRows(rows [][]string, keyword string) [][]string {
	kw := strings.ToLower(strings.TrimSpace(keyword))
	if kw == "" {
		return rows
	}
	out := make([][]string, 0, len(rows))
	for _, r := range rows {
		if len(r) < 2 {
			continue
		}
		if strings.Contains(strings.ToLower(r[0]), kw) || strings.Contains(strings.ToLower(r[1]), kw) {
			out = append(out, r)
		}
	}
	return out
}

func jmxAttributesToRows(attrs []domain.JMXAttribute) [][]string {
	rows := make([][]string, 0, len(attrs))
	for _, a := range attrs {
		rows = append(rows, []string{a.Name, a.Value})
	}
	return rows
}

func (m *ArtemisAppModel) isBrokerJMXAttrWritable(attrName string) bool {
	if len(m.brokerJMXAttrs) > 0 {
		for _, a := range m.brokerJMXAttrs {
			if a.Name == attrName {
				return a.Writable
			}
		}
		return false
	}
	return artemisBrokerWritableAttrs[attrName]
}

func (m *ArtemisAppModel) buildActiveArtemisJMXAttributeRows() (string, string, [][]string, int) {
	tt := m.currentArtemisJMXTargetType()
	switch tt {
	case "address":
		name := m.inspectedAddressName()
		if name == "" {
			return "", "Address Attributes (Read-Only on Artemis)", nil, 0
		}
		all, partial := m.buildAddressJMXAttrRows(name)
		sub := "Address Attributes ([t] Target, [[/]] Switch, [/] Filter)"
		if partial {
			sub += " (loading full attributes...)"
		}
		filtered := filterJMXAttributeRows(all, m.artemisJMXAttrFilter)
		return fmt.Sprintf("[Address] %s", name), sub, filtered, len(all)
	case "acceptor":
		name := m.inspectedAcceptorName()
		if name == "" {
			return "", "Acceptor Attributes (Read-Only)", nil, 0
		}
		all, partial := m.buildAcceptorJMXAttrRows(name)
		sub := "Acceptor Attributes ([t] Target, [[/]] Switch, [Tab] Operations)"
		if partial {
			sub += " (loading full attributes...)"
		}
		filtered := filterJMXAttributeRows(all, m.artemisJMXAttrFilter)
		return fmt.Sprintf("[Acceptor] %s", name), sub, filtered, len(all)
	default:
		qName, fallback := m.buildArtemisJMXAttributeRows()
		if qName == "" {
			return "", "Queue Attributes (Read-Only on Artemis)", nil, 0
		}
		all := fallback
		if len(m.artemisJMXTargetAttrs) > 0 {
			all = jmxAttributesToRows(m.artemisJMXTargetAttrs)
		}
		filtered := filterJMXAttributeRows(all, m.artemisJMXAttrFilter)
		return fmt.Sprintf("[Queue] %s", qName), "Queue Attributes ([t] Target, [[/]] Switch, [/] Filter)", filtered, len(all)
	}
}

func (m *ArtemisAppModel) buildAddressJMXAttrRows(name string) ([][]string, bool) {
	if len(m.artemisJMXTargetAttrs) > 0 {
		return jmxAttributesToRows(m.artemisJMXTargetAttrs), false
	}
	for _, a := range m.addresses {
		if a.Name == name {
			return [][]string{
				{"Address", a.Name},
				{"AddressLimitPercent", strconv.Itoa(a.AddressLimitPercent)},
				{"AddressSize", strconv.FormatInt(a.AddressSize, 10)},
				{"MessageCount", strconv.FormatInt(a.Messages, 10)},
				{"Paging", strconv.FormatBool(a.Paging)},
				{"Paused", strconv.FormatBool(a.Paused)},
				{"QueueCount", strconv.Itoa(a.BoundQueues)},
				{"RoutingTypes", strings.Join(a.RoutingTypes, ", ")},
			}, true
		}
	}
	return [][]string{{"Address", name}}, true
}

func (m *ArtemisAppModel) buildAcceptorJMXAttrRows(name string) ([][]string, bool) {
	if len(m.artemisJMXTargetAttrs) > 0 {
		return jmxAttributesToRows(m.artemisJMXTargetAttrs), false
	}
	for _, acc := range m.acceptors {
		if acc.Name == name {
			params := formatAcceptorParamsSummary(acc.Parameters)
			return [][]string{
				{"FactoryClassName", acc.FactoryClassName},
				{"Name", acc.Name},
				{"Parameters", params},
				{"Started", strconv.FormatBool(acc.Started)},
			}, true
		}
	}
	return [][]string{{"Name", name}}, true
}

func formatAcceptorParamsSummary(params map[string]string) string {
	if len(params) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, params[k]))
	}
	return strings.Join(parts, ", ")
}

func (m *ArtemisAppModel) buildFilteredBrokerJMXAttributeRows() (string, [][]string, int) {
	if len(m.brokerJMXAttrs) > 0 {
		brokerName := strings.TrimSpace(m.brokerStats.BrokerName)
		if brokerName == "" {
			for _, a := range m.brokerJMXAttrs {
				if a.Name == "Name" && a.Value != "" && a.Value != "-" {
					brokerName = a.Value
					break
				}
			}
		}
		if brokerName == "" {
			brokerName = "-"
		}
		all := jmxAttributesToRows(m.brokerJMXAttrs)
		mbeanTitle := fmt.Sprintf("org.apache.activemq.artemis:broker=%q", brokerName)
		filtered := filterJMXAttributeRows(all, m.brokerJMXAttrFilter)
		return mbeanTitle, filtered, len(all)
	}
	mbeanTitle, all := m.buildBrokerJMXAttributeRows()
	filtered := filterJMXAttributeRows(all, m.brokerJMXAttrFilter)
	return mbeanTitle, filtered, len(all)
}

func (m *ArtemisAppModel) renderJMXAttrFilterBar(active bool, keyword string, shown, total int) string {
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	activeSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	if active {
		return activeSt.Render(fmt.Sprintf("[/] Filter: %s_", keyword)) + mutedSt.Render(fmt.Sprintf("  (%d/%d)  [Enter] Lock  [Esc] Clear", shown, total))
	}
	if strings.TrimSpace(keyword) != "" {
		return activeSt.Render(fmt.Sprintf("[/] Filter: %s", keyword)) + mutedSt.Render(fmt.Sprintf("  (%d/%d)  [Esc] Clear", shown, total))
	}
	return mutedSt.Render(fmt.Sprintf("Attributes: %d  ([/] Filter, [PgUp/PgDn] Scroll)", total))
}

func (m *ArtemisAppModel) jmxAttrPageSize() int {
	vis := m.height - 16
	if m.height <= 0 {
		vis = 18
	}
	if vis < 6 {
		vis = 6
	}
	return vis
}

func (m *ArtemisAppModel) renderWindowedAttributeTable(title, subTitle string, rows [][]string, contentW, cursor int, filterBar string) string {
	tStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	subStyle := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	colHdrStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Text)
	selStyle := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Background).Background(AppTheme.Primary)

	if cursor < 0 {
		cursor = 0
	}
	if cursor >= len(rows) && len(rows) > 0 {
		cursor = len(rows) - 1
	}

	start, end := 0, len(rows)
	if m.height > 0 {
		vis := m.jmxAttrPageSize()
		if len(rows) > vis {
			start = cursor - vis/2
			if start < 0 {
				start = 0
			}
			if start+vis > len(rows) {
				start = len(rows) - vis
			}
			end = start + vis
			subTitle = fmt.Sprintf("%s  [Row %d/%d]", subTitle, cursor+1, len(rows))
		}
	}

	hdr := JoinLeftRight(tStyle.Render(title), subStyle.Render(subTitle), contentW)
	attrW := 34
	valW := contentW - attrW - 4
	if valW < 24 {
		valW = 24
	}
	div := RenderDivider(contentW, AppTheme.Primary)
	colHdr := colHdrStyle.Render(fmt.Sprintf(" %-*s  %-*s", attrW, "Attribute", valW, "Value"))

	var b strings.Builder
	b.WriteString(hdr + "\n")
	if filterBar != "" {
		b.WriteString(filterBar + "\n")
	}
	b.WriteString(div + "\n")
	b.WriteString(colHdr + "\n")
	b.WriteString(div + "\n")

	if len(rows) == 0 {
		b.WriteString(subStyle.Render("  No matching attributes."))
		return lipgloss.NewStyle().MarginLeft(2).Render(b.String())
	}

	for i := start; i < end; i++ {
		r := rows[i]
		nameStr := truncateWithEllipsis(r[0], attrW)
		valStr := truncateWithEllipsis(r[1], valW)
		line := fmt.Sprintf(" %-*s  %-*s", attrW, nameStr, valW, valStr)
		if i == cursor {
			line = selStyle.Render(line)
		}
		if i < end-1 {
			line += "\n"
		}
		b.WriteString(line)
	}
	return lipgloss.NewStyle().MarginLeft(2).Render(b.String())
}

func truncateWithEllipsis(s string, maxW int) string {
	runes := []rune(s)
	if len(runes) <= maxW {
		return s
	}
	if maxW <= 3 {
		return string(runes[:maxW])
	}
	return string(runes[:maxW-3]) + "..."
}

func (m *ArtemisAppModel) startJMXOpConfirm(targetType, targetName string, op domain.JMXOperation) (tea.Model, tea.Cmd) {
	opCopy := op
	m.jmxOpSelected = &opCopy
	m.jmxOpTargetType = targetType
	if targetType == "acceptor" && targetName != "" {
		m.artemisJMXAcceptor = targetName
	}
	m.jmxOpConfirmPending = true
	m.currentState = artemisStateJMXOpExec
	return m, nil
}

func (m *ArtemisAppModel) renderJMXOpConfirm() string {
	opName := "-"
	if m.jmxOpSelected != nil {
		opName = m.jmxOpSelected.Name + "()"
	}
	targetType := m.jmxOpTargetType
	if targetType == "" {
		targetType = "broker"
	}
	targetName := m.brokerStats.BrokerName
	switch targetType {
	case "queue":
		targetName = m.inspectedQueueName()
	case "address":
		targetName = m.inspectedAddressName()
	case "acceptor":
		targetName = m.inspectedAcceptorName()
	}
	if targetName == "" {
		targetName = targetType
	}
	var b strings.Builder
	b.WriteString(titleStyle.Render(fmt.Sprintf("Confirm JMX Operation: %s", opName)) + "\n\n")
	b.WriteString(fmt.Sprintf("Target: [%s] %s\n", targetType, targetName))
	b.WriteString("This mutating JMX operation takes effect immediately on the broker.\n\n")
	b.WriteString(lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("Press [y] to execute, [n/Esc] to cancel.") + "\n")
	return lipgloss.NewStyle().Border(appBorder).BorderForeground(AppTheme.Warning).Padding(1, 2).Render(b.String())
}

func (m *ArtemisAppModel) renderArtemisJMXTargetBanner() string {
	tt := m.currentArtemisJMXTargetType()
	activeSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	renderKind := func(kind, label string) string {
		if tt == kind {
			return activeSt.Render("[" + label + "]")
		}
		return mutedSt.Render(label)
	}
	return fmt.Sprintf("Target: %s %s %s  %s",
		renderKind("queue", "Queue"),
		renderKind("address", "Address"),
		renderKind("acceptor", "Acceptor"),
		mutedSt.Render("([t] Type, [[/]] Item)"))
}

func formatJMXOperationSignature(op domain.JMXOperation) string {
	if len(op.Args) == 0 {
		return op.Name + "()"
	}
	argTypes := make([]string, len(op.Args))
	for i, arg := range op.Args {
		argTypes[i] = strings.TrimSpace(arg.Type)
	}
	return op.Name + "(" + strings.Join(argTypes, ",") + ")"
}

func isReadOnlyJMXOperation(opName string) bool {
	lower := strings.ToLower(strings.TrimSpace(opName))
	return strings.HasPrefix(lower, "get") ||
		strings.HasPrefix(lower, "list") ||
		strings.HasPrefix(lower, "is") ||
		strings.HasPrefix(lower, "count")
}

func convertJMXArg(raw, javaType string) (interface{}, error) {
	trimmed := strings.TrimSpace(raw)
	switch strings.TrimSpace(javaType) {
	case "int", "java.lang.Integer":
		v, err := strconv.Atoi(trimmed)
		if err != nil {
			return nil, fmt.Errorf("expected int, got %q", raw)
		}
		return v, nil
	case "long", "java.lang.Long":
		v, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("expected long, got %q", raw)
		}
		return v, nil
	case "short", "java.lang.Short":
		v, err := strconv.ParseInt(trimmed, 10, 16)
		if err != nil {
			return nil, fmt.Errorf("expected short, got %q", raw)
		}
		return int16(v), nil
	case "byte", "java.lang.Byte":
		v, err := strconv.ParseInt(trimmed, 10, 8)
		if err != nil {
			return nil, fmt.Errorf("expected byte, got %q", raw)
		}
		return int8(v), nil
	case "boolean", "java.lang.Boolean":
		v, err := strconv.ParseBool(strings.ToLower(trimmed))
		if err != nil {
			return nil, fmt.Errorf("expected boolean (true/false), got %q", raw)
		}
		return v, nil
	case "double", "float", "java.lang.Double", "java.lang.Float":
		v, err := strconv.ParseFloat(trimmed, 64)
		if err != nil {
			return nil, fmt.Errorf("expected number, got %q", raw)
		}
		return v, nil
	default:
		return raw, nil
	}
}

func shortJavaType(t string) string {
	t = strings.TrimSpace(t)
	if t == "" {
		return "void"
	}
	if strings.HasPrefix(t, "[L") && strings.HasSuffix(t, ";") {
		inner := t[2 : len(t)-1]
		return shortJavaType(inner) + "[]"
	}
	if idx := strings.LastIndex(t, "."); idx >= 0 && idx < len(t)-1 {
		return t[idx+1:]
	}
	return t
}

func (m *ArtemisAppModel) buildJMXOpsRows(ops []domain.JMXOperation) []table.Row {
	rows := make([]table.Row, len(ops))
	for i, op := range ops {
		params := "()"
		if len(op.Args) > 0 {
			parts := make([]string, len(op.Args))
			for j, a := range op.Args {
				st := shortJavaType(a.Type)
				if a.Name != "" {
					parts[j] = st + " " + a.Name
				} else {
					parts[j] = st
				}
			}
			params = "(" + strings.Join(parts, ", ") + ")"
		}
		desc := strings.TrimSpace(op.Desc)
		if desc == "" {
			desc = "-"
		}
		rows[i] = table.Row{
			op.Name,
			params,
			shortJavaType(op.ReturnType),
			desc,
		}
	}
	return rows
}
