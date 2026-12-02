package ui

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/xvlet/amqcli/domain"
)

// ============================================================================
// #9 Connections Truncation / Partial-Failure Metadata
// ============================================================================

type connectionsWithMetaMsg struct {
	connections []domain.Connection
	total       int
	truncated   bool
	warning     string
	known       bool
}

func (m *ArtemisAppModel) renderConnectionsWarningBadge(frameW int) string {
	if !m.connMetaKnown || (!m.connTruncated && strings.TrimSpace(m.connWarning) == "") {
		return ""
	}
	var text string
	if m.connTruncated {
		shown := len(m.connections)
		if m.connTotal > 0 {
			text = fmt.Sprintf("⚠ Partial/Capped (shown %d / total %d)", shown, m.connTotal)
		} else {
			text = fmt.Sprintf("⚠ Partial/Capped (shown %d)", shown)
		}
		if w := strings.TrimSpace(m.connWarning); w != "" {
			text += " — " + w
		}
	} else {
		text = "⚠ " + strings.TrimSpace(m.connWarning)
	}
	return lipgloss.NewStyle().
		Bold(true).
		Foreground(AppTheme.Warning).
		MaxWidth(frameW).
		Render(text)
}

// ============================================================================
// #4 Unified Table Inline Filter (/) & Column Sort (s)
// ============================================================================

type artemisTableFilter struct {
	active  bool
	keyword string
}

type artemisSortState struct {
	colIdx int // -1 = unsorted
	desc   bool
}

func isFilterableArtemisTableState(s artemisState) bool {
	switch s {
	case artemisStateList,
		artemisStateTopics,
		artemisStateAddresses,
		artemisStateConnections,
		artemisStateSessions,
		artemisStateConsumers,
		artemisStateProducers:
		return true
	default:
		return false
	}
}

func (m *ArtemisAppModel) ensureTableFilterSortMaps() {
	if m.tableFilters == nil {
		m.tableFilters = make(map[artemisState]*artemisTableFilter)
	}
	if m.tableSorts == nil {
		m.tableSorts = make(map[artemisState]*artemisSortState)
	}
}

func (m *ArtemisAppModel) getTableFilter(state artemisState) *artemisTableFilter {
	m.ensureTableFilterSortMaps()
	f, ok := m.tableFilters[state]
	if !ok {
		f = &artemisTableFilter{}
		m.tableFilters[state] = f
	}
	return f
}

func (m *ArtemisAppModel) getTableSort(state artemisState) *artemisSortState {
	m.ensureTableFilterSortMaps()
	s, ok := m.tableSorts[state]
	if !ok {
		s = &artemisSortState{colIdx: -1}
		m.tableSorts[state] = s
	}
	return s
}

func (m *ArtemisAppModel) isInlineTableFilterActive() bool {
	if m.activeTab != TabArtemis || !isFilterableArtemisTableState(m.currentState) {
		return false
	}
	if m.tableFilters == nil {
		return false
	}
	if f, ok := m.tableFilters[m.currentState]; ok && f.active {
		return true
	}
	return false
}

func (m *ArtemisAppModel) tableForFilterableState(state artemisState) *table.Model {
	switch state {
	case artemisStateList:
		return &m.queueTable
	case artemisStateTopics:
		return &m.topicTable
	case artemisStateAddresses:
		return &m.addressesTable
	case artemisStateConnections:
		return &m.connectionsTable
	case artemisStateSessions:
		return &m.sessionsTable
	case artemisStateConsumers:
		return &m.allConsumersTable
	case artemisStateProducers:
		return &m.allProducersTable
	default:
		return nil
	}
}

func (m *ArtemisAppModel) handleInlineTableFilterKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	f := m.getTableFilter(m.currentState)
	switch msg.Type {
	case tea.KeyCtrlC:
		return m, tea.Quit
	case tea.KeyEsc:
		f.active = false
		f.keyword = ""
		m.refreshFilteredSortedTable(m.currentState)
		if tbl := m.tableForFilterableState(m.currentState); tbl != nil {
			tbl.GotoTop()
		}
		return m, nil
	case tea.KeyEnter:
		f.active = false
		return m, nil
	case tea.KeyBackspace:
		runes := []rune(f.keyword)
		if len(runes) > 0 {
			f.keyword = string(runes[:len(runes)-1])
			m.refreshFilteredSortedTable(m.currentState)
			if tbl := m.tableForFilterableState(m.currentState); tbl != nil {
				tbl.GotoTop()
			}
		}
		return m, nil
	case tea.KeySpace:
		f.keyword += " "
		m.refreshFilteredSortedTable(m.currentState)
		if tbl := m.tableForFilterableState(m.currentState); tbl != nil {
			tbl.GotoTop()
		}
		return m, nil
	case tea.KeyRunes:
		f.keyword += string(msg.Runes)
		m.refreshFilteredSortedTable(m.currentState)
		if tbl := m.tableForFilterableState(m.currentState); tbl != nil {
			tbl.GotoTop()
		}
		return m, nil
	default:
		return m, nil
	}
}

func (m *ArtemisAppModel) cycleTableSort(state artemisState) {
	tbl := m.tableForFilterableState(state)
	if tbl == nil {
		return
	}
	numCols := len(tbl.Columns())
	if numCols == 0 {
		return
	}
	st := m.getTableSort(state)
	switch {
	case st.colIdx < 0:
		st.colIdx = 0
		st.desc = false
	case !st.desc:
		st.desc = true
	default:
		st.colIdx++
		st.desc = false
		if st.colIdx >= numCols {
			st.colIdx = -1
		}
	}
	m.refreshFilteredSortedTable(state)
}

func stripSortIndicator(title string) string {
	trimmed := strings.TrimRight(title, " ")
	if strings.HasSuffix(trimmed, " ▲") {
		return strings.TrimSuffix(trimmed, " ▲")
	}
	if strings.HasSuffix(trimmed, " ▼") {
		return strings.TrimSuffix(trimmed, " ▼")
	}
	return title
}

func (m *ArtemisAppModel) syncTableSortHeaders(state artemisState) {
	tbl := m.tableForFilterableState(state)
	if tbl == nil {
		return
	}
	cols := tbl.Columns()
	if len(cols) == 0 {
		return
	}
	st := m.getTableSort(state)
	updated := make([]table.Column, len(cols))
	for i, c := range cols {
		base := stripSortIndicator(c.Title)
		if st.colIdx == i {
			arrow := " ▲"
			if st.desc {
				arrow = " ▼"
			}
			c.Title = strings.TrimSpace(base) + arrow
		} else {
			c.Title = base
		}
		updated[i] = c
	}
	tbl.SetColumns(updated)
}

func (m *ArtemisAppModel) applyTableFilterAndSortWithIndices(state artemisState, rows []table.Row) ([]table.Row, []int) {
	type indexedRow struct {
		row table.Row
		idx int
	}
	items := make([]indexedRow, len(rows))
	for i, r := range rows {
		items[i] = indexedRow{row: r, idx: i}
	}

	if m.tableFilters != nil {
		if f, ok := m.tableFilters[state]; ok && strings.TrimSpace(f.keyword) != "" {
			kw := strings.ToLower(strings.TrimSpace(f.keyword))
			filtered := make([]indexedRow, 0, len(items))
			for _, it := range items {
				matched := false
				for _, cell := range it.row {
					if strings.Contains(strings.ToLower(cell), kw) {
						matched = true
						break
					}
				}
				if matched {
					filtered = append(filtered, it)
				}
			}
			items = filtered
		}
	}

	if m.tableSorts != nil {
		if st, ok := m.tableSorts[state]; ok && st.colIdx >= 0 && len(items) > 1 {
			col := st.colIdx
			desc := st.desc
			sort.SliceStable(items, func(i, j int) bool {
				var a, b string
				if col < len(items[i].row) {
					a = items[i].row[col]
				}
				if col < len(items[j].row) {
					b = items[j].row[col]
				}
				cmp := compareTableCells(a, b)
				if desc {
					return cmp > 0
				}
				return cmp < 0
			})
		}
	}

	out := make([]table.Row, len(items))
	indices := make([]int, len(items))
	for i, it := range items {
		out[i] = it.row
		indices[i] = it.idx
	}
	return out, indices
}

func compareTableCells(a, b string) int {
	aTrim := strings.TrimSpace(a)
	bTrim := strings.TrimSpace(b)
	if ai, aOk := parseTableInt(aTrim); aOk {
		if bi, bOk := parseTableInt(bTrim); bOk {
			if ai < bi {
				return -1
			}
			if ai > bi {
				return 1
			}
			return 0
		}
	}
	if af, aOk := parseTablePercent(aTrim); aOk {
		if bf, bOk := parseTablePercent(bTrim); bOk {
			if af < bf {
				return -1
			}
			if af > bf {
				return 1
			}
			return 0
		}
	}
	al := strings.ToLower(aTrim)
	bl := strings.ToLower(bTrim)
	if al < bl {
		return -1
	}
	if al > bl {
		return 1
	}
	return 0
}

func (m *ArtemisAppModel) buildAddressRows(addresses []domain.Address) []table.Row {
	addrRows := make([]table.Row, len(addresses))
	for i, a := range addresses {
		rTypes := "[]"
		if len(a.RoutingTypes) > 0 {
			quoted := make([]string, len(a.RoutingTypes))
			for idx, rt := range a.RoutingTypes {
				quoted[idx] = fmt.Sprintf("%q", rt)
			}
			rTypes = fmt.Sprintf("[%s]", strings.Join(quoted, ", "))
		}
		nameDisplay := a.Name
		if a.Paused {
			nameDisplay = "[PAUSED] " + a.Name
		}
		addrRows[i] = table.Row{
			nameDisplay,
			rTypes,
			fmt.Sprintf("%11d", a.BoundQueues),
			fmt.Sprintf("%13d", a.Messages),
			fmt.Sprintf("%21d", a.AddressLimitPercent),
			fmt.Sprintf("%t", a.Paging),
			fmt.Sprintf("%12d", a.AddressSize),
		}
	}
	return addrRows
}

func (m *ArtemisAppModel) refreshFilteredSortedTable(state artemisState) {
	var raw []table.Row
	var tbl *table.Model
	switch state {
	case artemisStateList:
		raw = m.buildQueueRows(m.queues)
		tbl = &m.queueTable
	case artemisStateTopics:
		raw = m.buildTopicRows(m.topics)
		tbl = &m.topicTable
	case artemisStateAddresses:
		raw = m.buildAddressRows(m.addresses)
		tbl = &m.addressesTable
	case artemisStateConnections:
		raw = m.buildConnectionRows(m.connections)
		tbl = &m.connectionsTable
	case artemisStateSessions:
		raw = m.buildSessionRows(m.sessions)
		tbl = &m.sessionsTable
	case artemisStateConsumers:
		raw = m.buildGlobalConsumerRows(m.globalConsumers)
		tbl = &m.allConsumersTable
	case artemisStateProducers:
		raw = m.buildAllProducerRows(m.globalProducers)
		tbl = &m.allProducersTable
	default:
		return
	}

	if m.width > 0 {
		m.recalculateTableWidths()
	}
	m.syncTableSortHeaders(state)
	rows, indices := m.applyTableFilterAndSortWithIndices(state, raw)
	if state == artemisStateConnections {
		connIDs := make([]string, len(indices))
		for i, origIdx := range indices {
			if origIdx >= 0 && origIdx < len(m.connections) {
				connIDs[i] = m.connections[origIdx].Name
			}
		}
		m.displayedConnIDs = connIDs
	}
	tbl.SetRows(rows)
	if len(rows) == 0 {
		tbl.SetCursor(0)
	} else if tbl.Cursor() >= len(rows) {
		tbl.SetCursor(len(rows) - 1)
	} else if tbl.Cursor() < 0 {
		tbl.SetCursor(0)
	}
}

func (m *ArtemisAppModel) renderInlineTableFilterBar(state artemisState, frameW int) string {
	if m.tableFilters == nil {
		return ""
	}
	f, ok := m.tableFilters[state]
	if !ok || (!f.active && strings.TrimSpace(f.keyword) == "") {
		return ""
	}
	muted := lipgloss.NewStyle().Foreground(AppTheme.MutedText)
	active := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	if f.active {
		bar := active.Render("Filter: "+f.keyword+"_") + "  " + muted.Render("[Enter] Lock  [Esc] Clear")
		return lipgloss.NewStyle().MaxWidth(frameW).Render(bar)
	}
	bar := active.Render(fmt.Sprintf("[Filter: %s]", f.keyword)) + "  " + muted.Render("[/] Edit  [Esc] Clear")
	return lipgloss.NewStyle().MaxWidth(frameW).Render(bar)
}

// ============================================================================
// #2 Extended Queue Creation Form (artemisStateCreateQueue)
// ============================================================================

type createQueueForm struct {
	title              string
	focusIndex         int // 0..6 fields, 7=OK, 8=Cancel
	queueNameInput     textinput.Model
	addressInput       textinput.Model
	routingType        string // ANYCAST | MULTICAST
	filterInput        textinput.Model
	durable            bool
	maxConsumersInput  textinput.Model
	purgeOnNoConsumers bool
}

const (
	cqFieldQueueName = iota
	cqFieldAddress
	cqFieldRoutingType
	cqFieldFilter
	cqFieldDurable
	cqFieldMaxConsumers
	cqFieldPurgeOnNoConsumers
	cqBtnOK
	cqBtnCancel
)

func newCreateQueueForm(prefillAddress string) createQueueForm {
	mkInput := func(placeholder, initial string) textinput.Model {
		t := textinput.New()
		t.Cursor.Style = cursorStyle
		t.CharLimit = 120
		t.Placeholder = placeholder
		t.PlaceholderStyle = noStyle
		t.SetValue(initial)
		t.PromptStyle = noStyle
		t.TextStyle = noStyle
		return t
	}

	qIn := mkInput("required", "")
	qIn.Focus()
	qIn.PromptStyle = focusedStyle
	qIn.TextStyle = focusedStyle

	addrIn := mkInput("defaults to Queue Name", prefillAddress)
	filterIn := mkInput("optional selector", "")
	maxConsIn := mkInput("-1 (unlimited)", "-1")

	title := "Create Queue"
	if strings.TrimSpace(prefillAddress) != "" {
		title = fmt.Sprintf("Create Queue on Address '%s'", strings.TrimSpace(prefillAddress))
	}

	return createQueueForm{
		title:              title,
		focusIndex:         cqFieldQueueName,
		queueNameInput:     qIn,
		addressInput:       addrIn,
		routingType:        "ANYCAST",
		filterInput:        filterIn,
		durable:            true,
		maxConsumersInput:  maxConsIn,
		purgeOnNoConsumers: false,
	}
}

func (f *createQueueForm) syncFocus() tea.Cmd {
	inputs := []*textinput.Model{
		&f.queueNameInput,
		&f.addressInput,
		nil,
		&f.filterInput,
		nil,
		&f.maxConsumersInput,
		nil,
	}
	var cmds []tea.Cmd
	for idx, inp := range inputs {
		if inp == nil {
			continue
		}
		if idx == f.focusIndex {
			cmds = append(cmds, inp.Focus())
			inp.PromptStyle = focusedStyle
			inp.TextStyle = focusedStyle
		} else {
			inp.Blur()
			inp.PromptStyle = noStyle
			inp.TextStyle = noStyle
		}
	}
	return tea.Batch(cmds...)
}

func (f *createQueueForm) Update(msg tea.KeyMsg) (tea.Cmd, string) {
	switch msg.String() {
	case "esc":
		return nil, SubmitOptCancel
	case "enter":
		switch f.focusIndex {
		case cqBtnOK:
			return nil, SubmitOptOk
		case cqBtnCancel:
			return nil, SubmitOptCancel
		default:
			f.focusIndex = cqBtnOK
			return f.syncFocus(), ""
		}
	case "tab", "down":
		f.focusIndex = (f.focusIndex + 1) % (cqBtnCancel + 1)
		return f.syncFocus(), ""
	case "shift+tab", "up":
		f.focusIndex = (f.focusIndex + cqBtnCancel) % (cqBtnCancel + 1)
		return f.syncFocus(), ""
	case " ", "left", "right":
		switch f.focusIndex {
		case cqFieldRoutingType:
			if f.routingType == "ANYCAST" {
				f.routingType = "MULTICAST"
			} else {
				f.routingType = "ANYCAST"
			}
			return nil, ""
		case cqFieldDurable:
			f.durable = !f.durable
			return nil, ""
		case cqFieldPurgeOnNoConsumers:
			f.purgeOnNoConsumers = !f.purgeOnNoConsumers
			return nil, ""
		case cqBtnOK:
			if msg.String() == "left" || msg.String() == "right" {
				f.focusIndex = cqBtnCancel
				return f.syncFocus(), ""
			}
		case cqBtnCancel:
			if msg.String() == "left" || msg.String() == "right" {
				f.focusIndex = cqBtnOK
				return f.syncFocus(), ""
			}
		}
	}

	var cmd tea.Cmd
	switch f.focusIndex {
	case cqFieldQueueName:
		f.queueNameInput, cmd = f.queueNameInput.Update(msg)
	case cqFieldAddress:
		f.addressInput, cmd = f.addressInput.Update(msg)
	case cqFieldFilter:
		f.filterInput, cmd = f.filterInput.Update(msg)
	case cqFieldMaxConsumers:
		f.maxConsumersInput, cmd = f.maxConsumersInput.Update(msg)
	}
	return cmd, ""
}

func (f createQueueForm) toOptions() domain.CreateQueueOptions {
	name := strings.TrimSpace(f.queueNameInput.Value())
	addr := strings.TrimSpace(f.addressInput.Value())
	if addr == "" {
		addr = name
	}
	maxCons := -1
	if v, err := strconv.Atoi(strings.TrimSpace(f.maxConsumersInput.Value())); err == nil {
		maxCons = v
	}
	return domain.CreateQueueOptions{
		Address:            addr,
		Name:               name,
		RoutingType:        f.routingType,
		Filter:             strings.TrimSpace(f.filterInput.Value()),
		Durable:            f.durable,
		MaxConsumers:       maxCons,
		PurgeOnNoConsumers: f.purgeOnNoConsumers,
		AutoCreateAddress:  true,
	}
}

func (f createQueueForm) View() string {
	var b strings.Builder
	b.WriteString(titleStyle.Render(f.title) + "\n\n")

	renderToggle := func(label, val string, focused bool) string {
		st := blurredStyle
		prefix := "  "
		if focused {
			st = focusedStyle.Bold(true)
			prefix = "> "
		}
		return fmt.Sprintf("%s\n%s%s\n\n", label, prefix, st.Render("[ "+val+" ]  (Space/←/→ toggle)"))
	}

	b.WriteString("Queue Name (required)\n" + f.queueNameInput.View() + "\n\n")
	b.WriteString("Address (blank = Queue Name)\n" + f.addressInput.View() + "\n\n")
	b.WriteString(renderToggle("Routing Type", f.routingType, f.focusIndex == cqFieldRoutingType))
	b.WriteString("Filter (optional)\n" + f.filterInput.View() + "\n\n")
	b.WriteString(renderToggle("Durable", strconv.FormatBool(f.durable), f.focusIndex == cqFieldDurable))
	b.WriteString("Max Consumers (-1 = unlimited)\n" + f.maxConsumersInput.View() + "\n\n")
	b.WriteString(renderToggle("Purge On No Consumers", strconv.FormatBool(f.purgeOnNoConsumers), f.focusIndex == cqFieldPurgeOnNoConsumers))

	okStyle := btnStyle
	if f.focusIndex == cqBtnOK {
		okStyle = focusedBtnStyle
	}
	cancelStyle := btnStyle
	if f.focusIndex == cqBtnCancel {
		cancelStyle = focusedBtnStyle
	}
	buttons := lipgloss.JoinHorizontal(lipgloss.Top, okStyle.Render("[  OK  ]"), "   ", cancelStyle.Render("[ Cancel ]"))
	b.WriteString(buttons + "\n")

	return lipgloss.NewStyle().Border(appBorder).BorderForeground(AppTheme.Secondary).Padding(1, 2).Render(b.String())
}

// ============================================================================
// #1 Addresses CRUD & Send (CreateAddress, DeleteAddress, SendToAddress)
// ============================================================================

var addressRoutingTypeOptions = []string{"ANYCAST", "MULTICAST", "ANYCAST,MULTICAST"}

type createAddressForm struct {
	focusIndex   int // 0=Name, 1=RoutingTypes, 2=OK, 3=Cancel
	nameInput    textinput.Model
	routingIndex int
}

func newCreateAddressForm() createAddressForm {
	t := textinput.New()
	t.Cursor.Style = cursorStyle
	t.CharLimit = 120
	t.Placeholder = "address name"
	t.PlaceholderStyle = noStyle
	t.Focus()
	t.PromptStyle = focusedStyle
	t.TextStyle = focusedStyle
	return createAddressForm{
		focusIndex:   0,
		nameInput:    t,
		routingIndex: 0,
	}
}

func (f *createAddressForm) syncFocus() tea.Cmd {
	if f.focusIndex == 0 {
		f.nameInput.PromptStyle = focusedStyle
		f.nameInput.TextStyle = focusedStyle
		return f.nameInput.Focus()
	}
	f.nameInput.Blur()
	f.nameInput.PromptStyle = noStyle
	f.nameInput.TextStyle = noStyle
	return nil
}

func (f *createAddressForm) Update(msg tea.KeyMsg) (tea.Cmd, string) {
	switch msg.String() {
	case "esc":
		return nil, SubmitOptCancel
	case "enter":
		switch f.focusIndex {
		case 2:
			return nil, SubmitOptOk
		case 3:
			return nil, SubmitOptCancel
		default:
			f.focusIndex = 2
			return f.syncFocus(), ""
		}
	case "tab", "down":
		f.focusIndex = (f.focusIndex + 1) % 4
		return f.syncFocus(), ""
	case "shift+tab", "up":
		f.focusIndex = (f.focusIndex + 3) % 4
		return f.syncFocus(), ""
	case " ", "left", "right":
		switch f.focusIndex {
		case 1:
			if msg.String() == "left" {
				f.routingIndex = (f.routingIndex + len(addressRoutingTypeOptions) - 1) % len(addressRoutingTypeOptions)
			} else {
				f.routingIndex = (f.routingIndex + 1) % len(addressRoutingTypeOptions)
			}
			return nil, ""
		case 2:
			if msg.String() == "left" || msg.String() == "right" {
				f.focusIndex = 3
				return f.syncFocus(), ""
			}
		case 3:
			if msg.String() == "left" || msg.String() == "right" {
				f.focusIndex = 2
				return f.syncFocus(), ""
			}
		}
	}
	if f.focusIndex == 0 {
		var cmd tea.Cmd
		f.nameInput, cmd = f.nameInput.Update(msg)
		return cmd, ""
	}
	return nil, ""
}

func (f createAddressForm) routingTypes() string {
	if f.routingIndex >= 0 && f.routingIndex < len(addressRoutingTypeOptions) {
		return addressRoutingTypeOptions[f.routingIndex]
	}
	return ""
}

func (f createAddressForm) View() string {
	var b strings.Builder
	b.WriteString(titleStyle.Render("Create Address") + "\n\n")
	b.WriteString("Address Name\n" + f.nameInput.View() + "\n\n")

	rtStyle := blurredStyle
	prefix := "  "
	if f.focusIndex == 1 {
		rtStyle = focusedStyle.Bold(true)
		prefix = "> "
	}
	rtDisplay := f.routingTypes()
	if rtDisplay == "" {
		rtDisplay = "<invalid>"
	}
	b.WriteString("Routing Types\n" + prefix + rtStyle.Render("[ "+rtDisplay+" ]  (Space/←/→ cycle)") + "\n\n")

	okStyle := btnStyle
	if f.focusIndex == 2 {
		okStyle = focusedBtnStyle
	}
	cancelStyle := btnStyle
	if f.focusIndex == 3 {
		cancelStyle = focusedBtnStyle
	}
	buttons := lipgloss.JoinHorizontal(lipgloss.Top, okStyle.Render("[  OK  ]"), "   ", cancelStyle.Render("[ Cancel ]"))
	b.WriteString(buttons + "\n")
	return lipgloss.NewStyle().Border(appBorder).BorderForeground(AppTheme.Secondary).Padding(1, 2).Render(b.String())
}

func (m *ArtemisAppModel) selectedAddressAtCursor() (domain.Address, bool) {
	if row := m.addressesTable.SelectedRow(); len(row) > 0 {
		addrName := strings.TrimPrefix(row[0], "[PAUSED] ")
		for _, a := range m.addresses {
			if a.Name == addrName {
				return a, true
			}
		}
		return domain.Address{Name: addrName}, true
	}
	return domain.Address{}, false
}

func (m *ArtemisAppModel) renderConfirmDeleteAddress() string {
	forceStr := "false"
	if m.deleteAddressForce {
		forceStr = "true (force delete bound queues)"
	}
	var b strings.Builder
	b.WriteString(titleStyle.Render(fmt.Sprintf("Delete Address: %s", m.confirmTarget)) + "\n\n")
	b.WriteString(fmt.Sprintf("Force Delete: [ %s ]  (press 'f' or Space to toggle)\n\n", forceStr))
	b.WriteString(lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("Press [y/Enter] to confirm delete, [n/Esc] to cancel.") + "\n")
	return lipgloss.NewStyle().Border(appBorder).BorderForeground(AppTheme.Error).Padding(1, 2).Render(b.String())
}

func (m *ArtemisAppModel) updateConfirmDeleteAddress(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "f", "F", " ":
		m.deleteAddressForce = !m.deleteAddressForce
		return m, nil
	case "y", "Y", "enter":
		if m.readOnly {
			m.setActionErr(fmt.Errorf("read-only mode is active"))
			m.currentState = artemisStateAddresses
			return m, nil
		}
		err := m.uc.DeleteAddress(m.confirmTarget, m.deleteAddressForce)
		if err != nil {
			m.setActionErr(err)
		} else {
			m.setNotice("address '%s' deleted successfully", m.confirmTarget)
		}
		m.currentState = artemisStateAddresses
		return m, m.fetchAddresses()
	case "n", "N", "esc":
		m.currentState = artemisStateAddresses
		return m, nil
	}
	return m, nil
}

// ============================================================================
// #3 Sessions Close & Detail Drill-down (Consumers + Producers dual table)
// ============================================================================

func newSessionDetailTables() (table.Model, table.Model) {
	tblStyles := DefaultTableStyles()
	consCols := []table.Column{
		{Title: "Consumer ID", Width: 24},
		{Title: "Queue Name", Width: 24},
		{Title: "Filter", Width: 20},
		{Title: "Remote Address", Width: 22},
		{Title: "Creation Time", Width: 20},
	}
	consTbl := table.New(table.WithColumns(consCols), table.WithFocused(true), table.WithHeight(7))
	consTbl.SetStyles(tblStyles)

	prodCols := []table.Column{
		{Title: "Producer ID", Width: 24},
		{Title: "Destination", Width: 26},
		{Title: "Remote Address", Width: 22},
		{Title: fmt.Sprintf("%10s", "Sent"), Width: 10},
		{Title: "User", Width: 16},
	}
	prodTbl := table.New(table.WithColumns(prodCols), table.WithFocused(false), table.WithHeight(7))
	prodTbl.SetStyles(tblStyles)
	return consTbl, prodTbl
}

func (m *ArtemisAppModel) selectedSessionAtCursor() (domain.Session, bool) {
	if row := m.sessionsTable.SelectedRow(); len(row) > 0 {
		sessID := strings.TrimSpace(row[0])
		for _, s := range m.sessions {
			if s.ID == sessID {
				return s, true
			}
		}
		connID := ""
		if len(row) > 1 {
			connID = strings.TrimSpace(row[1])
		}
		return domain.Session{ID: sessID, ConnectionID: connID}, true
	}
	return domain.Session{}, false
}

func (m *ArtemisAppModel) refreshSessionDetailTables() {
	if m.selectedSession == nil {
		m.sessionConsumersTable.SetRows(nil)
		m.sessionProducersTable.SetRows(nil)
		return
	}
	sess := *m.selectedSession

	consRows := make([]table.Row, 0)
	for _, c := range m.globalConsumers {
		if sess.ID == "" || c.SessionID == "" || c.SessionID != sess.ID {
			continue
		}
		filterVal := strings.TrimSpace(c.Filter)
		if filterVal == "" {
			filterVal = "-"
		}
		remoteAddr := stripProtocol(c.RemoteAddress)
		if remoteAddr == "" {
			remoteAddr = "-"
		}
		creationStr := "-"
		if c.CreationTime > 0 {
			creationStr = time.UnixMilli(c.CreationTime).Format("2006-01-02 15:04:05")
		}
		consRows = append(consRows, table.Row{
			c.ConsumerID,
			c.DestinationName,
			filterVal,
			remoteAddr,
			creationStr,
		})
	}
	m.sessionConsumersTable.SetRows(consRows)
	if len(consRows) == 0 {
		m.sessionConsumersTable.SetCursor(0)
	} else if m.sessionConsumersTable.Cursor() >= len(consRows) {
		m.sessionConsumersTable.SetCursor(len(consRows) - 1)
	}

	prodRows := make([]table.Row, 0)
	for _, p := range m.globalProducers {
		if sess.ID == "" || p.SessionID == "" || p.SessionID != sess.ID {
			continue
		}
		userVal := strings.TrimSpace(p.User)
		if userVal == "" {
			userVal = "-"
		}
		remoteAddr := stripProtocol(p.RemoteAddress)
		if remoteAddr == "" {
			remoteAddr = "-"
		}
		destVal := strings.TrimSpace(p.DestinationName)
		if destVal == "" {
			destVal = "-"
		}
		prodRows = append(prodRows, table.Row{
			p.ProducerID,
			destVal,
			remoteAddr,
			fmt.Sprintf("%10d", p.SentCount),
			userVal,
		})
	}
	m.sessionProducersTable.SetRows(prodRows)
	if len(prodRows) == 0 {
		m.sessionProducersTable.SetCursor(0)
	} else if m.sessionProducersTable.Cursor() >= len(prodRows) {
		m.sessionProducersTable.SetCursor(len(prodRows) - 1)
	}
}

func (m *ArtemisAppModel) updateSessionDetail(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc":
		m.currentState = artemisStateSessions
		m.selectedSession = nil
		return m, m.fetchSessions()
	case "q":
		return m, tea.Quit
	case "tab", "shift+tab":
		m.sessionDetailTab = (m.sessionDetailTab + 1) % 2
		if m.sessionDetailTab == 0 {
			m.sessionConsumersTable.Focus()
			m.sessionProducersTable.Blur()
		} else {
			m.sessionConsumersTable.Blur()
			m.sessionProducersTable.Focus()
		}
		return m, nil
	case "r", "R":
		return m, tea.Batch(m.fetchConsumers(), m.fetchGlobalProducers())
	}

	var cmd tea.Cmd
	if m.sessionDetailTab == 0 {
		m.sessionConsumersTable, cmd = m.sessionConsumersTable.Update(msg)
	} else {
		m.sessionProducersTable, cmd = m.sessionProducersTable.Update(msg)
	}
	return m, cmd
}

func (m *ArtemisAppModel) renderSessionDetail(contentW, baseX, startY int) string {
	if m.selectedSession == nil {
		return "\n  No session selected."
	}
	sess := *m.selectedSession
	indent := "  "
	hdrSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	activeHdrSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.ActiveItem)
	mutedSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	connIDDisp := strings.TrimSpace(sess.ConnectionID)
	if connIDDisp == "" {
		connIDDisp = "-"
	}
	userDisp := strings.TrimSpace(sess.User)
	if userDisp == "" {
		userDisp = "-"
	}
	var meta strings.Builder
	fmt.Fprintf(&meta, "\n%s%s  %s %s  %s %s  %s %s\n\n",
		indent,
		hdrSt.Render("[ Session Info ]"),
		mutedSt.Render("ID:"), sess.ID,
		mutedSt.Render("Connection:"), connIDDisp,
		mutedSt.Render("User:"), userDisp,
	)

	consTitle := "[ Session Consumers ]"
	prodTitle := "[ Session Producers ]"
	if m.sessionDetailTab == 0 {
		consTitle = activeHdrSt.Render("▸ " + consTitle + " (Focused)")
		prodTitle = hdrSt.Render("  " + prodTitle)
	} else {
		consTitle = hdrSt.Render("  " + consTitle)
		prodTitle = activeHdrSt.Render("▸ " + prodTitle + " (Focused)")
	}

	consHeader := indent + consTitle + "\n"
	consY := startY + countLines(meta.String()) + countLines(consHeader)
	var consBody string
	if len(m.sessionConsumersTable.Rows()) == 0 {
		consBody = indent + "  " + mutedSt.Render("No consumers bound to this session.") + "\n"
	} else {
		rawCons := RenderStyledTable(m.sessionConsumersTable, styleSessionDetailConsumerCell)
		var consW int
		consBody, consW = RenderIndentedTableBand(rawCons, contentW, detailTableIndent)
		m.recordTableRegion("sessionConsumers", rawCons, baseX+detailTableIndent, consY, consW, true)
	}

	prodHeader := "\n" + indent + prodTitle + "\n"
	prodY := consY + countLines(consBody) + countLines(prodHeader)
	var prodBody string
	if len(m.sessionProducersTable.Rows()) == 0 {
		prodBody = indent + "  " + mutedSt.Render("No producers bound to this session.") + "\n"
	} else {
		rawProd := RenderStyledTable(m.sessionProducersTable, styleSessionDetailProducerCell)
		var prodW int
		prodBody, prodW = RenderIndentedTableBand(rawProd, contentW, detailTableIndent)
		m.recordTableRegion("sessionProducers", rawProd, baseX+detailTableIndent, prodY, prodW, true)
	}

	return lipgloss.JoinVertical(lipgloss.Left, meta.String()+consHeader, consBody, prodHeader, prodBody)
}

// ============================================================================
// #8 JMX Attribute Inline Edit (WriteJMXAttribute)
// ============================================================================

// artemisJMXKnownAttrTypes maps known Artemis QueueControl/BrokerControl JMX attribute names to their
// canonical Go value types so empty/"-" display values do not misclassify string attributes.
var artemisJMXKnownAttrTypes = map[string]string{
	"Address":                      "string",
	"AddressMemoryUsagePercentage": "int64",
	"ConsumerCount":                "int64",
	"DeadLetterAddress":            "string",
	"DeliveringCount":              "int64",
	"Durable":                      "bool",
	"Exclusive":                    "bool",
	"ExpiryAddress":                "string",
	"FailoverOnServerShutdown":     "bool",
	"Filter":                       "string",
	"ID":                           "string",
	"MaxConsumers":                 "int64",
	"MessageCount":                 "int64",
	"MessageCounterMaxDayCount":    "int64",
	"MessageCounterSamplePeriod":   "int64",
	"MessagesAcknowledged":         "int64",
	"MessagesAdded":                "int64",
	"MessagesExpired":              "int64",
	"MessagesKilled":               "int64",
	"Name":                         "string",
	"Paused":                       "bool",
	"PurgeOnNoConsumers":           "bool",
	"RingSize":                     "int64",
	"RoutingType":                  "string",
	"ScheduledCount":               "int64",
	"User":                         "string",
}

// artemisBrokerWritableAttrs enumerates ActiveMQServerControl attributes that are
// writable (rw=true) on Artemis 2.x JMX MBeans.
var artemisBrokerWritableAttrs = map[string]bool{
	"FailoverOnServerShutdown":   true,
	"MessageCounterMaxDayCount":  true,
	"MessageCounterSamplePeriod": true,
}

// parseJMXAttrValueForAttr resolves the typed value for a JMX write using known attribute schema first,
// then falling back to existing-value hint inference. Explicit quotes ("...") always force string.
func parseJMXAttrValueForAttr(attrName, raw, oldVal string) interface{} {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		return trimmed[1 : len(trimmed)-1]
	}

	if kind, ok := artemisJMXKnownAttrTypes[strings.TrimSpace(attrName)]; ok {
		switch kind {
		case "string":
			return trimmed
		case "bool":
			if strings.EqualFold(trimmed, "true") {
				return true
			}
			if strings.EqualFold(trimmed, "false") {
				return false
			}
			return trimmed
		case "int64":
			if !hasLeadingZeroDigits(trimmed) {
				if iv, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
					return iv
				}
			}
			return trimmed
		}
	}

	return parseJMXAttrValueWithHint(raw, oldVal)
}

func hasLeadingZeroDigits(s string) bool {
	if len(s) <= 1 || s[0] != '0' {
		return false
	}
	return s[1] >= '0' && s[1] <= '9'
}

func parseJMXAttrValue(raw string) interface{} {
	return parseJMXAttrValueWithHint(raw, "")
}

// parseJMXAttrValueWithHint infers a typed JMX attribute value using the current attribute value
// as a type hint so string attributes (e.g. "0010", filter strings) are not coerced to numbers.
// Wrapping input in double quotes ("...") always forces a plain string value.
func parseJMXAttrValueWithHint(raw, oldVal string) interface{} {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		return trimmed[1 : len(trimmed)-1]
	}

	oldTrimmed := strings.TrimSpace(oldVal)
	if oldTrimmed != "" && oldTrimmed != "-" {
		switch {
		case strings.EqualFold(oldTrimmed, "true") || strings.EqualFold(oldTrimmed, "false"):
			if strings.EqualFold(trimmed, "true") {
				return true
			}
			if strings.EqualFold(trimmed, "false") {
				return false
			}
			return trimmed
		case !hasLeadingZeroDigits(oldTrimmed):
			if _, err := strconv.ParseInt(oldTrimmed, 10, 64); err == nil {
				if !hasLeadingZeroDigits(trimmed) {
					if iv, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
						return iv
					}
					if fv, err := strconv.ParseFloat(trimmed, 64); err == nil {
						return fv
					}
				}
				return trimmed
			}
			if _, err := strconv.ParseFloat(oldTrimmed, 64); err == nil {
				if fv, err := strconv.ParseFloat(trimmed, 64); err == nil {
					return fv
				}
				return trimmed
			}
			// Existing value is a non-numeric string -> preserve string type.
			return trimmed
		default:
			// Existing value had leading zeros (string identifier) -> preserve string type.
			return trimmed
		}
	}

	if strings.EqualFold(trimmed, "true") {
		return true
	}
	if strings.EqualFold(trimmed, "false") {
		return false
	}
	if hasLeadingZeroDigits(trimmed) {
		return trimmed
	}
	if iv, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		return iv
	}
	if fv, err := strconv.ParseFloat(trimmed, 64); err == nil {
		return fv
	}
	return trimmed
}

func (m *ArtemisAppModel) buildArtemisJMXAttributeRows() (string, [][]string) {
	qName := m.selectedQueue
	if qName == "" && len(m.queues) > 0 {
		qName = m.queues[0].Name
	}
	if qName == "" {
		return "", nil
	}

	var curQueue *domain.Queue
	for i := range m.queues {
		if m.queues[i].Name == qName {
			curQueue = &m.queues[i]
			break
		}
	}

	qd := m.selectedQueueDetail
	if qd != nil && qd.Name != "" && qd.Name != qName {
		qd = nil
	}

	addrStr := "-"
	if qd != nil && strings.TrimSpace(qd.Address) != "" {
		addrStr = strings.TrimSpace(qd.Address)
	} else if curQueue != nil && strings.TrimSpace(curQueue.Address) != "" {
		addrStr = strings.TrimSpace(curQueue.Address)
	}

	rows := [][]string{{"Address", addrStr}}
	if curQueue != nil || qd != nil {
		rows = append(rows, buildQueueJMXConfigAttrRows(curQueue, qd)...)
		rows = append(rows, buildQueueJMXCounterAttrRows(curQueue, qd)...)
		rows = append(rows, buildQueueJMXMetaAttrRows(qName, curQueue, qd)...)
	}
	return qName, rows
}

func buildQueueJMXConfigAttrRows(curQueue *domain.Queue, qd *domain.QueueDetail) [][]string {
	var rows [][]string

	memUsage := 0
	if qd != nil {
		memUsage = qd.MemoryPercentUsage
	} else if curQueue != nil {
		memUsage = curQueue.MemoryPercentUsage
	}
	rows = append(rows, []string{"AddressMemoryUsagePercentage", fmt.Sprintf("%d", memUsage)})

	consCount := int64(0)
	if qd != nil {
		consCount = qd.ConsumerCount
	} else if curQueue != nil {
		consCount = curQueue.Consumers
	}
	rows = append(rows, []string{"ConsumerCount", fmt.Sprintf("%d", consCount)})

	deliveringStr := "-"
	if qd != nil {
		deliveringStr = strconv.FormatInt(qd.DeliveringCount, 10)
	} else if curQueue != nil {
		deliveringVal := curQueue.DeliveringCount
		if deliveringVal == 0 && curQueue.InFlightCount > 0 {
			deliveringVal = curQueue.InFlightCount
		}
		deliveringStr = strconv.FormatInt(deliveringVal, 10)
	}
	rows = append(rows, []string{"DeliveringCount", deliveringStr})

	durable := false
	if qd != nil {
		durable = qd.Durable
	} else if curQueue != nil {
		durable = curQueue.Durable
	}
	rows = append(rows, []string{"Durable", fmt.Sprintf("%t", durable)})

	exclusiveStr := "-"
	if qd != nil {
		exclusiveStr = strconv.FormatBool(qd.Exclusive)
	}
	rows = append(rows, []string{"Exclusive", exclusiveStr})

	filterStr := "-"
	if qd != nil && strings.TrimSpace(qd.Filter) != "" {
		filterStr = strings.TrimSpace(qd.Filter)
	} else if curQueue != nil && strings.TrimSpace(curQueue.Filter) != "" {
		filterStr = strings.TrimSpace(curQueue.Filter)
	}
	rows = append(rows, []string{"Filter", filterStr})

	idStr := "-"
	if qd != nil && strings.TrimSpace(qd.ID) != "" {
		idStr = strings.TrimSpace(qd.ID)
	}
	rows = append(rows, []string{"ID", idStr})

	maxConsStr := "-"
	if qd != nil && qd.HasMaxConsumers {
		maxConsStr = strconv.Itoa(qd.MaxConsumers)
	} else if curQueue != nil && curQueue.HasMaxConsumers {
		maxConsStr = strconv.Itoa(curQueue.MaxConsumers)
	}
	rows = append(rows, []string{"MaxConsumers", maxConsStr})
	return rows
}

func buildQueueJMXCounterAttrRows(curQueue *domain.Queue, qd *domain.QueueDetail) [][]string {
	var rows [][]string

	msgCount := int64(0)
	if qd != nil {
		msgCount = qd.QueueSize
	} else if curQueue != nil {
		msgCount = curQueue.Pending
	}
	rows = append(rows, []string{"MessageCount", fmt.Sprintf("%d", msgCount)})

	ackCount := int64(0)
	if qd != nil {
		ackCount = qd.MessagesAcknowledged
		if ackCount == 0 && qd.DequeueCount > 0 {
			ackCount = qd.DequeueCount
		}
	} else if curQueue != nil {
		ackCount = curQueue.Dequeued
	}
	rows = append(rows, []string{"MessagesAcknowledged", fmt.Sprintf("%d", ackCount)})

	addedCount := int64(0)
	if qd != nil {
		addedCount = qd.MessagesAdded
		if addedCount == 0 && qd.EnqueueCount > 0 {
			addedCount = qd.EnqueueCount
		}
	} else if curQueue != nil {
		addedCount = curQueue.Enqueued
	}
	rows = append(rows, []string{"MessagesAdded", fmt.Sprintf("%d", addedCount)})

	expiredStr := "-"
	if qd != nil {
		expVal := qd.MessagesExpired
		if expVal == 0 && qd.ExpiredCount > 0 {
			expVal = qd.ExpiredCount
		}
		expiredStr = strconv.FormatInt(expVal, 10)
	} else if curQueue != nil {
		expiredStr = strconv.FormatInt(curQueue.ExpiredCount, 10)
	}
	rows = append(rows, []string{"MessagesExpired", expiredStr})

	killedStr := "-"
	if qd != nil {
		killedStr = strconv.FormatInt(qd.MessagesKilled, 10)
	}
	rows = append(rows, []string{"MessagesKilled", killedStr})
	return rows
}

func buildQueueJMXMetaAttrRows(qName string, curQueue *domain.Queue, qd *domain.QueueDetail) [][]string {
	var rows [][]string

	nameStr := qName
	if qd != nil && qd.Name != "" {
		nameStr = qd.Name
	} else if curQueue != nil && curQueue.Name != "" {
		nameStr = curQueue.Name
	}
	rows = append(rows, []string{"Name", nameStr})

	paused := false
	if qd != nil {
		paused = qd.Paused
	} else if curQueue != nil {
		paused = curQueue.Paused
	}
	rows = append(rows, []string{"Paused", strconv.FormatBool(paused)})

	purgeNoCons := false
	if qd != nil {
		purgeNoCons = qd.PurgeOnNoConsumers
	} else if curQueue != nil {
		purgeNoCons = curQueue.PurgeOnNoConsumers
	}
	rows = append(rows, []string{"PurgeOnNoConsumers", fmt.Sprintf("%t", purgeNoCons)})

	rt := "-"
	if qd != nil && strings.TrimSpace(qd.RoutingType) != "" {
		rt = strings.TrimSpace(qd.RoutingType)
	} else if curQueue != nil && strings.TrimSpace(curQueue.RoutingType) != "" {
		rt = strings.TrimSpace(curQueue.RoutingType)
	}
	rows = append(rows, []string{"RoutingType", rt})

	tempStr := "-"
	if qd != nil {
		tempStr = strconv.FormatBool(qd.Temporary)
	}
	rows = append(rows, []string{"Temporary", tempStr})

	userStr := "-"
	if qd != nil && strings.TrimSpace(qd.User) != "" {
		userStr = strings.TrimSpace(qd.User)
	}
	rows = append(rows, []string{"User", userStr})
	return rows
}

func (m *ArtemisAppModel) buildBrokerJMXAttributeRows() (string, [][]string) {
	var rows [][]string
	activeStr := "-"
	if m.brokerStatsValid {
		activeStr = strconv.FormatBool(m.brokerStats.Active)
	}
	rows = append(rows, []string{"Active", activeStr})

	arch := strings.TrimSpace(m.jvmStats.Arch)
	if arch == "" {
		arch = "-"
	}
	rows = append(rows, []string{"Architecture", arch})

	procs := "-"
	if m.jvmStats.AvailableProcessors > 0 {
		procs = fmt.Sprintf("%d", m.jvmStats.AvailableProcessors)
	}
	rows = append(rows, []string{"AvailableProcessors", procs})

	brokerVer := strings.TrimSpace(m.brokerInfo)
	if brokerVer == "" {
		brokerVer = "-"
	}
	rows = append(rows, []string{"BrokerVersion", brokerVer})

	// Writable ActiveMQServerControl attributes (Artemis 2.x rw=true)
	failoverStr := "-"
	if m.brokerStats.FailoverOnServerShutdown != nil {
		failoverStr = strconv.FormatBool(*m.brokerStats.FailoverOnServerShutdown)
	}
	maxDayStr := "-"
	if m.brokerStats.MessageCounterMaxDayCount != nil {
		maxDayStr = strconv.FormatInt(*m.brokerStats.MessageCounterMaxDayCount, 10)
	}
	samplePeriodStr := "-"
	if m.brokerStats.MessageCounterSamplePeriod != nil {
		samplePeriodStr = strconv.FormatInt(*m.brokerStats.MessageCounterSamplePeriod, 10)
	}
	rows = append(rows, []string{"FailoverOnServerShutdown", failoverStr})
	rows = append(rows, []string{"MessageCounterMaxDayCount", maxDayStr})
	rows = append(rows, []string{"MessageCounterSamplePeriod", samplePeriodStr})

	brokerName := strings.TrimSpace(m.brokerStats.BrokerName)
	if brokerName == "" {
		brokerName = "-"
	}
	rows = append(rows, []string{"Name", brokerName})

	nodeID := strings.TrimSpace(m.brokerStats.NodeID)
	if nodeID == "" {
		nodeID = "-"
	}
	rows = append(rows, []string{"NodeID", nodeID})

	formatBrokerCount := func(v int64) string {
		if !m.brokerStatsValid && v == 0 {
			return "-"
		}
		return fmt.Sprintf("%d", v)
	}
	rows = append(rows, []string{"TotalConnectionCount", formatBrokerCount(m.brokerStats.TotalConnectionCount)})
	rows = append(rows, []string{"TotalConsumerCount", formatBrokerCount(m.brokerStats.TotalConsumerCount)})
	rows = append(rows, []string{"TotalMessageCount", formatBrokerCount(m.brokerStats.TotalMessageCount)})
	rows = append(rows, []string{"TotalMessagesAcknowledged", formatBrokerCount(m.brokerStats.TotalDequeueCount)})
	rows = append(rows, []string{"TotalMessagesAdded", formatBrokerCount(m.brokerStats.TotalEnqueueCount)})

	uptime := "-"
	if strings.TrimSpace(m.brokerStats.Uptime) != "" {
		uptime = strings.TrimSpace(m.brokerStats.Uptime)
	} else if m.jvmStats.UptimeMillis > 0 {
		uptime = formatUptimeMillis(m.jvmStats.UptimeMillis)
	}
	rows = append(rows, []string{"Uptime", uptime})
	rows = append(rows, []string{"Version", brokerVer})

	mbeanTitle := fmt.Sprintf("org.apache.activemq.artemis:broker=%q", brokerName)
	return mbeanTitle, rows
}

func (m *ArtemisAppModel) startJMXAttrEdit() (tea.Model, tea.Cmd) {
	if m.readOnly {
		m.setActionErr(fmt.Errorf("read-only mode is active"))
		return m, nil
	}
	title, _, rows, _ := m.buildActiveArtemisJMXAttributeRows()
	if title == "" || len(rows) == 0 {
		return m, nil
	}
	idx := m.jmxAttrCursor
	if idx < 0 {
		idx = 0
	}
	if idx >= len(rows) {
		idx = len(rows) - 1
	}
	// Artemis QueueControl/AddressControl/AcceptorControl attributes are read-only in JMX;
	// block before sending a doomed write and guide the operator to writable BrokerControl attributes in [3] JMX.
	attrName := rows[idx][0]
	targetType := m.currentArtemisJMXTargetType()
	m.setActionErr(fmt.Errorf("%s attribute '%s' is read-only on Artemis (edit writable broker attributes in [3] JMX)", targetType, attrName))
	return m, nil
}

func (m *ArtemisAppModel) startBrokerJMXAttrEdit() (tea.Model, tea.Cmd) {
	if m.readOnly {
		m.setActionErr(fmt.Errorf("read-only mode is active"))
		return m, nil
	}
	_, rows, _ := m.buildFilteredBrokerJMXAttributeRows()
	if len(rows) == 0 {
		return m, nil
	}
	idx := m.brokerJMXAttrCursor
	if idx < 0 {
		idx = 0
	}
	if idx >= len(rows) {
		idx = len(rows) - 1
	}
	attrName := rows[idx][0]
	if !m.isBrokerJMXAttrWritable(attrName) {
		m.setActionErr(fmt.Errorf("broker attribute '%s' is read-only (writable: FailoverOnServerShutdown, MessageCounterMaxDayCount, MessageCounterSamplePeriod)", attrName))
		return m, nil
	}
	curVal := strings.TrimSpace(rows[idx][1])
	if curVal == "" || curVal == "-" {
		m.setActionErr(fmt.Errorf("attribute '%s': Attribute value not loaded from broker", attrName))
		return m, nil
	}
	m.jmxEditTargetType = "broker"
	m.jmxEditAttrName = attrName
	m.jmxEditAttrOldVal = curVal
	m.jmxEditAttrNewVal = ""
	m.jmxEditConfirmStep = false
	m.currentState = artemisStateJMXAttrEdit
	m.popupForm = NewFormModel(
		fmt.Sprintf("Edit Broker JMX Attribute: %s (Current: %s)", m.jmxEditAttrName, m.jmxEditAttrOldVal),
		[]string{"New Value"},
	)
	if len(m.popupForm.inputs) > 0 {
		m.popupForm.inputs[0].SetValue(m.jmxEditAttrOldVal)
	}
	return m, m.popupForm.Init()
}

func (m *ArtemisAppModel) updateJMXAttrEdit(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	if m.jmxEditConfirmStep {
		switch msg.String() {
		case "y", "Y", "enter":
			if m.readOnly {
				m.setActionErr(fmt.Errorf("read-only mode is active"))
				m.currentState = artemisStateList
				m.jmxEditConfirmStep = false
				return m, nil
			}
			parsed := parseJMXAttrValueForAttr(m.jmxEditAttrName, m.jmxEditAttrNewVal, m.jmxEditAttrOldVal)
			if err := m.uc.WriteJMXAttribute("broker", "", "", m.jmxEditAttrName, parsed); err != nil {
				m.setActionErr(err)
			} else {
				m.setNotice("JMX attribute '%s' updated to '%s'", m.jmxEditAttrName, m.jmxEditAttrNewVal)
			}
			m.currentState = artemisStateList
			m.jmxEditConfirmStep = false
			return m, tea.Batch(m.fetchBrokerStats(), m.fetchBrokerJMXAttributes())
		case "n", "N", "esc":
			m.currentState = artemisStateList
			m.jmxEditConfirmStep = false
			return m, nil
		}
		return m, nil
	}

	var cmd tea.Cmd
	var event string
	m.popupForm, cmd, event = m.popupForm.Update(msg)
	switch event {
	case SubmitOptCancel:
		m.currentState = artemisStateList
		return m, nil
	case SubmitOptOk:
		vals := m.popupForm.GetValues()
		if len(vals) > 0 {
			m.jmxEditAttrNewVal = strings.TrimSpace(vals[0])
		}
		m.jmxEditConfirmStep = true
		return m, nil
	}
	return m, cmd
}

func (m *ArtemisAppModel) renderJMXAttrEdit() string {
	if !m.jmxEditConfirmStep {
		return m.popupForm.View()
	}
	parsed := parseJMXAttrValueForAttr(m.jmxEditAttrName, m.jmxEditAttrNewVal, m.jmxEditAttrOldVal)
	var b strings.Builder
	b.WriteString(titleStyle.Render(fmt.Sprintf("Confirm JMX Attribute Write: %s", m.jmxEditAttrName)) + "\n\n")
	b.WriteString(fmt.Sprintf("Current Value: %s\n", m.jmxEditAttrOldVal))
	b.WriteString(fmt.Sprintf("New Value:     %s (type: %T)\n\n", m.jmxEditAttrNewVal, parsed))
	b.WriteString(lipgloss.NewStyle().Foreground(AppTheme.MutedText).Render("Press [y/Enter] to write attribute, [n/Esc] to cancel.") + "\n")
	return lipgloss.NewStyle().Border(appBorder).BorderForeground(AppTheme.Warning).Padding(1, 2).Render(b.String())
}
