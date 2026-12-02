package ui

import (
	"fmt"
	"sort"
	"strings"

	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/domain"
)

type topologyResourcesMsg []domain.TopologyResource

type topologyResourcesErrMsg struct {
	err error
}

func newTopologyTable() table.Model {
	cols := []table.Column{
		{Title: "Kind", Width: 18},
		{Title: "Name", Width: 24},
		{Title: "State", Width: 10},
		{Title: "Address / Target", Width: 26},
		{Title: "Summary", Width: 34},
	}
	t := table.New(table.WithColumns(cols), table.WithFocused(false), table.WithHeight(6))
	t.SetStyles(DefaultTableStyles())
	return t
}

func (m *ArtemisAppModel) fetchTopologyResources() tea.Cmd {
	uc := m.uc
	return func() tea.Msg {
		if uc == nil {
			return topologyResourcesErrMsg{err: fmt.Errorf("usecase not initialized")}
		}
		res, err := uc.GetTopologyResources()
		if err != nil {
			return topologyResourcesErrMsg{err: err}
		}
		return topologyResourcesMsg(res)
	}
}

func (m *ArtemisAppModel) buildTopologyRows(resources []domain.TopologyResource) []table.Row {
	rows := make([]table.Row, len(resources))
	for i, r := range resources {
		state := "Active"
		if r.Started != nil {
			if *r.Started {
				state = "Started"
			} else {
				state = "Stopped"
			}
		}
		addrTarget := r.Address
		if r.ForwardingAddress != "" {
			if addrTarget != "" {
				addrTarget = addrTarget + " -> " + r.ForwardingAddress
			} else {
				addrTarget = "-> " + r.ForwardingAddress
			}
		}
		if strings.TrimSpace(addrTarget) == "" {
			addrTarget = "-"
		}
		summary := formatTopologyDetails(r.Details)
		rows[i] = table.Row{
			r.Kind,
			r.Name,
			state,
			addrTarget,
			summary,
		}
	}
	return rows
}

func formatTopologyDetails(details map[string]string) string {
	if len(details) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(details))
	for k, v := range details {
		if strings.TrimSpace(v) != "" {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return "-"
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, details[k]))
	}
	return strings.Join(parts, ", ")
}

func (m *ArtemisAppModel) updateTopologyTableWidths(frameW int) {
	avail := frameW - 10
	if avail < 60 {
		avail = 60
	}
	kindW := 18
	stateW := 10
	rem := avail - kindW - stateW
	if rem < 32 {
		rem = 32
	}
	nameW := rem * 28 / 100
	if nameW < 12 {
		nameW = 12
	}
	if nameW > 32 {
		nameW = 32
	}
	targetW := rem * 32 / 100
	if targetW < 14 {
		targetW = 14
	}
	if targetW > 36 {
		targetW = 36
	}
	summaryW := rem - nameW - targetW
	if summaryW < 16 {
		summaryW = 16
	}
	if summaryW > 64 {
		summaryW = 64
	}
	m.topologyTable.SetColumns([]table.Column{
		{Title: "Kind", Width: kindW},
		{Title: "Name", Width: nameW},
		{Title: "State", Width: stateW},
		{Title: "Address / Target", Width: targetW},
		{Title: "Summary", Width: summaryW},
	})
}

func (m *ArtemisAppModel) renderTopologySection(frameW int) string {
	isASCII := m.asciiMode || lipgloss.ColorProfile() == termenv.Ascii
	sectionSt := lipgloss.NewStyle().Bold(true).Foreground(AppTheme.Primary)
	lblSt := lipgloss.NewStyle().Foreground(AppTheme.MutedText)

	arrow := "▸"
	if m.topologyExpanded {
		arrow = "▾"
	}
	if isASCII {
		if m.topologyExpanded {
			arrow = "v"
		} else {
			arrow = ">"
		}
	}

	var b strings.Builder
	b.WriteString(sectionSt.Render(fmt.Sprintf("%s Topology Resources (%d)", arrow, len(m.topologyResources))) + "  " + lblSt.Render("[t] Toggle"))
	if !m.topologyExpanded {
		return b.String()
	}

	m.updateTopologyTableWidths(frameW)
	h := len(m.topologyResources) + 2
	if h < 4 {
		h = 4
	}
	if h > 10 {
		h = 10
	}
	m.topologyTable.SetHeight(h)

	if m.topologyErr != nil {
		errSt := lipgloss.NewStyle().Foreground(AppTheme.Error)
		b.WriteString("\n  " + errSt.Render(fmt.Sprintf("Failed to load topology resources: %v", m.topologyErr)))
		return b.String()
	}
	if !m.topologyLoaded {
		b.WriteString("\n  " + lblSt.Render("Loading topology resources..."))
		return b.String()
	}
	if len(m.topologyResources) == 0 {
		b.WriteString("\n  " + lblSt.Render("No topology resources configured (ClusterConnections, Bridges, Diverts, Broadcast/Discovery Groups)."))
		return b.String()
	}

	tblView := RenderStyledTable(m.topologyTable, styleTopologyResourceCell)
	b.WriteString("\n" + RenderTableBand(tblView, frameW))
	return b.String()
}
