package ui

import (
	"github.com/charmbracelet/bubbles/table"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/xvlet/amqcli/domain"
)

type ArtemisTab int

const (
	TabArtemis    ArtemisTab = iota // 0: [1] Artemis
	TabArtemisJMX                   // 1: [2] Artemis JMX
	TabJMX                          // 2: [3] JMX
	TabRuntime                      // 3: [4] Runtime
)

type ViewRenderer interface {
	BuildQueueRows(m *AppModel, queues []domain.Queue) []table.Row
	SetQueueTableColumns(m *AppModel, innerUsableWidth int)
	RenderQueueInfo(m *AppModel, contentW int) string

	RenderTopNav(m *AppModel) string
	RenderSubMenu(m *AppModel) string
	RenderBody(m *AppModel, contentW int) string
	HandleNavigationKey(m *AppModel, key string) (tea.Cmd, bool)
}
