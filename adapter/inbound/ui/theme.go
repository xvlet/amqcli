package ui

import (
	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
)

type Theme struct {
	Primary    lipgloss.Color
	Secondary  lipgloss.Color
	Success    lipgloss.Color
	Warning    lipgloss.Color
	Error      lipgloss.Color
	Info       lipgloss.Color
	Border     lipgloss.Color
	Text       lipgloss.Color
	MutedText  lipgloss.Color
	Highlight  lipgloss.Color
	Background lipgloss.Color
	ActiveItem lipgloss.Color
}

var AppTheme = Theme{
	Primary:    lipgloss.Color("#7dc4e4"), // Sapphire Blue (Headers, Section Titles)
	Secondary:  lipgloss.Color("#8aadf4"), // Blue (Focus, Selection Highlight)
	Success:    lipgloss.Color("#a6da95"), // Green (Connected, Success)
	Warning:    lipgloss.Color("208"),     // Orange/Yellow (Warnings)
	Error:      lipgloss.Color("#ed8796"), // Red (Disconnected, Error)
	Info:       lipgloss.Color("#91d7e3"), // Cyan (Info, Memory, Temps)
	Border:     lipgloss.Color("#5b6078"), // Muted Blue/Gray (Borders)
	Text:       lipgloss.Color("#cad3f5"), // White/Light Gray (Normal text)
	MutedText:  lipgloss.Color("#8087a2"), // Darker Gray (Hints, Unfocused)
	Highlight:  lipgloss.Color("14"),      // Bright Cyan (Search highlights)
	Background: lipgloss.Color("#181926"), // Dark Base (Buttons, Selected Row Text)
	ActiveItem: lipgloss.Color("#eed49f"), // Yellow (Active selection key hints)
}

var (
	titleStyle = lipgloss.NewStyle().MarginLeft(2).Bold(true).Foreground(AppTheme.Primary)
	appBorder  = lipgloss.NormalBorder()
)

func init() {
	if lipgloss.ColorProfile() == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}
}

// DefaultTableStyles returns unified, professional table styles across Classic and Artemis.
func DefaultTableStyles() table.Styles {
	detectedProfile := lipgloss.ColorProfile()
	appBorder := lipgloss.NormalBorder()
	if detectedProfile == termenv.Ascii {
		appBorder = lipgloss.Border{
			Top: "-", Bottom: "-", Left: "|", Right: "|",
			TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
		}
	}

	s := table.DefaultStyles()
	s.Header = s.Header.BorderStyle(appBorder).BorderForeground(AppTheme.Border).BorderBottom(true).Bold(false)

	isHighColor := (detectedProfile == termenv.ANSI256 || detectedProfile == termenv.TrueColor)
	if isHighColor {
		s.Selected = s.Selected.Foreground(AppTheme.Background).Background(AppTheme.Secondary).Bold(false)
	} else {
		s.Selected = s.Selected.Foreground(AppTheme.Background).Background(lipgloss.Color("15")).Bold(false)
	}
	return s
}
