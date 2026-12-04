package ui

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/atotto/clipboard"
	"github.com/charmbracelet/bubbles/table"
	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"
	"github.com/xvlet/amqcli/config"
)

// RuntimeOptions carries optional externalized UI/runtime settings injected from config and CLI flags.
type RuntimeOptions struct {
	MaxBrowseWindow      int
	SnapshotOutputDir    string
	SnapshotPreviewLimit int
	DefaultTimeDelete    string
	WarnPercent          int
	CritPercent          int
	DangerEnv            *bool
	ASCIIMode            bool
	NoColor              bool
}

var (
	thresholdWarnPct  atomic.Int64
	thresholdCritPct  atomic.Int64
	asciiGlyphsMode   atomic.Bool
	clipboardWriteAll = clipboard.WriteAll
)

// isASCIIOutput reports whether ASCII glyph rendering (borders, bars, rules, sparklines) is active.
func isASCIIOutput() bool {
	return asciiGlyphsMode.Load()
}

// setTerminalASCIIMode synchronizes the process-wide ASCII glyph flag and shared box border.
func setTerminalASCIIMode(enabled bool) {
	asciiGlyphsMode.Store(enabled)
	if enabled {
		appBorder = asciiBoxBorder
	} else {
		appBorder = lipgloss.NormalBorder()
	}
}

func init() {
	thresholdWarnPct.Store(config.DefaultWarnPercent)
	thresholdCritPct.Store(config.DefaultCritPercent)
}

// SetThresholds configures the unified warning and critical percentage thresholds
// used across table cells, donut charts, and runtime progress bars.
func SetThresholds(warnPct, critPct int) {
	if warnPct <= 0 || warnPct > 100 {
		warnPct = config.DefaultWarnPercent
	}
	if critPct <= 0 || critPct > 100 {
		critPct = config.DefaultCritPercent
	}
	if warnPct > critPct {
		warnPct = critPct
	}
	thresholdWarnPct.Store(int64(warnPct))
	thresholdCritPct.Store(int64(critPct))
}

// GetThresholds returns the active (warning, critical) percentage thresholds.
func GetThresholds() (float64, float64) {
	w := thresholdWarnPct.Load()
	c := thresholdCritPct.Load()
	if w <= 0 {
		w = config.DefaultWarnPercent
	}
	if c <= 0 {
		c = config.DefaultCritPercent
	}
	return float64(w), float64(c)
}

// parseDefaultTimeDelete splits a duration shorthand like "3d", "12h", or "30m"
// into numeric value and unit strings for the time-delete popup.
func parseDefaultTimeDelete(spec string) (string, string) {
	s := strings.ToLower(strings.TrimSpace(spec))
	if len(s) >= 2 {
		unit := s[len(s)-1:]
		val := strings.TrimSpace(s[:len(s)-1])
		if (unit == "d" || unit == "h" || unit == "m") && val != "" {
			if n, err := strconv.Atoi(val); err == nil && n > 0 {
				return strconv.Itoa(n), unit
			}
		}
	}
	return "3", "d"
}

func isDangerEnvName(env string, explicit *bool) bool {
	if explicit != nil {
		return *explicit
	}
	return strings.Contains(strings.ToLower(env), "prod")
}

var asciiBoxBorder = lipgloss.Border{
	Top: "-", Bottom: "-", Left: "|", Right: "|",
	TopLeft: "+", TopRight: "+", BottomLeft: "+", BottomRight: "+",
}

// DetectTerminalCapabilities applies unified NO_COLOR / TERM=dumb / vt / aix / LANG
// detection and optional CLI/config overrides, updating lipgloss color profile and borders.
func DetectTerminalCapabilities(forceASCII, noColor bool) bool {
	termEnv := strings.ToLower(strings.TrimSpace(os.Getenv("TERM")))
	langEnv := strings.ToLower(strings.TrimSpace(os.Getenv("LANG")))
	_, hasNoColorEnv := os.LookupEnv("NO_COLOR")
	noColorEnvActive := hasNoColorEnv && strings.TrimSpace(os.Getenv("NO_COLOR")) != ""

	isLegacyTerm := strings.Contains(termEnv, "vt") || strings.Contains(termEnv, "aix")
	isNonUTF8Lang := langEnv != "" && !strings.Contains(langEnv, "utf-8") && !strings.Contains(langEnv, "utf8")

	if noColor || noColorEnvActive {
		lipgloss.SetColorProfile(termenv.Ascii)
	} else if lipgloss.ColorProfile() == termenv.Ascii && termEnv != "" && termEnv != "dumb" && !isLegacyTerm {
		lipgloss.SetColorProfile(termenv.ANSI)
	}

	ascii := forceASCII || termEnv == "dumb" || isLegacyTerm || isNonUTF8Lang
	setTerminalASCIIMode(ascii)
	return ascii
}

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

// DefaultTableStyles returns unified, professional table styles across Classic and Artemis.
func DefaultTableStyles() table.Styles {
	detectedProfile := lipgloss.ColorProfile()

	s := table.DefaultStyles()
	s.Header = s.Header.BorderBottom(false).Bold(true).Foreground(AppTheme.Text)

	isHighColor := (detectedProfile == termenv.ANSI256 || detectedProfile == termenv.TrueColor)
	if isHighColor {
		s.Selected = s.Selected.Foreground(AppTheme.Background).Background(AppTheme.Secondary).Bold(false)
	} else {
		s.Selected = s.Selected.Foreground(AppTheme.Background).Background(lipgloss.Color("15")).Bold(false)
	}
	return s
}
