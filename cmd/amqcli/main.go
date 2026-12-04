package main

import (
	"flag"
	"fmt"
	"log"
	"strings"

	"github.com/xvlet/amqcli/adapter/inbound/ui"
	"github.com/xvlet/amqcli/adapter/outbound/activemq"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
	"github.com/xvlet/amqcli/usecase"

	tea "github.com/charmbracelet/bubbletea"
)

func main() {
	env := flag.String("env", "dev", "Environment profile to use (e.g. dev, prod)")
	showVersion := flag.Bool("version", false, "Print application version")
	configPath := flag.String("config", "config.yml", "Path to configuration file")
	readOnly := flag.Bool("readonly", false, "Enable read-only mode to prevent destructive operations")
	asciiMode := flag.Bool("ascii", false, "Force ASCII glyphs instead of Unicode/Braille (auto-detected on TERM=dumb/vt/aix or non-UTF-8 LANG)")
	noColor := flag.Bool("no-color", false, "Disable ANSI color output (also honors NO_COLOR)")
	flag.Parse()

	if *showVersion {
		ver := config.Version
		if ver == "" {
			ver = "dev"
		}
		fmt.Printf("amqcli version %s\n", ver)
		fmt.Printf("(Docs & Homepage: https://amqcli.pages.dev/)\n")
		return
	}

	// Track explicitly supplied CLI flags
	configExplicit := false
	readOnlyExplicit := false
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "config":
			configExplicit = true
		case "readonly":
			readOnlyExplicit = true
		}
	})

	// 1. Load config (explicit -config fails immediately if missing; missing config never auto-connects)
	cfg, err := config.LoadConfigForEnv(*configPath, configExplicit, *env)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	mqConfig, ok := cfg.Environments[*env]
	if !ok {
		log.Fatalf("Environment '%s' not found in config", *env)
	}

	// 2. Initialize outbound adapters (fail closed if broker auto-detection fails)
	queueRepo, err := activemq.NewQueueRepository(mqConfig)
	if err != nil {
		log.Fatalf("Failed to initialize broker connection: %v", err)
	}

	brokerType := strings.ToLower(strings.TrimSpace(queueRepo.BrokerType()))
	msgRepo, proto, err := initMessageRepository(mqConfig, brokerType)
	if err != nil {
		log.Fatalf("%v", err)
	}

	// 3. Initialize UseCases (inject configured BrowseLimit)
	uc := usecase.NewActiveMQUseCaseWithConfig(queueRepo, msgRepo, cfg.Encoding, mqConfig.Messaging.TempQueuePrefix, mqConfig.Messaging.BrowseLimit)

	// 4. Determine ReadOnly state (Flag overrides config)
	isReadOnly := mqConfig.ReadOnly
	if readOnlyExplicit {
		isReadOnly = *readOnly
	}

	// 5. Initialize TUI based on detected broker type (separate call stacks)
	connEndpoint := resolveConnEndpoint(mqConfig, proto)
	rtOpts := ui.RuntimeOptions{
		MaxBrowseWindow:      mqConfig.Messaging.MaxBrowseWindow,
		SnapshotOutputDir:    cfg.Global.Snapshot.OutputDir,
		SnapshotPreviewLimit: cfg.Global.Snapshot.MessagePreviewLimit,
		DefaultTimeDelete:    cfg.Global.DefaultTimeDelete,
		WarnPercent:          cfg.Global.Thresholds.WarnPercent,
		CritPercent:          cfg.Global.Thresholds.CritPercent,
		DangerEnv:            mqConfig.Danger,
		ASCIIMode:            cfg.Global.ASCIIMode || *asciiMode,
		NoColor:              *noColor,
	}

	var model tea.Model
	switch strings.ToLower(strings.TrimSpace(uc.BrokerType())) {
	case "artemis":
		artemisModel := ui.NewArtemisAppModel(uc, cfg.RefreshInterval, connEndpoint, *env, isReadOnly, mqConfig.Messaging.DefaultTTL, cfg.ViewStats, mqConfig.Messaging.BrowseLimit, rtOpts)
		artemisModel.SetStartOnStatus()
		model = artemisModel
	case "classic":
		model = ui.NewClassicAppModel(uc, cfg.RefreshInterval, connEndpoint, *env, isReadOnly, mqConfig.Messaging.DefaultTTL, cfg.ViewStats, mqConfig.Messaging.BrowseLimit, rtOpts)
	default:
		log.Fatalf("Unsupported or undetected broker type %q", uc.BrokerType())
	}
	p := tea.NewProgram(model, tea.WithAltScreen(), tea.WithMouseCellMotion())

	// 6. Run application
	if _, err := p.Run(); err != nil {
		log.Fatalf("Application error: %v", err)
	}
}

func initMessageRepository(mqConfig config.ActiveMQConfig, brokerType string) (domain.MessageRepository, string, error) {
	bt := strings.ToLower(strings.TrimSpace(brokerType))
	proto := strings.ToLower(strings.TrimSpace(mqConfig.Protocol))
	if proto == "" {
		if bt == "artemis" {
			proto = "amqp"
		} else {
			proto = "stomp"
		}
	}
	switch proto {
	case "amqp":
		amqpClient := activemq.NewAmqpClient(mqConfig)
		amqpClient.SetBrokerType(bt)
		return amqpClient, proto, nil
	case "stomp":
		stompClient := activemq.NewStompClient(mqConfig)
		stompClient.SetBrokerType(bt)
		return stompClient, proto, nil
	case "jolokia":
		if bt != "artemis" {
			return nil, proto, fmt.Errorf("protocol \"jolokia\" is only supported for Artemis brokers (detected %q)", bt)
		}
		return nil, proto, nil
	default:
		return nil, proto, fmt.Errorf("unsupported messaging protocol %q (expected \"stomp\", \"amqp\", or \"jolokia\")", mqConfig.Protocol)
	}
}

func resolveConnEndpoint(mqConfig config.ActiveMQConfig, proto string) string {
	var connEndpoint string
	switch proto {
	case "amqp":
		connEndpoint = mqConfig.AmqpURL
	case "jolokia":
		connEndpoint = mqConfig.JolokiaURL
	default:
		connEndpoint = mqConfig.StompURL
	}
	if connEndpoint == "" {
		connEndpoint = mqConfig.Host
	}
	if connEndpoint == "" {
		connEndpoint = mqConfig.JolokiaURL
	}
	return connEndpoint
}
