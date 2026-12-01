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

var (
	Version = "dev"
)

func main() {
	env := flag.String("env", "dev", "Environment profile to use (e.g. dev, prod)")
	showVersion := flag.Bool("version", false, "Print application version")
	configPath := flag.String("config", "config.yml", "Path to configuration file")
	readOnly := flag.Bool("readonly", false, "Enable read-only mode to prevent destructive operations")
	flag.Parse()

	if *showVersion {
		ver := config.Version
		if ver == "" {
			ver = Version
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

	var msgRepo domain.MessageRepository
	proto := strings.ToLower(strings.TrimSpace(mqConfig.Protocol))
	if proto == "" {
		proto = "stomp"
	}
	switch proto {
	case "amqp":
		msgRepo = activemq.NewAmqpClient(mqConfig)
	case "stomp":
		msgRepo = activemq.NewStompClient(mqConfig)
	default:
		log.Fatalf("Unsupported messaging protocol %q (expected \"stomp\" or \"amqp\")", mqConfig.Protocol)
	}

	// 3. Initialize UseCases (inject configured BrowseLimit)
	uc := usecase.NewActiveMQUseCaseWithConfig(queueRepo, msgRepo, cfg.Encoding, mqConfig.Messaging.TempQueuePrefix, mqConfig.Messaging.BrowseLimit)

	// 4. Determine ReadOnly state (Flag overrides config)
	isReadOnly := mqConfig.ReadOnly
	if readOnlyExplicit {
		isReadOnly = *readOnly
	}

	// 5. Initialize TUI based on detected broker type (separate call stacks)
	connEndpoint := mqConfig.StompURL
	if proto == "amqp" {
		connEndpoint = mqConfig.AmqpURL
	}
	if connEndpoint == "" {
		connEndpoint = mqConfig.Host
	}

	var model tea.Model
	switch strings.ToLower(strings.TrimSpace(uc.BrokerType())) {
	case "artemis":
		artemisModel := ui.NewArtemisAppModel(uc, cfg.RefreshInterval, connEndpoint, *env, isReadOnly, mqConfig.Messaging.DefaultTTL, cfg.ViewStats, mqConfig.Messaging.BrowseLimit)
		artemisModel.SetStartOnStatus()
		model = artemisModel
	case "classic":
		model = ui.NewClassicAppModel(uc, cfg.RefreshInterval, connEndpoint, *env, isReadOnly, mqConfig.Messaging.DefaultTTL, cfg.ViewStats, mqConfig.Messaging.BrowseLimit)
	default:
		log.Fatalf("Unsupported or undetected broker type %q", uc.BrokerType())
	}
	p := tea.NewProgram(model, tea.WithAltScreen(), tea.WithMouseCellMotion())

	// 6. Run application
	if _, err := p.Run(); err != nil {
		log.Fatalf("Application error: %v", err)
	}
}
