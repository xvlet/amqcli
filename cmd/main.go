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

	// 1. Load config
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	mqConfig, ok := cfg.Environments[*env]
	if !ok {
		log.Fatalf("Environment '%s' not found in config.yml", *env)
	}

	// 2. Initialize outbound adapters
	queueRepo := activemq.NewQueueRepository(mqConfig)

	var msgRepo domain.MessageRepository
	if mqConfig.Protocol == "amqp" {
		msgRepo = activemq.NewAmqpClient(mqConfig)
	} else {
		msgRepo = activemq.NewStompClient(mqConfig)
	}

	// 3. Initialize UseCases
	uc := usecase.NewActiveMQUseCase(queueRepo, msgRepo, cfg.Encoding, mqConfig.Messaging.TempQueuePrefix)

	// 4. Determine ReadOnly state (Flag overrides config)
	isReadOnly := mqConfig.ReadOnly
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "readonly" {
			isReadOnly = *readOnly
		}
	})

	// 5. Initialize TUI based on detected broker type (separate call stacks)
	connEndpoint := mqConfig.StompURL
	if mqConfig.Protocol == "amqp" {
		connEndpoint = mqConfig.AmqpURL
	}
	if connEndpoint == "" {
		connEndpoint = mqConfig.Host
	}

	var model tea.Model
	if strings.EqualFold(uc.BrokerType(), "artemis") {
		artemisModel := ui.NewArtemisAppModel(uc, cfg.RefreshInterval, connEndpoint, *env, isReadOnly, mqConfig.Messaging.DefaultTTL, cfg.ViewStats)
		artemisModel.SetStartOnStatus()
		model = artemisModel
	} else {
		model = ui.NewClassicAppModel(uc, cfg.RefreshInterval, connEndpoint, *env, isReadOnly, mqConfig.Messaging.DefaultTTL, cfg.ViewStats)
	}
	p := tea.NewProgram(model, tea.WithAltScreen(), tea.WithMouseCellMotion())

	// 6. Run application
	if _, err := p.Run(); err != nil {
		log.Fatalf("Application error: %v", err)
	}
}
