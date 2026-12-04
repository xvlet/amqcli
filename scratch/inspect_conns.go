//go:build ignore

package main

import (
	"fmt"
	"log"

	"github.com/xvlet/amqcli/adapter/outbound/activemq"
	"github.com/xvlet/amqcli/config"
)

func main() {
	cfg, err := config.LoadConfigForEnv("config.yml", false, "dev")
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}
	dev, ok := cfg.Environments["dev"]
	if !ok {
		log.Fatalf("environment %q not found in config", "dev")
	}
	client := activemq.NewArtemisJolokiaClient(dev)
	_ = client

	// Check ServerControl operations: listSessionsAsJSON
	// Also check connection MBeans
	fmt.Println("Inspecting Artemis connection and session details...")
}
