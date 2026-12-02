package main

import (
	"errors"
	"strings"
	"testing"

	"github.com/xvlet/amqcli/adapter/outbound/activemq"
	"github.com/xvlet/amqcli/config"
	"github.com/xvlet/amqcli/domain"
)

func TestInitMessageRepository_ProtocolRouting(t *testing.T) {
	t.Run("jolokia on artemis returns nil messageRepo without error", func(t *testing.T) {
		cfg := config.ActiveMQConfig{
			BrokerType: "auto",
			Protocol:   "jolokia",
			JolokiaURL: "http://127.0.0.1:8161/console/jolokia",
		}
		repo, proto, err := initMessageRepository(cfg, "artemis")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if proto != "jolokia" {
			t.Errorf("expected proto jolokia, got %q", proto)
		}
		if repo != nil {
			t.Errorf("expected nil messageRepo for jolokia protocol, got %T", repo)
		}
	})

	t.Run("jolokia on classic fails closed", func(t *testing.T) {
		cfg := config.ActiveMQConfig{
			BrokerType: "auto",
			Protocol:   "jolokia",
			JolokiaURL: "http://127.0.0.1:8161/api/jolokia",
		}
		repo, _, err := initMessageRepository(cfg, "classic")
		if err == nil {
			t.Fatalf("expected error for jolokia protocol on classic broker")
		}
		if repo != nil {
			t.Errorf("expected nil repo on error, got %T", repo)
		}
		if !strings.Contains(err.Error(), "only supported for Artemis") {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("amqp on artemis propagates detected brokerType", func(t *testing.T) {
		cfg := config.ActiveMQConfig{
			BrokerType: "auto",
			Protocol:   "amqp",
			AmqpURL:    "amqp://127.0.0.1:5672",
		}
		repo, proto, err := initMessageRepository(cfg, "artemis")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if proto != "amqp" {
			t.Errorf("expected proto amqp, got %q", proto)
		}
		if _, ok := repo.(*activemq.AmqpClient); !ok {
			t.Fatalf("expected *activemq.AmqpClient, got %T", repo)
		}
	})

	t.Run("stomp on artemis propagates artemis brokerType and blocks browse", func(t *testing.T) {
		cfg := config.ActiveMQConfig{
			BrokerType: "auto",
			Protocol:   "stomp",
			StompURL:   "127.0.0.1:61613",
		}
		repo, proto, err := initMessageRepository(cfg, "artemis")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if proto != "stomp" {
			t.Errorf("expected proto stomp, got %q", proto)
		}
		if _, ok := repo.(*activemq.StompClient); !ok {
			t.Fatalf("expected *activemq.StompClient, got %T", repo)
		}
		// Verify artemis broker mode was applied (STOMP browse must fail immediately with ErrUnsupported)
		_, browseErr := repo.BrowseQueue("TEST.Q")
		if !errors.Is(browseErr, domain.ErrUnsupported) {
			t.Errorf("expected domain.ErrUnsupported for STOMP browse on artemis, got: %v", browseErr)
		}
	})

	t.Run("unsupported protocol fails closed", func(t *testing.T) {
		cfg := config.ActiveMQConfig{Protocol: "mqtt"}
		if _, _, err := initMessageRepository(cfg, "artemis"); err == nil {
			t.Fatalf("expected error for unsupported protocol")
		}
	})

	t.Run("empty protocol on auto broker selects amqp for artemis and stomp for classic", func(t *testing.T) {
		cfg := config.ActiveMQConfig{
			BrokerType: "auto",
			Protocol:   "",
			AmqpURL:    "amqp://127.0.0.1:5672",
			StompURL:   "127.0.0.1:61613",
		}
		artRepo, artProto, err := initMessageRepository(cfg, "artemis")
		if err != nil {
			t.Fatalf("unexpected artemis error: %v", err)
		}
		if artProto != "amqp" {
			t.Errorf("expected artemis auto protocol amqp, got %q", artProto)
		}
		if _, ok := artRepo.(*activemq.AmqpClient); !ok {
			t.Fatalf("expected *activemq.AmqpClient for artemis auto, got %T", artRepo)
		}

		clsRepo, clsProto, err := initMessageRepository(cfg, "classic")
		if err != nil {
			t.Fatalf("unexpected classic error: %v", err)
		}
		if clsProto != "stomp" {
			t.Errorf("expected classic auto protocol stomp, got %q", clsProto)
		}
		if _, ok := clsRepo.(*activemq.StompClient); !ok {
			t.Fatalf("expected *activemq.StompClient for classic auto, got %T", clsRepo)
		}
	})
}

func TestResolveConnEndpoint(t *testing.T) {
	cases := []struct {
		name  string
		cfg   config.ActiveMQConfig
		proto string
		want  string
	}{
		{
			name:  "jolokia prefers JolokiaURL",
			cfg:   config.ActiveMQConfig{Host: "broker.local", JolokiaURL: "http://broker.local:8161/console/jolokia"},
			proto: "jolokia",
			want:  "http://broker.local:8161/console/jolokia",
		},
		{
			name:  "jolokia falls back to Host",
			cfg:   config.ActiveMQConfig{Host: "broker.local"},
			proto: "jolokia",
			want:  "broker.local",
		},
		{
			name:  "amqp prefers AmqpURL",
			cfg:   config.ActiveMQConfig{Host: "broker.local", AmqpURL: "amqp://broker.local:5672", JolokiaURL: "http://broker.local:8161/console/jolokia"},
			proto: "amqp",
			want:  "amqp://broker.local:5672",
		},
		{
			name:  "amqp falls back to Host then JolokiaURL",
			cfg:   config.ActiveMQConfig{JolokiaURL: "http://broker.local:8161/console/jolokia"},
			proto: "amqp",
			want:  "http://broker.local:8161/console/jolokia",
		},
		{
			name:  "stomp prefers StompURL",
			cfg:   config.ActiveMQConfig{Host: "broker.local", StompURL: "broker.local:61613"},
			proto: "stomp",
			want:  "broker.local:61613",
		},
		{
			name:  "stomp falls back to Host then JolokiaURL",
			cfg:   config.ActiveMQConfig{JolokiaURL: "http://broker.local:8161/api/jolokia"},
			proto: "stomp",
			want:  "http://broker.local:8161/api/jolokia",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveConnEndpoint(tc.cfg, tc.proto); got != tc.want {
				t.Errorf("resolveConnEndpoint() = %q, want %q", got, tc.want)
			}
		})
	}
}
