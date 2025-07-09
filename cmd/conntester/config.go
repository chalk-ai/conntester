package main

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Connections []Connection `yaml:"connections"`
}

type Connection struct {
	Name       string        `yaml:"name"`
	URI        string        `yaml:"uri"`
	Type       string        `yaml:"type"`        // "postgres" or "clickhouse", defaults to "postgres"
	Query      string        `yaml:"query"`       // Custom query, defaults to "SELECT 1"
	Interval   time.Duration `yaml:"interval"`
	Timeout    time.Duration `yaml:"timeout"`
	Persistent bool          `yaml:"persistent"`  // Keep connection open between tests
}

func loadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var config Config
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	// Set defaults
	for i := range config.Connections {
		if config.Connections[i].Type == "" {
			config.Connections[i].Type = "postgres"
		}
		if config.Connections[i].Query == "" {
			config.Connections[i].Query = "SELECT 1"
		}
		if config.Connections[i].Timeout == 0 {
			config.Connections[i].Timeout = 5 * time.Second
		}
	}

	return &config, nil
}