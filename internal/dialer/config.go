package dialer

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Entry represents a dialer host entry supplied via configuration.
type Entry struct {
	IP     string `yaml:"ip"`
	Domain string `yaml:"domain"`
}

// Config models the YAML structure for dialer inventory.
type Config struct {
	Dialers []Entry `yaml:"dialers"`
}

// LoadConfig reads and parses the dialer configuration file from disk.
func LoadConfig(path string) ([]Entry, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read dialer config: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(content, &cfg); err != nil {
		return nil, fmt.Errorf("parse dialer config: %w", err)
	}

	if len(cfg.Dialers) == 0 {
		return nil, fmt.Errorf("dialer config contains no entries")
	}

	for i, entry := range cfg.Dialers {
		if entry.Domain == "" {
			return nil, fmt.Errorf("dialer entry %d missing domain", i)
		}
		if entry.IP == "" {
			return nil, fmt.Errorf("dialer entry %d missing ip", i)
		}
	}

	return cfg.Dialers, nil
}
