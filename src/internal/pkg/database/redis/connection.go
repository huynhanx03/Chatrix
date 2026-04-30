package redis

import "fmt"

// NewStandaloneConnection creates a dedicated RedisEngine without using shared registry.
func NewStandaloneConnection(cfg *Config) (*RedisEngine, error) {
	engine, err := NewConnection(cfg)
	if err != nil {
		return nil, fmt.Errorf("new standalone redis connection: %w", err)
	}
	return engine, nil
}
