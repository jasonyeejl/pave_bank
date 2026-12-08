// Package temporalconfig loads and validates Temporal connection settings.
package temporalconfig

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
)

// Config holds the Temporal connection settings.
type Config struct {
	HostPort  string
	Namespace string
	TaskQueue string
}

// FromEnv reads TEMPORAL_HOST, TEMPORAL_NAMESPACE, and TEMPORAL_TASK_QUEUE
// and returns an error if any is missing or TEMPORAL_HOST is not host:port.
func FromEnv() (Config, error) {
	config := Config{
		HostPort:  strings.TrimSpace(os.Getenv("TEMPORAL_HOST")),
		Namespace: strings.TrimSpace(os.Getenv("TEMPORAL_NAMESPACE")),
		TaskQueue: strings.TrimSpace(os.Getenv("TEMPORAL_TASK_QUEUE")),
	}
	if config.HostPort == "" {
		return Config{}, fmt.Errorf("TEMPORAL_HOST is required")
	}
	host, portText, err := net.SplitHostPort(config.HostPort)
	if err != nil {
		return Config{}, fmt.Errorf("TEMPORAL_HOST must be a host:port address: %w", err)
	}
	port, err := strconv.Atoi(portText)
	if host == "" || err != nil || port < 1 || port > 65535 {
		return Config{}, fmt.Errorf("TEMPORAL_HOST must include a host and a valid port")
	}
	if config.Namespace == "" {
		return Config{}, fmt.Errorf("TEMPORAL_NAMESPACE is required")
	}
	if config.TaskQueue == "" {
		return Config{}, fmt.Errorf("TEMPORAL_TASK_QUEUE is required")
	}
	return config, nil
}
