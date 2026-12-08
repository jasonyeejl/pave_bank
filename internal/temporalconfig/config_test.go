package temporalconfig

import (
	"testing"
)

func TestFromEnv(t *testing.T) {
	t.Setenv("TEMPORAL_HOST", "localhost:7233")
	t.Setenv("TEMPORAL_NAMESPACE", "default")
	t.Setenv("TEMPORAL_TASK_QUEUE", "fees-task-queue")

	config, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv() error = %v", err)
	}
	if config.HostPort != "localhost:7233" || config.Namespace != "default" || config.TaskQueue != "fees-task-queue" {
		t.Fatalf("FromEnv() = %+v, unexpected configuration", config)
	}
}

func TestFromEnvRequiresEverySetting(t *testing.T) {
	for _, missing := range []string{"TEMPORAL_HOST", "TEMPORAL_NAMESPACE", "TEMPORAL_TASK_QUEUE"} {
		t.Run(missing, func(t *testing.T) {
			t.Setenv("TEMPORAL_HOST", "localhost:7233")
			t.Setenv("TEMPORAL_NAMESPACE", "default")
			t.Setenv("TEMPORAL_TASK_QUEUE", "fees-task-queue")
			t.Setenv(missing, "")

			if _, err := FromEnv(); err == nil {
				t.Fatalf("FromEnv() error = nil, want missing %s error", missing)
			}
		})
	}
}

func TestFromEnvRejectsInvalidHostPort(t *testing.T) {
	for _, hostPort := range []string{"localhost", ":7233", "localhost:abc", "localhost:70000"} {
		t.Run(hostPort, func(t *testing.T) {
			t.Setenv("TEMPORAL_HOST", hostPort)
			t.Setenv("TEMPORAL_NAMESPACE", "default")
			t.Setenv("TEMPORAL_TASK_QUEUE", "fees-task-queue")

			if _, err := FromEnv(); err == nil {
				t.Fatal("FromEnv() error = nil, want invalid address error")
			}
		})
	}
}
