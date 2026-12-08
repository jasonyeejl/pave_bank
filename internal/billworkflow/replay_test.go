package billworkflow

import (
	"testing"

	"go.temporal.io/sdk/worker"
)

// TestReplayCloseSignalHistory replays a real workflow history (start, close
// signal racing the period-end timer, FinalizeBillActivity, completion)
// captured from a Temporal dev server. It fails if a code change makes Run
// non-deterministic, which would break in-flight workflows after a worker
// restart or deploy. Regenerate with:
//
//	temporal workflow show --workflow-id bill-<id> --output json > testdata/close_signal_history.json
func TestReplayCloseSignalHistory(t *testing.T) {
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(Run)
	if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/close_signal_history.json"); err != nil {
		t.Fatalf("replay failed (non-deterministic change to Run?): %v", err)
	}
}
