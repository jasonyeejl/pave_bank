# AGENTS.md

## Project scope

- The module is `encore.app/pave-bank-fees-api` and uses Go, Encore, SQLite, and Temporal.
- Implemented behavior includes bill creation/retrieval, fee accrual, idempotency, closure, and period-end workflow finalization.
- GEL and USD are single-currency bill currencies; monetary values are integer minor units.

## Architecture and key files

- `health/health.go` exposes `GET /health`.
- `bills/bills.go` implements `POST /bills`, `GET /bills/:id`, `POST /bills/:id/items`, and `POST /bills/:id/close`; the bill ID is a path parameter.
- `bills/errors.go` maps `billstore` errors to Encore API errors (HTTP status plus `details.code` domain code).
- `internal/billstore/store.go` owns the SQLite schema and transactional bill, line-item, and idempotency operations.
- `internal/billworkflow/workflow.go` waits for a billing-period timer or `close-bill` signal, then runs `FinalizeBillActivity` (a method on `Activities`, which holds the worker's shared store; permanent errors are non-retryable).
- `internal/billtemporal/billtemporal.go` starts/signals bill workflows (idempotent, `ALLOW_DUPLICATE_FAILED_ONLY`) and reconciles OPEN bills with their workflows.
- `cmd/worker/main.go` registers the workflow and finalization activity, and runs reconciliation at startup and every `RECONCILE_INTERVAL` (default `5m`).
- `internal/temporalconfig/config.go` validates Temporal environment settings.

## Local workflow

1. Start Temporal: `temporal server start-dev`.
2. Export `TEMPORAL_HOST=localhost:7233`, `TEMPORAL_NAMESPACE=default`, `TEMPORAL_TASK_QUEUE=fees-task-queue`, and `PAVEBANK_DB_PATH` set to the same absolute path for the API and the worker.
3. Run `encore run` and `go run ./cmd/worker` in separate terminals.
4. Run `go run ./cmd/workflow-smoke` to verify workflow execution.

The health endpoint is `GET http://localhost:4000/health` and returns `{"Status":"ok"}`.

## Validation

```bash
go test ./...
go test -race ./...
go vet ./...
```

- `internal/billstore/store_test.go` covers creation, retries, currency mismatch, closure, and validation.
- `internal/billworkflow/workflow_test.go` uses `testsuite.WorkflowTestSuite`.

## Implementation conventions

- Use `internal/billstore.Store` for all persisted financial operations.
- Keep item accrual and closure in transactions; `Store.CloseBill` must remain safe on repeated calls.
- Store integer minor units only. `bills.parseMinorUnits` accepts exact decimal strings and rejects overflow or more than two decimal places.
- Preserve idempotency keys and reject reused keys with conflicting payloads.
- Workflow IDs are `bill-<bill UUID>`; manual close and workflow finalization both converge on `Store.CloseBill`.

## Financial implementation guardrails

- Never use `float32` or `float64` for money or aggregate GEL and USD totals.
- Closed bills are immutable; corrections require separate adjustments or credits.
- Temporal coordinates lifecycle execution; SQLite records remain authoritative.
