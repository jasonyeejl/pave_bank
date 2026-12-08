# Pave Bank Fees API

A Go-based Fees API built with [Encore](https://encore.dev/) and [Temporal](https://temporal.io/) to manage billing periods, progressively accrue fee line items, and produce a final bill when the period closes.

> **Assignment:** Pave Bank Coding Challenge  
> **Language:** Go  
> **Required infrastructure:** Encore + Temporal  
> **Supported currencies:** GEL and USD

## Table of Contents

- [Overview](#overview)
- [Requirements](#requirements)
- [Core Concepts and Lifecycle](#core-concepts-and-lifecycle)
- [Proposed Architecture](#proposed-architecture)
- [Data Model](#data-model)
- [API Design](#api-design)
- [Money and Currency Handling](#money-and-currency-handling)
- [Temporal Workflow](#temporal-workflow)
- [State Integrity and Concurrency](#state-integrity-and-concurrency)
- [Error Handling](#error-handling)
- [Local Development](#local-development)
- [Configuration](#configuration)
- [Running and Testing](#running-and-testing)
- [Important Design Decisions](#important-design-decisions)
- [Possible Improvements](#possible-improvements)

## Overview

The Fees API allows other services to:

1. Create a bill for a customer and a defined billing period.
2. Add fee line items while the bill is open.
3. Close the bill and obtain an immutable invoice summary.
4. Reject attempts to modify a bill after it has been closed.
5. Track amounts in GEL and USD without floating-point rounding errors.

A Temporal workflow is associated with each bill. It coordinates the bill's lifecycle and provides durable execution for long-running billing periods. The persistent database remains the source of truth for bill and line-item data.

## Requirements

### Functional requirements

| Requirement | Description |
|---|---|
| Create a bill | Create a bill and start its associated workflow at the beginning of the billing period. |
| Add line items | Add one or more fee entries to an existing open bill. |
| Close a bill | Close the bill and return the total amount and all billable line items. |
| State integrity | Reject additions to a bill that has already been closed. |
| Multi-currency | Support GEL and USD. |

### Non-functional considerations

- Use exact monetary representations; do not use binary floating-point values for money.
- Make bill state transitions safe under concurrent requests.
- Make create, add-item, and close operations resilient to retries.
- Ensure workflow execution can recover after process restarts.
- Keep API semantics explicit and predictable.

## Core Concepts and Lifecycle

A bill represents the fees accrued for a customer during a billing period.

A bill has the following lifecycle:

```text
          Create bill
               |
               v
             OPEN
               |
        Close billing period
               |
               v
             CLOSED
```

- **OPEN:** Line items may be added.
- **CLOSED:** The bill is finalized. Its line items and totals are no longer mutable.

A closed bill cannot be reopened through the normal API. If a correction or adjustment is required, it should be represented by a separate adjustment or credit entry rather than silently modifying the finalized bill.

## Proposed Architecture

```text
                  Other Services
                        |
                        v
                 Encore Fees API
                        |
             +----------+----------+
             |                     |
             v                     v
       Persistent Store       Temporal Client
       (Bills & Items)              |
                                   v
                           Bill Workflow
                           (one per bill)
                                   |
                         Close / period end
                                   |
                                   v
                         Finalize Bill
                                   |
                                   v
                         Persistent Store
```

### Responsibilities

**Encore API**
- Exposes REST endpoints to other services.
- Validates request payloads and business rules.
- Persists bill and line-item data.
- Starts and communicates with Temporal workflows.

**Persistent database**
- Stores bills, line items, statuses, currency, and final totals.
- Enforces uniqueness and integrity constraints.
- Acts as the authoritative source for financial records.

**Temporal**
- Runs a durable workflow for each bill.
- Coordinates the billing-period lifecycle.
- Supports long-running timers and reliable workflow execution.
- Coordinates finalization when the billing period ends or an authorized close request is received.

The exact database and storage implementation can be selected by the project. The diagram describes the intended separation of responsibilities, not a claim that a particular database has already been configured.

## Data Model

The following is a conceptual model. Adapt field names and types to the selected database and implementation.

### Bill

| Field | Suggested type | Description |
|---|---|---|
| `id` | UUID | Unique bill identifier. |
| `customer_id` | string / UUID | Customer the bill belongs to. |
| `period_start` | timestamp | Inclusive start of the billing period. |
| `period_end` | timestamp | Exclusive end of the billing period. |
| `status` | enum | `OPEN` or `CLOSED`. |
| `currency` | enum | `GEL` or `USD`, if a bill is single-currency. |
| `total_minor_units` | integer | Final total in the currency's minor unit. |
| `workflow_id` | string | Associated Temporal workflow ID. |
| `created_at` | timestamp | Creation time. |
| `closed_at` | timestamp, nullable | Finalization time. |

### Bill line item

| Field | Suggested type | Description |
|---|---|---|
| `id` | UUID | Unique line-item identifier. |
| `bill_id` | UUID | Parent bill. |
| `description` | string | Explanation of the fee. |
| `amount_minor_units` | integer | Fee amount in minor units. |
| `currency` | enum | `GEL` or `USD`. |
| `source_reference` | string, nullable | Reference to the originating transaction or service event. |
| `idempotency_key` | string, nullable | Prevents duplicate entries on retried requests. |
| `created_at` | timestamp | Creation time. |

### Currency model

For this assignment, GEL and USD can both be represented with two decimal places:

- `100` minor units = `1.00 GEL`
- `100` minor units = `1.00 USD`

If the design permits multiple currencies on a single bill, totals must be grouped by currency. **Never add GEL and USD together into one numeric total.** Alternatively, enforce one currency per bill and reject line items with a different currency.

## API Design

The following endpoints are a proposed REST interface. Request and response examples illustrate the contract; adjust them to match the implementation.

### 1. Create a bill

`POST /bills`

Creates a bill for a billing period and starts its Temporal workflow.

**Request**

```json
{
  "customer_id": "customer-123",
  "period_start": "2026-12-01T00:00:00Z",
  "period_end": "2027-01-01T00:00:00Z",
  "currency": "USD"
}
```

**Response — `201 Created`**

```json
{
  "id": "bill-123",
  "customer_id": "customer-123",
  "period_start": "2026-12-01T00:00:00Z",
  "period_end": "2027-01-01T00:00:00Z",
  "currency": "USD",
  "status": "OPEN",
  "total_minor_units": 0
}
```

Recommended validation:
- `customer_id` is required.
- `period_start` must be earlier than `period_end`.
- Currency must be `GEL` or `USD`.
- Prevent duplicate active bills for the same customer and period, if that is the chosen business rule.
- Use an idempotency key or another retry-safe creation strategy.

### 2. Add a line item

`POST /bills/{bill_id}/items`

Adds a fee to an open bill.

**Request**

```json
{
  "description": "Transaction processing fee",
  "amount_minor_units": 250,
  "currency": "USD",
  "source_reference": "txn-987"
}
```

**Response — `201 Created`**

```json
{
  "id": "item-456",
  "bill_id": "bill-123",
  "description": "Transaction processing fee",
  "amount_minor_units": 250,
  "currency": "USD",
  "source_reference": "txn-987"
}
```

The API must reject the request if:
- The bill does not exist.
- The bill is already closed.
- The currency is unsupported.
- The item currency does not match the bill currency, when using a single-currency bill.
- The amount is invalid according to the API's fee rules.

The amount can be sent either as `amount_minor_units` (integer) or as `amount` (an exact decimal string such as `"2.50"`, at most two decimal places). Sending both is rejected with `INVALID_AMOUNT`. Optional `idempotency_key` makes retries return the original item instead of adding a duplicate.

### 3. Close a bill

`POST /bills/{bill_id}/close`

Finalizes an open bill. The operation should be safe to retry: a repeated close request should return the existing finalized result rather than charge the bill again.

**Response — `200 OK`**

```json
{
  "id": "bill-123",
  "status": "CLOSED",
  "currency": "USD",
  "total_minor_units": 250,
  "line_items": [
    {
      "id": "item-456",
      "description": "Transaction processing fee",
      "amount_minor_units": 250,
      "currency": "USD",
      "source_reference": "txn-987"
    }
  ],
  "closed_at": "2027-01-01T00:00:00Z"
}
```

The response should contain the finalized line items and the total calculated from the persisted entries. If the bill supports multiple currencies, return a separate total for each currency.

### 4. Retrieve a bill

`GET /bills/{bill_id}`

Returns the current bill, including its status and accrued line items. For a closed bill, it also returns the final totals and closing timestamp.

`total_minor_units` is the **final** total: it is `0` while the bill is OPEN and is computed from the persisted line items, in one transaction, when the bill closes. To see accrued fees on an OPEN bill, read `line_items`. `line_items` is always present (an empty array when there are none).

### Suggested HTTP status codes

| Status | Meaning |
|---|---|
| `200 OK` | Request succeeded. |
| `201 Created` | Bill or line item created. |
| `400 Bad Request` | Invalid request payload or unsupported currency. |
| `404 Not Found` | Bill does not exist. |
| `409 Conflict` | Bill is closed, or a state/uniqueness conflict occurred. |
| `422 Unprocessable Entity` | Payload is syntactically valid but violates a business rule. |
| `500 Internal Server Error` | Unexpected server-side failure. |
| `503 Service Unavailable` | A required dependency is temporarily unavailable. |

## Money and Currency Handling

Financial amounts should not be stored or calculated using `float32` or `float64`. Binary floating-point representation can introduce rounding errors.

Use an integer representation in minor units, together with an explicit currency code.

For example:

| Amount | Currency | Stored amount |
|---|---|---:|
| 10.50 | USD | 1050 |
| 25.00 | GEL | 2500 |
| 0.99 | USD | 99 |

Recommended rules:

1. Validate the currency against the supported currency list.
2. Validate the number of decimal places accepted by the API.
3. Convert decimal input to minor units using exact decimal parsing or integer arithmetic.
4. Perform all summations using integer arithmetic with overflow checks.
5. Return the currency code alongside every monetary amount.
6. Do not perform implicit currency conversion. If conversion is introduced later, record the exchange rate, rate source, and conversion timestamp.

The API may accept decimal strings such as `"10.50"` at its boundary, but should convert them to integer minor units before persistence and calculation.

## Temporal Workflow

A Temporal workflow is associated with each bill and is started when the bill is created.

### Workflow responsibilities

1. Receive the bill ID and billing-period boundaries.
2. Remain active while the billing period is open.
3. Wait for the billing-period end or an authorized close signal.
4. Coordinate bill finalization.
5. Complete after the final bill state has been persisted.

### Workflow interaction

The API can communicate with the workflow using a signal or another appropriate Temporal interaction:

- **Create bill:** Persist the bill and start its workflow using a deterministic workflow ID, such as `bill-{bill_id}`.
  - Retrying creation with the same `idempotency_key` never starts a second workflow: a CLOSED bill skips the start entirely, and the workflow is started with the `ALLOW_DUPLICATE_FAILED_ONLY` ID reuse policy, so a running or successfully completed workflow is reused. Only a workflow that failed, timed out, or was terminated is restarted, which lets an OPEN bill recover from a dead workflow.
- **Add line item:** Validate and persist the line item through the API's transactional state checks. The database remains authoritative for accrued items.
- **Close bill:** Request workflow finalization, or invoke a shared idempotent finalization operation coordinated with the workflow.
- **Period end:** The workflow's durable timer triggers finalization when the billing period ends.
- **Reconciliation:** The worker periodically (`RECONCILE_INTERVAL`, default `5m`, and once at startup) re-starts the workflow for every OPEN bill. Because starting is idempotent, running workflows are untouched; this only recovers bills whose workflow was never started (for example, Temporal was unavailable during `POST /bills`) or whose workflow failed or was terminated.
- **Finalization errors:** transient failures (for example, a locked database) are retried up to 5 times. Errors that can never succeed (unknown bill, overflowing total) are non-retryable, so the workflow fails immediately instead of retrying.
- **Workflow start time:** the workflow starts when the bill is created, not at `period_start`; its durable timer only drives `period_end`. A bill whose `period_end` is already in the past is accepted (for example, for backfills) and is finalized as soon as the worker picks up its workflow.

### Why Temporal?

Temporal is useful for this problem because billing periods can last much longer than a normal HTTP request or application process.

It provides:
- Durable timers for period-end execution.
- Recovery after worker or service restarts.
- Retry policies for transient failures.
- Workflow history for operational visibility.
- A reliable coordination mechanism for long-running processes.

Temporal should not be treated as the financial database. Workflow history and signals coordinate execution, while persisted bill records and transactional database operations protect financial state.

### Important workflow considerations

- Use deterministic workflow IDs to prevent accidentally starting multiple workflows for the same bill.
- Make workflow activities idempotent because Temporal may retry them.
- Do not rely on an in-memory timer or a process-local goroutine for billing-period scheduling.
- Define what happens if the API closes a bill at the same time the period-end timer fires.
- Ensure workflow completion and database finalization can safely be retried.

## State Integrity and Concurrency

The most important invariant is:

> A line item can only be added while its bill is OPEN.

Checking the status in application code alone is insufficient when requests can arrive concurrently.

The status check and line-item insertion should happen in one database transaction, using an appropriate row lock or conditional write.

Conceptual transaction:

```text
BEGIN;

1. Lock the bill row.
2. Verify that the bill exists.
3. Verify that its status is OPEN.
4. Validate the line item's currency and amount.
5. Insert the line item.

COMMIT;
```

Closing a bill must use a compatible transaction:

```text
BEGIN;

1. Lock the bill row.
2. If already CLOSED, return the existing finalized result.
3. Verify that the bill can be closed.
4. Read all persisted line items.
5. Calculate totals by currency.
6. Update status to CLOSED and persist final totals.

COMMIT;
```

Using the same locking strategy ensures that an item insertion and bill closure cannot both proceed based on stale `OPEN` state.

For retry safety:
- Accept idempotency keys for bill creation and line-item creation.
- Enforce uniqueness of idempotency keys within an appropriate scope.
- Make close operations idempotent.
- Avoid creating duplicate charges when an HTTP request or Temporal activity is retried.

## Error Handling

Errors are returned as Encore API errors with a consistent JSON body. The top-level `code` is Encore's generic error code (which determines the HTTP status), and `details.code` is the stable domain code clients should branch on:

```json
{
  "code": "aborted",
  "message": "bill is already closed",
  "details": {
    "code": "BILL_ALREADY_CLOSED"
  }
}
```

Domain error codes and HTTP statuses:

| `details.code` | HTTP status | Description |
|---|---|---|
| `INVALID_REQUEST` | `400` | A required field (such as `customer_id`, `description`, or a bill ID) is missing. |
| `INVALID_BILLING_PERIOD` | `400` | Period timestamps are not RFC3339, or start is not earlier than end. |
| `UNSUPPORTED_CURRENCY` | `400` | Currency is not GEL or USD. |
| `INVALID_AMOUNT` | `400` | Amount is not positive, has more than two decimal places, or overflows. |
| `CURRENCY_MISMATCH` | `400` | Line-item currency differs from the bill currency. |
| `BILL_TOTAL_OVERFLOW` | `400` | Adding the item would make the bill total overflow 64-bit minor units. |
| `BILL_NOT_FOUND` | `404` | The requested bill does not exist. |
| `BILL_ALREADY_CLOSED` | `409` | The bill is finalized and cannot be modified. |
| `IDEMPOTENCY_CONFLICT` | `409` | An idempotency key was reused with a different request. |
| `PERSISTENCE_ERROR` | `500` | Unexpected storage failure or inconsistent stored data. Details are logged, not returned. |
| `TEMPORAL_CONFIGURATION_ERROR` | `500` | Temporal environment variables are missing or invalid. Checked before a bill is saved, so nothing is persisted. |

If Temporal is unreachable while a bill is being created, the bill is still saved and `201` is returned; the worker's reconciliation loop starts the missing workflow (see [Workflow interaction](#workflow-interaction)). This avoids asking clients to retry, which would create a duplicate bill when no `idempotency_key` was sent.

Encore has no `422` mapping, so business-rule violations such as `CURRENCY_MISMATCH` use `400`; clients should rely on `details.code` rather than the status alone. `BILL_ALREADY_EXISTS` is not used because duplicate bills per customer and period are allowed; retries are de-duplicated with `idempotency_key` instead.

## Local Development

### Prerequisites

Install the following tools:

- [Go](https://go.dev/dl/) — use the version specified in `go.mod`.
- [Encore CLI](https://encore.dev/docs/install).
- [Temporal](https://temporal.io/) — use the local Temporal development server or the deployment configured for the project.
- The database used by the implementation, if applicable.

### Clone the repository

```bash
git clone <repository-url>
cd <repository-directory>
```

### Install dependencies

```bash
go mod download
```

### Start Temporal locally

Start the Temporal CLI development server:

```bash
temporal server start-dev
```

Keep the server running. The app's Temporal worker runs as a separate process from Encore.

### Configure and run the application

In each terminal used for the API, the worker, and the workflow smoke command, set the Temporal connection and the shared database path:

```bash
export TEMPORAL_HOST=localhost:7233
export TEMPORAL_NAMESPACE=default
export TEMPORAL_TASK_QUEUE=fees-task-queue
export PAVEBANK_DB_PATH="$PWD/pavebank.db"
```

In one terminal, start the Encore API:

```bash
encore run
```

In another terminal, start the Temporal worker:

```bash
go run ./cmd/worker
```

Encore exposes `GET /health`; with the default local Encore port, check it with:

```bash
curl http://localhost:4000/health
```

Expected response:

```json
{"Status":"ok"}
```

With the worker running, start and wait for a minimal bill workflow:

```bash
go run ./cmd/workflow-smoke
```

The command prints the completed workflow result. The sample workflow proves Temporal connectivity and execution only; it does not persist or finalize financial data.

### Try the API

```bash
# Create a bill (returns the bill, including its "id")
curl -s -X POST http://localhost:4000/bills -d '{
  "customer_id": "customer-123",
  "period_start": "2026-12-01T00:00:00Z",
  "period_end": "2027-01-01T00:00:00Z",
  "currency": "USD",
  "idempotency_key": "create-customer-123-2026-12"
}'

BILL_ID=<id from the response>

# Add a line item (amount_minor_units, or a decimal string in "amount")
curl -s -X POST http://localhost:4000/bills/$BILL_ID/items -d '{
  "description": "Transaction processing fee",
  "amount": "2.50",
  "currency": "USD",
  "source_reference": "txn-987",
  "idempotency_key": "txn-987-fee"
}'

# Retrieve the bill
curl -s http://localhost:4000/bills/$BILL_ID

# Close the bill (safe to repeat)
curl -s -X POST http://localhost:4000/bills/$BILL_ID/close
```

## Configuration

Keep environment-specific configuration outside source control. Typical settings may include:

| Variable | Purpose | Example |
|---|---|---|
| `TEMPORAL_HOST` | Required Temporal server `host:port` address | `localhost:7233` |
| `TEMPORAL_NAMESPACE` | Required Temporal namespace | `default` |
| `TEMPORAL_TASK_QUEUE` | Required task queue used by the bill workflow | `fees-task-queue` |
| `PAVEBANK_DB_PATH` | SQLite database file. Defaults to `pavebank.db` relative to the process working directory. | `/Users/me/pavebank/pavebank.db` |
| `RECONCILE_INTERVAL` | Worker only. How often OPEN bills are reconciled with their workflows (Go duration). `0` disables it. Defaults to `5m`. | `5m` |

The three `TEMPORAL_*` settings are required by the Encore API (`encore run`), the worker, and the workflow smoke command. Missing values or an unavailable Temporal server cause a clear startup or request error. Never commit credentials, access tokens, or production connection strings.

**The API and the worker must use the same database file.** The API writes bills and line items, and the worker's finalization activity closes them in that same file. Because the default path is relative, set `PAVEBANK_DB_PATH` to the same **absolute** path in both terminals:

```bash
export PAVEBANK_DB_PATH="$PWD/pavebank.db"
```

## Running and Testing

Run the Go test suite:

```bash
go test ./...
```

Run tests with the race detector:

```bash
go test -race ./...
```

Run static analysis:

```bash
go vet ./...
```

`internal/billworkflow/replay_test.go` replays a real workflow history (`testdata/close_signal_history.json`) to catch non-deterministic changes to the workflow code before they break in-flight workflows. Regenerate it from a completed bill workflow with `temporal workflow show --workflow-id bill-<id> --output json`.

### Recommended test scenarios

**Bill creation**
- Create a valid USD bill.
- Create a valid GEL bill.
- Reject an invalid billing period.
- Reject an unsupported currency.
- Verify duplicate creation and retry behavior.

**Line-item accrual**
- Add a valid line item to an open bill.
- Add multiple line items and verify the sum.
- Reject an item with an unsupported currency.
- Reject a currency mismatch for a single-currency bill.
- Reject an item for a nonexistent bill.
- Verify idempotent retries do not duplicate line items.

**Bill closure**
- Close a bill with multiple line items.
- Verify the returned total equals the sum of persisted line items.
- Verify the response includes all charged line items.
- Verify an empty bill can be closed, if allowed by the business rules.
- Verify repeated close requests do not create duplicate charges.

**State integrity and concurrency**
- Reject line-item insertion after closure.
- Race an add-item request against a close request.
- Verify that every accepted item is included in the final total.
- Verify that no item can be inserted after the bill has been finalized.

**Temporal**
- Verify workflow creation when a bill is created.
- Verify a workflow remains active during the billing period.
- Verify period-end finalization.
- Verify manual close and period-end timer races are safe.
- Verify activity retries and worker restarts do not duplicate finalization.

## Important Design Decisions

The implementation should document and justify the following decisions:

1. **Single-currency or multi-currency bills:** A single-currency bill is simpler and avoids ambiguous totals. If mixed currencies are supported, totals must remain separate by currency.
2. **Database as source of truth:** Financial state is persisted transactionally; Temporal coordinates long-running execution.
3. **Atomic state transitions:** Adding an item and closing a bill use compatible locking or conditional-update strategies.
4. **Idempotency:** Client retries must not create duplicate bills, line items, or charges.
5. **Period-end behavior:** The workflow uses a durable Temporal timer rather than relying on an application process staying alive.
6. **Finalized bill immutability:** Corrections should be represented through explicit adjustment records or a separate process, not by mutating a closed bill.

### Implementation notes

- **Storage:** SQLite (`modernc.org/sqlite`, pure Go). Timestamps are stored as fixed-width UTC text so they sort correctly; the schema version is tracked in `PRAGMA user_version` and older databases are migrated automatically on open.
- **Overflow:** totals are checked when each item is added, so a bill that cannot be closed is never persisted; closing re-checks as defense in depth.
- **Authorization:** all endpoints, including close, are currently public. In production, close (the "authorized close request") and the other mutating endpoints should require service-to-service authentication, for example an Encore auth handler.

## Possible Improvements

The assignment's core requirements can be extended with:

- Pagination and filtering for bill and line-item retrieval.
- Customer-level billing schedules.
- Explicit adjustment and credit-note support.
- Audit events for every state transition.
- Configurable fee rules and fee calculation strategies.
- Observability through structured logs, metrics, and distributed tracing.
- Authentication and authorization for service-to-service requests.
- Reconciliation jobs to detect inconsistencies between workflow execution and persisted bill state.
- Scale reconciliation: each pass issues one Temporal start call per OPEN bill. At larger volumes, compare against Temporal visibility (open workflows) or only reconcile bills older than a grace period.
- Use `StartWorkflowOptions.StartDelay` to start workflows at `period_start` for bills created ahead of their period.
- A transactional outbox pattern if reliable event publication is required.

## License

This project is created as a take-home coding challenge for Pave Bank. Add a license here if the repository requires one.
