# TASK Flow v1.0

**SOXTA GROUPS · Research & Development · Local software prototype**

TASK Flow is a small, deterministic workflow engine for learning how a business request can move from intake to a team queue, with explicit manual approval when required. It uses only Python's standard library and SQLite. No account, network connection, or paid service is needed.

```text
JSON event ──> first matching rule ──> SQLite state + audit
                   │                        │
                   ├─ route ──────────────> ROUTED
                   ├─ reject ─────────────> REJECTED
                   └─ approval ──────────> PENDING_APPROVAL
                                              │
                                   local approve / reject
                                              │
                                        ROUTED / REJECTED
```

## Quick start

Requires Python 3.10+; run these commands in a terminal in the repository directory. Use a new database if repeating the whole demo from the beginning.

```bash
python taskflow.py validate rules.json
python taskflow.py --db demo.db submit rules.json purchase.json
python taskflow.py --db demo.db decide demo-001 approve --actor demo-reviewer
python taskflow.py --db demo.db audit demo-001
python taskflow.py --db demo.db submit rules.json support.json
python taskflow.py --db demo.db show demo-002
```

On systems with Python installed as `python3`, substitute that command. The purchase demo uses fictional data and reaches `PENDING_APPROVAL`; approving it records `ROUTED` to the finance queue. The support demo routes directly to priority support. Repeating the exact same event returns the stored result with `"duplicate": true` and does not add an audit entry. Reusing an ID with modified fields is rejected. A decision is valid only while pending.

## Rules and events

A configuration has an ordered `rules` array and one `default` action. Rules require unique IDs, a nonempty `all` list of conditions, and an action. The first matching rule wins; the default applies if none match. The supported actions are `route`, `approval` (both require a queue identifier), and `reject` (no queue).

Example condition and action:

```json
{
  "id": "large-order",
  "all": [{"field":"amount","op":"ge","value":5000}],
  "action": {"type":"approval","queue":"finance"}
}
```

Condition operators:
- `eq`, `ne` compare scalars; numeric integers and floats compare numerically, but booleans are distinct. A missing field never matches either operator.
- `lt`, `le`, `gt`, `ge` compare only numbers.
- `exists` checks the field's presence, even if its value is null, and takes no value.

An event contains a unique `id` and a flat `fields` object, e.g. `{"id":"example-42","fields":{"amount":5000}}`. Scalar values only, no executable expressions. Unknown properties, duplicate JSON keys, malformed identifiers, and non-finite numbers are rejected. Input files are bounded to 1 MiB. The store serializes state transitions in SQLite transactions and uses a primary-key constraint to prevent duplicate records.

## Commands

| Command | Effect |
|---|---|
| validate CONFIG | Validate a local rules file |
| submit CONFIG EVENT | Record the first matched route or a duplicate result |
| show ID | Inspect current state |
| audit ID | Display ordered transition records |
| decide ID approve/reject --actor LABEL | Record a manual decision on a pending event |

Pass `--db PATH` before the command to select a database; the default is `taskflow.db`. Commands emit JSON on stdout; invalid input or transitions exit 2 with an error on stderr.

## Verification

```bash
python -m unittest discover -v
```

The test suite exercises validation, numeric and boolean comparisons, rule precedence, missing fields, duplicate submissions, conflicting IDs, pending decisions and persistence on reopening SQLite. CLI integration tests run the actual Python entry point in separate processes.

## Scope and limitations

This is a local R&D prototype, not a production automation service. Queue assignment is a recorded state, not an actual worker or dispatch system. Actor labels are supplied by the local operator, not authenticated user accounts. The audit table records decisions but is not tamper-proof. It does not send mail, call webhooks, access customer databases, execute user-defined code, or contact any external service. Do not enter real confidential customer data: event payloads are stored in plaintext SQLite. A production system would need authenticated reviewers, permission enforcement, retention policies, a secure runtime, and reliable dispatch.

Developed for the SOXTA GROUPS project portfolio.

Implementation: AI-assisted R&D prototype, December 2026.
