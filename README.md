# workflow-runner
A tiny Python workflow engine. It reads steps and their dependencies from JSON, runs each step once its deps succeed (independent steps in parallel), retries failures up to 3 times, skips everything downstream of a failure, logs every state change, and rejects cycles before running.

![Architecture](docs/architecture.svg)

**Run** (Python 3, standard library only): `python3 runner.py examples/workflow.json`. Also try `examples/cycle.json` and `examples/failing.json`. Exit code: 0 all succeeded, 1 a node failed, 2 invalid workflow.
**Test:** `python3 -m venv .venv && .venv/bin/pip install pytest && .venv/bin/pytest`
**Assumptions:** a failed attempt still takes its full `ms`, retries are immediate, and "queued" means all deps have succeeded.

**Across many machines:** keep one scheduler but move state from memory into a database, push ready nodes onto a shared queue (e.g. Redis or SQS) that many worker machines pull from, have workers send heartbeats so a crashed worker's node is retried elsewhere, and make nodes idempotent since a retry may run one twice.
