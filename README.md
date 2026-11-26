# workflow-runner

A tiny command-line workflow engine in Python. It reads a list of steps from a JSON file, where some steps must wait for others.
It runs each step as soon as its dependencies succeed, runs independent steps in parallel, retries failures up to 3 times, and logs every state change.
Workflows with a dependency loop (cycle) are rejected before anything runs.

![Architecture](docs/architecture.svg)
