"""Mini workflow runner: runs a JSON workflow of dependent steps (a DAG).

Usage: python runner.py <workflow.json>
"""
import asyncio
import json
import sys
import time

MAX_ATTEMPTS = 3


class WorkflowError(Exception):
    """The workflow file is invalid (unknown dependency or a cycle)."""


# ---------- 1. Load and validate ----------

def load(path):
    with open(path) as f:
        nodes = json.load(f)["nodes"]
    validate(nodes)
    return nodes


def validate(nodes):
    for name, spec in nodes.items():
        for dep in spec.get("deps", []):
            if dep not in nodes:
                raise WorkflowError(f"{name!r} depends on unknown node {dep!r}")
    cycle = find_cycle(nodes)
    if cycle:
        # find_cycle walks "depends on" links; reverse so arrows read in run order.
        raise WorkflowError("cycle: " + " -> ".join(reversed(cycle)))


def find_cycle(nodes):
    """Depth-first search. Returns the nodes in a cycle, e.g. [a, b, a], or None.

    'visiting' = on the current DFS path. Reaching one of those again means a loop.
    'done'     = fully explored and known to be cycle-free.
    """
    visiting, done, path = set(), set(), []

    def visit(name):
        visiting.add(name)
        path.append(name)
        for dep in nodes[name].get("deps", []):
            if dep in visiting:  # back to a node on our path: cycle
                return path[path.index(dep):] + [dep]
            if dep not in done:
                cycle = visit(dep)
                if cycle:
                    return cycle
        visiting.remove(name)
        path.pop()
        done.add(name)
        return None

    for name in nodes:
        if name not in done:
            cycle = visit(name)
            if cycle:
                return cycle
    return None


# ---------- 2. Scheduler and 3. Workers ----------

class Runner:
    def __init__(self, nodes, log=print):
        self.nodes = nodes
        self.log = log
        self.status = {}   # node -> latest status
        self.events = []   # (elapsed_ms, node, status), handy for tests
        self.start = time.monotonic()

    def set_status(self, name, status, note=""):
        elapsed = (time.monotonic() - self.start) * 1000
        self.status[name] = status
        self.events.append((elapsed, name, status))
        self.log(f"[{elapsed:6.0f}ms] {name:<10} {status}{note}")

    async def run(self):
        """Event-driven: a node starts the moment its last dep succeeds."""
        self.start = time.monotonic()
        # Deps each node is still waiting on. Removed from this dict once started or skipped.
        waiting = {name: set(spec.get("deps", [])) for name, spec in self.nodes.items()}
        dependants = {name: [] for name in self.nodes}
        for name, deps in waiting.items():
            for dep in deps:
                dependants[dep].append(name)

        running = {}  # asyncio task -> node name

        def start_ready_nodes():
            for name in [n for n, deps in waiting.items() if not deps]:
                del waiting[name]
                self.set_status(name, "queued")
                running[asyncio.create_task(self.execute(name))] = name

        start_ready_nodes()
        while running:
            finished, _ = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
            for task in finished:
                name = running.pop(task)
                if task.result():  # success: tick this dep off for each dependant
                    for child in dependants[name]:
                        if child in waiting:
                            waiting[child].discard(name)
                else:              # error: everything downstream can never run
                    self.skip_downstream(name, waiting, dependants)
            start_ready_nodes()
        return self.status

    def skip_downstream(self, name, waiting, dependants, failed=None):
        failed = failed or name  # the node that actually errored
        for child in dependants[name]:
            if child in waiting:
                del waiting[child]
                self.set_status(child, "skipped", f" (upstream {failed} failed)")
                self.skip_downstream(child, waiting, dependants, failed)

    async def execute(self, name):
        """Run one node with retries. Returns True on success, False on error."""
        spec = self.nodes[name]
        fail_times = spec.get("failTimes", 0)
        for attempt in range(1, MAX_ATTEMPTS + 1):
            self.set_status(name, "running", f" (attempt {attempt}/{MAX_ATTEMPTS})" if attempt > 1 else "")
            await asyncio.sleep(spec.get("ms", 0) / 1000)  # simulated work
            if attempt > fail_times:
                self.set_status(name, "success")
                return True
            retrying = attempt < MAX_ATTEMPTS
            self.set_status(name, "error", f" (attempt {attempt}/{MAX_ATTEMPTS}), retrying" if retrying else "")
        return False


# ---------- CLI ----------

def main(argv):
    if len(argv) != 1:
        print("usage: python runner.py <workflow.json>", file=sys.stderr)
        return 2
    try:
        nodes = load(argv[0])
    except (OSError, json.JSONDecodeError, KeyError, WorkflowError) as e:
        print(f"invalid workflow: {e}", file=sys.stderr)
        return 2
    status = asyncio.run(Runner(nodes).run())
    ok = all(s == "success" for s in status.values())
    print("done: all nodes succeeded" if ok else "done: some nodes failed or were skipped")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
