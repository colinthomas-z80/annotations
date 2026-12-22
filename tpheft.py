"""Throughput HEFT (Zhao, Hu, and Krishnamachari, §4.1) and batch extension."""

import json
import math
import re
from collections import defaultdict
from graphlib import TopologicalSorter
from pathlib import Path


def _cost(value, name, *, positive=False):
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value < 0 or (positive and value == 0)):
        bound = "positive" if positive else "nonnegative"
        raise ValueError(f"{name} must be finite and {bound}")
    return value


def schedule(workers, execution, dependencies, transfer):
    """Return task-to-worker assignments in decreasing upward-rank order.

    Execution maps each task to its estimated seconds on eligible workers.
    Dependencies maps each task to its parents. Transfer(parent, task, a, b)
    returns the estimated seconds to send their files over link a--b.
    """
    assignments, _ = _Planner(workers).extend(execution, dependencies, transfer)
    return assignments


class _Planner:
    def __init__(self, workers):
        self.workers = tuple(workers)
        if not self.workers or len(self.workers) != len(set(self.workers)):
            raise ValueError("TPHEFT requires a nonempty list of unique workers")
        self.links = [(a, b) for i, a in enumerate(self.workers) for b in self.workers[i + 1:]]
        self.placement = {}
        self.node_loads = dict.fromkeys(self.workers, 0.0)
        self.link_loads = defaultdict(float)

    def validate_runtimes(self, task, costs):
        if not costs or not set(costs) <= self.node_loads.keys():
            raise ValueError(f"{task}: provide runtimes for one or more known workers")
        for worker, cost in costs.items():
            _cost(cost, f"runtime of {task} on {worker}", positive=True)

    def extend(self, execution, dependencies, transfer):
        if execution.keys() != dependencies.keys():
            raise ValueError("Execution profile must cover exactly the tasks in the DAG")
        if self.placement.keys() & execution.keys():
            raise ValueError("TPHEFT task IDs must be unique across batches")

        children = {task: [] for task in execution}
        new_parents = {task: [] for task in execution}
        communication = {}
        for task, parents in dependencies.items():
            self.validate_runtimes(task, execution[task])
            for parent in parents:
                if parent in children:
                    children[parent].append(task)
                    new_parents[task].append(parent)
                elif parent not in self.placement:
                    raise ValueError(f"{task}: unknown parent {parent}")
                communication[parent, task] = {
                    frozenset((a, b)): _cost(transfer(parent, task, a, b), f"transfer {parent} -> {task}")
                    for a, b in self.links
                }

        topological = list(TopologicalSorter(new_parents).static_order())
        ranks = {}
        for task in reversed(topological):
            tails = [ranks[child] + sum(communication[task, child].values()) / (len(self.links) or 1)
                     for child in children[task]]
            ranks[task] = sum(execution[task].values()) / len(execution[task]) + max(tails, default=0)

        assignments = {}
        for task in sorted(topological, key=ranks.__getitem__, reverse=True):
            best = None
            for worker in self.workers:
                if worker not in execution[task]:
                    continue
                node_load = self.node_loads[worker] + execution[task][worker]
                additions = defaultdict(float)
                for parent in dependencies[task]:
                    source = self.placement[parent]
                    if source != worker:
                        link = frozenset((source, worker))
                        additions[link] += communication[parent, task][link]

                affected_link_load = max(
                    (self.link_loads[link] + cost for link, cost in additions.items()), default=0
                )
                score = max(node_load, affected_link_load)
                if best is None or score < best[0]:
                    best = score, worker, node_load, additions

            _, worker, node_load, additions = best
            assignments[task] = self.placement[task] = worker
            self.node_loads[worker] = node_load
            for link, cost in additions.items():
                self.link_loads[link] += cost
        return assignments, ranks


class TaskVineBaseline:
    """Collect TaskVine tasks and enforce their planned worker assignments."""

    def __init__(self):
        self.tasks = {}
        self.producers = {}
        self.planner = None

    @staticmethod
    def add_arguments(parser):
        group = parser.add_mutually_exclusive_group()
        group.add_argument("--tpheft-profile", type=Path, help="Run TPHEFT with this JSON cost profile")
        group.add_argument("--tpheft-list-tasks", action="store_true", help="List task IDs and DAG dependencies for profiling")

    def submit(self, task, stage=None):
        if not task._tracked_outputs:
            raise ValueError("TPHEFT needs a named output to identify each task in the profile")
        task_id = task._tracked_outputs[0][1]
        if task_id in self.tasks or (self.planner and task_id in self.planner.placement):
            raise ValueError(f"Duplicate TPHEFT task ID: {task_id}")
        for file, name, _ in task._tracked_outputs:
            if file in self.producers:
                raise ValueError(f"Multiple producers for {name}")
        self.producers.update((file, (task_id, name, stage)) for file, name, _ in task._tracked_outputs)
        self.tasks[task_id] = (task, stage)

    def _edges(self):
        edges = {}
        for task_id, (task, _) in self.tasks.items():
            parents = defaultdict(list)
            for file in dict.fromkeys(file for file, _ in task._tracked_inputs):
                if file in self.producers:
                    parent, _, _ = self.producers[file]
                    parents[parent].append(file)
            edges[task_id] = dict(parents)
        return edges

    def run(self, manager, args, *, dynamic_stages=()):
        if args.tpheft_list_tasks:
            print(json.dumps({
                task: {parent: [self.producers[file][1] for file in files]
                       for parent, files in parents.items()}
                for task, parents in self._edges().items()
            }, indent=2))
            return

        profile = json.loads(args.tpheft_profile.read_text())
        workers = profile["workers"]
        if any(not isinstance(worker, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", worker)
               for worker in workers):
            raise ValueError("Use letters, digits, hyphens, and underscores in worker IDs")
        self.planner = _Planner(workers)
        pairs = {frozenset(pair) for pair in self.planner.links}
        self.models = {}
        for link in profile["links"]:
            pair = frozenset(link["workers"])
            if len(link["workers"]) != 2 or pair not in pairs or pair in self.models:
                raise ValueError(f"Invalid or duplicate TPHEFT link: {link['workers']}")
            self.models[pair] = link["seconds_coefficients"]
        if self.models.keys() != pairs:
            raise ValueError("Provide one network model for each pair of workers")

        self.sizes = profile["file_bytes"]
        self.stages = profile.get("dynamic_stages", {})
        for stage in dynamic_stages:
            if stage not in self.stages:
                raise ValueError(f"TPHEFT profile needs dynamic_stages.{stage}")
            self.planner.validate_runtimes(stage, self.stages[stage]["execution_seconds"])
            if "output_bytes" in self.stages[stage]:
                _cost(self.stages[stage]["output_bytes"], f"estimated output size of {stage}")

        manager.tune("wait-for-workers", len(workers))
        from ndcctools.taskvine import cvine

        for worker in workers:
            # The branch's Python wrapper references _work_queue. The manager
            # pointer for this binding is _taskvine.
            cvine.vine_set_category_max_concurrent(manager._taskvine, f"tpheft-{worker}", 1)
        self._dispatch(manager, profile["execution_seconds"], {})

    def dispatch_new_tasks(self, manager, measured_sizes):
        execution = {task: self.stages[stage]["execution_seconds"]
                     for task, (_, stage) in self.tasks.items()}
        self._dispatch(manager, execution, measured_sizes)

    def _dispatch(self, manager, execution, measured_sizes):
        edges = self._edges()
        edge_sizes = {}
        for task, parents in edges.items():
            for parent, files in parents.items():
                sizes = []
                for file in files:
                    producer, name, stage = self.producers[file]
                    if file in measured_sizes:
                        size = measured_sizes[file]
                    elif stage is not None:
                        size = self.stages[stage]["output_bytes"]
                    else:
                        size = self.sizes[producer][name]
                    sizes.append(_cost(size, f"size of {producer}/{name}"))
                edge_sizes[parent, task] = sizes

        def transfer(parent, task, a, b):
            quadratic, linear, constant = self.models[frozenset((a, b))]
            return sum(
                _cost((quadratic * size + linear) * size + constant,
                      f"transfer of {parent} -> {task} on {a}--{b}")
                for size in edge_sizes[parent, task]
            )

        placement, ranks = self.planner.extend(execution, edges, transfer)
        for task_id, worker in placement.items():
            task, _ = self.tasks[task_id]
            feature = f"tpheft-{worker}"
            task.add_feature(feature)
            task.set_category(feature)
            task.set_tag(task_id)
            task.set_priority(ranks[task_id])
            manager.submit(task)
        self.tasks.clear()
