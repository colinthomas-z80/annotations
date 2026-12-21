# Throughput HEFT baseline

The Montage, 1000 Genomes, and PyCBC evaluation drivers accept
`--tpheft-profile`. The default invocation still selects BFS. Use the same
workflow arguments, input data, and task resource requests for both runs.

The planner follows §4.1 and Algorithm 1 of Zhao, Hu, and Krishnamachari,
*Design and experimental evaluation of algorithms for optimizing the throughput
of dispersed computing* (JPDC 196, 104999, DOI `10.1016/j.jpdc.2024.104999`).
It ranks tasks by average compute cost plus the longest weighted path to an
exit. For each candidate worker it then scores the largest accumulated load
on that worker and the links used to bring in the task's inputs. It assigns
the task to the worker with the lowest score. As in the paper, each modeled
worker executes one task at a time. TaskVine enforces this limit while retaining
the workflow's file dependencies and task resource requests.

## Prepare and run

1. From the workflow directory, run the driver with `--tpheft-list-tasks` and
   the same workflow arguments you plan to benchmark. The output maps each
   task ID (its first output's remote name) to the parent IDs and the exact
   output files each parent supplies. Prepare the execution and network
   profiles using separate measurements on the intended worker pool.
2. Run the driver with `--tpheft-profile /path/to/profile.json` and the same
   workflow arguments. For Montage the driver is `bfs_vine_montage.py`.
   For 1000 Genomes and PyCBC the drivers are `bfs_vine_genomes.py` and
   `bfs_vine_ligo.py`, respectively.
3. Connect one TaskVine worker for each profile worker ID. For `w1`, add
   `--feature tpheft-w1` to that worker's usual `vine_worker` command. Each
   worker must have the resources needed by its assigned tasks. Placements
   are fixed for the run, so replacements must advertise the same feature.

## Profile format

This example shows a two-task pipeline. Use the measured costs for the
actual workflow and worker pool when benchmarking.

```json
{
  "workers": ["w1", "w2"],
  "execution_seconds": {
    "intermediate.dat": {"w1": 3.0, "w2": 4.0},
    "result.dat": {"w1": 5.0, "w2": 4.0}
  },
  "file_bytes": {
    "intermediate.dat": {"intermediate.dat": 1000000}
  },
  "links": [
    {"workers": ["w1", "w2"], "seconds_coefficients": [0, 0.0000001, 0.001]}
  ]
}
```

Supply a positive runtime in seconds for every eligible task/worker pair.
Omit a worker from a task's row only if it cannot run that task. For every
DAG edge, supply the byte count of each exchanged output under its producing
task ID. External inputs have no producer in this DAG. Describe each
unordered worker pair with one link model `[a, b, c]`, where transferring a
file of `s` bytes takes `a*s*s + b*s + c` seconds. Same-worker transfers
have zero cost in the model. TPHEFT applies these costs to the supplied DAG
before execution for the static workflows. Its throughput objective describes
repeated instances of that DAG, while each benchmark driver submits one
finite workflow.

## PyCBC with tasks revealed at runtime

Use the same PyCBC workflow arguments as for BFS. `--tpheft-list-tasks`
exports the matched-filter and coincidence tasks known at startup. Profile
these tasks using `execution_seconds` and `file_bytes` as above. Add the
following `dynamic_stages` object to the profile using estimates from a
separate profiling run. The numbers here are illustrative.

```json
{
  "dynamic_stages": {
    "inference": {
      "execution_seconds": {"w1": 40.0, "w2": 36.0},
      "output_bytes": 12000000
    },
    "collection": {
      "execution_seconds": {"w1": 1.0, "w2": 1.2}
    }
  }
}
```

The PyCBC mode first plans the known DAG. After a coincidence task completes,
the driver creates that batch of inference tasks and its collection task.
The planner ranks the new tasks, applies the same placement rule using
the loads accumulated from previous assignments, and preserves earlier
placements. It uses the observed CSV size for transfers from the coincidence
task and the profiled output size per inference task. A coincidence result
that yields no inference tasks adds no batch. Report this mode as an
incremental TPHEFT adaptation because the paper's algorithm ranks the
complete DAG before execution.
