# airflow-pod-exec-duckdb-demo

[![e2e on kind](https://github.com/aoelvp94/airflow-pod-exec-duckdb-demo/actions/workflows/e2e.yml/badge.svg)](https://github.com/aoelvp94/airflow-pod-exec-duckdb-demo/actions/workflows/e2e.yml)

Run dbt and ad-hoc SQL inside **one long-lived DuckDB pod** from Airflow, using
`KubernetesPodExecOperator` (cncf.kubernetes provider ≥ 10.22) instead of starting a new pod per task.
Everything runs locally on [kind](https://kind.sigs.k8s.io/), which stands in for AKS / EKS / GKE.

```
 Airflow (local, uv)                         kind cluster
 ───────────────────                         ───────────────────────────────────────────
 duckdb_dbt_exec DAG                          ns: duckdb
   dbt_seed ───────── exec ───────────┐       ┌──────────────────────────────────────┐
   dbt_build ──────── exec ───────────┼──────▶│ duckdb-dbt-0  (StatefulSet, 1 replica)│
   query_customer_revenue ─ exec ─────┘       │   dbt-duckdb + parsed dbt project    │
   report (local, reads XCom)                 │   /data/warehouse.duckdb  ◀── PVC    │
                                              └──────────────────────────────────────┘
 identity: ServiceAccount `airflow-exec` (get pods, pods/exec in `duckdb` only)
```

### Headline

On CI (single-node kind, image cached): a new pod adds **~5.1 s** to every task — noop is 0.07 s via exec vs 5.1 s via KPO; `dbt build` is 3.1 s vs 7.1 s. Same demo on a laptop: Cosmos `KUBERNETES_EXEC` is **~2.2×** faster than a pod per node (25.3 s vs 56.9 s). At 200 models, one `dbt build` exec finishes in 6.2 s; exec-per-node takes 638.4 s.

![A new pod adds 5.1 s to every task](docs/img/per_task.png)

## Quick start

Needs Docker, kind, kubectl, uv and just.

```bash
just up        # kind cluster, image, pod, least-privilege kubeconfig, Airflow DB
just run       # airflow dags test duckdb_dbt_exec
```

Change a model, then `just reload` (rebuilds the image and restarts the pod; the PVC keeps the warehouse).
More commands (bench, compare, scale, cancel, …) are [below](#more-commands).

## Why a "forever pod"?

| | Pod per task (KPO / Cosmos KUBERNETES) | Exec into a long-lived pod (this repo) |
|---|---|---|
| Start-up per task | schedule + image pull + Python/dbt import + parse: ~10–60 s | ~1 s: process start in a warm container |
| DuckDB file | must be fetched/attached every time (object storage, RWX volume) | stays on the pod's PVC |
| Isolation | full: each task gets its own CPU/memory, crashes are contained | shared: a runaway query affects every task |
| Concurrency | scales out | **one writer at a time** (DuckDB is single-writer) → `duckdb_writer` pool, 1 slot |
| Sizing | per task | fixed by the pod's requests/limits |
| Failure mode | task pod fails, retries in a fresh pod | pod restart kills in-flight execs; tasks retry when it's back |
| Deploying dbt changes | new image tag per run | roll the StatefulSet (`just reload`) |

It's a good fit when you have many small, fast dbt/SQL steps against one embedded DuckDB file, and
pod start-up costs more than the work itself. It's a poor fit when tasks need isolation, run in parallel
with heavy writes, or need very different resource sizes. In those cases use KPO, or put DuckDB behind
something with a server (MotherDuck, or a DuckLake / Iceberg catalog that many readers can share).

Note: DuckDB is embedded, not a server. The pod doesn't serve queries. Each exec starts a short-lived
`dbt` or `python` process that opens the file. Read-only queries can run alongside each other, but a
writer needs the file to itself, which is why writers share a one-slot pool.

## Cosmos: per-node tasks, with or without a pod per task

[astronomer-cosmos#3027](https://github.com/astronomer/astronomer-cosmos/pull/3027) (open, unreleased) adds
`ExecutionMode.KUBERNETES_EXEC`: Cosmos keeps one Airflow task per dbt node, but runs each one with
`KubernetesPodExecOperator` in an existing pod instead of starting a new one. That's this repo's pattern, packaged
in Cosmos. [`include/demo_ops/cosmos_dags.py`](include/demo_ops/cosmos_dags.py) (one file per DAG in `dags/cosmos_dbt_*.py`) renders the same dbt project both ways from the
manifest baked into the image. `pyproject.toml` pins the PR's head commit until it ships in a release.

`just compare 3`, laptop with the lid open, same pod/image/pool for all three, tasks one after another:

| DAG | how | tasks | wall p50 |
|---|---|---:|---:|
| `duckdb_dbt_exec` | hand-made: seed + **one** `dbt build` exec (+ query, report) | 4 | **6.8 s** |
| `cosmos_dbt_kubernetes_exec` | Cosmos `KUBERNETES_EXEC`: exec per dbt node | 8 | **25.3 s** |
| `cosmos_dbt_kubernetes` | Cosmos `KUBERNETES`: new pod per dbt node | 8 | **56.9 s** |

- **Exec per node is about 2.2× faster than a new pod per node** (~2.3 s vs ~5–8 s per task). The whole difference
  is pod start-up, which grows in the cloud (image pulls, new nodes).
- **Per-node granularity still costs time.** Each Cosmos task starts a new `dbt` process that loads the
  project again (~2 s here). The PR's docs say so too: exec "removes Pod startup overhead, not dbt process
  startup or project parsing". One `dbt build` exec is the fastest, but you lose per-model tasks, retries and
  lineage in Airflow.
- **Pick by what you need in Airflow.** Per-model visibility and retries → Cosmos `KUBERNETES_EXEC` with a
  one-slot pool. Lowest latency → a few coarse exec tasks selected by tag. A new pod per node only pays off when
  tasks need isolation or their own resources.
- **For `KUBERNETES` mode on DuckDB**, the pods must mount the same volume, or each model is built into a
  throwaway file. That only works here because kind has a single node (ReadWriteOnce is per node). On a real
  cluster you'd need ReadWriteMany storage or a database with a server.

### How it grows with project size

`just scale` ([`bench/scale_stubs.py`](bench/scale_stubs.py), one DAG file per size and mode) runs synthetic projects of 10, 50 and 200 models
([`scale/gen.py`](scale/gen.py): layers 10 wide, each model a 10k-row table, so the time is dbt and Airflow, not
DuckDB). Each project runs four ways through a real scheduler. These numbers come from the manual CI workflow
*scale on kind*, one run per point:

![Whole run by number of models](docs/img/scale.png)

| whole run | 10 models | 50 models | 200 models | per model |
|---|---:|---:|---:|---:|
| one `dbt build` exec | 5.2 s | 3.5 s | 6.2 s | ~0 s |
| Cosmos `WATCHER_KUBERNETES` | 18.8 s | 26.4 s | 72.6 s | 0.3 s |
| Cosmos `KUBERNETES_EXEC` | 29.5 s | 150.7 s | 638.4 s | 3.2 s |
| Cosmos `KUBERNETES` | 59.3 s | 299.9 s | not run (~20 min extrapolated) | 6.0 s |

| inside the pod (median of 3) | 10 models | 50 models | 200 models |
|---|---:|---:|---:|
| `dbt --version` | 1.41 s | 1.37 s | 1.39 s |
| `dbt parse` (partial, pre-parsed) | 1.78 s | 1.84 s | 1.87 s |
| `dbt parse --no-partial-parse` (full) | 2.57 s | 2.62 s | 3.00 s |

- **Exec per node grows linearly, about 3.2 s per model.** The one-slot pool runs the nodes one at a time,
  and each one starts a dbt process (the breakdown below). At 200 models that's 8.8× the watcher and 100× a
  single build.
- **The watcher grows slowly** (0.3 s per model). dbt starts once and runs with threads, so most of the
  growth comes from following the per-node sensors.
- **Parsing isn't what grows here.** A full parse of 200 models took 3.0 s, against 2.6 s for 10. These
  models are plain SQL with no YAML, macros or packages, though, and a real project of the same size parses
  slower. The point is that what grows is the dbt *process* started once per node, not the parse.
- **The pool is a DuckDB constraint.** With a warehouse that takes many writers, exec per node could run up to a
  layer's width (10 here) at once, which would cut its time a lot. That hasn't been measured.
- One run per point, so small differences are noise (the 50-model build was faster than the 10-model one).
- **One DAG per file matters.** Airflow re-parses a task's DAG file before running the task. A first version of
  this benchmark kept all twelve scale DAGs in one file, and every per-node task paid ~1.5 s for it: exec per node
  took 1,010 s at 200 models and the watcher 139 s. Runner speed also varies between CI runs (±30% on the same
  code), so only compare numbers from the same run.

#### Where an exec-per-node task spends its time

`just profile-exec 50` ([`bench/profile_exec.py`](bench/profile_exec.py), manual workflow *profile exec on kind*)
runs the 50-model project through `KUBERNETES_EXEC` with dbt wrapped by a script that logs when dbt starts and exits.
Then it splits every task's log into segments. Median of 50 tasks on CI:

| segment | s |
|---|---:|
| Airflow re-parses the DAG file | 0.34 |
| operator setup, read the pod | 0.03 |
| exec connection + process spawn | 0.03 |
| **dbt CLI start-up (imports)** | **1.36** |
| **adapter + load the partial parse** | **0.58** |
| connection + run setup | 0.10 |
| the model itself | 0.10 |
| **dbt exit (writes artifacts)** | **0.31** |
| **whole task** | **2.86** |
| gap before the next task | 0.38 |

86% of each task is a dbt process starting up and shutting down. The exec and the pod add 0.06 s, so the pod's
configuration isn't what makes this mode slower, and neither is exec. To get near the watcher, exec mode would have to
stop starting one dbt process per node: one `dbt build` per run with per-node tasks that follow it, the way the
watcher does, but run through exec in the existing pod.

#### Prototype: the watcher over exec

[`include/demo_ops/watcher_exec.py`](include/demo_ops/watcher_exec.py) does exactly that, as a prototype. It keeps
Cosmos's `WATCHER_KUBERNETES` and swaps only its producer. The new producer runs the same
`dbt build --log-format json` through `KubernetesPodExecOperator` in the existing pod and feeds every stdout line to
Cosmos's own watcher parser, which pushes each node's status to XCom. The per-node sensors are Cosmos's, unchanged.
DAG `cosmos_dbt_watcher_exec`; mode `watcher_exec` in `just scale`.

Checked end to end. Every node's status reached XCom, and the sensors read it from there without starting any pod
or falling back to running the node themselves.

Both watchers interleaved, 3 runs each, 50-model project, on a laptop with other workloads using most of the CPU.
The two modes compare fairly with each other here, but the absolute numbers aren't meaningful:

| 50 models, median of 3 | whole run | producer (`dbt build`) | producer, min–max | sensors after the producer |
|---|---:|---:|---:|---:|
| Cosmos `WATCHER_KUBERNETES` | 114.1 s | 37.0 s | 23.7–103.0 s | 77.0 s |
| watcher over exec (prototype) | 111.0 s | 24.9 s | 23.9–25.5 s | 85.5 s |

- **Whole run: a tie.** The difference is within the noise.
- **The exec producer is faster and steady.** It skips creating a pod, the part that swung from seconds to over a
  minute here. Image pulls and new nodes make that part bigger in a real cluster; that isn't measured.
- **Both are dominated by the sensor cascade.** A layer of sensors starts only after the previous one finishes, and
  each sensor spends ~10 s starting as a task, against ~24 s for the whole `dbt build`. To get close to a single
  `dbt build`, the sensors would have to get cheaper, whichever way the producer runs.
- Known gaps: a sensor's retry fallback would still start a pod, cancelling the producer leaves dbt running in the
  pod (as with any exec), and the failure path (a model that fails) hasn't been tested.

## Measuring it

Three tools, from measured to estimated:

1. **`just bench N`** runs the DAG [`bench_exec_vs_kpo`](dags/bench_exec_vs_kpo.py): the same work N times as
   exec into the forever pod and N times as a `KubernetesPodOperator` pod with the same image and requests.
   Two workloads: `noop` (`python -c pass`, pure overhead) and `dbt` (`dbt build`, 2 seeds + 3 models + 5 tests).
   Tasks run one after another, so each duration is single-task latency, not contention.
   [`bench/report.py`](bench/report.py) reads durations from the Airflow DB.
2. **`just burst K`** ([`bench/burst.py`](bench/burst.py)) creates K pods at once, as a wide fan-out of KPO tasks
   would, and times create → scheduled → container started → finished from one watch stream.
3. **`just estimate …`** ([`bench/estimate.py`](bench/estimate.py)) scales the measured overheads to tasks/day.
   It adds the costs kind can't show (cold image pulls, waiting for a new node) as explicit assumptions and prices
   both options (Fargate list prices by default; override them). It prints which inputs were measured and which assumed.

Reference numbers. Both use single-node kind with the image already on the node, which is the **best case** for
pod-per-task. The CI numbers are the cleaner ones: a GitHub `ubuntu-latest` runner, 5 tasks per group. Local is an
Apple Silicon laptop, 3 tasks per group.

| p50 per task | exec into forever pod | new pod per task (KPO) | difference |
|---|---:|---:|---:|
| noop, CI | 0.07 s | 5.1 s | +5.1 s |
| `dbt build`, CI | 3.1 s | 7.1 s | +4.1 s (2.3×) |
| noop, laptop | 0.1 s | 5.5 s | +5.4 s |
| `dbt build`, laptop | 5.7 s | 11.2 s | +5.5 s (2.0×) |

| burst (pods created at once) | container started p50 / p95 | all finished |
|---|---:|---:|
| 50 pods, CI | 6.2 s / 7.2 s | 11.3 s |
| 30 pods, laptop | 2.5 s / 3.5 s | 5.0 s |
| 100 pods, laptop | 11.9 s / 14.3 s | 18.7 s |

Reading the estimate:

- **Latency is the clear win.** A new pod costs about 5 s even in the best case. In the cloud, add a cold image
  pull now and then, plus ~60 s when the autoscaler has to add a node. On a DAG with 10 sequential tasks, that's
  minutes per run.
- **Cost is not automatically a win.** A forever pod reserves its CPU and memory 24/7. With short tasks, paying
  per pod-second is cheaper until roughly 10k+ tasks/day (run `just estimate` with your numbers).
- **The single writer caps throughput.** One pod can run at most `86400 / task seconds` writing tasks per day.
  Near that limit you need several DuckDB files/pods (shard by domain) or a real multi-writer engine.
- **At scale, the control plane suffers first.** The burst shows start latency growing with the number of pods
  started at once (30 → 100 pods: p50 2.5 s → 12 s on one node). Thousands of short pods also mean API-server
  and etcd churn, events, and pod IPs. A forever pod creates none of that.
- **Under KubernetesExecutor**, every Airflow task already runs in a worker pod, so exec saves the *second*
  pod (worker + KPO pod → worker only), not all pod overhead.

### Edge cases

Measured behaviour that is easy to miss when first trying exec:

- [Cancelling an exec leaves dbt running in the pod](docs/cancellation.md) — `just cancel`
- [A hung exec connection blocks the task until it times out](docs/hangs.md) — `just hang`
- [Parallel runs need a workspace each](docs/parallel-runs.md) — `just parallel`

## More commands

```bash
just query "select * from customer_revenue order by revenue desc"
just test      # AKS-flavoured operator, Azure mocked, kind real
just bench 10  # exec vs pod-per-task latency + at-scale estimate
just compare 3 # same dbt project: hand-made exec vs Cosmos KUBERNETES_EXEC vs Cosmos KUBERNETES
just burst 50  # 50 pods created at once
just cancel    # cut an exec mid-run: does dbt stop in the pod?
just hang      # the exec connection hangs without closing
just parallel  # concurrent dbt builds: shared target/ vs a workspace each
just scale     # synthetic projects of 10/50/200 models, four ways each (CI: manual workflow "scale on kind")
just down
```

CI ([`.github/workflows/e2e.yml`](.github/workflows/e2e.yml)) runs all of the above on a fresh kind cluster. It
takes ~45 min, so it runs only when started by hand (Actions tab, or `gh workflow run e2e.yml`); `bench_n` and
`burst_pods` set the size. The benchmark tables appear in the run's job summary and `bench/results/` is uploaded as
an artifact.

## Layout

```
dags/duckdb_dbt_exec.py          the DAG (exec tasks + XCom)
dags/bench_exec_vs_kpo.py        benchmark DAG: exec vs KubernetesPodOperator, same work
dags/cosmos_dbt_*.py             Cosmos DbtDags, one per file: KUBERNETES_EXEC (PR #3027), KUBERNETES, watcher
bench/                           report, burst, cancel/hang/parallel tests, scale, estimator
.github/workflows/e2e.yml        CI: everything above on kind
include/demo_ops/settings.py     conn id, pod, pool, dbt flags
include/demo_ops/aks_pod_exec.py home-made AksPodExecOperator (Airflow has no AKS flavour)
tests/test_aks_pod_exec.py       runs it against kind with only the Azure SDK calls mocked
image/                           dbt + DuckDB image, dbt project pre-parsed into it
dbt/                             seeds → staging views → customer_revenue mart + tests
k8s/                             namespace, RBAC, StatefulSet + PVC
docs/                            cancellation, hangs, parallel runs; chart images
justfile                         every command above
```

## Mapping to the clouds

- **EKS:** swap the connection for `EksPodExecOperator(cluster_name=..., aws_conn_id=...)`.
- **GKE:** `GKEPodExecOperator(cluster_name=..., location=..., project_id=...)`.
- **AKS:** no upstream operator yet. `AksPodExecOperator` in `include/` gets the cluster's kubeconfig
  through the Azure SDK and swaps in a fresh Entra token. It's tested here with mocks only, so run it
  against a real AKS cluster once before relying on it.

There's no emulator for the cloud control planes. Azurite only emulates Azure Storage (Blob/Queue/Table),
not AKS. LocalStack can emulate EKS on its paid tier. That's why the Kubernetes side here is a real kind
cluster and only the cloud auth calls are mocked.

## License

Licensed under the [Apache License 2.0](LICENSE).
