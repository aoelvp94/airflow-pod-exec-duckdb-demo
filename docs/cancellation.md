# Cancelling an exec leaves dbt running in the pod

**`just cancel`** ([`bench/cancel.py`](../bench/cancel.py)) starts a slow `dbt show` through
`KubernetesPodExecOperator` and cuts it after 10 s in two ways: `operator.on_kill()`, which Airflow calls on a
timeout or when the task is marked failed, and a SIGKILL of the client process, which stands in for a dead worker or
a dropped connection. Then it retries a `dbt run` straight away, and again after the first dbt exits.

| cut by | dbt kept running in the pod | immediate retry | retry once the first dbt exited |
|---|---|---|---|
| `operator.on_kill()` | yes | failed: `Could not set lock on file "/data/warehouse.duckdb": Conflicting lock is held in … (PID …)` | succeeded |
| SIGKILL of the client | yes | failed, same error | succeeded |

`on_kill()` only closes the exec connection. The Kubernetes exec API can't send a signal to the remote process, so
the command keeps running until it finishes. With DuckDB, the orphaned process keeps the write lock, so the
retry fails. With a warehouse that has no lock, the retry would run alongside the first attempt. Cosmos'
`KUBERNETES_EXEC` operators inherit this `on_kill`. Pod-per-task modes don't have the problem, because deleting the
pod kills the process. Setting `retry_delay` longer than your longest run avoids the lock error, but it doesn't stop
the orphan. The PR's docs already warn about this ("does not guarantee the remote dbt process stops").
