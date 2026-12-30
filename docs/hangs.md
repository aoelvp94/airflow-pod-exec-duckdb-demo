# A hung exec connection blocks the task until it times out

**`just hang`** ([`bench/hang.py`](../bench/hang.py)) sends the exec through a local TCP proxy. Mid-run, the proxy
stops moving bytes in both directions but keeps both sockets open, the way a silent network partition does.
On CI:

| dbt in the pod | `execute()` on its own | `on_kill()` while hung | retry once the network is back |
|---|---|---|---|
| finished 66 s after the freeze | still blocked after 150 s | returned in ~1 s | succeeded |

dbt finishes but its exit code never reaches Airflow, so the task can't tell whether the run worked. The operator's
read loop has no idle timeout and sends no pings, so the task waits for as long as the connection looks open (with
Linux's TCP keepalive defaults, that's hours). Set `execution_timeout` on exec tasks. Airflow then calls `on_kill()`,
which unblocks the task right away. The error the task fails with is a `TypeError` from the closed client rather
than a clear message.
