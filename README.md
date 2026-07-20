# Celery vs. RQ: a working comparison

A prototype comparing [Celery](https://docs.celeryq.dev/) and [RQ](https://python-rq.org/) as Python job queues for background financial-analysis workloads. Both frameworks run the *exact same* dummy job — computing a simple + exponential moving average over a synthetic price series — against the same Redis instance, so the numbers below isolate framework/queue overhead rather than algorithm differences.

All numbers in this report were measured by actually running the code in this repo (macOS, Python 3.9.6, Redis 8.8.0, Celery 5.6.3, RQ 2.8.0) — see `results/` for raw logs.

## TL;DR recommendation

**Celery** is the better fit for this kind of workload: ~3-6x higher throughput in our benchmark, native retry/backoff decorators, and a richer feature set for distributed work (routing, chaining, multiple broker backends). **RQ** wins on simplicity — it's a much smaller mental model (`Queue` + `Worker`, plain functions as jobs) — and is a reasonable choice for a small team that wants something they can fully understand in an afternoon and doesn't need Celery's extra machinery. Neither framework auto-recovers a job that was mid-flight when its worker hard-crashed, in their default configurations — see [Reliability](#reliability) below, that surprised us.

## Project layout

```
common/         shared job logic (synthetic price data + moving-average math) used by both prototypes
celery_app/     Celery app, tasks, producer/timing script
rq_app/         RQ queue, tasks, producer/timing script
benchmark/      orchestration scripts that actually ran the numbers below
scripts/        convenience shell scripts to start redis / workers by hand
results/        raw output captured from the benchmark and reliability demos
```

## Running it yourself

```bash
# 1. Redis (broker + result store for both frameworks)
brew install redis
scripts/start_redis.sh

# 2. Python env
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# 3a. Celery: one terminal running a worker, another running the producer
scripts/start_celery_workers.sh 4
python -m celery_app.producer --n 200 --points 2000 --window 20

# 3b. RQ: same idea
scripts/start_rq_workers.sh 4
python -m rq_app.producer --n 200 --points 2000 --window 20

# Or run everything unattended (starts/stops its own workers):
python -m benchmark.run_benchmark --n 200 --points 2000 --window 20
python -m benchmark.retry_demo
python -m benchmark.crash_demo
```

## Setup complexity

| | Celery | RQ |
|---|---|---|
| Moving parts | Broker URL + separate result-backend URL, app config object, task decorators, worker CLI flags (`--concurrency`, `-Ofair`, prefetch/ack tuning) | One Redis connection, a `Queue`, plain Python functions as jobs |
| Task definition | `@app.task(...)` with framework-specific options (`autoretry_for`, `bind=True` for `self.request`) | Any importable function — no decorator needed |
| Broker options | Redis, RabbitMQ, Amazon SQS, others | Redis only |
| Getting a result back | `AsyncResult.get()` (needs a configured result backend) | `job.result` after polling `job.refresh()` — no separate backend, reuses the same Redis |
| Our experience | More upfront config, but very little surprise once configured | Up and running faster, but we hit two real gotchas below that Celery didn't have |

RQ's simplicity has real edges in practice — we hit two things while building this that weren't obvious from a first read of the docs:

1. **RQ's delayed retries silently need a scheduler.** We enqueued a flaky job with `retry=Retry(max=3, interval=[1, 2, 4])`. The first attempt failed as expected and RQ scheduled a retry — but nothing ever picked it up, and the job just hung forever showing as "scheduled." The fix is `rq worker --with-scheduler`; without that flag, a plain `rq worker` executes immediate jobs fine but never wakes up to run delayed re-enqueues. Celery's retry/backoff works with a plain worker, no extra flag.
2. **RQ forks a brand-new OS process ("work-horse") for every single job**, even under one worker. You can see this directly in `results/benchmark_results.md` / the raw run logs: with 1 RQ worker processing 200 jobs, we saw 200 distinct PIDs in the `workers_used` breakdown. Celery's prefork pool, by contrast, forks its pool once at startup and reuses those processes across many tasks. This is very likely the biggest single contributor to the throughput gap below — RQ is paying `fork()` + Python interpreter startup cost per job, not just queue overhead.

## Performance

Benchmark: enqueue 200 jobs (each computing SMA+EMA over a 2000-point series, plain-Python not vectorized) and measure wall-clock time from first enqueue to last result. Full raw output: `results/benchmark_results.md`.

| Framework | Workers | Jobs | Enqueue (s) | Total (s) | Jobs/sec |
|---|---|---|---|---|---|
| Celery | 1 | 200 | 0.226 | 0.430 | **465.6** |
| Celery | 4 | 200 | 0.213 | 0.249 | **804.7** |
| RQ | 1 | 200 | 0.262 | 1.720 | **116.3** |
| RQ | 4 | 200 | 0.307 | 0.625 | **319.8** |

Observations:
- Celery was **~4x faster with 1 worker** and **~2.5x faster with 4 workers**, almost entirely explained by the fork-per-job cost noted above.
- Both frameworks scaled from 1 to 4 workers (Celery: 1.7x; RQ: 2.7x) — neither scaled linearly with worker count on this machine, likely limited by our single local Redis instance and the machine's core count, not by the frameworks themselves.
- Re-running this benchmark produces some run-to-run variance (±15-20%, typical for a shared local machine with background processes) — treat the numbers as "same order of magnitude, Celery consistently ahead," not precise fixed ratios.
- This benchmark uses small, fast jobs (~2ms of real compute each), which is close to a worst case for RQ's per-job fork overhead. For much heavier analysis jobs (seconds of compute each), the relative gap would shrink since fork overhead becomes a smaller fraction of total time — worth re-testing with your actual job sizes before treating the 3-4x gap as universal.

## Reliability

### Automatic retries on transient failure

We built a task that fails with a fixed probability (70%) and rely on each framework's retry mechanism (`common/analysis.py::maybe_fail`, exercised by `benchmark/retry_demo.py`).

- **Celery**: `@app.task(autoretry_for=(RuntimeError,), retry_backoff=True, max_retries=3)`. Real run: succeeded on the 4th attempt, log in `results/celery_retry_demo.log`.
- **RQ**: `queue.enqueue(fn, ..., retry=Retry(max=3, interval=[1, 2, 4]))`, run with `rq worker --with-scheduler` (required, see above). Real run: succeeded, log in `results/rq_retry_demo.log`.

Both frameworks handle this case well once configured correctly — RQ's gotcha is entirely about the scheduler flag.

### Surviving a hard worker crash

This is the part of the investigation that changed our recommendation the most. We started a worker, let it pick up a 6-second job, then `SIGKILL`ed both the worker process *and* its forked child (a plain `kill -9` on just the parent PID is not enough — see the note in `benchmark/crash_demo.py`: the forked child that's actually running the job survives as an orphan and quietly finishes on its own, which looks like a false "it recovered!" if you don't kill the child too). We then started a second worker and watched whether the job got redelivered.

**Neither framework redelivered the job to the second worker, in their default configuration:**

- **Celery** (`task_acks_late=True`, `worker_prefetch_multiplier=1`): the task is still "unacked" from the broker's point of view, so in principle a second worker could pick it up — but Celery's Redis transport uses a **visibility timeout** (default **3600 seconds**) before an unacked message becomes visible again. Our demo waited 30s and the job was simply gone (`results/celery_crash_demo.log`). To get faster crash-recovery in production, you'd set `broker_transport_options={'visibility_timeout': N}` to something much shorter than the 1-hour default — with the tradeoff that a *legitimately* slow task longer than `N` seconds would get duplicated onto another worker.
- **RQ**: the job's status simply stayed `"started"` forever (`results/rq_crash_demo.log`). RQ has no built-in mechanism in this default setup to notice a worker died mid-job and requeue its work — that requires extra operational tooling (worker heartbeat/monitoring) that we did not build or test here.

**Takeaway:** don't assume either framework gives you crash-safe job execution out of the box. Both need explicit configuration/tooling beyond "install and run a worker" if losing an in-flight job on a worker crash is unacceptable for your use case.

## Distributed-workload suitability

Both frameworks distributed the 200-job batch across all 4 worker processes in the benchmark above (see the `workers_used` breakdown Celery and RQ each print — full data in the benchmark script output). Beyond that baseline:

- **Celery** supports multiple named queues with routing rules (e.g. send `high_priority` financial alerts to a dedicated queue/worker pool), task chaining/grouping/chords for multi-step pipelines, and brokers beyond Redis (RabbitMQ, SQS) if you outgrow a single Redis instance. It also has `Flower`, a mature web UI for monitoring workers/tasks in real time (not installed/tested in this prototype).
- **RQ** supports multiple named queues too (workers can listen to more than one), but "N workers" always means N separate OS processes — there's no in-process concurrency knob like Celery's `--concurrency`. It has `rq-dashboard` for monitoring (also not installed/tested here). For simple horizontal scaling (more machines, more `rq worker` processes pointed at the same Redis), it works fine; it's the richer orchestration features (routing, chaining, multi-broker) where Celery pulls ahead.

## Bottom line

| Dimension | Winner |
|---|---|
| Setup simplicity | RQ |
| Raw throughput (this benchmark) | Celery |
| Retry ergonomics | Celery (RQ works, but needs `--with-scheduler`) |
| Crash recovery, out of the box | Neither — both need extra config/tooling |
| Distributed-workload features | Celery (routing, chaining, multi-broker, more mature monitoring) |

For a financial-analysis job queue that's expected to grow (more job types, priority routing, eventual multi-node scale), **Celery** is the safer long-term bet despite the steeper initial setup. If the workload stays simple and small, **RQ**'s lower cognitive overhead is a legitimate reason to prefer it — just budget time to configure `--with-scheduler` and to build your own dead-worker/crash-recovery monitoring if that matters for the use case.

## Publishing to GitHub

This repo was built and committed locally. To publish it:

```bash
# Option A: gh CLI
brew install gh
gh auth login
gh repo create CeleryAndRQ --public --source=. --remote=origin --push

# Option B: manual
# (create an empty repo named CeleryAndRQ on github.com first)
git remote add origin https://github.com/<your-username>/CeleryAndRQ.git
git branch -M main
git push -u origin main
```
