# Experiment results (December 11, 2026)

All runs on one laptop: one laptop (4-core Intel Core i7, 16 GB), Docker Desktop with 6 CPUs and 8 GB,
minikube with 4 CPUs and 6 GB, stub model. The final report's tables and scaling figure come from these files.

## Scaling: `scripts/experiment-scaling.sh MODE 300 [REPLICAS]`

A burst of 300 tasks at `STUB_LATENCY_MS=300` (two model calls per task). `scaling-summary.csv` has one line per run;
`<run>.csv` has the samples (seconds since the burst, Kafka backlog, desired and ready workers, about every 1.5 s).

| Configuration | Runs | Drain time (s) | Tasks/s |
|---|---|---|---|
| Fixed, 1 worker | 3 | 184, 183, 183 | 1.64 |
| Fixed, 2 workers | 3 | 94, 94, 94 | 3.19 |
| Fixed, 4 workers | 3 | 50, 49, 46 | 6.21 |
| HPA on CPU (1 to 4) | 3 | 184, 184, 184 (never scaled) | 1.63 |
| KEDA on lag (0 to 4) | 3 | 58, 63, 63 (4 workers after 9 to 13 s) | 4.90 |
| HPA, `STUB_CPU_MS=200` | 1 | 135 (first scale-up at 30 s, 4 workers at 89 s) | 2.22 |
| KEDA, `STUB_CPU_MS=200` | 1 | 84 (4 workers after 7 s) | 3.57 |

`python3 scripts/plot_scaling.py` redraws `scaling.pdf` from the median run of each autoscaler.

## Recovery: `scripts/demo-kill-worker.sh` and `GRACEFUL=1 scripts/demo-kill-worker.sh`

`recovery.csv`: 2 workers, `STUB_LATENCY_MS=3000`, 5 runs per stop mode.

| Stop | Seconds until the task is answered | Finished by | Answers |
|---|---|---|---|
| Hard kill (`--grace-period=0`) | 17, 17, 19, 19, 18 (mean 18.0) | another pod, after a rerun | 1 |
| Graceful (SIGTERM) | 7, 5, 5, 6, 5 (mean 5.6) | the same pod | 1 |

`recovery-contaminated.csv` is an earlier round, kept as evidence of a race: an old worker pod deleted while still
starting missed its SIGTERM and kept consuming for 30 s. It stretched hard-kill recovery to 25 to 28 s and once
answered the task itself. `demo-kill-worker.sh` now waits for exactly 2 Running pods before sending.

## Findings worth knowing before rerunning

- An HPA never scales a Deployment up from 0 replicas, and KEDA leaves the workers at 0 when idle. The script sets
  1 replica before an HPA run.
- A worker waiting on the model uses almost no CPU, so HPA on CPU never scales the queue-bound burst.

## Answer-check diagnosis: `python -m ft2_agent.diagnosis`

- `diagnosis.csv`: the stub model. No false alarms on 3 clean runs; 8 of 8 seeded faults caught with the delivery date added as an expected phrase (6 of 8 with the original phrases); right step blamed 8 of 8 by the fact comparison, 6 of 8 by the phrase heuristic.
- `diagnosis-real.csv`: `--model real` with `LLM_MODEL=gpt-5.6-terra` and `LLM_REASONING_EFFORT=none` (this model rejects function tools together with reasoning on `/v1/chat/completions`), on December 11. Right step blamed 5 of 5 by the fact comparison, 3 of 5 by the phrase heuristic, but all 3 correct clean answers were false alarms ("isn't eligible", "October 24", "14-day").
