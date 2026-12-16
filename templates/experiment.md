# NNN: Title

> One-line summary of the finding (fill in last).

## Why

Where this came from: a claim you read (link it), a release note, a production story. What do people say happens?

## Question

What exactly are we trying to find out? One or two sentences.

## Resources

One row per container. Lab sizes and their cloud equivalents: [instance sizes](../../README.md#instance-sizes).

| Component | Lab size | vCPU | RAM | ≈ AWS | ≈ Azure | ≈ Google Cloud | ≈ DigitalOcean |
| --- | --- | --- | --- | --- | --- | --- | --- |
| e.g. API | `micro` | 2 | 1 GB | t3.micro | — | e2-micro | — |
| e.g. MongoDB | `xs` | 1 | 1 GB | t2.micro | B1s | — | Basic 1 vCPU / 1 GB |
| Load generator (k6) | separate machine | | | | | | |

## Versions

Every runtime, database, library, and image tag or digest.

Architecture sketch (ASCII or an image in `./img/`).

## Method

- Workload: endpoints / queries, request mix, payload sizes
- Load shape: ramping VUs or constant arrival rate, duration
- Warm-up: how long, discarded
- Runs: N runs per variant, median reported
- What was held constant between variants

## Results

| Variant | RPS | p50 | p95 | p99 | Errors | CPU % | RAM |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | | | | | | | |
| B | | | | | | | |

Charts in `./img/`, raw summaries in `./results/`.

## Analysis

Why do the numbers look like this? What was the bottleneck: CPU, memory, disk, network, locks, GC?

## Surprises

What the numbers showed that the claims didn't.

## Conclusion

## Caveats

What this does **not** show (cloud CPUs differ, network latency, synthetic data, …).

## Reproduce

```bash
# exact commands
```

## Posts

- Blog / Medium:
- LinkedIn:
