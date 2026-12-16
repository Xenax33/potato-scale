# 🥔 potato-scale

> **Does it scale… on a potato?**

System-design experiments, run for fun and load-tested. Every experiment asks one question, often a claim read
somewhere and put to the test, and publishes the scripts and raw numbers so anyone can reproduce it.

## Instance sizes

Every service in an experiment (an API, a database, a cache…) runs in its own container with hard CPU and RAM limits
(`cpus` + `mem_limit` in Docker Compose), sized like a small cloud server. Each experiment lists the size of every
component, so you can read the results as "this is what a t3.medium-sized MongoDB does".

| Lab size | vCPU | RAM | AWS | Azure | Google Cloud | DigitalOcean |
| --- | --- | --- | --- | --- | --- | --- |
| `xs` | 1 | 1 GB | t2.micro | B1s | — | Basic 1 vCPU / 1 GB |
| `s1` | 1 | 2 GB | t2.small | B1ms | — | Basic 1 vCPU / 2 GB |
| `micro` | 2 | 1 GB | t3.micro | — | e2-micro\* | — |
| `small` | 2 | 2 GB | t3.small | — | e2-small\* | Basic 2 vCPU / 2 GB |
| `medium` | 2 | 4 GB | t3.medium | B2s | e2-medium\* | Basic 2 vCPU / 4 GB |

How to read these comparisons:

- **One vCPU here = one CPU thread's worth of time**, the same unit the cloud providers sell.
- **The cloud CPUs are different chips**, so absolute numbers won't match a real instance exactly. **Relative**
  comparisons (A vs B under the same limits) still hold, and that's what this lab measures.
- **The AWS t2/t3, Azure B-series and \*Google e2 shared-core sizes are burstable.** They guarantee only part of each
  vCPU and run at full speed while they have CPU credits. The containers here always get their full vCPUs, so results
  match those instances **while they're bursting** (or AWS "unlimited" mode).

## Rules of the lab

1. **The load generator never runs on the server under test.** k6 runs on a separate machine on the same network.
2. **Say why.** Every experiment README starts with why it exists: the question, and the claim or story behind it
   (with a link when it came from an article, a talk or release notes).
3. **Report p50 / p95 / p99 and error rate**, not just requests per second.
4. **Warm up, then repeat.** At least 3 runs; the median run is reported.
5. **Pin every version** (image tags or digests, runtimes, libraries) in the experiment README.
6. **One experiment at a time.** Nothing else runs on the server except monitoring.
7. **Every experiment cleans up after itself.** Each folder has a `lab.sh` with the same commands
   (`up`, `status`, `down`, `clean`, plus experiment-specific ones like `generate`). Results are committed,
   then `./lab.sh clean` removes the experiment's containers, volumes, images and generated data, leaving the
   server empty for the next one. The repo itself stays tiny: datasets and database files are never in git.

## Experiments

| # | Experiment | Status |
| --- | --- | --- |
| 001 | [Activity logs: MongoDB vs TimescaleDB](experiments/001-activity-logs-mongo-vs-timescale/) | designed |

**Roadmap board:** [potato-scale lab](https://github.com/users/Xenax33/projects/1). See what's lined up and what's running right now.
**Got an idea?** [Suggest an experiment](../../issues/new?template=idea.yml). Ideas go straight onto the board.

### Backlog

- Runtime shootout: FastAPI vs Express vs Go vs Rails at `micro` size (hello-world **and** DB-bound)
- Ruby 2.7 → 3.x (YJIT off/on) → 4.0 (ZJIT) on the same Rails app
- Caching: Postgres only vs Redis cache-aside vs Rails 8 Solid Cache
- Database scaling ladder: indexes → PgBouncer → read replica → partitioning → sharding (Citus)
- N+1 queries: what an ORM pitfall costs under load
- Kafka vs RabbitMQ vs Redis Streams for an async order pipeline
- Rate limiters: token bucket vs sliding window in Redis
- Horizontal scaling: 1 → 2 → 4 replicas sharing the same CPUs
- Chaos tests: kill a replica or the DB primary mid-load
- REST/JSON vs gRPC/protobuf
- k3s + HPA autoscaling

## Repo layout

```
infra/monitoring/           Prometheus + Grafana + node_exporter + cAdvisor
tools/k6/                   shared k6 load-test scripts
templates/experiment.md     copy this to start a new experiment
experiments/NNN-name/       one folder per experiment: README, compose file, scripts, results
docs/project-board.md       how the roadmap board is organised
```

## Starting a new experiment

```bash
mkdir experiments/NNN-short-name && cp templates/experiment.md experiments/NNN-short-name/README.md
cp experiments/001-activity-logs-mongo-vs-timescale/lab.sh experiments/NNN-short-name/   # then adapt it
```

Fill in the why, the question and the instance sizes, then build.
