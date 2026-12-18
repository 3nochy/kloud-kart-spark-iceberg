# ADR-005: Run on one machine, not a cluster, today and at triple the volume

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Enoch Kumi Asamoah

## Context

Nana was told to rent a cluster, and also told that a bigger laptop would do. Adwoa's script dies on her 2 GB laptop at 3% of the history. Orders run at about 4,000 a day and are expected to triple within a year.

I ran the same work in Spark and in DuckDB, a free single-machine database, at today's volume and on an export three times as busy. Both tools produced identical tables on every row, at both volumes.

| Job | Limits | Today, 108 million raw events | Triple, 324 million raw events |
|---|---|---|---|
| Promotion report, DuckDB | 2 CPUs, 2 GB | 16 s | 28 s (slowest 82 s) |
| Promotion report, Spark | 4 CPUs, 6 GB | 85 s | 176 s |
| Full clean-up, DuckDB | 2 CPUs, 2 GB | 7 min 42 s | 23 min 39 s |
| Full clean-up, DuckDB | 4 CPUs, 6 GB | 3 min 51 s | 19 min 28 s (14 to 27 min) |
| Full rebuild, Spark | 4 CPUs, 6 GB | 13 min 25 s | **34 min 8 s** |

## Decision

We do not rent a cluster, at today's volume or at triple. The pipeline stays on Spark and Iceberg, on one 4-CPU, 6 GB machine. Before volume triples, we make that one machine faster or move the heavy cleaning to DuckDB.

## Alternatives considered

### Alternative A: Rent a cluster

- **How it would work:** The same Spark jobs, spread over several machines.
- **Why it is attractive:** The code would need little change, and capacity grows by adding machines.
- **Why rejected:** Nothing here is too big for one machine. Even 2 CPUs and 2 GB finished triple the volume. A cluster adds rent, network traffic between machines and someone to run it. I did not test one, so I cannot say how fast it would be.

### Alternative B: Replace Spark with DuckDB

- **How it would work:** One program reads the raw files, applies the same rules and writes the clean history.
- **Why it is attractive:** On the same evening it cleaned today's history in 165 s, against Spark's 691 s, and it fits on Adwoa's laptop. This is the cheaper alternative Nana asked about.
- **Why rejected:** My version writes plain files. It has no draft that readers cannot see, no rollback and no before-and-after versions for the auditor, and the brief asks for Iceberg tables. Part of its speed comes from not doing that work. For the promotion report alone, it would have been enough.

### Alternative C: Keep the Pandas script and buy a bigger laptop

- **How it would work:** The same script with more memory.
- **Why it is attractive:** Nobody has to learn anything.
- **Why rejected:** At 560 bytes an event, today's events alone need about 56 GiB, and triple would need about 170 GiB. Both are estimates from a small export. The script, not the laptop, is the problem.

## Consequences

- **What this buys:** No cluster to pay for or look after. Nana keeps the rollback and audit history, and Spark meets both of today's targets.
- **What this costs:** Spark is the slower tool on one machine. At triple volume it misses both targets: 34 minutes against 20 for a rebuild, and 203, 254 and 250 seconds against 180 for a month.
- **What it costs the client if I am wrong:** Runs become late, not incorrect. The Spark jobs could still move to a cluster later, with new settings and shared storage, so waiting closes no doors.
- **What would make me revisit this:** A rebuild over 15 minutes or a month over 160 seconds is the signal to act, starting with more CPUs on one machine. Spark kept its four CPUs about 97% busy at triple, so more should help, but I have not tested that. A cluster is worth testing only if the largest affordable single machine still misses a target.

## What this survives

- **Triple the volume.** Every job finished with identical results. Only the time targets fail.
- **Running short of memory.** At triple volume DuckDB wrote up to 7.1 GiB of temporary files and Spark 17.1 GiB. Both slowed down and neither crashed.
- **A slow day on this machine.** The same DuckDB clean-up at triple took between 14 and 27 minutes. The choice does not rest on the fastest run: even the slowest finished on one machine.

Evidence: `work/evidence/single_machine.txt`, made by `work/benchmarks/single_machine.sh`.
