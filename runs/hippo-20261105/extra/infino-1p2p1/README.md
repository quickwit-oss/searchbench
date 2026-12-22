# Infino 1.2.1 · S3 · otel_logs_1b · 2026-12-21

One m8gd.4xlarge (us-east-1, 16 vCPU Neoverse-V2, 64 GiB), table on S3 in us-east-1. `infino/` built against the
published crate 1.2.1, `./benchmark.sh --index` for round 1 (load, then the 92 queries), then `./benchmark.sh`
twice more against the same table for rounds 2 and 3. SEARCHBENCH_CPU=on, 3 tries, 60 s cap.

- `rounds/round<k>/infino.json`: the driver's results for each round. `../../infino/results/` holds the per-try
  median across the three, as the page reads it; `../../rounds.json` holds each round's cold and hot.
- `rounds/round<k>/infino.results.log.gz`: each query's answer.
- `rounds/round<k>/environment.txt`: the settings each round ran with.
- `box.log.gz`: the whole session's driver log: install, load (time, CPU, size), every query's tries.
- `machine.txt`: instance type and `lscpu` / `free` on the box.

The load record (`../../infino/results/load/`) is copied from the values the driver logged after the load. S3
bucket and prefix are replaced with `<bucket>/<prefix>`.
