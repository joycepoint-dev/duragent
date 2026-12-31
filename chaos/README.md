# Chaos & Benchmark Suite

- `verify_kill9_replay.py`: Milestone 1 hard-kill (`SIGKILL` / `TerminateProcess`) crash recovery verification for both Kernel and Worker right after Step 3 commits to PostgreSQL WAL.
- `run_chaos_benchmark.py`: Milestone 5 high-concurrency chaos benchmark (10,000 hibernating agents + 500 concurrent active agents + continuous random worker hard-kills), generating `../BENCHMARK.md`.
