# Packed DOUBLE NULLIF replay recovery

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Attempt 01 stopped in block 6. The Mac entered sleep at 16:42:37 UTC on 2026-12-11. The monitor then saw battery power, a closed lid and High Power mode off. The first five blocks finished with 293,400 samples. The partial sixth block added 9,387. The original archive contains all 302,787 samples from 2,371 processes. This attempt decides nothing.

Start attempt 02 at block 1 with the same releases, proof, cell order, per-cell counts and pass rule. The ordinary executable SHA-256 is `aed11b964ea13a58624ebe7d521bf5a05d58ab7e4da588eba7aeb298c25c06b2`. The packed reference SHA-256 is `1410a05b03603f10f63b1fe70c3f93b3a10fd1b1876d944b3849ae2a8e3bd265`. Recheck mains, open lid and High Power mode and keep the host free of other builds and benchmarks. Keep the interrupted data separate from the new session.

[Protocol](replay-neon.md), [attempt 01 receipt](../../reports/third-round-620-packed-reference-attempt-01-receipt.json) and [attempt 01 samples](../../reports/third-round-620-packed-reference-attempt-01-samples.jsonl.gz).
