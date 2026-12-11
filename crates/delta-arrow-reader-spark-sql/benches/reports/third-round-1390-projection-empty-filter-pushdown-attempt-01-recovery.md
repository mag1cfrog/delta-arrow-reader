# Recovery for the wide projection filter-pushdown comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

The host monitor detected a closed lid at 2026-12-11T00:27:07.744543+00:00 in attempt 01. The machine was still on mains power with High Power mode selected. The attempt ended during block 3. The archived attempt has two complete blocks and one partial block and decides no cell.

| Raw block | Processes | Observations |
| --- | ---: | ---: |
| [block-01.jsonl.gz](third-round-1390-projection-empty-filter-pushdown-attempt-01-block-01.jsonl.gz) | 512 | 70,272 |
| [block-02.jsonl.gz](third-round-1390-projection-empty-filter-pushdown-attempt-01-block-02.jsonl.gz) | 512 | 70,272 |
| [block-03.jsonl.gz](third-round-1390-projection-empty-filter-pushdown-attempt-01-block-03.jsonl.gz) | 484 | 66,240 |

[Power and archive hashes](third-round-1390-projection-empty-filter-pushdown-attempt-01-receipt.json)

Run attempt 02 from block 1 using the same release binaries and the original fixed schedule, counts, A/A arms and pass rules. Start only after checking mains power, the open lid, High Power mode and the absence of another build or timing run. Monitor power throughout and check it again at the end. Use only the nine complete blocks from a session with stable conditions for the decision.

[Original protocol](../third_round_168/trials/projection-empty-filter-pushdown.md) and [release binding](../third_round_168/trials/projection-empty-filter-pushdown.json).
