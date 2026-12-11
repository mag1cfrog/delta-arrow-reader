# Paused NULLIF comparison for #620

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The performance round paused before the [nine-block comparison](../third_round_168/nullif_trials/held-individual.md) finished. The four candidate branches remain separate. This attempt supplies no timing verdict, and no candidate qualifies for a merge from these data.

## Apple Silicon, native macOS

| Recovered block | Complete process records | Retained samples |
| --- | ---: | ---: |
| 1 | 1,533 | 190,323 |
| 2 (partial) | 448 | 52,794 |
| Total | 1,981 | 243,117 |

The [samples](third-round-620-held-individual-attempt-01-samples.jsonl.gz) contain one session header and the complete JSON lines left on disk. Each record has status OK and its planned sample count. The driver left no end receipt, so final power conditions are unknown. The source ended at a flushed block boundary. Appending the final empty DEFLATE block and gzip trailer restored the archive. Decompression reproduced the exact recorded bytes, with no partial line. The first 2,830,701 compressed bytes are the untouched original with SHA-256 `2545755979c3e260e1a6ecf4938d0f83c86723dc8f8324b7215e26549424d8df`.

The [preflight evidence](third-round-620-held-individual-attempt-01-proof.json.gz) contains 216 typed comparisons for each of four builds. Its digest agrees with the session header for protocol `21284fb5a68a6e8853aaaecf7e842179a66c1183`. The [focused tests](third-round-620-held-individual-attempt-01-focused-tests.json.gz) accompany the capture. Any future comparison under this protocol starts from block 1 in a separate attempt.
