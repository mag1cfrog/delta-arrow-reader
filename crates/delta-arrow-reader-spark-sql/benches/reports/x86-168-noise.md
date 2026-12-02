# Step 2. Linux x86 noise and retained samples

Linux x86, AMD Ryzen 7 8845HS, mains-powered GMKtec NucBox K8 Plus.
Kernel 7.2.14-100.fc43.x86_64, rustc 1.98.1, powersave on CPUs 2-5.

The After release at `ced1c29d` ran against itself. Five harnesses crossed
3% with three samples per process. The rerun used nine samples on every cell
of those harnesses. SF1 SUBSTRING and sparse NULLIF still exceeded 3%. Their
measured floors carry forward. The two passes completed 252 processes and
1,512 retained samples.

| Linux x86 cell | Samples/process | A median | B median | Floor | Floor/cost | Unit |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| function-near-20 | 3 | 20.701 | 20.711 | 0.289 | 1.40% | ns/row |
| function-near-20 | 9 | 20.694 | 20.728 | 0.188 | 0.91% | ns/row |
| function-near-100 | 3 | 0.748 | 0.729 | 0.060 | 8.07% | ns/row |
| function-near-100 | 9 | 0.733 | 0.737 | 0.013 | 1.83% | ns/row |
| function-near-700 | 3 | 443.133 | 441.079 | 10.146 | 2.29% | ns/row |
| function-near-700 | 9 | 441.255 | 440.426 | 6.977 | 1.58% | ns/row |
| wide-400-planning | 3 | 8.378 | 8.369 | 0.328 | 3.92% | ms |
| wide-400-planning | 9 | 8.381 | 8.383 | 0.098 | 1.17% | ms |
| interval-day-time | 3 | 40.062 | 40.219 | 1.327 | 3.31% | ms |
| interval-day-time | 9 | 39.560 | 39.216 | 1.008 | 2.56% | ms |
| sf1-substring | 3 | 161.693 | 164.307 | 16.308 | 10.01% | ms |
| sf1-substring | 9 | 157.164 | 154.893 | 11.534 | 7.39% | ms |
| nullif-columns | 3 | 0.354 | 0.355 | 0.070 | 19.68% | ms |
| nullif-columns | 9 | 0.324 | 0.321 | 0.048 | 14.99% | ms |

The first three names identify the frozen LEFT, INLINE_OUTER and window
PERCENTILE selections. Function costs subtract the matched projection.
The wide query measures physical planning. The SF1 cells measure query
completion, and the NULLIF cell measures execution.

Use nine samples for functions, planning attribution, parsers, strings and
NULLIF. The [frozen counts for every harness](../x86_confirmation/noise/results.json)
also retain the original counts for harnesses outside this noise study.
Each later comparison computes its own floor from its two A/A arms.
[Protocol and pass rule](../x86_confirmation/noise/protocol.json),
[compressed raw samples](../x86_confirmation/noise/samples.jsonl.gz).
