# Closing SQL comparison for #168

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Part E is partly done.** Both release builds passed the input and eligibility checks. The Mac switched to battery and slept during block 2 of the function sweep. Rule 4 ended timing on this machine for this order. No cell reached the nine blocks required for a comparison. The nine-sample repeat and the statement timings are outstanding, along with attribution and retesting of any regression they identify. [Protocol and decision rule](../macos_closing/protocol.md).

## Builds and eligibility

The original release used product commit `70a77d2df0ab6a475211a361c6e5048f01c73df3` and the final release used `ced1c29dbd34b939aca7456ec2a6a432b7507357`. Both passed the 12 original adapter checks using the verified SF1 inputs. The rebuilt original binaries differed in checksum from the historical artifacts. The closing clock used only freshly rebuilt binaries. The protocol amendment before timing accounts for the product dependency added by #1675. [Build receipts](closing-168-macos-builds.md).

All 633 original function classifications and 1,467 recorded mode outcomes reproduced on the original release. Of 472 individually eligible functions, 471 qualified for the paired sweep. Unseeded SHUFFLE produced different permutations in the two releases. Earlier manifest exclusions, setup failures and native equivalence judgments are recorded individually. All six extra timezone cases qualified. [Function eligibility](closing-168-macos-function-exclusions.md), [compressed per-function outcomes and row digests](closing-168-macos-function-proof.jsonl.gz).

All 274 statement selections and their controls passed the cross-build checks. The 394 configurations comprise 120 planning comparisons, 40 decoded SF1 results, 216 NULLIF configurations and 18 timezone configurations. The NULLIF checks cover 72 inputs in three modes and include the original formula and full decoded results. [Statement proof](closing-168-macos-statement-proof.json.gz), [SF1 proof](closing-168-macos-sf1-proof.json.gz), [eligibility counts](closing-168-macos-eligibility.json).

## Interrupted function sweep

**Apple Silicon, native macOS.** At 16:28:34 UTC on November 30 macOS recorded a lid-close sleep on AC. At 16:28:35 it recorded battery power, and at 16:28:39 it recorded lid-close sleep on battery. The controller stopped at its host check before starting the next child. AC High Power mode had returned at the subsequent check. The full session archive is retained, including the last process whose lifetime overlapped that transition. No partial block enters a median or floor.

| Recorded quantity | Count |
| --- | ---: |
| Processes in block 1 | 360 |
| Processes in block 2 | 308 |
| Completed case measurements with three samples each | 10,448 |
| Additional retained samples from the bounded window case | 2 |
| Total retained samples | 31,346 |
| Cells with a valid nine-block decision | 0 |

All 668 child output files matched their records in the compressed archive, and all 668 child error streams were empty. The native original arm of window APPROX_COUNT_DISTINCT reached its 120-second case bound after two samples in block 1. The controller recorded that case and continued. The later power transition ended the session. [Compressed raw records](closing-168-macos-interrupted-sweep.jsonl.gz), [archive checksum, power events and case receipt](closing-168-macos-interrupted-sweep.json).

## Before and after

**Apple Silicon, native macOS.** The [before-and-after table](closing-168-macos-before-after.csv) retains every original field of the 1,722 baseline rows and adds the closing status and reason. Its closing median, difference and floor fields are empty because each decision requires nine blocks. A four-arm block count describes coverage only.

| Closing status | Historical table rows |
| --- | ---: |
| Eligible function with incomplete sweep | 940 |
| Function excluded at preflight | 324 |
| Function affected by the bounded case timeout | 2 |
| Statement or derived metric whose timing did not start | 456 |
| Total | 1,722 |

The original differences remain open. A fresh Mac comparison would need a committed recovery protocol, all nine sweep blocks on mains, the nine-sample repeat, the statement session and review of every change above its floor. The retained partial session cannot supply blocks to that comparison. The separate Linux x86 confirmation is pending. [Confirmation checklist](closing-168-x86-confirmation.md), [item decisions, merged PRs, held branches and findings](closing-168-order-inventory.md).
