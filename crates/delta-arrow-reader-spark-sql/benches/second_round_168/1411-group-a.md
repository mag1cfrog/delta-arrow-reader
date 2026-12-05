# INLINE, INLINE_OUTER and ENCODE on frozen macOS inputs

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Run the three [registered statements](1411-group-a-statements.json) in native mode and in both Spark ANSI modes. Compare all rows and executed types from each binary to the committed closing proof before admission. Exclude a statement if any result differs and record the difference. INLINE returns 937,500 rows, INLINE_OUTER and ENCODE return one million each. The native generator projections match these particular single-element lists. The native UTF-8 cast matches this input and charset. Subtract the corresponding frozen projection and divide by one million input rows throughout.

## Apple Silicon, native macOS

Use ordinary release `580b2edaa2c26e0807de7a60010f82c85ac3dc10` and an [observed release](inline_encode_profile.py) built from staging `8be31b4c010fff98747ce00bdf5f542447f50e48`. Verify the ordinary binary digest and equality of product and harness sources. Check mains power, High Power mode and an open lid before timing. Prevent sleep, run no competing builds or benchmarks, and verify user-interactive QoS for the main and worker threads. macOS chooses the cores. Omit Linux CPU affinity, RSS and address-space controls. Check mains power and lid state during and after the run. Archive interrupted samples separately and restart from block one.

The [schedule](1411-group-a.json) has nine blocks. For each cell run ordinary A, observed A, ordinary B, observed B. Reverse arms and cells in even blocks. Each process warms up once and retains nine executions. Nine admitted cells give 324 processes and 2,916 samples. Bounds are four minutes per process and five hours for the session.

For each block take the midpoint of the two ordinary process medians per mode. Use the median of the nine paired Spark minus native midpoints. The native A/A floor is the maximum of the absolute separation of the two arm medians and either arm's half-range. A difference strictly above that floor is slower, one strictly below its negative is faster, and all others are within. Ordinary results decide the six cells.

The observer times list field projection, child validity and reconstruction, empty-list inspection and masking, aligned offset validation, slicing, outer validity, filter setup and column filtering, batch assembly, and general unnest. Measure native filtering separately. For ENCODE measure scalar argument preparation, charset selection, NULL range and offset checks, UTF-8 casting and fallback. Compare with the native physical cast. Include an empty clock, calls and ns per input row. Enclosing clocks include their children.

Register a cause only for a gap above the ordinary floor and identifiable avoidable work above the observational floor. Distinguish work both paths need from excess Spark work. Earlier trials covered child reuse, aligned unnest, outer column masking, UTF-8 delegation and sparse NULL offsets. Record residuals without repeating those trials. Each distinct new cause has a separate paired decision under #1560, up to three changes per function.
