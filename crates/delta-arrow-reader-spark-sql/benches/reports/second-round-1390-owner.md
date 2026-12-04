# Planning results for the 154 rows on the second-round list

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [154-row table](second-round-1390-owner-rows.csv) gives the original and last selected Spark and native observations in ns per statement. The original attribution uses the combined A/A floor. The final column compares the selected arm with native-configured from the same paired session, using its native A/A floor. Within-floor differences are not resolvable on Apple Silicon at the listed floor. The closing sweep will measure these rows again at the final product.

## Apple Silicon, native macOS

| Group | Rows | Slower | Within floor | Faster |
| --- | ---: | ---: | ---: | ---: |
| A | 148 | 144 | 4 | 0 |
| B | 6 | 5 | 1 | 0 |

The [group A attribution](second-round-1390-group-a-decisions.md) covers all 148 rows. The [group B report](second-round-1390-identifier-projection.md) records its six dispositions. The three group B candidates remained on their branches.

| Comparison | Decision | Source |
| --- | --- | --- |
| [Group B, subquery-presence](second-round-1390-presence.md) (#1714) | Held on `perf/1390-subquery-presence` | `8940412f0d7cf7a078d5f4f18c5a0e9fcd4c56b2` |
| [Group B, literal-list-metadata](second-round-1390-list-metadata.md) (#1715) | Held on `perf/1390-literal-list-metadata` | `8c7a21a47105fc186e82498d861b3c91f0d32bec` |
| [Group B, identifier-projection](second-round-1390-identifier-projection.md) (#1716) | Held on `perf/1390-identifier-projection` | `c3e83a8933db4ccc010bb5d01f537b2c7121f979` |
| [borrow-rename-fields](second-round-1390-borrow-rename-fields.md) (#1754) | Held on `perf/1390-borrow-rename-fields` | `14185d73f66745b2d5b9577716a216174e98ffbb` |
| [owned-projection-expressions](second-round-1390-owned-projection-expressions.md) (#1755) | Held on `perf/1390-owned-projection-expressions` | `c2fb4699fb1162df36a8d2104875bc6dc63ed9df` |
| [borrow-case-consumers](second-round-1390-borrow-case-consumers.md) (#1756) | Held on `perf/1390-borrow-case-consumers` | `b03541d1aa149f3804940c754109832f9f09570c` |
| [case-display-name](second-round-1390-case-display-name.md) (#1757) | Held on `perf/1390-case-display-name` | `92ee8fb8ec58aca1ad18e1676f55429d8eef98bf` |
| [bare-column-rewriters](second-round-1390-bare-column-rewriters.md) (#1758) | Held on `perf/1390-bare-column-rewriters` | `8842229707b714bce27cead6d9803a8b7a242742` |
| [lazy-visible-columns](second-round-1390-lazy-visible-columns.md) (#1759) | Held on `perf/1390-lazy-visible-columns` | `76abf812b1385009233310f1dc82adec5d7a4e9f` |
| [empty-projection-requirements](second-round-1390-empty-projection-requirements.md) (#1760) | Held on `perf/1390-empty-projection-requirements` | `6cd2894da608e65a6fa1f8719c4efef7221d770d` |

The selected numbers use the before arm of [the last comparison](second-round-1390-empty-projection-requirements.md). Each comparison report links its protocol, raw plans and complete row, schema and trace checks.
