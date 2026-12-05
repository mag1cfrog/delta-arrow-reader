// Scratch observer for batches received by the unformatted DATE cast.
fn observe_date_batch(
    strings: &datafusion::arrow::array::StringViewArray,
    actual: &Date32Array,
    is_try: bool,
) -> Result<()> {
    use chrono::Datelike;
    use std::hint::black_box;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let ordinal = NEXT.fetch_add(1, Ordering::Relaxed);
    if ordinal % 16 != 0 {
        return Ok(());
    }
    let rows = strings.len();
    let replay = |kind| -> Result<Vec<Option<i32>>> {
        let mut slots: [Option<(&str, i32)>; 16] = [None; 16];
        let mut hits = 0;
        let values = probe::time(kind, rows, || {
            strings
                .iter()
                .map(|item| {
                    let Some(text) = item else { return Ok(None) };
                    match kind {
                        Phase::ArrowRows => Ok(Date32Type::parse(black_box(text))),
                        Phase::CachedRows if text.len() == 8 => {
                            let slot = &mut slots[usize::from(text.as_bytes()[3]) & 15];
                            if let Some((previous, day)) = *slot
                                && previous == text
                            {
                                hits += 1;
                                return Ok(Some(day));
                            }
                            let day = SparkDate::string_to_date32(black_box(text), is_try)?;
                            if let Some(day) = day {
                                *slot = Some((text, day));
                            }
                            Ok(day)
                        }
                        _ => SparkDate::string_to_date32(black_box(text), is_try),
                    }
                })
                .collect::<Result<Vec<_>>>()
        })?;
        if matches!(kind, Phase::CachedRows) {
            probe::time(Phase::CacheHits, hits, || ());
        }
        Ok(values)
    };
    let expected: Vec<_> = actual.iter().collect();
    let mut phases = [Phase::OriginalRows, Phase::ArrowRows, Phase::CachedRows];
    phases.rotate_left((ordinal / 16) % 3);
    for phase in phases {
        assert_eq!(replay(phase)?, expected);
    }
    assert!(
        strings.nulls() == actual.nulls()
            || (strings.null_count() == 0 && actual.null_count() == 0)
    );
    let build = || {
        probe::time(Phase::Append, rows, || {
            let mut out = Date32Array::builder(rows);
            for date in black_box(&expected) {
                out.append_option(*date);
            }
            out.finish()
        })
    };
    let reuse = || {
        probe::time(Phase::ReuseValidity, rows, || {
            let values = black_box(&expected)
                .iter()
                .map(|day| day.unwrap_or_default())
                .collect::<Vec<_>>();
            Date32Array::new(values.into(), strings.nulls().cloned())
        })
    };
    let (a, b) = if (ordinal / 16) % 2 == 0 {
        (build(), reuse())
    } else {
        let b = reuse();
        (build(), b)
    };
    assert_eq!(&a, actual);
    assert_eq!(&b, actual);
    let calendar: Vec<NaiveDate> = expected
        .iter()
        .flatten()
        .copied()
        .map(Date32Type::to_naive_date)
        .collect();
    let convert = |phase| {
        probe::time(phase, calendar.len(), || {
            black_box(&calendar)
                .iter()
                .map(|day| match phase {
                    Phase::EpochOffset => day.num_days_from_ce() - 719_163,
                    _ => Date32Type::from_naive_date(*day),
                })
                .collect::<Vec<_>>()
        })
    };
    let mut order = [Phase::EpochDuration, Phase::EpochOffset];
    if (ordinal / 16) % 2 != 0 {
        order.reverse();
    }
    for phase in order {
        assert!(
            convert(phase)
                .into_iter()
                .eq(expected.iter().flatten().copied())
        );
    }
    Ok(())
}
