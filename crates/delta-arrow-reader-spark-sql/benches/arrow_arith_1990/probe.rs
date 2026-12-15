//! Release comparison for #1990. Both kernels receive the same Arrow arrays.
use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::time::Instant;

use arrow_array::{
    Array, ArrayRef, Datum, Decimal128Array, Int8Array, Int16Array, Int32Array, Int64Array,
    IntervalYearMonthArray,
    cast::AsArray,
    types::{Int32Type, Int64Type},
};
use arrow_schema::ArrowError;

type Kernel = fn(&dyn Datum, &dyn Datum) -> Result<ArrayRef, ArrowError>;
const OPS: [(&str, Kernel, Kernel); 3] = [
    ("add", stock::numeric::add, staging::numeric::add),
    ("sub", stock::numeric::sub, staging::numeric::sub),
    ("mul", stock::numeric::mul, staging::numeric::mul),
];

// Exercise the two array/array calculations that call try_binary directly in
// spark_make_ym_interval.rs and integer_divide.rs. Only time successful inputs.
macro_rules! spark_kernels {
    ($arrow:ident, $interval:ident, $div:ident) => {
        fn $interval(a: &dyn Datum, b: &dyn Datum) -> Result<ArrayRef, ArrowError> {
            let years = a.get().0.as_primitive::<Int32Type>();
            let months = b.get().0.as_primitive::<Int32Type>();
            let result: IntervalYearMonthArray =
                $arrow::arity::try_binary(years, months, |y, m| {
                    y.checked_mul(12)
                        .and_then(|v| v.checked_add(m))
                        .ok_or_else(|| ArrowError::ComputeError("overflow".into()))
                })?;
            Ok(Arc::new(result))
        }
        fn $div(a: &dyn Datum, b: &dyn Datum) -> Result<ArrayRef, ArrowError> {
            let left = a.get().0.as_primitive::<Int64Type>();
            let right = b.get().0.as_primitive::<Int64Type>();
            let result: Int64Array = $arrow::arity::try_binary(left, right, |x, y| {
                if y == 0 {
                    Err(ArrowError::DivideByZero)
                } else {
                    Ok(x.wrapping_div(y))
                }
            })?;
            Ok(Arc::new(result))
        }
    };
}
spark_kernels!(stock, stock_interval, stock_div);
spark_kernels!(staging, fork_interval, fork_div);

#[cfg(feature = "counts")]
mod allocations {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    #[global_allocator]
    static ALLOC: Counter = Counter;
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    static BYTES: AtomicUsize = AtomicUsize::new(0);
    struct Counter;

    fn record(bytes: usize) {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(bytes, Relaxed);
    }

    // SAFETY: Forward each request with its original pointer and layout to System.
    unsafe impl GlobalAlloc for Counter {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc(layout) }
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc_zeroed(layout) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            record(size);
            unsafe { System.realloc(ptr, layout, size) }
        }
    }

    pub fn count(run: impl FnOnce()) -> (usize, usize) {
        CALLS.store(0, Relaxed);
        BYTES.store(0, Relaxed);
        run();
        (CALLS.load(Relaxed), BYTES.load(Relaxed))
    }
}

#[cfg(target_os = "macos")]
fn qos() {
    const USER_INTERACTIVE: u32 = 0x21;
    unsafe extern "C" {
        fn pthread_set_qos_class_self_np(class: u32, relative_priority: i32) -> i32;
        fn qos_class_self() -> u32;
    }
    // SAFETY: These functions configure and query the calling thread only.
    unsafe {
        assert_eq!(pthread_set_qos_class_self_np(USER_INTERACTIVE, 0), 0);
        assert_eq!(qos_class_self(), USER_INTERACTIVE);
    }
}
#[cfg(not(target_os = "macos"))]
fn qos() {}

fn inputs(kind: &str, shape: &str, n: usize) -> (ArrayRef, ArrayRef) {
    let offset = if shape.contains("slice") { 3 } else { 0 };
    let nullable = shape.contains("null");
    let make = |side: usize| -> ArrayRef {
        let values = (0..n + offset).map(|i| {
            let v = ((i * 7 + side * 3) % 11) as i64 - 5;
            // Keep divisors nonzero for the successful BIGINT DIV batches.
            let v = if side == 1 && v == 0 { 1 } else { v };
            (!nullable || i % 13 != side * 5).then_some(v)
        });
        let a: ArrayRef = match kind {
            "i8" => Arc::new(Int8Array::from_iter(values.map(|v| v.map(|n| n as i8)))),
            "i16" => Arc::new(Int16Array::from_iter(values.map(|v| v.map(|n| n as i16)))),
            "i32" => Arc::new(Int32Array::from_iter(values.map(|v| v.map(|n| n as i32)))),
            "i64" => Arc::new(Int64Array::from_iter(values)),
            "decimal" => Arc::new(
                Decimal128Array::from_iter(values.map(|v| v.map(i128::from)))
                    .with_precision_and_scale(16, 2)
                    .unwrap(),
            ),
            _ => unreachable!(),
        };
        a.slice(offset, n)
    };
    (make(0), make(1))
}

fn check_errors() {
    fn compare(
        a: &ArrayRef,
        b: &ArrayRef,
        masked: &ArrayRef,
        row: usize,
        stock: Kernel,
        fork: Kernel,
    ) {
        let x = stock(a, b).unwrap_err();
        let y = fork(a, b).unwrap_err();
        assert!(matches!(x, ArrowError::ArithmeticOverflow(_)));
        assert_eq!(format!("{x:?}"), format!("{y:?}"));
        assert_eq!(x.to_string(), y.to_string());
        let x = stock(a, masked).unwrap();
        assert!(x.is_null(row));
        assert_eq!(x.to_data(), fork(a, masked).unwrap().to_data());
    }
    macro_rules! check {
        ($array:ty, $int:ty) => {
            for (op, stock, fork) in OPS {
                for n in [33, 8192] {
                    for offset in [0, 3] {
                        for nullable in [false, true] {
                            for row in [0, n - 1] {
                                for extreme in [<$int>::MAX, <$int>::MIN] {
                                    let mut left = vec![Some(4); n + offset];
                                    let mut right = vec![Some(2); n + offset];
                                    left[row + offset] = Some(extreme);
                                    let sign = if extreme > 0 { 1 } else { -1 };
                                    right[row + offset] = Some(match op {
                                        "add" => sign,
                                        "sub" => -sign,
                                        _ => 2,
                                    });
                                    if nullable {
                                        left[1 + offset] = None;
                                        right[2 + offset] = None;
                                    }
                                    let array = |values| -> ArrayRef {
                                        Arc::new(<$array>::from(values).slice(offset, n))
                                    };
                                    let b = array(right.clone());
                                    right[row + offset] = None;
                                    compare(&array(left), &b, &array(right), row, stock, fork);
                                }
                            }
                        }
                    }
                }
            }
        };
    }
    check!(Int8Array, i8);
    check!(Int16Array, i16);
    check!(Int32Array, i32);
    check!(Int64Array, i64);
}

fn time_pair(
    kind: &str,
    shape: &str,
    n: usize,
    threads: usize,
    op: &str,
    stock: Kernel,
    fork: Kernel,
) {
    // Each worker owns its input. No setup, spawning or validation in the timed loop.
    let barrier = Barrier::new(threads);
    let reps = 4_000_000_usize.div_ceil(n);
    let orders = [
        [0, 1, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
        [1, 0, 2],
        [0, 2, 1],
    ];
    let measure = || {
        qos();
        let (a, b) = inputs(kind, shape, n);
        let run = |k: Kernel| {
            for _ in 0..reps {
                drop(black_box(k(black_box(&a), black_box(&b)).unwrap()));
            }
        };
        run(stock);
        run(fork);
        let mut samples = [[0u128; 3]; 12];
        for (round, times) in samples.iter_mut().enumerate() {
            for slot in orders[round % 6] {
                let k = if slot == 1 { fork } else { stock };
                barrier.wait();
                let start = Instant::now();
                run(k);
                times[slot] = start.elapsed().as_nanos();
            }
        }
        samples
    };
    let samples = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads).map(|_| scope.spawn(measure)).collect();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
    });
    for round in 0..12 {
        let elapsed = |i: usize| samples.iter().map(|s| s[round][i]).max().unwrap();
        println!(
            "{kind},{shape},{n},{threads},{op},{round},{reps},{},{},{}",
            elapsed(0),
            elapsed(1),
            elapsed(2)
        );
    }
}

fn main() {
    let timing = !cfg!(feature = "counts");
    let upstream = std::env::args().nth(1).as_deref() == Some("--upstream");
    if timing {
        println!("type,shape,rows,workers,op,round,reps,stock_ns,fork_ns,stock_repeat_ns");
    } else {
        check_errors();
        if upstream {
            println!("type,shape,rows,op,main_calls,main_bytes,fork_calls,fork_bytes");
        } else {
            println!("type,shape,rows,op,calls,bytes");
        }
    }
    for kind in ["i8", "i16", "i32", "i64", "decimal"] {
        for n in [0, 1, 33, 8192, 1_000_000] {
            for shape in ["dense", "slice", "null", "null_slice"] {
                if timing && (n < 8192 || shape == "null_slice") {
                    continue;
                }
                let (a, b) = inputs(kind, shape, n);
                let extra: Option<(&str, Kernel, Kernel)> = match kind {
                    "i32" => Some(("make_ym_interval", stock_interval, fork_interval)),
                    "i64" => Some(("div", stock_div, fork_div)),
                    _ => None,
                };
                if !shape.contains("null") {
                    assert!(!a.is_nullable() && !b.is_nullable());
                }
                let division: Option<(&str, Kernel, Kernel)> = (upstream
                    && matches!(kind, "i64" | "decimal"))
                .then_some(("arrow_div", stock::numeric::div, staging::numeric::div));
                for (op, stock, fork) in OPS.into_iter().chain(extra).chain(division) {
                    let x = stock(&a, &b).unwrap();
                    let y = fork(&a, &b).unwrap();
                    assert_eq!(x.to_data(), y.to_data());
                    if timing {
                        for threads in [1, 2] {
                            time_pair(kind, shape, n, threads, op, stock, fork);
                        }
                    } else {
                        #[cfg(feature = "counts")]
                        {
                            let count = |k: Kernel| {
                                allocations::count(|| drop(black_box(k(&a, &b).unwrap())))
                            };
                            let (calls, bytes) = count(stock);
                            let (fork_calls, fork_bytes) = count(fork);
                            if upstream {
                                println!(
                                    "{kind},{shape},{n},{op},{calls},{bytes},{fork_calls},{fork_bytes}"
                                );
                            } else {
                                assert_eq!((calls, bytes), (fork_calls, fork_bytes));
                                println!("{kind},{shape},{n},{op},{calls},{bytes}");
                            }
                        }
                    }
                }
            }
        }
    }
}
