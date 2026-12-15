//! Compare the checked Arrow array kernels used by the Spark workspace.
use std::hint::black_box;
use std::io::{self, BufRead, Write};
use std::sync::{Arc, Barrier};
use std::time::Instant;

use arrow::array::*;
use arrow::compute::kernels::numeric;
use arrow::error::ArrowError;

type Kernel = fn(&dyn Datum, &dyn Datum) -> Result<ArrayRef, ArrowError>;

fn op(name: &str) -> Kernel {
    match name {
        "add" => numeric::add,
        "sub" => numeric::sub,
        "mul" => numeric::mul,
        _ => panic!("unknown operation {name}"),
    }
}

// Verify every visible value before starting the timer. The generated positive
// inputs fit even Int8, including multiplication. The left side is always larger.
fn inputs(kind: &str, shape: &str, n: usize, name: &str) -> (ArrayRef, ArrayRef) {
    let offset = if shape == "slice" { 3 } else { 0 };
    macro_rules! prepare {
        ($array:ty, $native:ty) => {{
            let left = <$array>::from_iter_values((0..n + offset).map(|i| (8 + i % 10) as $native));
            let right = <$array>::from_iter(
                (0..n + offset)
                    .map(|i| (shape != "null" || i % 13 != 0).then_some((1 + i % 7) as $native)),
            );
            let a = left.slice(offset, n);
            let b = right.slice(offset, n);
            let result = op(name)(&a, &b).unwrap();
            let values = result.as_any().downcast_ref::<$array>().unwrap();
            assert!(values.iter().eq(a.iter().zip(b.iter()).map(|(l, r)| {
                let x = l.unwrap();
                r.map(|y| match name {
                    "add" => x + y,
                    "sub" => x - y,
                    "mul" => x * y,
                    _ => unreachable!(),
                })
            })));
            (Arc::new(a) as ArrayRef, Arc::new(b) as ArrayRef)
        }};
    }
    match kind {
        "i8" => prepare!(Int8Array, i8),
        "i16" => prepare!(Int16Array, i16),
        "i32" => prepare!(Int32Array, i32),
        "i64" => prepare!(Int64Array, i64),
        "u8" => prepare!(UInt8Array, u8),
        "u16" => prepare!(UInt16Array, u16),
        "u32" => prepare!(UInt32Array, u32),
        "u64" => prepare!(UInt64Array, u64),
        "decimal" => prepare!(Decimal128Array, i128),
        _ => panic!("unknown type {kind}"),
    }
}

fn check_errors() {
    let mut count = 0;
    macro_rules! check {
        ($array:ty, $cases:expr) => {
            for (name, sign, x, y) in $cases {
                for n in [33, 8192] {
                    for offset in [0, 3] {
                        for row in [0, n - 1] {
                            for nullable in [false, true] {
                                let mut a = vec![Some(4); n + offset];
                                let mut b = vec![Some(2); n + offset];
                                a[row + offset] = Some(x);
                                b[row + offset] = Some(y);
                                if nullable {
                                    a[1 + offset] = None;
                                    b[2 + offset] = None;
                                }
                                let left = <$array>::from(a).slice(offset, n);
                                let right = <$array>::from(b.clone()).slice(offset, n);
                                let error = op(name)(&left, &right).unwrap_err();
                                let expected = format!("Overflow happened on: {x:?} {sign} {y:?}");
                                let ArrowError::ArithmeticOverflow(message) = error else {
                                    panic!("wrong error for {expected}: {error}");
                                };
                                assert_eq!(message, expected);
                                b[row + offset] = None;
                                let masked = <$array>::from(b).slice(offset, n);
                                let result = op(name)(&left, &masked).unwrap();
                                assert!(result.is_null(row));
                                assert_eq!(result.null_count(), if nullable { 3 } else { 1 });
                                count += 1;
                            }
                        }
                    }
                }
            }
        };
    }
    macro_rules! signed {
        ($array:ty, $min:expr, $max:expr) => {
            check!(
                $array,
                [
                    ("add", '+', $max, 1),
                    ("add", '+', $min, -1),
                    ("sub", '-', $max, -1),
                    ("sub", '-', $min, 1),
                    ("mul", '*', $max, 2),
                    ("mul", '*', $min, 2),
                ]
            );
        };
    }
    macro_rules! unsigned {
        ($array:ty, $max:expr) => {
            check!(
                $array,
                [
                    ("add", '+', $max, 1),
                    ("sub", '-', 0, 1),
                    ("mul", '*', $max, 2)
                ]
            );
        };
    }
    signed!(Int8Array, i8::MIN, i8::MAX);
    signed!(Int16Array, i16::MIN, i16::MAX);
    signed!(Int32Array, i32::MIN, i32::MAX);
    signed!(Int64Array, i64::MIN, i64::MAX);
    unsigned!(UInt8Array, u8::MAX);
    unsigned!(UInt16Array, u16::MAX);
    unsigned!(UInt32Array, u32::MAX);
    unsigned!(UInt64Array, u64::MAX);
    let max = 10_i128.pow(38) - 1;
    check!(
        Decimal128Array,
        [
            ("add", '+', max, max),
            ("add", '+', -max, -max),
            ("sub", '-', max, -max),
            ("sub", '-', -max, max),
            ("mul", '*', max, 2),
            ("mul", '*', -max, 2),
        ]
    );
    println!("{count} overflow errors and {count} NULL-masked results matched");
}

#[cfg(target_os = "macos")]
fn qos() {
    unsafe extern "C" {
        fn pthread_set_qos_class_self_np(class: u32, priority: i32) -> i32;
    }
    // SAFETY: sets the quality of service for this thread only.
    unsafe { assert_eq!(pthread_set_qos_class_self_np(0x21, 0), 0) }
}
#[cfg(not(target_os = "macos"))]
fn qos() {}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--check") {
        check_errors();
        return;
    }
    let mut previous = String::new();
    let mut batches = Vec::new();
    for line in io::stdin().lock().lines() {
        let line = line.unwrap();
        let fields: Vec<_> = line.split_whitespace().collect();
        let [kind, shape, rows, workers, name] = fields[..] else {
            panic!("bad command")
        };
        let n = rows.parse().unwrap();
        let workers: usize = workers.parse().unwrap();
        if previous != line {
            batches = (0..workers).map(|_| inputs(kind, shape, n, name)).collect();
            previous.clone_from(&line);
        }
        let kernel = op(name);
        let reps = 2_000_000_usize.div_ceil(n);
        let barrier = Barrier::new(workers);
        let measure = |(a, b): &(ArrayRef, ArrayRef)| {
            qos();
            drop(kernel(a, b).unwrap());
            barrier.wait();
            let start = Instant::now();
            for _ in 0..reps {
                drop(black_box(kernel(black_box(a), black_box(b)).unwrap()));
            }
            start.elapsed().as_nanos()
        };
        let ns = std::thread::scope(|scope| {
            let handles: Vec<_> = batches
                .iter()
                .map(|batch| scope.spawn(|| measure(batch)))
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .max()
                .unwrap()
        });
        println!("{ns}");
        io::stdout().flush().unwrap();
    }
}
