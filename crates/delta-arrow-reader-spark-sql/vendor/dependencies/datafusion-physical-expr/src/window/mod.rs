// Modified for the DAR Spark SQL runtime. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md.
// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

mod aggregate;
mod sliding_aggregate;
mod spark_integer_range_aggregate;
mod standard;
mod standard_window_function_expr;
mod window_expr;

pub use aggregate::PlainAggregateWindowExpr;
pub use sliding_aggregate::SlidingAggregateWindowExpr;
pub use spark_integer_range_aggregate::reuse_pending_spark_range_search;
pub use standard::StandardWindowExpr;
pub use standard_window_function_expr::StandardWindowFunctionExpr;
pub use window_expr::PartitionBatches;
pub use window_expr::PartitionKey;
pub use window_expr::PartitionWindowAggStates;
pub use window_expr::WindowEvalContext;
pub use window_expr::WindowExpr;
pub use window_expr::WindowState;
