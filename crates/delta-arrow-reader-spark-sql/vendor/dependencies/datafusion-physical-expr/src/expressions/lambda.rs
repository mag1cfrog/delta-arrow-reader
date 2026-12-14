// Modified for the DAR Spark SQL runtime. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md.
// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Physical lambda expression: [`LambdaExpr`]

use crate::{
    expressions::{BinaryExpr, Literal},
    higher_order_function::HigherOrderFunctionExpr,
    utils::compact_lambda_captures,
};
use std::hash::Hash;
use std::sync::Arc;

use crate::{
    ScalarFunctionExpr,
    expressions::{Column, LambdaVariable},
    physical_expr::PhysicalExpr,
};
use arrow::{
    datatypes::{DataType, Schema},
    record_batch::RecordBatch,
};
use datafusion_common::{HashSet, Result, internal_err};
use datafusion_common::{
    plan_err,
    tree_node::{TreeNode, TreeNodeRecursion, TreeNodeVisitor},
};
use datafusion_expr::ColumnarValue;

/// Represents a lambda with the given parameters names and body
#[derive(Debug, Eq, Clone)]
pub struct LambdaExpr {
    params: Vec<String>,
    body: Arc<dyn PhysicalExpr>,
    projected_body: Arc<dyn PhysicalExpr>,
    projection: Vec<usize>,
    input_schema_size: Option<usize>,
    used_param_indices: Vec<usize>,
}

// Manually derive PartialEq and Hash to work around https://github.com/rust-lang/rust/issues/78808 [https://github.com/apache/datafusion/issues/13196]
impl PartialEq for LambdaExpr {
    fn eq(&self, other: &Self) -> bool {
        self.params.eq(&other.params)
            && self.body.eq(&other.body)
            && self.input_schema_size == other.input_schema_size
    }
}

impl Hash for LambdaExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.params.hash(state);
        self.body.hash(state);
        self.input_schema_size.hash(state);
    }
}

impl LambdaExpr {
    /// Create a new lambda expression with the given parameters and body.
    pub fn try_new(params: Vec<String>, body: Arc<dyn PhysicalExpr>) -> Result<Self> {
        if !all_unique(&params) {
            return plan_err!(
                "lambda params must be unique, got ({})",
                params.join(", ")
            );
        }

        check_async_udf(&body)?;

        Ok(Self::new(params, body))
    }

    fn new(params: Vec<String>, body: Arc<dyn PhysicalExpr>) -> Self {
        let own_params: HashSet<String> = params.iter().cloned().collect();

        let mut visitor = CollectUsedVisitor {
            own_params: &own_params,
            used_indices: HashSet::new(),
            used_param_names: HashSet::new(),
            shadow_stack: Vec::new(),
        };
        body.visit(&mut visitor).expect("visitor is infallible");
        let CollectUsedVisitor {
            used_indices,
            used_param_names,
            ..
        } = visitor;

        let mut projection = used_indices.into_iter().collect::<Vec<_>>();

        projection.sort_unstable();

        // The enclosing function binds the input width before evaluation.
        let projected_body = Arc::clone(&body);
        let used_param_indices = params
            .iter()
            .enumerate()
            .filter(|(_, name)| used_param_names.contains(*name))
            .map(|(i, _)| i)
            .collect();

        Self {
            params,
            body,
            projected_body,
            projection,
            input_schema_size: None,
            used_param_indices,
        }
    }

    /// Get the lambda's params names
    pub fn params(&self) -> &[String] {
        &self.params
    }

    /// Get the lambda's body
    pub fn body(&self) -> &Arc<dyn PhysicalExpr> {
        &self.body
    }

    #[cfg(feature = "proto")]
    /// Reconstruct a [`LambdaExpr`] from a proto node.
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalExprNode,
        ctx: &datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        use datafusion_physical_expr_common::expect_expr_variant;
        use datafusion_proto_models::protobuf;

        let lambda = expect_expr_variant!(
            node,
            protobuf::physical_expr_node::ExprType::Lambda,
            "LambdaExpr",
        );
        let protobuf::PhysicalLambdaExprNode { params, body } = &**lambda;

        Ok(Arc::new(LambdaExpr::try_new(
            params.clone(),
            ctx.decode_required_expression(body.as_deref(), "LambdaExpr", "body")?,
        )?))
    }

    #[cfg(test)]
    pub(crate) fn projection(&self) -> &[usize] {
        &self.projection
    }

    pub(crate) fn projected_body(&self) -> &Arc<dyn PhysicalExpr> {
        &self.projected_body
    }

    /// Indices into [`params`](Self::params) of the parameters the body
    /// actually references, in declaration order. See `CollectUsedVisitor`
    /// in this module.
    ///
    /// Relies on the planner appending each lambda's own params after
    /// captures, matching the `captures ++ used_params` layout
    /// `LambdaArgument::new` builds.
    pub fn used_param_indices(&self) -> &[usize] {
        &self.used_param_indices
    }
    pub(crate) fn capture_indices(&self) -> &[usize] {
        &self.projection
    }
    fn bind(
        params: Vec<String>,
        body: Arc<dyn PhysicalExpr>,
        input_schema_size: Option<usize>,
    ) -> Result<Self> {
        let Some(input_size) = input_schema_size else {
            return Ok(Self::new(params, body));
        };
        let scope_end = input_size.checked_add(params.len()).ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("invalid lambda scope")
        })?;
        let mut used_column_indices = HashSet::new();

        body.apply(|node| {
            if let Some(lambda) = node.downcast_ref::<LambdaExpr>() {
                used_column_indices.extend(
                    lambda
                        .capture_indices()
                        .iter()
                        .copied()
                        .filter(|index| *index < scope_end),
                );
                return Ok(TreeNodeRecursion::Jump);
            }
            if let Some(col) = node.downcast_ref::<Column>() {
                if col.index() < scope_end {
                    used_column_indices.insert(col.index());
                }
            } else if let Some(var) = node.downcast_ref::<LambdaVariable>() {
                if var.index() < scope_end {
                    used_column_indices.insert(var.index());
                }
            }

            Ok(TreeNodeRecursion::Continue)
        })?;

        let mut capture_indices = used_column_indices.into_iter().collect::<Vec<_>>();

        capture_indices.sort_unstable();

        let projected_body =
            compact_lambda_captures(Arc::clone(&body), scope_end, &capture_indices)?;

        let used_param_indices = capture_indices
            .iter()
            .filter_map(|i| i.checked_sub(input_size))
            .collect();
        capture_indices.retain(|i| *i < input_size);
        Ok(Self {
            params,
            body,
            projected_body,
            projection: capture_indices,
            used_param_indices,
            input_schema_size,
        })
    }

    pub(crate) fn input_schema_size(&self) -> Option<usize> {
        self.input_schema_size
    }

    pub(crate) fn with_input_schema_size(&self, size: usize) -> Result<Self> {
        Self::bind(self.params.clone(), Arc::clone(&self.body), Some(size))
    }

    pub(crate) fn with_new_body_and_input_schema_size(
        &self,
        body: Arc<dyn PhysicalExpr>,
        size: usize,
    ) -> Result<Self> {
        check_async_udf(&body)?;
        Self::bind(self.params.clone(), body, Some(size))
    }

    /// Reuses normalization only for an enclosing lambda's sorted capture compaction.
    /// Arithmetic and higher-order bodies retain their projected body; other
    /// reconstruction kinds derive it again.
    pub(crate) fn with_compacted_outer_captures(
        &self,
        body: Arc<dyn PhysicalExpr>,
        input_schema_size: usize,
        capture_indices: Vec<usize>,
    ) -> Result<Self> {
        check_async_udf(&body)?;
        // Other reconstruction kinds may change more than input indices.
        let can_reuse_projected_body = !self.body.exists(|node| {
            Ok(!(node.is::<Column>()
                || node.is::<LambdaVariable>()
                || node.is::<Literal>()
                || node.is::<BinaryExpr>()
                || node.is::<HigherOrderFunctionExpr>()
                || node.is::<LambdaExpr>()))
        })?;
        if !can_reuse_projected_body {
            return Self::bind(self.params.clone(), body, Some(input_schema_size));
        }
        if capture_indices.len() != self.projection.len()
            || capture_indices.windows(2).any(|pair| pair[0] >= pair[1])
            || capture_indices
                .last()
                .is_some_and(|index| *index >= input_schema_size)
        {
            return internal_err!(
                "lambda capture compaction changed capture order or bounds"
            );
        }
        Ok(Self {
            params: self.params.clone(),
            body,
            projected_body: Arc::clone(&self.projected_body),
            projection: capture_indices,
            used_param_indices: self.used_param_indices.clone(),
            input_schema_size: Some(input_schema_size),
        })
    }
}

/// Walks the body of a [`LambdaExpr`] and collects, on a single pass:
///
/// * `used_indices` — every `Column` / `LambdaVariable` index referenced
///   anywhere in the tree (including inside nested lambdas). This drives
///   the `projection` used to slice the outer batch.
/// * `used_param_names` — the subset of *this* lambda's `own_params` that
///   the body actually references.
///
///   A nested lambda can declare its own parameter with the same name as
///   one of `own_params` — a distinct variable that happens to reuse the
///   name (variable shadowing). E.g. in
///   `(k, v) -> func(col, (k, v2) -> k + v2 + v)`, the inner `k` is not
///   `own_params`' `k`; only `v` should flow up as used, not `k`.
///
///   `shadow_stack` holds one frame per nested `LambdaExpr` currently being
///   visited, each frame being that lambda's own parameter names. A
///   `LambdaVariable` only counts toward `used_param_names` if its name
///   isn't in any active frame (i.e. not shadowed).
///
/// The stack is maintained via `TreeNodeVisitor`'s `f_down` / `f_up`:
/// push a frame when entering a nested [`LambdaExpr`], pop it when leaving.
struct CollectUsedVisitor<'a> {
    own_params: &'a HashSet<String>,
    used_indices: HashSet<usize>,
    used_param_names: HashSet<String>,
    shadow_stack: Vec<HashSet<String>>,
}

impl TreeNodeVisitor<'_> for CollectUsedVisitor<'_> {
    type Node = Arc<dyn PhysicalExpr>;

    fn f_down(&mut self, node: &Self::Node) -> Result<TreeNodeRecursion> {
        if let Some(col) = node.downcast_ref::<Column>() {
            self.used_indices.insert(col.index());
        } else if let Some(var) = node.downcast_ref::<LambdaVariable>() {
            self.used_indices.insert(var.index());

            let name = var.name();
            let shadowed = self.shadow_stack.iter().any(|frame| frame.contains(name));
            if !shadowed && self.own_params.contains(name) {
                self.used_param_names.insert(name.to_string());
            }
        } else if let Some(nested) = node.downcast_ref::<LambdaExpr>() {
            self.shadow_stack
                .push(nested.params.iter().cloned().collect());
        }

        Ok(TreeNodeRecursion::Continue)
    }

    fn f_up(&mut self, node: &Self::Node) -> Result<TreeNodeRecursion> {
        if node.downcast_ref::<LambdaExpr>().is_some() {
            self.shadow_stack.pop();
        }
        Ok(TreeNodeRecursion::Continue)
    }
}

impl std::fmt::Display for LambdaExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "({}) -> {}", self.params.join(", "), self.body)
    }
}

impl PhysicalExpr for LambdaExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(true)
    }

    fn evaluate(&self, _batch: &RecordBatch) -> Result<ColumnarValue> {
        internal_err!("LambdaExpr::evaluate() should not be called")
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.body]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let [body] = children.as_slice() else {
            return internal_err!(
                "LambdaExpr expects exactly 1 child, got {}",
                children.len()
            );
        };

        check_async_udf(body)?;

        Ok(Arc::new(Self::bind(
            self.params.clone(),
            Arc::clone(body),
            self.input_schema_size,
        )?))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "({}) -> {}", self.params.join(", "), self.body)
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalExprNode>> {
        use datafusion_proto_models::protobuf;

        // Exhaustive destructure: adding a field to `LambdaExpr` without
        // deciding how it is serialized is a compile error, not a silent
        // round-trip gap.
        let Self {
            params,
            body,
            // Derived from `params` and `body` by `try_new` on decode.
            projected_body: _,
            projection: _,
            used_param_indices: _,
            // The enclosing higher-order expression binds this after decoding.
            input_schema_size: _,
        } = self;

        Ok(Some(protobuf::PhysicalExprNode {
            expr_id: None,
            expr_type: Some(protobuf::physical_expr_node::ExprType::Lambda(Box::new(
                protobuf::PhysicalLambdaExprNode {
                    params: params.clone(),
                    body: Some(Box::new(ctx.encode_child(body)?)),
                },
            ))),
        }))
    }
}

/// Create a lambda expression.
pub fn lambda(
    params: impl IntoIterator<Item = impl Into<String>>,
    body: Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(Arc::new(LambdaExpr::try_new(
        params.into_iter().map(Into::into).collect(),
        body,
    )?))
}

fn all_unique(params: &[String]) -> bool {
    match params.len() {
        0 | 1 => true,
        2 => params[0] != params[1],
        _ => {
            let mut set = HashSet::with_capacity(params.len());

            params.iter().all(|p| set.insert(p.as_str()))
        }
    }
}

fn check_async_udf(body: &Arc<dyn PhysicalExpr>) -> Result<()> {
    if body.exists(|expr| {
        Ok(expr
            .downcast_ref::<ScalarFunctionExpr>()
            .is_some_and(|udf| udf.fun().as_async().is_some()))
    })? {
        return plan_err!(
            "Async functions in lambdas aren't supported, see https://github.com/apache/datafusion/issues/22091"
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::expressions::{Column, LambdaVariable, NoOp, lambda::lambda};
    use arrow::{
        array::RecordBatch,
        datatypes::{DataType, Field, Schema},
    };
    use std::sync::Arc;

    use super::LambdaExpr;

    #[test]
    fn test_lambda_evaluate() {
        let lambda = lambda(["a"], Arc::new(NoOp::new())).unwrap();
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        assert!(lambda.evaluate(&batch).is_err());
    }

    #[test]
    fn test_lambda_duplicate_name() {
        assert!(lambda(["a", "a"], Arc::new(NoOp::new())).is_err());
    }

    /// A two-parameter lambda whose body only references the second
    /// parameter (`v`) must report only `v` as used. The higher-order
    /// function uses this set to push only `v` into the merged batch, so
    /// the body's compressed `LambdaVariable` index for `v` lines up with
    /// the batch layout.
    #[test]
    fn test_used_params_collects_only_referenced_param() {
        let v_field = Arc::new(Field::new("v", DataType::Int32, true));
        let body = Arc::new(LambdaVariable::new(1, Arc::clone(&v_field)));

        let lambda =
            LambdaExpr::try_new(vec!["k".to_string(), "v".to_string()], body).unwrap();

        assert_eq!(lambda.projection(), &[1]);
        assert_eq!(lambda.used_param_indices(), &[1]);
    }

    /// A body that references neither declared parameter reports no used params.
    #[test]
    fn test_used_params_all_unused() {
        let body = Arc::new(NoOp::new());

        let lambda =
            LambdaExpr::try_new(vec!["k".to_string(), "v".to_string()], body).unwrap();

        assert!(lambda.projection().is_empty());
        assert!(lambda.used_param_indices().is_empty());
    }

    /// A three-parameter lambda that skips the middle parameter reports only the ends as used.
    #[test]
    fn test_used_params_three_params_middle_unused() {
        let a_field = Arc::new(Field::new("a", DataType::Int32, true));
        let c_field = Arc::new(Field::new("c", DataType::Int32, true));
        let body = Arc::new(crate::expressions::BinaryExpr::new(
            Arc::new(LambdaVariable::new(0, Arc::clone(&a_field))),
            datafusion_expr::Operator::Plus,
            Arc::new(LambdaVariable::new(2, Arc::clone(&c_field))),
        ));

        let lambda = LambdaExpr::try_new(
            vec!["a".to_string(), "b".to_string(), "c".to_string()],
            body,
        )
        .unwrap();

        assert_eq!(lambda.used_param_indices(), &[0, 2]);
    }

    /// Referencing params out of declaration order still reports both as used.
    #[test]
    fn test_used_params_both_used_in_reverse_reference_order() {
        let k_field = Arc::new(Field::new("k", DataType::Int32, true));
        let v_field = Arc::new(Field::new("v", DataType::Int32, true));
        let body = Arc::new(crate::expressions::BinaryExpr::new(
            Arc::new(LambdaVariable::new(1, Arc::clone(&v_field))),
            datafusion_expr::Operator::Plus,
            Arc::new(LambdaVariable::new(0, Arc::clone(&k_field))),
        ));

        let lambda =
            LambdaExpr::try_new(vec!["k".to_string(), "v".to_string()], body).unwrap();

        assert_eq!(lambda.projection(), &[0, 1]);
        assert_eq!(lambda.used_param_indices(), &[0, 1]);
    }

    /// Inside a nested lambda that re-declares one of the outer parameter
    /// names, only the non-shadowed outer references should be reported as
    /// used by the outer lambda. In
    /// `(k, v) -> func(col, (k, v2) -> k + v2 + v)` the inner `k` shadows
    /// the outer `k`, so the outer lambda must only see `v` as used.
    #[test]
    fn test_used_params_handles_shadowing_inside_nested_lambda() {
        let outer_k_field = Arc::new(Field::new("k", DataType::Int32, true));
        let outer_v_field = Arc::new(Field::new("v", DataType::Int32, true));
        let inner_v2_field = Arc::new(Field::new("v2", DataType::Int32, true));

        // Inner lambda body references "k" (inner's), "v2" (inner's), and
        // "v" (outer's). Build it directly with the dense compressed
        // indices the inner LambdaExpr::new would produce: sorted referenced
        // indices, so the names alone matter here — what matters for
        // shadow tracking is the names, not the indices.
        let inner_body: Arc<dyn crate::PhysicalExpr> =
            Arc::new(crate::expressions::BinaryExpr::new(
                Arc::new(crate::expressions::BinaryExpr::new(
                    Arc::new(LambdaVariable::new(1, Arc::clone(&outer_k_field))),
                    datafusion_expr::Operator::Plus,
                    Arc::new(LambdaVariable::new(2, Arc::clone(&inner_v2_field))),
                )),
                datafusion_expr::Operator::Plus,
                Arc::new(LambdaVariable::new(0, Arc::clone(&outer_v_field))),
            ));
        let inner_lambda = Arc::new(
            LambdaExpr::try_new(vec!["k".to_string(), "v2".to_string()], inner_body)
                .unwrap(),
        );

        // Outer body wraps the inner lambda in a binary op next to a
        // regular column reference so the walk has something non-trivial
        // to descend through. The outer body references the inner lambda
        // via `inner_lambda`.
        let outer_body: Arc<dyn crate::PhysicalExpr> =
            Arc::new(crate::expressions::BinaryExpr::new(
                Arc::new(Column::new("col", 0)),
                datafusion_expr::Operator::Plus,
                inner_lambda,
            ));

        let outer_lambda =
            LambdaExpr::try_new(vec!["k".to_string(), "v".to_string()], outer_body)
                .unwrap();

        assert_eq!(
            outer_lambda.used_param_indices(),
            &[1],
            "only outer's `v` (index 1) should be reported as used; `k` (index 0) is \
             shadowed inside the nested lambda"
        );
    }
}

/// Tests for the `try_to_proto` / `try_from_proto` hooks.
#[cfg(all(test, feature = "proto"))]
mod proto_tests {
    use super::*;
    use crate::proto_test_util::{
        StubDecoder, StubEncoder, UnreachableDecoder, column_node,
    };
    use arrow::datatypes::Field;
    use datafusion_common::DataFusionError;
    use datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx;
    use datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx;
    use datafusion_proto_models::protobuf::{self, PhysicalExprNode};

    /// A one-parameter lambda whose body references that parameter.
    fn proto_lambda_fixture() -> LambdaExpr {
        let v_field = Arc::new(Field::new("v", DataType::Int32, true));
        LambdaExpr::try_new(
            vec!["v".to_string()],
            Arc::new(LambdaVariable::new(0, v_field)),
        )
        .unwrap()
    }

    fn proto_lambda_node(
        params: Vec<String>,
        body: Option<Box<PhysicalExprNode>>,
    ) -> PhysicalExprNode {
        PhysicalExprNode {
            expr_id: None,
            expr_type: Some(protobuf::physical_expr_node::ExprType::Lambda(Box::new(
                protobuf::PhysicalLambdaExprNode { params, body },
            ))),
        }
    }

    #[test]
    fn try_to_proto_encodes_lambda() {
        let lambda = proto_lambda_fixture();
        let encoder = StubEncoder::ok();
        let ctx = PhysicalExprEncodeCtx::new(&encoder);

        let node = lambda
            .try_to_proto(&ctx)
            .unwrap()
            .expect("LambdaExpr should encode to Some(node)");

        assert!(node.expr_id.is_none());
        let lambda_node = match node.expr_type {
            Some(protobuf::physical_expr_node::ExprType::Lambda(boxed)) => *boxed,
            other => panic!("expected a LambdaExpr node, got {other:?}"),
        };
        assert_eq!(lambda_node.params, vec!["v".to_string()]);
        assert!(lambda_node.body.is_some());
    }

    #[test]
    fn try_to_proto_propagates_body_encode_error() {
        let lambda = proto_lambda_fixture();
        let encoder = StubEncoder::failing_on(1);
        let ctx = PhysicalExprEncodeCtx::new(&encoder);

        let err = lambda.try_to_proto(&ctx).unwrap_err();
        assert!(matches!(err, DataFusionError::Internal(msg) if msg.contains("call 1")));
    }

    /// Decoding goes through `try_new`, which recomputes `projection`,
    /// `projected_body`, and `used_param_indices` from the decoded body, so
    /// they need no wire representation.
    #[test]
    fn try_from_proto_recomputes_derived_state() {
        let node =
            proto_lambda_node(vec!["v".to_string()], Some(Box::new(column_node("body"))));
        let schema = Schema::empty();
        let decoder = StubDecoder::ok();
        let ctx = PhysicalExprDecodeCtx::new(&schema, &decoder);

        let decoded = LambdaExpr::try_from_proto(&node, &ctx).unwrap();
        let lambda = decoded
            .downcast_ref::<LambdaExpr>()
            .expect("decoded expr should be a LambdaExpr");

        assert_eq!(lambda.params(), &["v".to_string()]);
        // The stub decodes the body to a `Column` at index 0: the projection
        // covers exactly that index, no declared param is referenced, and an
        // identity projection leaves the body untouched.
        assert_eq!(lambda.projection(), &[0]);
        assert!(lambda.used_param_indices().is_empty());
        assert!(lambda.projected_body().eq(lambda.body()));
    }

    #[test]
    fn try_from_proto_rejects_non_lambda_node() {
        let node = column_node("a");
        let schema = Schema::empty();
        let decoder = UnreachableDecoder;
        let ctx = PhysicalExprDecodeCtx::new(&schema, &decoder);

        let err = LambdaExpr::try_from_proto(&node, &ctx).unwrap_err();
        assert!(
            matches!(err, DataFusionError::Internal(msg) if msg.contains("PhysicalExprNode is not a LambdaExpr"))
        );
    }

    #[test]
    fn try_from_proto_rejects_missing_body() {
        let node = proto_lambda_node(vec!["v".to_string()], None);
        let schema = Schema::empty();
        let decoder = UnreachableDecoder;
        let ctx = PhysicalExprDecodeCtx::new(&schema, &decoder);

        let err = LambdaExpr::try_from_proto(&node, &ctx).unwrap_err();
        assert!(
            matches!(err, DataFusionError::Internal(msg) if msg.contains("LambdaExpr is missing required field 'body'"))
        );
    }

    #[test]
    fn try_from_proto_rejects_duplicate_params() {
        let node = proto_lambda_node(
            vec!["v".to_string(), "v".to_string()],
            Some(Box::new(column_node("body"))),
        );
        let schema = Schema::empty();
        let decoder = StubDecoder::ok();
        let ctx = PhysicalExprDecodeCtx::new(&schema, &decoder);

        let err = LambdaExpr::try_from_proto(&node, &ctx).unwrap_err();
        assert!(
            matches!(err, DataFusionError::Plan(msg) if msg.contains("lambda params must be unique"))
        );
    }

    #[test]
    fn try_from_proto_propagates_body_decode_error() {
        let node =
            proto_lambda_node(vec!["v".to_string()], Some(Box::new(column_node("body"))));
        let schema = Schema::empty();
        let decoder = StubDecoder::failing_on(1);
        let ctx = PhysicalExprDecodeCtx::new(&schema, &decoder);

        let err = LambdaExpr::try_from_proto(&node, &ctx).unwrap_err();
        assert!(matches!(err, DataFusionError::Internal(msg) if msg.contains("call 1")));
    }
}
