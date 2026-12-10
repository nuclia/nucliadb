// Copyright 2021 Bosutech XXI S.L.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

use std::collections::HashSet;

use base64::{Engine, engine::general_purpose::STANDARD};
use nidx_protos::prost::*;
use nidx_protos::*;
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};
use tonic::Status;
use uuid::Uuid;

pub(crate) const FIELD: &str = "a/lpg_record_v1";
pub(crate) const MAX_EXPAND_RESPONSE_BYTES: usize = 3 * 1024 * 1024;
pub(crate) const MAX_SEARCH_RESULTS: u32 = 10000;
const NAMESPACE: Uuid = Uuid::from_u128(0x958ee941_b31c_4d0b_9226_f28b07f98180);

pub(crate) fn parse_datetime(value: &str) -> Result<OffsetDateTime, Status> {
    let date = OffsetDateTime::parse(value, &Rfc3339)
        .or_else(|_| OffsetDateTime::parse(&format!("{value}Z"), &Rfc3339))
        .map_err(|_| Status::invalid_argument(format!("invalid datetime: {value:?}")))?;
    i64::try_from(date.unix_timestamp_nanos())
        .map_err(|_| Status::invalid_argument("datetime is outside the date index's supported range"))?;
    Ok(date.to_offset(UtcOffset::UTC))
}

pub(crate) fn date_timestamp(value: &str) -> Result<prost_types::Timestamp, Status> {
    let date = parse_datetime(value)?;
    Ok(prost_types::Timestamp {
        seconds: date.unix_timestamp(),
        nanos: date.nanosecond() as i32,
    })
}

pub(crate) fn property_path(name: &str) -> String {
    let hex: String = name.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
    format!("p_{hex}")
}

pub(crate) fn validate_taxonomy_path(path: &str) -> Result<(), Status> {
    if !path.starts_with('/')
        || path.chars().any(|c| c.is_control() || c == '\\')
        || (path != "/" && path[1..].split('/').any(str::is_empty))
    {
        return Err(Status::invalid_argument(
            "taxonomy paths must be absolute, with nonempty segments and no backslashes or control characters",
        ));
    }
    Ok(())
}

pub(crate) fn taxonomy_facet(property: &str, path: &str) -> Result<String, Status> {
    validate_taxonomy_path(path)?;
    let prefix = format!("/taxonomy/{}", property_path(property));
    Ok(if path == "/" { prefix } else { format!("{prefix}{path}") })
}

pub(crate) fn normalize_float_zero(value: f64) -> f64 {
    // Tantivy distinguishes signed zeros, but LPG numeric comparisons do not.
    if value == 0.0 { 0.0 } else { value }
}

/// Hierarchical label stored on every chunk paragraph and vector:
/// `/lpg/{node|edge}/{property_path}`. Facet and vector-label filters match
/// descendants, so `chunk_label(kind, None)` selects every chunk of a kind and
/// `chunk_label(kind, Some(name))` only the chunks of that property, without
/// joining against resource UUIDs.
pub(crate) fn chunk_label(kind: i32, property: Option<&str>) -> String {
    let kind = if kind == LpgRecordKind::LpgEdge as i32 {
        "edge"
    } else {
        "node"
    };
    match property {
        Some(name) => format!("/lpg/{kind}/{}", property_path(name)),
        None => format!("/lpg/{kind}"),
    }
}

pub(crate) fn validate_search(req: &SearchChunksRequest) -> Result<(), Status> {
    if !req.min_score_semantic.is_finite() || !req.min_score_keyword.is_finite() {
        return Err(Status::invalid_argument("minimum scores must be finite"));
    }
    if req.text.as_ref().is_some_and(|text| text.trim().is_empty()) || (req.text.is_none() && req.vector.is_empty()) {
        return Err(Status::invalid_argument("nonempty text or vector required"));
    }
    if !req.vector.is_empty() && (req.vector.iter().any(|v| !v.is_finite()) || req.vector.iter().all(|v| *v == 0.0)) {
        return Err(Status::invalid_argument("vector must be finite and nonzero"));
    }
    if !matches!(
        req.kind.and_then(|kind| LpgRecordKind::try_from(kind).ok()),
        Some(LpgRecordKind::LpgNode | LpgRecordKind::LpgEdge)
    ) {
        return Err(Status::invalid_argument("search kind must be LPG_NODE or LPG_EDGE"));
    }
    if req.property.as_ref().is_some_and(|property| property.trim().is_empty()) {
        return Err(Status::invalid_argument("search property must be nonempty"));
    }
    record_filter_expression(req.kind.unwrap_or_default(), &req.filters, req.expression.as_ref())?;
    if !(1..=MAX_SEARCH_RESULTS).contains(&req.top_k) {
        return Err(Status::invalid_argument("top_k must be between 1 and 10000"));
    }
    Ok(())
}

pub(crate) fn filter_expression(kind: i32, filters: &[LpgPropertyFilter]) -> Result<JsonFilterExpression, Status> {
    use json_field_path_filter::{DateRangePredicate, FloatRangePredicate, IntegerRangePredicate, Predicate};
    use json_filter_expression::{Expr, List};
    use lpg_property_filter::Predicate as Filter;
    let kind = LpgRecordKind::try_from(kind).map_err(|_| Status::invalid_argument("invalid record kind"))?;
    let path = |json_path, predicate| JsonFilterExpression {
        expr: Some(Expr::Path(JsonFieldPathFilter {
            field_id: FIELD.into(),
            json_path,
            predicate: Some(predicate),
        })),
    };
    let mut operands = Vec::new();
    if kind != LpgRecordKind::Unspecified {
        operands.push(path("kind".into(), Predicate::Int(kind as i64)));
    }
    for filter in filters {
        if let Some(Filter::TaxonomyIn(value)) = &filter.predicate {
            operands.push(JsonFilterExpression {
                expr: Some(Expr::Facet(taxonomy_facet(&filter.property, value)?)),
            });
            continue;
        }
        let predicate = match filter.predicate.as_ref() {
            Some(Filter::Text(v)) => Predicate::Text(v.clone()),
            Some(Filter::Integer(v)) => Predicate::Int(*v),
            Some(Filter::Float(v)) if v.is_finite() => Predicate::Float(normalize_float_zero(*v)),
            Some(Filter::Boolean(v)) => Predicate::Boolean(*v),
            Some(Filter::Datetime(v)) => Predicate::Date(date_timestamp(v)?),
            Some(Filter::DateRange(v)) => {
                let lower = v.lower.as_deref().map(date_timestamp).transpose()?;
                let upper = v.upper.as_deref().map(date_timestamp).transpose()?;
                if (lower.is_none() && upper.is_none())
                    || matches!((&lower, &upper), (Some(a), Some(b))
                        if (a.seconds, a.nanos) > (b.seconds, b.nanos))
                {
                    return Err(Status::invalid_argument("invalid date range filter"));
                }
                Predicate::DateRange(DateRangePredicate {
                    lower,
                    upper,
                    lower_inclusive: Some(true),
                    upper_inclusive: Some(true),
                })
            }
            Some(Filter::IntegerRange(v))
                if (v.lower.is_some() || v.upper.is_some())
                    && !matches!((v.lower, v.upper), (Some(a), Some(b)) if a > b) =>
            {
                Predicate::IntRange(IntegerRangePredicate {
                    lower: v.lower,
                    upper: v.upper,
                    lower_inclusive: Some(true),
                    upper_inclusive: Some(true),
                })
            }
            Some(Filter::FloatRange(v))
                if (v.lower.is_some() || v.upper.is_some())
                    && v.lower.is_none_or(f64::is_finite)
                    && v.upper.is_none_or(f64::is_finite)
                    && !matches!((v.lower, v.upper), (Some(a), Some(b)) if a > b) =>
            {
                Predicate::FloatRange(FloatRangePredicate {
                    lower: v.lower.map(normalize_float_zero),
                    upper: v.upper.map(normalize_float_zero),
                    lower_inclusive: Some(true),
                    upper_inclusive: Some(true),
                })
            }
            Some(Filter::Comparison(comparison)) => comparison_predicate(comparison)?,
            _ => return Err(Status::invalid_argument("invalid property filter")),
        };
        let property = property_path(&filter.property);
        let property = match &predicate {
            Predicate::Int(_) | Predicate::IntRange(_) => format!("{property}_int"),
            Predicate::Float(_) | Predicate::FloatRange(_) => format!("{property}_float"),
            _ => property,
        };
        operands.push(path(format!("properties.{property}"), predicate));
    }
    Ok(JsonFilterExpression {
        expr: Some(Expr::BoolAnd(List { operands })),
    })
}

fn comparison_predicate(comparison: &LpgPropertyComparison) -> Result<json_field_path_filter::Predicate, Status> {
    use json_field_path_filter::{DateRangePredicate, FloatRangePredicate, IntegerRangePredicate, Predicate};
    use lpg_property::Value;
    use lpg_property_comparison::Operator;

    let operator = Operator::try_from(comparison.operator)
        .map_err(|_| Status::invalid_argument("invalid property comparison operator"))?;
    if operator == Operator::LpgComparisonOperatorUnspecified {
        return Err(Status::invalid_argument("property comparison operator required"));
    }
    let value = comparison
        .value
        .as_ref()
        .and_then(|property| property.value.as_ref())
        .ok_or_else(|| Status::invalid_argument("property comparison value required"))?;
    let is_lower = matches!(operator, Operator::LpgGreaterThan | Operator::LpgGreaterThanOrEqual);
    let inclusive = matches!(operator, Operator::LpgGreaterThanOrEqual | Operator::LpgLessThanOrEqual);
    let invalid = || Status::invalid_argument("property comparisons require numeric or datetime values");
    match value {
        Value::Integer(value) => Ok(Predicate::IntRange(IntegerRangePredicate {
            lower: is_lower.then_some(*value),
            upper: (!is_lower).then_some(*value),
            lower_inclusive: is_lower.then_some(inclusive),
            upper_inclusive: (!is_lower).then_some(inclusive),
        })),
        Value::Float(value) if value.is_finite() => Ok(Predicate::FloatRange(FloatRangePredicate {
            lower: is_lower.then_some(normalize_float_zero(*value)),
            upper: (!is_lower).then_some(normalize_float_zero(*value)),
            lower_inclusive: is_lower.then_some(inclusive),
            upper_inclusive: (!is_lower).then_some(inclusive),
        })),
        Value::Datetime(value) => {
            let value = Some(date_timestamp(value)?);
            Ok(Predicate::DateRange(DateRangePredicate {
                lower: if is_lower { value.clone() } else { None },
                upper: if is_lower { None } else { value },
                lower_inclusive: is_lower.then_some(inclusive),
                upper_inclusive: (!is_lower).then_some(inclusive),
            }))
        }
        _ => Err(invalid()),
    }
}

pub(crate) fn expression_to_json(kind: i32, expression: &LpgFilterExpression) -> Result<JsonFilterExpression, Status> {
    fn convert(
        kind: i32,
        expression: &LpgFilterExpression,
        depth: usize,
        count: &mut usize,
    ) -> Result<JsonFilterExpression, Status> {
        use json_filter_expression::{Expr, List};
        use lpg_filter_expression::Expr as FilterExpr;
        if depth > 32 || *count >= 256 {
            return Err(Status::invalid_argument("filter expression exceeds complexity limits"));
        }
        *count += 1;
        match expression
            .expr
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("filter expression must not be empty"))?
        {
            FilterExpr::AndExpr(list) | FilterExpr::OrExpr(list) => {
                if list.operands.is_empty() {
                    return Err(Status::invalid_argument("logical filter expressions require operands"));
                }
                let operands = list
                    .operands
                    .iter()
                    .map(|child| convert(kind, child, depth + 1, count))
                    .collect::<Result<Vec<_>, _>>()?;
                let expr = if matches!(expression.expr.as_ref(), Some(FilterExpr::AndExpr(_))) {
                    Expr::BoolAnd(List { operands })
                } else {
                    Expr::BoolOr(List { operands })
                };
                Ok(JsonFilterExpression { expr: Some(expr) })
            }
            FilterExpr::NotExpr(negation) => {
                let operand = negation
                    .operand
                    .as_deref()
                    .ok_or_else(|| Status::invalid_argument("not filter requires an operand"))?;
                Ok(JsonFilterExpression {
                    expr: Some(Expr::BoolNot(Box::new(convert(kind, operand, depth + 1, count)?))),
                })
            }
            FilterExpr::Property(property) => filter_expression(kind, std::slice::from_ref(property)),
            FilterExpr::Label(label) => {
                if kind != LpgRecordKind::LpgNode as i32 || label.is_empty() {
                    return Err(Status::invalid_argument(
                        "label filters require node kind and a nonempty label",
                    ));
                }
                Ok(text_field_expression("labels", label))
            }
            FilterExpr::EdgeType(edge_type) => {
                if kind != LpgRecordKind::LpgEdge as i32 || edge_type.is_empty() {
                    return Err(Status::invalid_argument(
                        "edge_type filters require edge kind and a nonempty value",
                    ));
                }
                Ok(text_field_expression("edge_type", edge_type))
            }
            FilterExpr::Source(source) | FilterExpr::Target(source) => {
                if kind != LpgRecordKind::LpgEdge as i32 || source.is_empty() {
                    return Err(Status::invalid_argument(
                        "endpoint filters require edge kind and a nonempty value",
                    ));
                }
                let field = if matches!(expression.expr.as_ref(), Some(FilterExpr::Source(_))) {
                    "source"
                } else {
                    "target"
                };
                Ok(text_field_expression(field, source))
            }
        }
    }
    let mut count = 0;
    convert(kind, expression, 0, &mut count)
}

fn text_field_expression(name: &str, value: &str) -> JsonFilterExpression {
    use json_field_path_filter::Predicate;
    use json_filter_expression::Expr;
    JsonFilterExpression {
        expr: Some(Expr::Path(JsonFieldPathFilter {
            field_id: FIELD.into(),
            json_path: name.into(),
            predicate: Some(Predicate::Text(value.into())),
        })),
    }
}

pub(crate) fn record_filter_expression(
    kind: i32,
    filters: &[LpgPropertyFilter],
    expression: Option<&LpgFilterExpression>,
) -> Result<JsonFilterExpression, Status> {
    use json_filter_expression::{Expr, List};
    let mut operands = match filter_expression(kind, filters)?.expr {
        Some(Expr::BoolAnd(list)) => list.operands,
        _ => return Err(Status::internal("invalid LPG record filter")),
    };
    if let Some(expression) = expression {
        operands.push(expression_to_json(kind, expression)?);
    }
    Ok(JsonFilterExpression {
        expr: Some(Expr::BoolAnd(List { operands })),
    })
}

pub(crate) fn find_filter(req: &FindRecordsRequest) -> Result<JsonFilterExpression, Status> {
    use json_field_path_filter::Predicate;
    use json_filter_expression::{Expr, List};
    if req.kind == LpgRecordKind::Unspecified as i32 {
        return Err(Status::invalid_argument("record kind required"));
    }
    let mut expression = record_filter_expression(req.kind, &req.filters, req.expression.as_ref())?;
    let Some(Expr::BoolAnd(ref mut operands)) = expression.expr else {
        return Err(Status::internal("invalid filter expression"));
    };
    let path = |name: &str, value: &str| JsonFilterExpression {
        expr: Some(Expr::Path(JsonFieldPathFilter {
            field_id: FIELD.into(),
            json_path: name.into(),
            predicate: Some(Predicate::Text(value.into())),
        })),
    };
    for (name, value) in [
        ("labels", &req.label),
        ("source", &req.source),
        ("target", &req.target),
        ("edge_type", &req.edge_type),
    ] {
        if let Some(value) = value {
            if value.is_empty() {
                return Err(Status::invalid_argument("filter values must be nonempty"));
            }
            if name == "labels" && req.kind != LpgRecordKind::LpgNode as i32 {
                return Err(Status::invalid_argument("label filters require node kind"));
            }
            if name != "labels" && req.kind != LpgRecordKind::LpgEdge as i32 {
                return Err(Status::invalid_argument("endpoint and type filters require edge kind"));
            }
            operands.operands.push(path(name, value));
        }
    }
    if let Some(node) = &req.incident_node {
        if node.is_empty() || req.kind != LpgRecordKind::LpgEdge as i32 {
            return Err(Status::invalid_argument(
                "incident_node requires edge kind and a nonempty ID",
            ));
        }
        operands.operands.push(JsonFilterExpression {
            expr: Some(Expr::BoolOr(List {
                operands: vec![path("source", node), path("target", node)],
            })),
        });
    }
    Ok(expression)
}

pub(crate) fn validate_key(key: &LpgRecordKey) -> Result<(), Status> {
    let kind = LpgRecordKind::try_from(key.kind).map_err(|_| Status::invalid_argument("invalid record kind"))?;
    if kind == LpgRecordKind::Unspecified || key.id.is_empty() {
        return Err(Status::invalid_argument("record kind and nonempty ID required"));
    }
    Ok(())
}

pub(crate) fn resource_id(graph: &str, key: &LpgRecordKey) -> Result<String, Status> {
    validate_key(key)?;
    // The byte-length prefix and namespace are part of the persisted LPG identity format.
    let name = format!("{graph}/{}:{}:{}", key.kind, key.id.len(), key.id);
    Ok(Uuid::new_v5(&NAMESPACE, name.as_bytes()).simple().to_string())
}

pub(crate) fn expand_filter(req: &ExpandRequest) -> Result<JsonFilterExpression, Status> {
    use json_filter_expression::{Expr, List};
    let direction =
        LpgDirection::try_from(req.direction).map_err(|_| Status::invalid_argument("invalid expansion direction"))?;
    if direction == LpgDirection::Unspecified {
        return Err(Status::invalid_argument("expansion direction required"));
    }
    if req.node_ids.is_empty() || req.node_ids.len() > 1000 || req.node_ids.iter().any(String::is_empty) {
        return Err(Status::invalid_argument("node_ids requires 1-1000 nonempty IDs"));
    }
    if req.edge_types.len() > 1000 || req.edge_types.iter().any(String::is_empty) {
        return Err(Status::invalid_argument(
            "edge_types requires at most 1000 nonempty types",
        ));
    }
    if req.neighbor_label.as_ref().is_some_and(String::is_empty) {
        return Err(Status::invalid_argument("neighbor_label must be nonempty"));
    }
    if req.candidate_limit > 10000 || req.max_results > 10000 {
        return Err(Status::invalid_argument("expansion limits must not exceed 10000"));
    }
    record_filter_expression(
        LpgRecordKind::LpgNode as i32,
        &req.neighbor_filters,
        req.neighbor_expression.as_ref(),
    )?;
    let mut expression = record_filter_expression(
        LpgRecordKind::LpgEdge as i32,
        &req.edge_filters,
        req.edge_expression.as_ref(),
    )?;
    let Some(Expr::BoolAnd(ref mut operands)) = expression.expr else {
        return Err(Status::internal("invalid expansion filter"));
    };
    let text = text_field_expression;
    let mut endpoints = Vec::new();
    for id in req.node_ids.iter().collect::<HashSet<_>>() {
        if matches!(direction, LpgDirection::LpgOutgoing | LpgDirection::LpgBoth) {
            endpoints.push(text("source", id));
        }
        if matches!(direction, LpgDirection::LpgIncoming | LpgDirection::LpgBoth) {
            endpoints.push(text("target", id));
        }
    }
    operands.operands.push(JsonFilterExpression {
        expr: Some(Expr::BoolOr(List { operands: endpoints })),
    });
    if !req.edge_types.is_empty() {
        operands.operands.push(JsonFilterExpression {
            expr: Some(Expr::BoolOr(List {
                operands: req.edge_types.iter().map(|value| text("edge_type", value)).collect(),
            })),
        });
    }
    Ok(expression)
}

pub(crate) fn matches_property(record: &LpgRecord, filter: &LpgPropertyFilter) -> Result<bool, Status> {
    use lpg_property::Value;
    use lpg_property_filter::Predicate;
    let value = record
        .properties
        .get(&filter.property)
        .and_then(|property| property.value.as_ref());
    Ok(match (value, filter.predicate.as_ref()) {
        (Some(Value::Taxonomy(taxonomy)), Some(Predicate::TaxonomyIn(parent))) => {
            validate_taxonomy_path(parent)?;
            let mut matched = false;
            for path in &taxonomy.paths {
                validate_taxonomy_path(path).map_err(|_| Status::data_loss("invalid stored taxonomy path"))?;
                matched |= parent == "/"
                    || path == parent
                    || path.strip_prefix(parent).is_some_and(|suffix| suffix.starts_with('/'));
            }
            matched
        }
        (Some(Value::Datetime(a)), Some(Predicate::Datetime(b))) => parse_datetime(a)? == parse_datetime(b)?,
        (Some(Value::Datetime(a)), Some(Predicate::DateRange(b))) => {
            let date = parse_datetime(a)?;
            let lower = b.lower.as_deref().map(parse_datetime).transpose()?;
            let upper = b.upper.as_deref().map(parse_datetime).transpose()?;
            lower.is_none_or(|lower| date >= lower) && upper.is_none_or(|upper| date <= upper)
        }
        (Some(Value::Text(a)), Some(Predicate::Text(b))) => a == b,
        (Some(Value::Strings(a)), Some(Predicate::Text(b))) => a.values.contains(b),
        (Some(Value::Boolean(a)), Some(Predicate::Boolean(b))) => a == b,
        (Some(Value::Integer(a)), Some(Predicate::Integer(b))) => a == b,
        (Some(Value::Float(a)), Some(Predicate::Float(b))) => a == b,
        (Some(Value::Integer(a)), Some(Predicate::IntegerRange(b))) => {
            b.lower.is_none_or(|lower| *a >= lower) && b.upper.is_none_or(|upper| *a <= upper)
        }
        (Some(Value::Float(a)), Some(Predicate::FloatRange(b))) => {
            b.lower.is_none_or(|lower| *a >= lower) && b.upper.is_none_or(|upper| *a <= upper)
        }
        (Some(value), Some(Predicate::Comparison(comparison))) => matches_comparison(value, comparison)?,
        _ => false,
    })
}

fn matches_comparison(value: &lpg_property::Value, comparison: &LpgPropertyComparison) -> Result<bool, Status> {
    use lpg_property::Value;
    use lpg_property_comparison::Operator;
    let operator = Operator::try_from(comparison.operator)
        .map_err(|_| Status::invalid_argument("invalid property comparison operator"))?;
    if operator == Operator::LpgComparisonOperatorUnspecified {
        return Err(Status::invalid_argument("property comparison operator required"));
    }
    let other = comparison
        .value
        .as_ref()
        .and_then(|property| property.value.as_ref())
        .ok_or_else(|| Status::invalid_argument("property comparison value required"))?;
    let compare = |ordering: std::cmp::Ordering| match operator {
        Operator::LpgGreaterThan => ordering == std::cmp::Ordering::Greater,
        Operator::LpgGreaterThanOrEqual => ordering != std::cmp::Ordering::Less,
        Operator::LpgLessThan => ordering == std::cmp::Ordering::Less,
        Operator::LpgLessThanOrEqual => ordering != std::cmp::Ordering::Greater,
        Operator::LpgComparisonOperatorUnspecified => false,
    };
    match (value, other) {
        (Value::Integer(left), Value::Integer(right)) => Ok(compare(left.cmp(right))),
        (Value::Float(left), Value::Float(right)) if left.is_finite() && right.is_finite() => {
            Ok(left.partial_cmp(right).is_some_and(compare))
        }
        (Value::Datetime(left), Value::Datetime(right)) => {
            Ok(compare(parse_datetime(left)?.cmp(&parse_datetime(right)?)))
        }
        _ => Err(Status::invalid_argument(
            "property comparison values must have matching numeric or datetime types",
        )),
    }
}

pub(crate) fn matches_properties(record: &LpgRecord, filters: &[LpgPropertyFilter]) -> Result<bool, Status> {
    for filter in filters {
        if !matches_property(record, filter)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn matches_filter_expression(record: &LpgRecord, expression: &LpgFilterExpression) -> Result<bool, Status> {
    use lpg_filter_expression::Expr;
    match expression
        .expr
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("filter expression must not be empty"))?
    {
        Expr::AndExpr(list) => {
            for operand in &list.operands {
                if !matches_filter_expression(record, operand)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Expr::OrExpr(list) => {
            for operand in &list.operands {
                if matches_filter_expression(record, operand)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Expr::NotExpr(negation) => {
            let operand = negation
                .operand
                .as_deref()
                .ok_or_else(|| Status::invalid_argument("not filter requires an operand"))?;
            Ok(!matches_filter_expression(record, operand)?)
        }
        Expr::Property(filter) => matches_property(record, filter),
        Expr::Label(label) => Ok(record.labels.contains(label)),
        Expr::EdgeType(edge_type) => Ok(record.edge_type.as_ref() == Some(edge_type)),
        Expr::Source(source) => Ok(record.source.as_ref() == Some(source)),
        Expr::Target(target) => Ok(record.target.as_ref() == Some(target)),
    }
}

pub(crate) fn validate_shortest_path(req: &ShortestPathRequest) -> Result<(), Status> {
    if req.source.is_empty() || req.target.is_empty() {
        return Err(Status::invalid_argument("source and target must be nonempty"));
    }
    LpgNodeFilterScope::try_from(req.node_filter_scope)
        .map_err(|_| Status::invalid_argument("invalid node filter scope"))?;
    expand_filter(&ExpandRequest {
        node_ids: vec![req.source.clone()],
        direction: req.direction,
        edge_types: req.edge_types.clone(),
        edge_filters: req.edge_filters.clone(),
        neighbor_label: req.node_label.clone(),
        neighbor_filters: req.node_filters.clone(),
        edge_expression: req.edge_expression.clone(),
        neighbor_expression: req.node_expression.clone(),
        ..Default::default()
    })?;
    if req.max_hops > 64 || req.max_visited_nodes > 10000 || req.max_examined_edges > 100000 {
        return Err(Status::invalid_argument(
            "shortest path limits exceed supported maximums",
        ));
    }
    Ok(())
}

pub(crate) fn decode_record(value: &str) -> Result<LpgRecord, Status> {
    let bytes = STANDARD
        .decode(value)
        .map_err(|_| Status::data_loss("invalid LPG envelope"))?;
    LpgRecord::decode(bytes.as_slice()).map_err(|_| Status::data_loss("invalid LPG record"))
}

pub(crate) fn records_from_texts(
    ids: &[String],
    keys: &[LpgRecordKey],
    texts: &ExtractedTextsResponse,
) -> Result<GetRecordsResponse, Status> {
    let mut records = Vec::new();
    for (rid, key) in ids.iter().zip(keys) {
        if let Some(value) = texts.fields.get(&format!("{rid}/{FIELD}")).filter(|v| !v.is_empty()) {
            let record = decode_record(value)?;
            if record.key.as_ref() != Some(key) {
                return Err(Status::data_loss("LPG record key mismatch"));
            }
            records.push(record);
        }
    }
    Ok(GetRecordsResponse { records })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn taxonomy_paths_and_membership_are_segment_aware_and_typed() {
        for path in [
            "",
            "relative/path",
            "//animal",
            "/animal/",
            "/animal//mammal",
            "/a\\b",
            "/a\0b",
        ] {
            assert!(validate_taxonomy_path(path).is_err(), "{path:?}");
        }
        let record = LpgRecord {
            properties: HashMap::from([
                (
                    "classification".into(),
                    LpgProperty {
                        value: Some(lpg_property::Value::Taxonomy(LpgTaxonomy {
                            paths: vec!["/animal/mammal/lion".into(), "/evaluated/vulnerable".into()],
                        })),
                    },
                ),
                (
                    "ordinary".into(),
                    LpgProperty {
                        value: Some(lpg_property::Value::Strings(LpgStringList {
                            values: vec!["/animal/mammal/lion".into()],
                        })),
                    },
                ),
            ]),
            ..Default::default()
        };
        for (property, parent, expected) in [
            ("classification", "/", true),
            ("classification", "/animal", true),
            ("classification", "/animal/mammal/lion", true),
            ("classification", "/evaluated", true),
            ("classification", "/anim", false),
            ("classification", "/Animal", false),
            ("classification", "/animal/mammal/lion/cub", false),
            ("ordinary", "/animal", false),
            ("missing", "/animal", false),
        ] {
            let filter = LpgPropertyFilter {
                property: property.into(),
                predicate: Some(lpg_property_filter::Predicate::TaxonomyIn(parent.into())),
            };
            assert_eq!(
                matches_property(&record, &filter).unwrap(),
                expected,
                "{property}: {parent}"
            );
            assert!(filter_expression(LpgRecordKind::LpgNode as i32, &[filter]).is_ok());
        }
        assert_ne!(
            taxonomy_facet("a/b", "/animal").unwrap(),
            taxonomy_facet("a", "/b/animal").unwrap()
        );
        assert!(
            filter_expression(
                LpgRecordKind::LpgNode as i32,
                &[LpgPropertyFilter {
                    property: "classification".into(),
                    predicate: Some(lpg_property_filter::Predicate::TaxonomyIn("/animal/".into())),
                }]
            )
            .is_err()
        );
    }

    #[test]
    fn recursive_filters_support_not_and_strict_comparisons() {
        use lpg_filter_expression::{Expr, List, Negation};
        use lpg_property_comparison::Operator;

        let property_filter = |operator| LpgFilterExpression {
            expr: Some(Expr::Property(LpgPropertyFilter {
                property: "age".into(),
                predicate: Some(lpg_property_filter::Predicate::Comparison(LpgPropertyComparison {
                    operator: operator as i32,
                    value: Some(LpgProperty {
                        value: Some(lpg_property::Value::Integer(30)),
                    }),
                })),
            })),
        };
        let record = LpgRecord {
            labels: vec!["Person".into()],
            properties: HashMap::from([(
                "age".into(),
                LpgProperty {
                    value: Some(lpg_property::Value::Integer(30)),
                },
            )]),
            ..Default::default()
        };
        assert!(!matches_filter_expression(&record, &property_filter(Operator::LpgGreaterThan)).unwrap());
        assert!(matches_filter_expression(&record, &property_filter(Operator::LpgGreaterThanOrEqual)).unwrap());

        let missing_property = LpgFilterExpression {
            expr: Some(Expr::Property(LpgPropertyFilter {
                property: "active".into(),
                predicate: Some(lpg_property_filter::Predicate::Boolean(true)),
            })),
        };
        let expression = LpgFilterExpression {
            expr: Some(Expr::AndExpr(List {
                operands: vec![
                    LpgFilterExpression {
                        expr: Some(Expr::Label("Person".into())),
                    },
                    LpgFilterExpression {
                        expr: Some(Expr::NotExpr(Box::new(Negation {
                            operand: Some(Box::new(missing_property)),
                        }))),
                    },
                ],
            })),
        };
        assert!(matches_filter_expression(&record, &expression).unwrap());
        assert!(expression_to_json(LpgRecordKind::LpgNode as i32, &expression).is_ok());
        assert!(expression_to_json(LpgRecordKind::LpgEdge as i32, &expression).is_err());
    }

    #[test]
    fn resource_ids_match_dataset_projection() {
        let graph = "01234567-89ab-cdef-0123-456789abcdef";
        for (kind, id, expected) in [
            (LpgRecordKind::LpgNode, "P00000000", "b2594c29a767546b8db6c00e029ab35e"),
            (
                LpgRecordKind::LpgEdge,
                "E0000000000",
                "223df46e7f3551eeb4acd43fc29e6c76",
            ),
        ] {
            let key = LpgRecordKey {
                kind: kind as i32,
                id: id.into(),
            };
            assert_eq!(resource_id(graph, &key).unwrap(), expected);
            assert_ne!(resource_id("another-graph", &key).unwrap(), expected);
        }
        let key = LpgRecordKey {
            kind: LpgRecordKind::LpgNode as i32,
            id: "猫".into(),
        };
        let edge = LpgRecordKey {
            kind: LpgRecordKind::LpgEdge as i32,
            ..key.clone()
        };
        assert_eq!(resource_id(graph, &key).unwrap(), "b33e36a2918355b4a3dd5243e904df9b");
        assert_ne!(resource_id(graph, &key).unwrap(), resource_id(graph, &edge).unwrap());
    }

    #[test]
    fn reads_preserve_order_duplicates_and_record_kind() {
        let node_key = LpgRecordKey {
            kind: LpgRecordKind::LpgNode as i32,
            id: "same/id 🦊".into(),
        };
        let edge_key = LpgRecordKey {
            kind: LpgRecordKind::LpgEdge as i32,
            id: node_key.id.clone(),
        };
        let node = LpgRecord {
            key: Some(node_key.clone()),
            labels: vec!["Node".into()],
            ..Default::default()
        };
        let edge = LpgRecord {
            key: Some(edge_key.clone()),
            source: Some(node_key.id.clone()),
            target: Some(node_key.id.clone()),
            edge_type: Some("loop".into()),
            ..Default::default()
        };
        let keys = vec![
            edge_key,
            LpgRecordKey {
                id: "missing".into(),
                ..node_key.clone()
            },
            node_key.clone(),
            node_key,
        ];
        let node_id = Uuid::new_v4().simple().to_string();
        let ids = vec![
            Uuid::new_v4().simple().to_string(),
            Uuid::new_v4().simple().to_string(),
            node_id.clone(),
            node_id,
        ];
        let texts = ExtractedTextsResponse {
            fields: [
                (format!("{}/{FIELD}", ids[0]), STANDARD.encode(edge.encode_to_vec())),
                (format!("{}/{FIELD}", ids[2]), STANDARD.encode(node.encode_to_vec())),
            ]
            .into(),
            ..Default::default()
        };
        assert_eq!(
            records_from_texts(&ids, &keys, &texts).unwrap().records,
            vec![edge, node.clone(), node]
        );
        assert!(records_from_texts(&[], &[], &texts).unwrap().records.is_empty());
    }

    #[test]
    fn corrupt_or_mismatched_records_are_data_loss() {
        let key = LpgRecordKey {
            kind: LpgRecordKind::LpgNode as i32,
            id: "node".into(),
        };
        let ids = vec!["rid".into()];
        let keys = vec![key.clone()];
        let field = format!("rid/{FIELD}");
        for value in [
            "!invalid base64".into(),
            STANDARD.encode([0xff]),
            STANDARD.encode(
                LpgRecord {
                    key: Some(LpgRecordKey {
                        id: "other".into(),
                        ..key
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
        ] {
            let texts = ExtractedTextsResponse {
                fields: [(field.clone(), value)].into(),
                ..Default::default()
            };
            assert_eq!(
                records_from_texts(&ids, &keys, &texts).unwrap_err().code(),
                tonic::Code::DataLoss
            );
        }
    }
}
