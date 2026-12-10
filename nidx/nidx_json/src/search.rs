// Copyright 2021 Bosutech XXI S.L.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

use std::ops::Bound;

use tantivy::Term;
use tantivy::query::{AllQuery, BooleanQuery, FastFieldRangeQuery, Occur, Query, TermQuery};
use tantivy::schema::{Facet, Field, IndexRecordOption};

use crate::schema::JsonSchema;

#[derive(Clone)]
pub struct JsonPathFilter {
    pub field_id: String,
    pub json_path: String,
    pub predicate: JsonPredicate,
}

#[derive(Clone)]
pub enum JsonPredicate {
    Text(String),
    Boolean(bool),
    Int(i64),
    IntRange {
        lower: Option<i64>,
        upper: Option<i64>,
        lower_inclusive: bool,
        upper_inclusive: bool,
    },
    Float(f64),
    FloatRange {
        lower: Option<f64>,
        upper: Option<f64>,
        lower_inclusive: bool,
        upper_inclusive: bool,
    },
    Date(tantivy::DateTime),
    DateRange {
        lower: Option<tantivy::DateTime>,
        upper: Option<tantivy::DateTime>,
        lower_inclusive: bool,
        upper_inclusive: bool,
    },
}

#[derive(Clone)]
pub enum JsonFilterExpression {
    And(Vec<JsonFilterExpression>),
    Or(Vec<JsonFilterExpression>),
    Not(Box<JsonFilterExpression>),
    Path(JsonPathFilter),
    Facet(Facet),
}

#[derive(Clone)]
pub struct JsonSearchRequest {
    pub filter: JsonFilterExpression,
}

fn tantivy_path(filter: &JsonPathFilter) -> String {
    format!("{}.{}", filter.field_id, filter.json_path)
}

/// Converts a single `JsonPathFilter` into a Tantivy `Query`.
fn build_leaf_query(filter: &JsonPathFilter, json_field: Field) -> Box<dyn Query> {
    let path = tantivy_path(filter);

    match &filter.predicate {
        JsonPredicate::Text(val) => {
            // Use the fast field to do exact match
            let mut term = Term::from_field_json_path(json_field, &path, true);
            term.append_type_and_str(val);
            Box::new(FastFieldRangeQuery::new(
                Bound::Included(term.clone()),
                Bound::Included(term),
            ))
        }

        JsonPredicate::Boolean(val) => {
            let mut term = Term::from_field_json_path(json_field, &path, false);
            term.append_type_and_fast_value(*val);
            Box::new(TermQuery::new(term, IndexRecordOption::Basic))
        }

        JsonPredicate::Int(val) => {
            // Use the fast field to do exact match
            let mut term = Term::from_field_json_path(json_field, &path, false);
            term.append_type_and_fast_value(*val);
            Box::new(FastFieldRangeQuery::new(
                Bound::Included(term.clone()),
                Bound::Included(term),
            ))
        }

        JsonPredicate::IntRange {
            lower,
            upper,
            lower_inclusive,
            upper_inclusive,
        } => {
            let build_bound = |opt: &Option<i64>, inclusive: bool| -> Bound<Term> {
                match opt {
                    None => Bound::Unbounded,
                    Some(v) => {
                        let mut term = Term::from_field_json_path(json_field, &path, false);
                        term.append_type_and_fast_value(*v);
                        if inclusive {
                            Bound::Included(term)
                        } else {
                            Bound::Excluded(term)
                        }
                    }
                }
            };
            Box::new(FastFieldRangeQuery::new(
                build_bound(lower, *lower_inclusive),
                build_bound(upper, *upper_inclusive),
            ))
        }

        JsonPredicate::Float(val) => {
            // Use the fast field to do exact match
            let mut term = Term::from_field_json_path(json_field, &path, false);
            term.append_type_and_fast_value(*val);
            Box::new(FastFieldRangeQuery::new(
                Bound::Included(term.clone()),
                Bound::Included(term),
            ))
        }

        JsonPredicate::FloatRange {
            lower,
            upper,
            lower_inclusive,
            upper_inclusive,
        } => {
            let build_bound = |opt: &Option<f64>, inclusive: bool| -> Bound<Term> {
                match opt {
                    None => Bound::Unbounded,
                    Some(v) => {
                        let mut term = Term::from_field_json_path(json_field, &path, false);
                        term.append_type_and_fast_value(*v);
                        if inclusive {
                            Bound::Included(term)
                        } else {
                            Bound::Excluded(term)
                        }
                    }
                }
            };
            Box::new(FastFieldRangeQuery::new(
                build_bound(lower, *lower_inclusive),
                build_bound(upper, *upper_inclusive),
            ))
        }

        JsonPredicate::Date(val) => {
            // Use the fast field to do exact match
            let mut term = Term::from_field_json_path(json_field, &path, false);
            term.append_type_and_fast_value(*val);
            Box::new(FastFieldRangeQuery::new(
                Bound::Included(term.clone()),
                Bound::Included(term),
            ))
        }

        JsonPredicate::DateRange {
            lower,
            upper,
            lower_inclusive,
            upper_inclusive,
        } => {
            let build_bound = |opt: &Option<tantivy::DateTime>, inclusive: bool| -> Bound<Term> {
                match opt {
                    None => Bound::Unbounded,
                    Some(v) => {
                        let mut term = Term::from_field_json_path(json_field, &path, false);
                        term.append_type_and_fast_value(*v);
                        if inclusive {
                            Bound::Included(term)
                        } else {
                            Bound::Excluded(term)
                        }
                    }
                }
            };
            Box::new(FastFieldRangeQuery::new(
                build_bound(lower, *lower_inclusive),
                build_bound(upper, *upper_inclusive),
            ))
        }
    }
}
pub(crate) fn build_tantivy_query(expr: &JsonFilterExpression, schema: &JsonSchema) -> Box<dyn Query> {
    match expr {
        JsonFilterExpression::Path(filter) => build_leaf_query(filter, schema.json),
        JsonFilterExpression::Facet(facet) => Box::new(TermQuery::new(
            Term::from_facet(schema.facets, facet),
            IndexRecordOption::Basic,
        )),

        JsonFilterExpression::And(children) => {
            let clauses: Vec<(Occur, Box<dyn Query>)> = children
                .iter()
                .map(|child| (Occur::Must, build_tantivy_query(child, schema)))
                .collect();
            Box::new(BooleanQuery::new(clauses))
        }

        JsonFilterExpression::Or(children) => {
            let clauses: Vec<(Occur, Box<dyn Query>)> = children
                .iter()
                .map(|child| (Occur::Should, build_tantivy_query(child, schema)))
                .collect();
            Box::new(BooleanQuery::new(clauses))
        }

        JsonFilterExpression::Not(inner) => {
            // Tantivy requires at least one positive clause in a boolean query.
            // Wrap the negated sub-query with an AllQuery positive clause.
            let clauses: Vec<(Occur, Box<dyn Query>)> = vec![
                (Occur::Must, Box::new(AllQuery)),
                (Occur::MustNot, build_tantivy_query(inner, schema)),
            ];
            Box::new(BooleanQuery::new(clauses))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use tantivy::schema::OwnedValue;
    use tantivy::{Index, IndexWriter, TantivyDocument};
    use uuid::Uuid;

    use super::*;
    use crate::reader::JsonReaderService;
    use crate::schema::{JsonSchema, encode_rid};

    fn add_doc(
        writer: &mut IndexWriter,
        schema: &JsonSchema,
        uuid: Uuid,
        field_id: &str,
        json_obj: Vec<(String, OwnedValue)>,
    ) {
        let encoded = encode_rid(uuid);
        let mut doc = TantivyDocument::default();
        doc.add_bytes(schema.rid, uuid.to_string().as_bytes());
        for word in encoded.iter().copied() {
            doc.add_u64(schema.encoded_rid, word);
        }
        // Nest the JSON object under the field_id key, matching resource_indexer.rs.
        doc.add_field_value(
            schema.json,
            &OwnedValue::Object(vec![(field_id.to_string(), OwnedValue::Object(json_obj))]),
        );
        writer.add_document(doc).expect("add_document failed");
    }

    fn build_test_index() -> (JsonReaderService, Uuid, Uuid, Uuid) {
        let schema = JsonSchema::new();
        let index = Index::create_in_ram(schema.schema.clone());
        let mut writer: IndexWriter = index.writer(15_000_000).expect("writer failed");

        let apple_id = Uuid::parse_str("00000000000000000000000000000001").unwrap();
        let banana_id = Uuid::parse_str("00000000000000000000000000000002").unwrap();
        let cherry_id = Uuid::parse_str("00000000000000000000000000000003").unwrap();

        // apple: name="red apple", price=150, score=4.5, available=true
        add_doc(
            &mut writer,
            &schema,
            apple_id,
            "t/product",
            vec![
                ("name".to_string(), OwnedValue::Str("red apple".to_string())),
                ("price".to_string(), OwnedValue::I64(150)),
                ("score".to_string(), OwnedValue::F64(4.5)),
                ("available".to_string(), OwnedValue::Bool(true)),
            ],
        );

        // banana: name="green banana", price=80, score=3.2, available=false
        add_doc(
            &mut writer,
            &schema,
            banana_id,
            "t/product",
            vec![
                ("name".to_string(), OwnedValue::Str("green banana".to_string())),
                ("price".to_string(), OwnedValue::I64(80)),
                ("score".to_string(), OwnedValue::F64(3.2)),
                ("available".to_string(), OwnedValue::Bool(false)),
            ],
        );

        // cherry: name="red cherry", price=200, score=4.8, available=true
        add_doc(
            &mut writer,
            &schema,
            cherry_id,
            "t/product",
            vec![
                ("name".to_string(), OwnedValue::Str("red cherry".to_string())),
                ("price".to_string(), OwnedValue::I64(200)),
                ("score".to_string(), OwnedValue::F64(4.8)),
                ("available".to_string(), OwnedValue::Bool(true)),
            ],
        );

        writer.commit().expect("commit failed");

        let reader = index
            .reader_builder()
            .reload_policy(tantivy::ReloadPolicy::Manual)
            .try_into()
            .expect("reader failed");

        let svc = JsonReaderService { index, schema, reader };
        (svc, apple_id, banana_id, cherry_id)
    }

    fn search(svc: &JsonReaderService, expr: JsonFilterExpression) -> HashSet<Uuid> {
        let query = build_tantivy_query(&expr, &svc.schema);
        svc.search(&*query).expect("search failed").into_iter().collect()
    }

    fn path(field_id: &str, json_path: &str, predicate: JsonPredicate) -> JsonFilterExpression {
        JsonFilterExpression::Path(JsonPathFilter {
            field_id: field_id.to_string(),
            json_path: json_path.to_string(),
            predicate,
        })
    }

    #[test]
    fn paged_search_is_filtered_and_exclusive() {
        let (svc, apple, _banana, cherry) = build_test_index();
        let query = build_tantivy_query(
            &path("t/product", "available", JsonPredicate::Boolean(true)),
            &svc.schema,
        );
        assert_eq!(svc.search_page(&*query, None, 1).unwrap(), vec![apple]);
        assert_eq!(svc.search_page(&*query, Some(apple), 2).unwrap(), vec![cherry]);
        assert!(svc.search_page(&*query, Some(cherry), 2).unwrap().is_empty());
        assert!(svc.search_page(&*query, None, 0).is_err());
    }

    #[test]
    fn paged_search_deduplicates_and_orders_across_segments() {
        let schema = JsonSchema::new();
        let index = Index::create_in_ram(schema.schema.clone());
        let mut writer: IndexWriter = index.writer(15_000_000).unwrap();
        writer.set_merge_policy(Box::new(tantivy::merge_policy::NoMergePolicy));
        for batch in [[9, 1, 5], [3, 5, 7]] {
            for number in batch {
                add_doc(&mut writer, &schema, Uuid::from_u128(number), "t/product", vec![]);
            }
            writer.commit().unwrap();
        }
        let reader = index.reader().unwrap();
        let svc = JsonReaderService { index, schema, reader };
        let query = tantivy::query::AllQuery;
        let first = svc.search_page(&query, None, 3).unwrap();
        assert_eq!(first, [1, 3, 5].map(Uuid::from_u128));
        assert_eq!(
            svc.search_page(&query, first.last().copied(), 3).unwrap(),
            [7, 9].map(Uuid::from_u128)
        );
    }

    #[test]
    fn test_exact_match() {
        let (svc, apple, _banana, _cherry) = build_test_index();
        // Full stored value matches.
        let results = search(
            &svc,
            path("t/product", "name", JsonPredicate::Text("red apple".to_string())),
        );
        assert!(results.contains(&apple));
        // Partial token no longer matches (fast-field exact match, not token lookup).
        let results = search(
            &svc,
            path("t/product", "name", JsonPredicate::Text("apple".to_string())),
        );
        assert!(!results.contains(&apple));
    }

    #[test]
    fn test_int_exact() {
        let (svc, apple, banana, cherry) = build_test_index();
        let results = search(&svc, path("t/product", "price", JsonPredicate::Int(150)));
        assert!(results.contains(&apple));
        assert!(!results.contains(&banana));
        assert!(!results.contains(&cherry));
    }

    #[test]
    fn test_int_range() {
        let (svc, apple, banana, cherry) = build_test_index();
        let results = search(
            &svc,
            path(
                "t/product",
                "price",
                JsonPredicate::IntRange {
                    lower: Some(80),
                    upper: Some(150),
                    lower_inclusive: true,
                    upper_inclusive: true,
                },
            ),
        );
        assert!(results.contains(&apple));
        assert!(results.contains(&banana));
        assert!(!results.contains(&cherry));
    }

    #[test]
    fn test_int_range_unbounded_upper() {
        let (svc, apple, _banana, cherry) = build_test_index();
        let results = search(
            &svc,
            path(
                "t/product",
                "price",
                JsonPredicate::IntRange {
                    lower: Some(150),
                    upper: None,
                    lower_inclusive: true,
                    upper_inclusive: true,
                },
            ),
        );
        assert!(results.contains(&apple));
        assert!(results.contains(&cherry));
    }

    #[test]
    fn test_int_range_exclusive_bounds() {
        let (svc, apple, banana, cherry) = build_test_index();
        let results = search(
            &svc,
            path(
                "t/product",
                "price",
                JsonPredicate::IntRange {
                    lower: Some(80),
                    upper: Some(200),
                    lower_inclusive: false,
                    upper_inclusive: false,
                },
            ),
        );
        assert!(results.contains(&apple));
        assert!(!results.contains(&banana));
        assert!(!results.contains(&cherry));
    }

    #[test]
    fn test_float_exact() {
        let (svc, apple, banana, cherry) = build_test_index();
        let results = search(&svc, path("t/product", "score", JsonPredicate::Float(3.2)));
        assert!(!results.contains(&apple));
        assert!(results.contains(&banana));
        assert!(!results.contains(&cherry));
    }

    #[test]
    fn test_float_range() {
        let (svc, apple, _banana, cherry) = build_test_index();
        let results = search(
            &svc,
            path(
                "t/product",
                "score",
                JsonPredicate::FloatRange {
                    lower: Some(4.0),
                    upper: Some(5.0),
                    lower_inclusive: true,
                    upper_inclusive: true,
                },
            ),
        );
        assert!(results.contains(&apple));
        assert!(results.contains(&cherry));
    }

    #[test]
    fn test_bool_match_true() {
        let (svc, apple, _banana, cherry) = build_test_index();
        let results = search(&svc, path("t/product", "available", JsonPredicate::Boolean(true)));
        assert!(results.contains(&apple));
        assert!(results.contains(&cherry));
    }

    #[test]
    fn test_bool_match_false() {
        let (svc, _apple, banana, _cherry) = build_test_index();
        let results = search(&svc, path("t/product", "available", JsonPredicate::Boolean(false)));
        assert_eq!(results, HashSet::from([banana]));
    }

    #[test]
    fn test_and_combination() {
        let (svc, apple, _banana, _cherry) = build_test_index();
        let expr = JsonFilterExpression::And(vec![
            path("t/product", "available", JsonPredicate::Boolean(true)),
            path(
                "t/product",
                "price",
                JsonPredicate::IntRange {
                    lower: None,
                    upper: Some(150),
                    lower_inclusive: true,
                    upper_inclusive: true,
                },
            ),
        ]);
        let results = search(&svc, expr);
        assert_eq!(results, HashSet::from([apple]));
    }

    #[test]
    fn test_or_combination() {
        let (svc, _apple, banana, _cherry) = build_test_index();
        let expr = JsonFilterExpression::Or(vec![path("t/product", "available", JsonPredicate::Boolean(false))]);
        let results = search(&svc, expr);
        assert!(results.contains(&banana));
    }

    #[test]
    fn test_not_combination() {
        let (svc, apple, _banana, cherry) = build_test_index();
        let expr = JsonFilterExpression::Not(Box::new(path("t/product", "available", JsonPredicate::Boolean(false))));
        let results = search(&svc, expr);
        assert!(results.contains(&apple));
        assert!(results.contains(&cherry));
        assert!(!results.contains(&_banana));
    }

    #[test]
    fn test_nested_and_or() {
        let (svc, apple, banana, cherry) = build_test_index();
        let expr = JsonFilterExpression::Or(vec![
            JsonFilterExpression::And(vec![
                path("t/product", "available", JsonPredicate::Boolean(true)),
                path(
                    "t/product",
                    "price",
                    JsonPredicate::IntRange {
                        lower: None,
                        upper: Some(150),
                        lower_inclusive: true,
                        upper_inclusive: true,
                    },
                ),
            ]),
            path("t/product", "available", JsonPredicate::Boolean(false)),
        ]);
        let results = search(&svc, expr);
        assert!(results.contains(&apple));
        assert!(results.contains(&banana));
        assert!(!results.contains(&cherry));
    }

    fn build_date_index() -> (JsonReaderService, Uuid, Uuid, Uuid) {
        let schema = JsonSchema::new();
        let index = Index::create_in_ram(schema.schema.clone());
        let mut writer: IndexWriter = index.writer(15_000_000).expect("writer failed");

        let old_id = Uuid::parse_str("00000000000000000000000000000011").unwrap();
        let mid_id = Uuid::parse_str("00000000000000000000000000000012").unwrap();
        let new_id = Uuid::parse_str("00000000000000000000000000000013").unwrap();

        let dt = |secs: i64| OwnedValue::Date(tantivy::DateTime::from_timestamp_secs(secs));

        // old: 2020-01-01 00:00:00 UTC  (1577836800)
        add_doc(
            &mut writer,
            &schema,
            old_id,
            "t/event",
            vec![("ts".to_string(), dt(1577836800))],
        );
        // mid: 2022-06-15 00:00:00 UTC  (1655251200)
        add_doc(
            &mut writer,
            &schema,
            mid_id,
            "t/event",
            vec![("ts".to_string(), dt(1655251200))],
        );
        // new: 2024-01-01 00:00:00 UTC  (1704067200)
        add_doc(
            &mut writer,
            &schema,
            new_id,
            "t/event",
            vec![("ts".to_string(), dt(1704067200))],
        );

        writer.commit().expect("commit failed");
        let reader = index
            .reader_builder()
            .reload_policy(tantivy::ReloadPolicy::Manual)
            .try_into()
            .expect("reader failed");
        (JsonReaderService { index, schema, reader }, old_id, mid_id, new_id)
    }

    #[test]
    fn test_exact_match_text_field() {
        // Verifies that JsonPredicate::Text does a true exact match against the
        // fast-field (columnar) value — no tokenization, case-sensitive.
        let schema = JsonSchema::new();
        let index = Index::create_in_ram(schema.schema.clone());
        let mut writer: IndexWriter = index.writer(15_000_000).expect("writer failed");

        let id = Uuid::parse_str("00000000000000000000000000000099").unwrap();
        add_doc(
            &mut writer,
            &schema,
            id,
            "k/product",
            vec![("color".to_string(), OwnedValue::Str("Red Apple".to_string()))],
        );
        writer.commit().expect("commit failed");
        let reader = index
            .reader_builder()
            .reload_policy(tantivy::ReloadPolicy::Manual)
            .try_into()
            .expect("reader failed");
        let svc = JsonReaderService { index, schema, reader };

        // Exact full value matches.
        let results = search(
            &svc,
            path("k/product", "color", JsonPredicate::Text("Red Apple".to_string())),
        );
        assert!(results.contains(&id), "exact full value should match");

        // Partial token does NOT match.
        let results = search(&svc, path("k/product", "color", JsonPredicate::Text("red".to_string())));
        assert!(!results.contains(&id), "partial/lowercased token should not match");

        // Wrong case does NOT match (fast-field match is case-sensitive).
        let results = search(
            &svc,
            path("k/product", "color", JsonPredicate::Text("red apple".to_string())),
        );
        assert!(!results.contains(&id), "wrong case should not match");
    }

    #[test]
    fn test_date_exact() {
        let (svc, _old, mid, _new) = build_date_index();
        // [2021-01-01 .. 2023-01-01]
        let results = search(
            &svc,
            path(
                "t/event",
                "ts",
                JsonPredicate::Date(tantivy::DateTime::from_timestamp_secs(1655251200)),
            ),
        );
        assert_eq!(results, HashSet::from([mid]));
    }

    #[test]
    fn test_date_range_bounded() {
        let (svc, _old, mid, _new) = build_date_index();
        // [2021-01-01 .. 2023-01-01]
        let results = search(
            &svc,
            path(
                "t/event",
                "ts",
                JsonPredicate::DateRange {
                    lower: Some(tantivy::DateTime::from_timestamp_secs(1609459200)), // 2021
                    upper: Some(tantivy::DateTime::from_timestamp_secs(1672531200)), // 2023
                    lower_inclusive: true,
                    upper_inclusive: true,
                },
            ),
        );
        assert_eq!(results, HashSet::from([mid]));
    }

    #[test]
    fn test_date_range_unbounded_upper() {
        let (svc, _old, mid, new) = build_date_index();
        // [2022-01-01 .. ]
        let results = search(
            &svc,
            path(
                "t/event",
                "ts",
                JsonPredicate::DateRange {
                    lower: Some(tantivy::DateTime::from_timestamp_secs(1640995200)), // 2022
                    upper: None,
                    lower_inclusive: true,
                    upper_inclusive: true,
                },
            ),
        );
        assert!(results.contains(&mid));
        assert!(results.contains(&new));
        assert!(!results.contains(&_old));
    }

    #[test]
    fn test_date_range_unbounded_lower() {
        let (svc, old, _mid, _new) = build_date_index();
        // [ .. 2021-01-01]
        let results = search(
            &svc,
            path(
                "t/event",
                "ts",
                JsonPredicate::DateRange {
                    lower: None,
                    upper: Some(tantivy::DateTime::from_timestamp_secs(1609459200)), // 2021
                    lower_inclusive: true,
                    upper_inclusive: true,
                },
            ),
        );
        assert_eq!(results, HashSet::from([old]));
    }
}
