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
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use tantivy::index::Index;
use tantivy::query::*;
use tantivy::schema::{Facet, IndexRecordOption};
use tantivy::{DocId, InvertedIndexReader, Term};

use nidx_protos::StreamRequest;
use nidx_types::prefilter::{FilterOperator, PrefilterResult};
use nidx_types::query_language::BooleanExpression;

use crate::query_io::translate_expression;
use crate::query_parser::{ParsedQuery, Parser};
use crate::request_types::{ParagraphSearchRequest, ParagraphSuggestRequest};
use crate::schema::ParagraphSchema;
use crate::set_query::SetQuery;

// Used to identify the terms matched by tantivy
#[derive(Default)]
pub struct TermCollector {
    exact_terms: HashSet<String>,
    fuzzy_terms: HashMap<DocId, Vec<(Arc<InvertedIndexReader>, u64)>>,
}

impl TermCollector {
    pub fn new() -> TermCollector {
        TermCollector::default()
    }

    pub fn log_exact_term(&mut self, term: String) {
        self.exact_terms.insert(term);
    }

    pub fn exact_terms(self) -> Vec<String> {
        self.exact_terms.into_iter().collect()
    }

    pub fn log_fuzzy_term(&mut self, doc: DocId, data: (Arc<InvertedIndexReader>, u64)) {
        self.fuzzy_terms.entry(doc).or_default().push(data);
    }

    pub fn get_fuzzy_terms(&self, doc: DocId) -> Vec<String> {
        let mut terms = Vec::new();
        for (index, term) in self.fuzzy_terms.get(&doc).iter().flat_map(|v| v.iter()).cloned() {
            let term_dict = index.terms();
            let mut term_s = vec![];
            let found = term_dict.ord_to_term(term, &mut term_s).unwrap_or(false);
            let elem = if found { term_s } else { vec![] };
            match String::from_utf8(elem).ok() {
                Some(v) if v.len() > 2 => terms.push(v),
                _ => (),
            }
        }
        terms
    }
}

#[derive(Clone)]
pub struct SharedTermC(Arc<Mutex<TermCollector>>);
impl SharedTermC {
    pub fn from(termc: TermCollector) -> SharedTermC {
        SharedTermC(Arc::new(Mutex::new(termc)))
    }
    pub fn get_termc(&self) -> TermCollector {
        std::mem::take(&mut self.0.lock().unwrap())
    }
    pub fn set_termc(&self, termc: TermCollector) {
        *self.0.lock().unwrap() = termc;
    }
}

fn filter_query(
    schema: &ParagraphSchema,
    prefilter: &PrefilterResult,
    paragraph_formula: &Option<BooleanExpression<String>>,
    operator: FilterOperator,
) -> Option<Box<dyn Query>> {
    let mut filter_terms = vec![];
    let occur = match operator {
        FilterOperator::Or => Occur::Should,
        FilterOperator::And => Occur::Must,
    };

    // Paragraph filter
    if let Some(formula) = &paragraph_formula {
        let query = translate_expression(formula, schema);
        filter_terms.push((occur, query));
    }

    // Prefilter
    if let PrefilterResult::Some(field_keys) = prefilter {
        // Field-granular entries match against field_uuid; resource-granular
        // entries (field_id = None) match against the uuid field directly.
        let field_terms: Vec<_> = field_keys
            .iter()
            .filter_map(|x| {
                x.field_id
                    .as_ref()
                    .map(|fid| format!("{}{}", x.resource_id.simple(), fid))
            })
            .collect();
        let resource_terms: Vec<_> = field_keys
            .iter()
            .filter(|x| x.field_id.is_none())
            .map(|x| x.resource_id.simple().to_string())
            .collect();

        let mut prefilter_clauses: Vec<(Occur, Box<dyn Query>)> = vec![];
        if !field_terms.is_empty() {
            prefilter_clauses.push((
                Occur::Should,
                Box::new(SetQuery::new(schema.field_uuid, field_terms.into_iter())),
            ));
        }
        if !resource_terms.is_empty() {
            prefilter_clauses.push((
                Occur::Should,
                Box::new(SetQuery::new(schema.uuid, resource_terms.into_iter())),
            ));
        }
        if !prefilter_clauses.is_empty() {
            filter_terms.push((occur, Box::new(BooleanQuery::new(prefilter_clauses))));
        }
    }

    if !filter_terms.is_empty() {
        Some(Box::new(BooleanQuery::new(filter_terms)))
    } else {
        None
    }
}

pub fn suggest_query(
    request: &ParagraphSuggestRequest,
    prefilter: &PrefilterResult,
    schema: &ParagraphSchema,
) -> (Box<dyn Query>, SharedTermC, Option<Box<dyn Query>>) {
    let query = &request.body;
    let parser = Parser::new_with_schema(schema).last_fuzzy_term_as_prefix();
    let ParsedQuery {
        keyword,
        fuzzy,
        term_collector,
    } = parser.parse(query);

    let mut originals = vec![(Occur::Must, keyword)];
    let mut fuzzies = vec![];
    let has_fuzzy = fuzzy.is_some();
    if let Some(fuzzy) = fuzzy {
        fuzzies.push((Occur::Must, fuzzy));
    }

    let term = Term::from_field_u64(schema.repeated_in_field, 0);
    let term_query = TermQuery::new(term, IndexRecordOption::Basic);
    if has_fuzzy {
        fuzzies.push((Occur::Must, Box::new(term_query.clone())));
    }
    originals.push((Occur::Must, Box::new(term_query)));

    let filter_query = filter_query(schema, prefilter, &request.filtering_formula, request.filter_operator);
    if let Some(query) = filter_query {
        originals.push((Occur::Must, query.box_clone()));
        if has_fuzzy {
            fuzzies.push((Occur::Must, query));
        }
    }

    if originals.len() == 1 && originals[0].1.is::<AllQuery>() {
        let original = originals.pop().unwrap().1;
        (original, term_collector, None)
    } else {
        let original = Box::new(BooleanQuery::new(originals));
        let fuzzied: Option<Box<dyn Query>> = if has_fuzzy {
            Some(Box::new(BoostQuery::new(Box::new(BooleanQuery::new(fuzzies)), 0.5)))
        } else {
            None
        };
        (original, term_collector, fuzzied)
    }
}

pub fn search_query(
    request: &ParagraphSearchRequest,
    prefilter: &PrefilterResult,
    index: &Index,
    schema: &ParagraphSchema,
) -> (Box<dyn Query>, SharedTermC, Option<Box<dyn Query>>) {
    let query = &request.body;
    let parser = Parser::new_with_schema(schema).last_fuzzy_term_as_prefix();
    let ParsedQuery {
        keyword,
        fuzzy,
        term_collector,
    } = parser.parse(query);

    let mut keyword_subqueries = vec![(Occur::Must, keyword)];
    let has_fuzzy = fuzzy.is_some();
    let mut fuzzy_subqueries = vec![];
    if let Some(fuzzy) = fuzzy {
        fuzzy_subqueries.push((Occur::Must, fuzzy));
    }

    if let Some(advanced_query) = &request.advanced_query {
        // The advanced query allow users to leverage tantivy grammar in our system. We are not
        // interested in failing here, so we use the lenient parser and ignore errors
        let parser = QueryParser::for_index(index, vec![schema.text]);
        let (advanced_query, _errors) = parser.parse_query_lenient(advanced_query);

        if has_fuzzy {
            fuzzy_subqueries.push((Occur::Must, advanced_query.box_clone()));
        }
        keyword_subqueries.push((Occur::Must, advanced_query));
    }

    let filter_query = filter_query(schema, prefilter, &request.filtering_formula, request.filter_operator);
    if let Some(query) = filter_query {
        keyword_subqueries.push((Occur::Must, query.box_clone()));
        if has_fuzzy {
            fuzzy_subqueries.push((Occur::Must, query));
        }
    }

    if request.skip_duplicates {
        let term = Term::from_field_u64(schema.repeated_in_field, 0);
        let term_query = TermQuery::new(term, IndexRecordOption::Basic);
        if has_fuzzy {
            fuzzy_subqueries.push((Occur::Must, Box::new(term_query.clone())));
        }
        keyword_subqueries.push((Occur::Must, Box::new(term_query)))
    }

    let keyword = if keyword_subqueries.len() == 1 {
        keyword_subqueries.pop().unwrap().1
    } else {
        // we don't check empty as there's always 1 element
        Box::new(BooleanQuery::new(keyword_subqueries))
    };
    let fuzzy: Option<Box<dyn Query>> = if has_fuzzy {
        if fuzzy_subqueries.len() == 1 {
            Some(fuzzy_subqueries.pop().unwrap().1)
        } else {
            // we don't check empty as there's always 1 element
            Some(Box::new(BoostQuery::new(
                Box::new(BooleanQuery::new(fuzzy_subqueries)),
                // REVIEW: arbitrary fuzzy boost, why do we have this value?
                0.5,
            )))
        }
    } else {
        None
    };

    (keyword, term_collector, fuzzy)
}

pub fn streaming_query(schema: &ParagraphSchema, request: &StreamRequest) -> Box<dyn Query> {
    let mut queries: Vec<(Occur, Box<dyn Query>)> = vec![];
    queries.push((Occur::Must, Box::new(AllQuery)));
    request
        .filter
        .iter()
        .flat_map(|f| f.labels.iter())
        .flat_map(|facet_key| Facet::from_text(facet_key).ok().into_iter())
        .for_each(|facet| {
            let facet_term = Term::from_facet(schema.facets, &facet);
            let facet_term_query = TermQuery::new(facet_term, IndexRecordOption::Basic);
            queries.push((Occur::Must, Box::new(facet_term_query)));
        });
    Box::new(BooleanQuery::new(queries))
}
