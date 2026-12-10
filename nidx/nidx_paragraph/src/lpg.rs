// Copyright 2021 Bosutech XXI S.L.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

use std::collections::HashSet;

use tantivy::{
    TantivyDocument, Term,
    collector::TopDocs,
    query::{BooleanQuery, ConstScoreQuery, Query, TermQuery},
    schema::{Facet, IndexRecordOption, Value},
};
use uuid::Uuid;

use crate::{ParagraphSearcher, query_parser::Parser, set_query::SetQuery};

impl ParagraphSearcher {
    /// Keyword search over LPG chunks carrying `label` (a `/lpg/{kind}[/{property}]`
    /// facet; descendants match). `resource_ids`, when given, further restricts
    /// hits to those resources; this join is expensive for large sets, so
    /// callers only pass it for property-value filters.
    #[tracing::instrument(name = "paragraph::lpg_search", skip_all)]
    pub fn lpg_search(
        &self,
        text: &str,
        label: &str,
        resource_ids: Option<&HashSet<Uuid>>,
        limit: usize,
        min_score: f32,
    ) -> anyhow::Result<Vec<String>> {
        anyhow::ensure!(limit > 0, "LPG search limit must be positive");
        anyhow::ensure!(min_score.is_finite(), "LPG minimum score must be finite");
        if resource_ids.is_some_and(HashSet::is_empty) {
            return Ok(vec![]);
        }
        let schema = &self.reader.schema;
        let parsed = Parser::new_with_schema(schema).last_fuzzy_term_as_prefix().parse(text);
        let label = Facet::from_text(label).map_err(|e| anyhow::anyhow!("invalid LPG label: {e}"))?;
        let resource_ids =
            resource_ids.map(|ids| SetQuery::new(schema.uuid, ids.iter().map(|id| id.simple().to_string())));
        let filter = || -> Box<dyn Query> {
            let mut filters: Vec<Box<dyn Query>> = vec![Box::new(TermQuery::new(
                Term::from_facet(schema.facets, &label),
                IndexRecordOption::Basic,
            ))];
            if let Some(ids) = &resource_ids {
                filters.push(Box::new(ids.clone()));
            }
            Box::new(ConstScoreQuery::new(Box::new(BooleanQuery::intersection(filters)), 0.0))
        };
        let searcher = self.reader.reader.searcher();
        let search = |query: Box<dyn Query>| -> anyhow::Result<Vec<String>> {
            let query = BooleanQuery::intersection(vec![query, filter()]);
            searcher
                .search(&query, &TopDocs::with_limit(limit).order_by_score())?
                .into_iter()
                .filter(|(score, _)| *score >= min_score)
                .map(|(_, address)| {
                    let doc: TantivyDocument = searcher.doc(address)?;
                    doc.get_first(schema.paragraph)
                        .and_then(|value| value.as_str())
                        .map(str::to_owned)
                        .ok_or_else(|| anyhow::anyhow!("LPG chunk identity missing"))
                })
                .collect()
        };
        let hits = search(parsed.keyword)?;
        if hits.is_empty() && min_score == 0.0 {
            search(parsed.fuzzy)
        } else {
            Ok(hits)
        }
    }
}
