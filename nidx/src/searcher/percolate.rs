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

use std::collections::HashMap;
use std::sync::Arc;

use aho_corasick::AhoCorasick;
use anyhow::anyhow;
use nidx_paragraph::{ParagraphSearchRequest, ParagraphSearcher, SearchAfter, SearchAfterTieBreak};
use nidx_protos::extracted_texts_request::ParagraphId;
use nidx_protos::{ExtractedTextsRequest, PercolateRequest, PercolateResponse, paragraph_result};
use nidx_text::TextSearcher;
use nidx_types::prefilter::PrefilterResult;
use tracing::{Span, instrument};
use uuid::Uuid;

use crate::errors::{NidxError, NidxResult};
use crate::metrics::searcher::{PERCOLATE_FALSE_POSITIVE_RATE, PERCOLATE_TOTAL_MATCHED_TERMS};
use crate::searcher::shard_text;

use super::index_cache::IndexCache;
use super::shards_query::shards_query;

pub async fn percolate_search(
    index_cache: Arc<IndexCache>,
    percolate_request: PercolateRequest,
    shards: Vec<Uuid>,
) -> NidxResult<Vec<PercolateResponse>> {
    shards_query(index_cache, shards, percolate_request, shard_percolate_search).await
}

#[instrument(skip_all, fields(shard_id = shard_id.to_string()))]
pub async fn shard_percolate_search(
    shard_id: Uuid,
    index_cache: Arc<IndexCache>,
    percolate_request: PercolateRequest,
) -> NidxResult<PercolateResponse> {
    let Some(indexes) = index_cache.get_shard_indexes(&shard_id).await else {
        return Err(NidxError::NotFound);
    };

    let Some(text_index_id) = indexes.text_index() else {
        return Err(NidxError::NotFound);
    };
    let text_index = index_cache.get(&text_index_id).await?;

    let Some(paragraph_index_id) = indexes.paragraph_index() else {
        return Err(NidxError::NotFound);
    };
    let paragraph_index = index_cache.get(&paragraph_index_id).await?;

    let span = Span::current();
    let mut percolate_response = tokio::task::spawn_blocking(move || {
        span.in_scope(|| {
            blocking_percolate(
                percolate_request,
                paragraph_index.as_ref().into(),
                text_index.as_ref().into(),
            )
        })
    })
    .await??;
    percolate_response.shard_ids.push(shard_id.to_string());

    Ok(percolate_response)
}

/// Batch size used in percolate queries. Increasing this will need less search rounds but result
/// sets will get bigger
const PERCOLATE_BATCH_SIZE: usize = 500;

fn blocking_percolate(
    request: PercolateRequest,
    paragraph_searcher: &ParagraphSearcher,
    text_searcher: &TextSearcher,
) -> NidxResult<PercolateResponse> {
    let mut percolate_response = PercolateResponse::default();

    let percolate_query = request.query;

    let mut cursor: Option<SearchAfter> = None;
    let mut next_page = true;
    let mut total_matched_terms = 0;

    // We want to retrieve ALL terms matching the query, thus we paginate until we find all results
    while next_page {
        let paragraph_response = paragraph_searcher
            .search(
                &ParagraphSearchRequest {
                    body: percolate_query.clone(),
                    top_k: PERCOLATE_BATCH_SIZE,
                    search_after: cursor,
                    min_score: 0.000001, // HACK: disable fuzzy fallback
                    ..Default::default()
                },
                &PrefilterResult::All,
            )
            .map_err(NidxError::from)?;

        if paragraph_response.results.is_empty() {
            break;
        }
        next_page = paragraph_response.next_page;
        total_matched_terms += paragraph_response.results.len();

        // advance the cursor to the last result on this page
        let last = paragraph_response.results.last().unwrap();
        let Some(paragraph_result::SortValue::Score(score)) = &last.sort_value else {
            return Err(NidxError::Unknown(anyhow!(
                "Paragraph result was expected to have a score sort value"
            )));
        };
        cursor = Some(SearchAfter {
            score: score.bm25,
            tie_break: SearchAfterTieBreak::KeepAfter(score.docaddr),
        });

        let mut matches: HashMap<String, usize> = HashMap::new();
        let mut labels = vec![];
        let mut paragraph_ids = vec![];

        for (i, paragraph) in paragraph_response.results.into_iter().enumerate() {
            matches.insert(paragraph.paragraph, i);
            labels.push(paragraph.labels);

            let field: Vec<_> = paragraph.field.split('/').collect();
            assert_eq!(
                field.len(),
                3,
                "field ids must be in the /{{field_type}}/{{field_name}} form"
            );
            let split = (!paragraph.split.is_empty()).then_some(paragraph.split);
            let paragraph_id = ParagraphId {
                rid: paragraph.uuid,
                field_type: field[1].to_string(),
                field_name: field[2].to_string(),
                split,
                paragraph_start: paragraph.start as u32,
                paragraph_end: paragraph.end as u32,
            };
            paragraph_ids.push(paragraph_id);
        }

        let extracted_texts = shard_text::blocking_extracted_texts(
            text_searcher,
            ExtractedTextsRequest {
                // shard id is not needed, as we're already passing the proper text index
                shard_id: String::new(),
                field_ids: vec![],
                paragraph_ids,
            },
        )?;

        let (ids, terms): (Vec<String>, Vec<String>) = extracted_texts.paragraphs.into_iter().unzip();

        // Build an Aho-Corasick automaton to match all patterns from the batch at once.
        //
        // NOTE that Aho-Corasick may be an overkill for small queries and small corpus, but wins
        // against plain string matching (using .match_indices() or similar) when queries and
        // patterns grow. If this is a concern, we could evaluate some heurístics and use one
        // approach or the other depending on query size and patterns to match
        let ac = AhoCorasick::builder()
            .ascii_case_insensitive(true)
            .build(&terms)
            .map_err(NidxError::from)?;

        for m in ac.find_iter(&percolate_query) {
            let i = m.pattern().as_usize();
            let id = ids[i].clone();
            let term = terms[i].clone();
            let labels = labels[*matches
                .get(&id)
                .expect("extracted texts always returns ids from the map")]
            .clone();
            percolate_response.terms.push(nidx_protos::percolate_response::Term {
                value: term,
                start: m.start() as u32,
                end: m.end() as u32,
                id,
                labels,
            });
        }
    }

    PERCOLATE_TOTAL_MATCHED_TERMS.observe(total_matched_terms as f64);

    let false_positive_rate = 1.0 - (percolate_response.terms.len() as f64 / total_matched_terms as f64);
    PERCOLATE_FALSE_POSITIVE_RATE.observe(false_positive_rate);

    Ok(percolate_response)
}
