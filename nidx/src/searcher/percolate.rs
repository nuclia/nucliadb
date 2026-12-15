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

use std::sync::Arc;

use nidx_paragraph::{ParagraphSearchRequest, ParagraphSearcher};
use nidx_protos::extracted_texts_request::ParagraphId;
use nidx_protos::{ExtractedTextsRequest, PercolateRequest, PercolateResponse};
use nidx_types::prefilter::PrefilterResult;
use tracing::{Span, instrument};
use uuid::Uuid;

use crate::errors::{NidxError, NidxResult};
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
    let normalized_query = percolate_request.query.to_lowercase();

    let Some(indexes) = index_cache.get_shard_indexes(&shard_id).await else {
        return Err(NidxError::NotFound);
    };

    let Some(paragraph_index) = indexes.paragraph_index() else {
        return Err(NidxError::NotFound);
    };
    let paragraph_index = index_cache.get(&paragraph_index).await?;

    let span = Span::current();
    let matching_terms = tokio::task::spawn_blocking(move || {
        span.in_scope(|| {
            let searcher: &ParagraphSearcher = paragraph_index.as_ref().into();
            let results = searcher
                .search(
                    &ParagraphSearchRequest {
                        body: percolate_request.query.clone(),
                        // TODO: implement batches
                        top_k: 100,
                        ..Default::default()
                    },
                    &PrefilterResult::All,
                )
                .map_err(NidxError::from)?;

            let mut paragraph_ids = vec![];
            for paragraph in results.results {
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

            Ok::<Vec<ParagraphId>, NidxError>(paragraph_ids)
        })
    })
    .await??;

    let extracted_texts = shard_text::extracted_texts(
        Arc::clone(&index_cache),
        ExtractedTextsRequest {
            shard_id: shard_id.to_string(),
            field_ids: vec![],
            paragraph_ids: matching_terms,
        },
    )
    .await?;

    let mut terms = vec![];
    for (_, term) in extracted_texts.paragraphs {
        if normalized_query.contains(&term.to_lowercase()) {
            terms.push(term);
        }
    }

    Ok(PercolateResponse {
        // REVIEW (TODO): validate multi-shard works
        shard_ids: vec![shard_id.to_string()],
        terms,
    })
}
