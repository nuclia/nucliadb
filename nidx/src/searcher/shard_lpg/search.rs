// Copyright 2021 Bosutech XXI S.L.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use nidx_json::{JsonSearcher, search::JsonSearchRequest};
use nidx_paragraph::ParagraphSearcher;
use nidx_protos::prost::*;
use nidx_protos::{
    ExtractedTextsRequest, ExtractedTextsResponse, LpgChunkHit, SearchChunksRequest, SearchChunksResponse,
    extracted_texts_request,
};
use nidx_types::prefilter::{FieldId, PrefilterResult};
use nidx_types::query_language::BooleanExpression;
use nidx_vector::{VectorSearchRequest, VectorSearcher};
use tonic::Status;
use tracing::Span;
use uuid::Uuid;

use crate::errors::{NidxError, NidxResult};
use crate::lpg::{
    FIELD, MAX_SEARCH_RESULTS, chunk_label, decode_record, matches_filter_expression, matches_properties,
    property_path, record_filter_expression, resource_id, validate_key, validate_search,
};
use crate::searcher::shard_text;

use super::{IndexCache, proto_to_json_filter};

fn candidate_window(req: &SearchChunksRequest) -> u32 {
    // RRF needs a deeper window than the final result set; filling it is normal.
    if req.text.is_some() && !req.vector.is_empty() {
        req.top_k.saturating_mul(10).clamp(100, MAX_SEARCH_RESULTS)
    } else {
        req.top_k
    }
}

fn index_search(
    req: &SearchChunksRequest,
    filter: Option<&JsonSearchRequest>,
    json: Option<&JsonSearcher>,
    paragraphs: Option<&ParagraphSearcher>,
    vectors: Option<&VectorSearcher>,
) -> NidxResult<Vec<ChunkCandidate>> {
    // Kind and property are indexed as a chunk label; the (expensive) resource
    // UUID join is only needed for property-value filters.
    let ids = match filter {
        Some(filter) => {
            let ids = json.unwrap().search(filter)?;
            if ids.is_empty() {
                return Ok(vec![]);
            }
            Some(ids)
        }
        None => None,
    };
    let label = chunk_label(req.kind.unwrap(), req.property.as_deref());
    let window = candidate_window(req);
    let mut text_hits = None;
    let mut vector_hits = None;
    std::thread::scope(|scope| {
        if let Some(text) = &req.text {
            let span = Span::current();
            let result = &mut text_hits;
            let ids = ids.as_ref();
            let label = &label;
            scope.spawn(move || {
                *result = Some(span.in_scope(|| {
                    paragraphs
                        .unwrap()
                        .lpg_search(text, label, ids, window as usize, req.min_score_keyword)
                }));
            });
        }
        if !req.vector.is_empty() {
            let span = Span::current();
            let result = &mut vector_hits;
            let ids = ids.as_ref();
            let label = &label;
            scope.spawn(move || {
                *result = Some(span.in_scope(|| {
                    let prefilter = match ids {
                        Some(ids) => PrefilterResult::Some(
                            ids.iter()
                                .map(|id| FieldId {
                                    resource_id: *id,
                                    field_id: None,
                                })
                                .collect(),
                        ),
                        None => PrefilterResult::All,
                    };
                    vectors.unwrap().search(
                        &VectorSearchRequest {
                            vector: req.vector.clone(),
                            vector_set: req.vectorset.clone(),
                            result_per_page: window as i32,
                            with_duplicates: true,
                            min_score: req.min_score_semantic,
                            filtering_formula: Some(BooleanExpression::Literal(label.clone())),
                            ..Default::default()
                        },
                        &prefilter,
                    )
                }));
            });
        }
    });
    let vector_ids = vector_hits
        .transpose()?
        .into_iter()
        .flat_map(|response| response.documents)
        .map(|hit| {
            hit.doc_id
                .map(|id| id.id)
                .ok_or_else(|| NidxError::GrpcError(Status::data_loss("missing vector ID")))
        })
        .collect::<NidxResult<Vec<_>>>()?;
    ranked_candidates(req, text_hits.transpose()?.unwrap_or_default(), vector_ids).map_err(NidxError::GrpcError)
}

#[derive(Debug, Default)]
struct ChunkCandidate {
    id: String,
    rid: String,
    field: String,
    start: usize,
    end: usize,
    text_rank: Option<u32>,
    vector_rank: Option<u32>,
}

impl ChunkCandidate {
    fn score(&self, rrf_k: u32) -> f64 {
        let k = if rrf_k == 0 { 60 } else { rrf_k } as f64;
        self.text_rank.map_or(0.0, |rank| 1.0 / (k + rank as f64))
            + self.vector_rank.map_or(0.0, |rank| 1.0 / (k + rank as f64))
    }
}

fn chunk_candidate(id: &str) -> Result<ChunkCandidate, Status> {
    let parts: Vec<_> = id.split('/').collect();
    if parts.len() != 4 || parts[1] != "t" || !parts[2].starts_with("p_") {
        return Err(Status::data_loss("invalid chunk ID"));
    }
    let rid = Uuid::parse_str(parts[0]).map_err(|_| Status::data_loss("invalid chunk resource ID"))?;
    let (start, end) = parts[3]
        .split_once('-')
        .ok_or_else(|| Status::data_loss("invalid chunk ID"))?;
    let start = start.parse().map_err(|_| Status::data_loss("invalid chunk offset"))?;
    let end = end.parse().map_err(|_| Status::data_loss("invalid chunk offset"))?;
    if start >= end {
        return Err(Status::data_loss("invalid chunk offset"));
    }
    Ok(ChunkCandidate {
        id: id.into(),
        rid: rid.simple().to_string(),
        field: format!("{}/{}", parts[1], parts[2]),
        start,
        end,
        ..Default::default()
    })
}

fn ranked_candidates(
    req: &SearchChunksRequest,
    text_ids: Vec<String>,
    vector_ids: Vec<String>,
) -> Result<Vec<ChunkCandidate>, Status> {
    let mut candidates: HashMap<String, ChunkCandidate> = HashMap::new();
    for (index, id) in text_ids.into_iter().enumerate() {
        let mut candidate = chunk_candidate(&id)?;
        candidate.text_rank = Some(index as u32 + 1);
        candidates.insert(id, candidate);
    }
    for (index, id) in vector_ids.into_iter().enumerate() {
        candidates
            .entry(id.clone())
            .or_insert(chunk_candidate(&id)?)
            .vector_rank = Some(index as u32 + 1);
    }
    let mut candidates: Vec<_> = candidates.into_values().collect();
    candidates.sort_by(|a, b| {
        b.score(req.rrf_k)
            .total_cmp(&a.score(req.rrf_k))
            .then_with(|| a.id.cmp(&b.id))
    });
    candidates.truncate(req.top_k as usize);
    Ok(candidates)
}

fn hydration_request(graph: &str, candidates: &[ChunkCandidate]) -> ExtractedTextsRequest {
    let ids: HashSet<_> = candidates.iter().map(|c| c.rid.clone()).collect();
    ExtractedTextsRequest {
        shard_id: graph.into(),
        field_ids: ids
            .into_iter()
            .map(|rid| extracted_texts_request::FieldId {
                rid,
                field_type: "a".into(),
                field_name: "lpg_record_v1".into(),
                split: None,
            })
            .collect(),
        paragraph_ids: vec![],
    }
}

fn hydrated_response(
    shard_id: &str,
    req: &SearchChunksRequest,
    candidates: Vec<ChunkCandidate>,
    texts: ExtractedTextsResponse,
) -> Result<SearchChunksResponse, Status> {
    let mut records = HashMap::new();
    let mut hits = Vec::with_capacity(candidates.len());
    let mut response_bytes = 0;
    for candidate in candidates {
        if !records.contains_key(&candidate.rid) {
            let value = texts
                .fields
                .get(&format!("{}/{FIELD}", candidate.rid))
                .filter(|value| !value.is_empty())
                .ok_or_else(|| Status::unavailable("search candidate disappeared"))?;
            let record = decode_record(value)?;
            let key = record
                .key
                .as_ref()
                .ok_or_else(|| Status::data_loss("record key missing"))?;
            validate_key(key).map_err(|_| Status::data_loss("invalid record key"))?;
            if req.kind.is_some_and(|kind| key.kind != kind)
                || resource_id(shard_id, key).map_err(|_| Status::data_loss("invalid record key"))? != candidate.rid
            {
                return Err(Status::data_loss("search candidate identity mismatch"));
            }
            let expression_matches = req
                .expression
                .as_ref()
                .map(|expression| matches_filter_expression(&record, expression))
                .transpose()?
                .unwrap_or(true);
            if !matches_properties(&record, &req.filters)? || !expression_matches {
                return Err(Status::unavailable("search candidate changed during search"));
            }
            records.insert(candidate.rid.clone(), record);
        }
        let record = &records[&candidate.rid];
        let mut matched = None;
        for (name, property) in &record.text_properties {
            if format!("t/{}", property_path(name)) != candidate.field {
                continue;
            }
            let mut start = 0;
            for (index, chunk) in property.chunks.iter().enumerate() {
                let end = start + chunk.chars().count();
                if start == candidate.start && end == candidate.end {
                    matched = Some((name.clone(), index as u32, chunk.clone()));
                    break;
                }
                start = end + 1;
            }
        }
        let (property, chunk_index, text) = matched.ok_or_else(|| Status::unavailable("stale search candidate"))?;
        if req.property.as_ref().is_some_and(|requested| requested != &property) {
            return Err(Status::data_loss("search returned unexpected property"));
        }
        let hit = LpgChunkHit {
            record: Some(record.clone()),
            property,
            chunk_index,
            text,
            score: candidate.score(req.rrf_k),
            text_rank: candidate.text_rank,
            vector_rank: candidate.vector_rank,
        };
        let size = hit.encoded_len();
        response_bytes += 1 + length_delimiter_len(size) + size;
        if response_bytes > 3 * 1024 * 1024 {
            return Err(Status::resource_exhausted("search response byte limit exceeded"));
        }
        hits.push(hit);
    }
    Ok(SearchChunksResponse { hits })
}

pub(in crate::searcher) async fn search_chunks(
    index_cache: Arc<IndexCache>,
    shard: Uuid,
    req: SearchChunksRequest,
) -> NidxResult<SearchChunksResponse> {
    validate_search(&req).map_err(NidxError::GrpcError)?;
    let filter = if req.filters.is_empty() && req.expression.is_none() {
        None
    } else {
        Some(JsonSearchRequest {
            filter: proto_to_json_filter(
                &record_filter_expression(req.kind.unwrap(), &req.filters, req.expression.as_ref())
                    .map_err(NidxError::GrpcError)?,
            )?,
        })
    };
    let indexes = index_cache.get_shard_indexes(&shard).await.ok_or(NidxError::NotFound)?;
    let json = if filter.is_some() {
        Some(
            index_cache
                .get(&indexes.json_index().ok_or(NidxError::NotFound)?)
                .await?,
        )
    } else {
        None
    };
    let paragraphs = if req.text.is_some() {
        Some(
            index_cache
                .get(&indexes.paragraph_index().ok_or(NidxError::NotFound)?)
                .await?,
        )
    } else {
        None
    };
    let vectors = if !req.vector.is_empty() {
        if req.vectorset.is_empty() {
            return Err(NidxError::invalid("Vectorset is required"));
        }
        Some(
            index_cache
                .get(&indexes.vector_index(&req.vectorset).ok_or(NidxError::NotFound)?)
                .await?,
        )
    } else {
        None
    };
    let query = req.clone();
    let span = Span::current();
    let candidates = tokio::task::spawn_blocking(move || {
        span.in_scope(|| {
            index_search(
                &query,
                filter.as_ref(),
                json.as_ref().map(|index| index.as_ref().into()),
                paragraphs.as_ref().map(|index| index.as_ref().into()),
                vectors.as_ref().map(|index| index.as_ref().into()),
            )
        })
    })
    .await??;
    if candidates.is_empty() {
        return Ok(SearchChunksResponse::default());
    }
    let texts = shard_text::extracted_texts(index_cache, hydration_request(&shard.to_string(), &candidates)).await?;
    hydrated_response(&shard.to_string(), &req, candidates, texts).map_err(NidxError::GrpcError)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine, engine::general_purpose::STANDARD};
    use nidx_protos::{LpgRecord, LpgRecordKey, LpgRecordKind, LpgTextProperty};

    fn fixture() -> (SearchChunksRequest, Vec<LpgRecord>, Vec<String>) {
        let req = SearchChunksRequest {
            tenant_id: Uuid::new_v4().to_string(),
            kind: Some(LpgRecordKind::LpgNode as i32),
            text: Some("apple".into()),
            vector: vec![1.0, 0.0, 0.0],
            property: Some("description".into()),
            top_k: 1,
            ..Default::default()
        };
        let records: Vec<_> = ["a", "b", "c"]
            .into_iter()
            .map(|id| LpgRecord {
                key: Some(LpgRecordKey {
                    kind: LpgRecordKind::LpgNode as i32,
                    id: id.into(),
                }),
                labels: vec!["Node".into()],
                text_properties: HashMap::from([(
                    "description".into(),
                    LpgTextProperty {
                        chunks: vec!["apple".into()],
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            })
            .collect();
        let ids = records
            .iter()
            .map(|record| {
                format!(
                    "{}/t/{}/0-5",
                    resource_id(&req.tenant_id, record.key.as_ref().unwrap()).unwrap(),
                    property_path("description")
                )
            })
            .collect();
        (req, records, ids)
    }

    #[test]
    fn saturated_windows_are_ranked_not_rejected_and_only_winners_are_hydrated() {
        let (mut req, records, ids) = fixture();
        // "c" wins fusion despite not leading either modality.
        let ranked = ranked_candidates(
            &req,
            vec![ids[0].clone(), ids[2].clone()],
            vec![ids[1].clone(), ids[2].clone()],
        )
        .unwrap();
        assert_eq!(ranked.len(), 1);
        assert_eq!(ranked[0].text_rank, Some(2));
        assert_eq!(ranked[0].vector_rank, Some(2));
        let hydration = hydration_request(&req.tenant_id, &ranked);
        assert_eq!(hydration.field_ids.len(), 1);
        let rid = chunk_candidate(&ids[2]).unwrap().rid;
        assert_eq!(hydration.field_ids[0].rid, rid);
        let texts = ExtractedTextsResponse {
            fields: HashMap::from([(format!("{rid}/{FIELD}"), STANDARD.encode(records[2].encode_to_vec()))]),
            ..Default::default()
        };
        let result = hydrated_response(&req.tenant_id, &req, ranked, texts).unwrap();
        assert_eq!(result.hits[0].record.as_ref().unwrap().key.as_ref().unwrap().id, "c");
        assert_eq!(result.hits[0].score, 2.0 / 62.0);
        req.vector.clear();
        let ranked = ranked_candidates(&req, ids.clone(), vec![]).unwrap();
        assert_eq!(ranked[0].id, ids[0]);
        req.text = None;
        req.vector = vec![1.0, 0.0, 0.0];
        let vector_ids: Vec<_> = (1..=1001)
            .map(|index| format!("{}/t/p_64657363/0-5", Uuid::from_u128(index).simple()))
            .collect();
        let ranked = ranked_candidates(&req, vec![], vector_ids.clone()).unwrap();
        assert_eq!(ranked[0].id, vector_ids[0]);
    }

    #[test]
    fn search_requires_kind_and_rejects_empty_properties() {
        let (mut req, _, _) = fixture();
        for kind in [None, Some(0), Some(99)] {
            req.kind = kind;
            assert_eq!(validate_search(&req).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
        for kind in [LpgRecordKind::LpgNode, LpgRecordKind::LpgEdge] {
            req.kind = Some(kind as i32);
            assert!(validate_search(&req).is_ok());
        }
        req.property = Some(" ".into());
        assert_eq!(validate_search(&req).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn final_payload_limits_and_stale_records_still_fail_explicitly() {
        let (req, mut records, ids) = fixture();
        let candidates = || ranked_candidates(&req, ids[..1].to_vec(), vec![]).unwrap();
        assert_eq!(
            hydrated_response(&req.tenant_id, &req, candidates(), ExtractedTextsResponse::default())
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
        records[0].revision = "x".repeat(3 * 1024 * 1024);
        let rid = chunk_candidate(&ids[0]).unwrap().rid;
        let texts = ExtractedTextsResponse {
            fields: HashMap::from([(format!("{rid}/{FIELD}"), STANDARD.encode(records[0].encode_to_vec()))]),
            ..Default::default()
        };
        let error = hydrated_response(&req.tenant_id, &req, candidates(), texts).unwrap_err();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        assert!(error.message().contains("response byte limit"));
        assert!(chunk_candidate("123/a/lpg/2-6").is_err());
        assert!(chunk_candidate(&ids[0].replace("0-5", "6-2")).is_err());
    }
}
