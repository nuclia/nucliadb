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
use std::time::SystemTime;

use macro_rules_attribute::apply;
use nidx::db_test;
use nidx::metadata::Pool;
use tonic::Request;

use nidx_protos::NewShardRequest;
use nidx_protos::prost_types::Timestamp;
use nidx_protos::{IndexParagraph, IndexParagraphs, PercolateRequest, Resource, ResourceId, VectorIndexConfig};

use crate::common::services::NidxFixture;

#[apply(db_test!)]
async fn test_percolate_queries(pool: Pool) -> Result<(), Box<dyn std::error::Error>> {
    let mut fixture = NidxFixture::new(pool).await?;

    let new_shard_response = fixture
        .api_client
        .new_shard(Request::new(NewShardRequest {
            kbid: "aabbccddeeff11223344556677889900".to_string(),
            vectorsets_configs: HashMap::from([(
                "english".to_string(),
                VectorIndexConfig {
                    vector_dimension: Some(3),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }))
        .await?;
    let shard_id = &new_shard_response.get_ref().id;

    // Add a resource with vectors
    let resource = create_resource(shard_id.to_string());
    let rid = resource.resource.as_ref().unwrap().uuid.clone();
    fixture.index_resource(shard_id, resource).await?;

    fixture.wait_sync().await;

    // Search

    // Exact term
    let percolate_request = PercolateRequest {
        shard_ids: vec![shard_id.clone()],
        query: "Legal counsel".to_string(),
    };
    let results = fixture
        .searcher_client
        .percolate(Request::new(percolate_request))
        .await?
        .into_inner();
    assert_eq!(
        results.terms,
        [nidx_protos::percolate_response::Term {
            value: "Legal counsel".to_string(),
            start: 0,
            end: 13,
            id: format!("{rid}/a/lawyer/16-29"),
            labels: vec!["/l/legal-counsel".to_string()],
        },],
        "{:#?}",
        results.terms
    );

    // weirdly-cased term
    let percolate_request = PercolateRequest {
        shard_ids: vec![shard_id.clone()],
        query: "DoCtOr".to_string(),
    };
    let results = fixture
        .searcher_client
        .percolate(Request::new(percolate_request))
        .await?
        .into_inner();
    assert_eq!(
        results.terms,
        [nidx_protos::percolate_response::Term {
            value: "Doctor".to_string(),
            start: 0,
            end: 6,
            id: format!("{rid}/a/doctor/0-6"),
            labels: vec!["/l/doctor".to_string()],
        }],
        "{:#?}",
        results.terms
    );

    // Percolate with exact terms
    let percolate_request = PercolateRequest {
        shard_ids: vec![shard_id.clone()],
        query: "Yesterday, my teacher told me I should visit a medical professional".to_string(),
    };
    let results = fixture
        .searcher_client
        .percolate(Request::new(percolate_request))
        .await?
        .into_inner();
    assert_eq!(
        results.terms,
        [
            nidx_protos::percolate_response::Term {
                value: "Teacher".to_string(),
                start: 14,
                end: 21,
                id: format!("{rid}/a/teacher/0-7"),
                labels: vec!["/l/teacher".to_string()],
            },
            nidx_protos::percolate_response::Term {
                value: "Medical professional".to_string(),
                start: 47,
                end: 67,
                id: format!("{rid}/a/doctor/17-37"),
                labels: vec!["/l/medical-professional".to_string()],
            }
        ],
        "{:#?}",
        results.terms
    );

    // Percolate with repeated terms
    let percolate_request = PercolateRequest {
        shard_ids: vec![shard_id.clone()],
        query: "Yesterday, my teacher told another teacher that his teacher was once a doctor".to_string(),
    };
    let results = fixture
        .searcher_client
        .percolate(Request::new(percolate_request))
        .await?
        .into_inner();
    assert_eq!(
        results.terms,
        [
            nidx_protos::percolate_response::Term {
                value: "Teacher".to_string(),
                start: 14,
                end: 21,
                id: format!("{rid}/a/teacher/0-7"),
                labels: vec!["/l/teacher".to_string()],
            },
            nidx_protos::percolate_response::Term {
                value: "Teacher".to_string(),
                start: 35,
                end: 42,
                id: format!("{rid}/a/teacher/0-7"),
                labels: vec!["/l/teacher".to_string()],
            },
            nidx_protos::percolate_response::Term {
                value: "Teacher".to_string(),
                start: 52,
                end: 59,
                id: format!("{rid}/a/teacher/0-7"),
                labels: vec!["/l/teacher".to_string()],
            },
            nidx_protos::percolate_response::Term {
                value: "Doctor".to_string(),
                start: 71,
                end: 77,
                id: format!("{rid}/a/doctor/0-6"),
                labels: vec!["/l/doctor".to_string()],
            }
        ],
        "{:#?}",
        results.terms
    );

    // Percolate with a similar term
    let percolate_request = PercolateRequest {
        shard_ids: vec![shard_id.clone()],
        query: "Yesterday, my teacher told me I should visit an IT professional".to_string(),
    };
    let results = fixture
        .searcher_client
        .percolate(Request::new(percolate_request))
        .await?
        .into_inner();
    assert_eq!(
        results.terms,
        [nidx_protos::percolate_response::Term {
            value: "Teacher".to_string(),
            start: 14,
            end: 21,
            id: format!("{rid}/a/teacher/0-7"),
            labels: vec!["/l/teacher".to_string()],
        }],
        "{:#?}",
        results.terms
    );

    Ok(())
}

pub fn create_resource(shard_id: String) -> Resource {
    let rid = "f56c58ac-b4f9-4d61-a077-ffccaadd0001".to_string();
    let resource_id = ResourceId {
        shard_id: shard_id.to_string(),
        uuid: rid.clone(),
    };

    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap();
    let timestamp = Timestamp {
        seconds: now.as_secs() as i64,
        nanos: 0,
    };

    let metadata = nidx_protos::IndexMetadata {
        created: Some(timestamp),
        modified: Some(timestamp),
    };

    let dataset = [
        ("a/doctor".to_string(), "Doctor;Physician;Medical professional"),
        ("a/teacher".to_string(), "Teacher;Educator;Tutor"),
        ("a/lawyer".to_string(), "Lawyer;Attorney;Legal counsel;Solicitor"),
    ];

    let mut texts = HashMap::new();
    let mut paragraphs = HashMap::new();
    for (field_id, text) in dataset {
        let mut position = 0;
        let mut field_paragraphs = HashMap::new();
        for term in text.split(';') {
            let paragraph_id = format!("{rid}/{field_id}/{}-{}", position, position + term.len());
            field_paragraphs.insert(
                paragraph_id,
                IndexParagraph {
                    field: field_id.clone(),
                    start: position as i32,
                    end: (position + term.len()) as i32,
                    labels: vec![format!("/l/{}", term.to_lowercase().replace(" ", "-"))],
                    ..Default::default()
                },
            );
            position += term.len() + 1;
        }
        paragraphs.insert(
            field_id.clone(),
            IndexParagraphs {
                paragraphs: field_paragraphs,
            },
        );

        texts.insert(
            field_id,
            nidx_protos::TextInformation {
                text: text.to_string(),
                ..Default::default()
            },
        );
    }

    Resource {
        resource: Some(resource_id),
        metadata: Some(metadata),
        texts,
        status: nidx_protos::resource::ResourceStatus::Processed as i32,
        labels: vec![],
        paragraphs,
        paragraphs_to_delete: vec![],
        shard_id,
        ..Default::default()
    }
}
