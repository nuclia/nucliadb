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

use futures::TryStreamExt;
use nidx::metadata::{Index, IndexKind, MergeJob, Segment};
use nidx::scheduler::{purge_deleted_shards_and_indexes, purge_deletions, purge_segments};
use nidx::worker;
use nidx_protos::graph_query::{Node, Path};
use nidx_protos::graph_search_request::QueryKind;
use nidx_protos::nodereader::{
    self, JsonFieldPathFilter, JsonFilterExpression, json_field_path_filter, json_filter_expression,
};
use nidx_protos::noderesources::JsonFieldValue;
use nidx_protos::relation::RelationType;
use nidx_protos::relation_node::NodeType;
use nidx_protos::{
    GetShardRequest, GraphQuery, GraphSearchRequest, IndexFieldEdgeVectors, IndexFieldNodeVectors, IndexParagraph,
    IndexParagraphs, IndexRelation, IndexRelations, NewShardRequest, Relation, RelationEdgeVector, RelationEdgeVectors,
    RelationNode, RelationNodeVector, RelationNodeVectors, Resource, SearchRequest, ShardId, TextInformation,
    VectorIndexConfig, VectorSentence, VectorsetSentences,
};
use nidx_tests::minimal_resource;
use object_store::{ObjectStore, ObjectStoreExt};
use sqlx::PgPool;
use tempfile::tempdir;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::metadata::{count_deletions, count_indexes, count_segments, count_shards};
use crate::common::services::NidxFixture;

const KBID: &str = "aabbccdd-eeff-1122-3344-556677889900";

fn build_relation(from: &str, label: &str, to: &str) -> IndexRelation {
    IndexRelation {
        relation: Some(Relation {
            source: Some(RelationNode {
                value: from.into(),
                ntype: NodeType::Entity as i32,
                subtype: "animal".into(),
            }),
            to: Some(RelationNode {
                value: to.into(),
                ntype: NodeType::Entity as i32,
                subtype: "animal".into(),
            }),
            relation: RelationType::Entity as i32,
            relation_label: label.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Build a resource that populates all 7 index kinds:
/// text, paragraph, vector (2 vectorsets), json, relation, vector_relation_node, vector_relation_edge.
fn build_full_resource(
    shard_id: &str,
    title: &str,
    category: &str,
    price: i64,
    english_vec: Vec<f32>,
    multilingual_vec: Vec<f32>,
) -> Resource {
    let mut resource = minimal_resource(shard_id.to_string());
    let rid = resource.resource.as_ref().unwrap().uuid.clone();

    resource.texts.insert(
        "a/title".to_string(),
        TextInformation {
            text: title.to_string(),
            labels: vec!["/c/clone_test".to_string()],
        },
    );

    let mut vectorsets_sentences = HashMap::new();
    vectorsets_sentences.insert(
        "english".to_string(),
        VectorsetSentences {
            sentences: HashMap::from([(
                format!("{rid}/a/title/0-10"),
                VectorSentence {
                    vector: english_vec,
                    ..Default::default()
                },
            )]),
        },
    );
    vectorsets_sentences.insert(
        "multilingual".to_string(),
        VectorsetSentences {
            sentences: HashMap::from([(
                format!("{rid}/a/title/0-10"),
                VectorSentence {
                    vector: multilingual_vec,
                    ..Default::default()
                },
            )]),
        },
    );

    resource.paragraphs.insert(
        "a/title".to_string(),
        IndexParagraphs {
            paragraphs: HashMap::from([(
                format!("{rid}/a/title/0-10"),
                IndexParagraph {
                    start: 0,
                    end: title.len() as i32,
                    field: "a/title".to_string(),
                    vectorsets_sentences,
                    ..Default::default()
                },
            )]),
        },
    );

    let json_value = serde_json::json!({
        "category": category,
        "price": price,
    });
    resource.json_fields.insert(
        "t/product".to_string(),
        JsonFieldValue {
            value: json_value.to_string(),
        },
    );

    resource.field_relations.insert(
        "f/graph".to_string(),
        IndexRelations {
            relations: vec![
                build_relation("dog", "bigger than", "fish"),
                build_relation("lion", "bigger than", "dog"),
            ],
        },
    );

    resource.field_node_vectors.insert(
        "f/graph".to_string(),
        IndexFieldNodeVectors {
            node_vectors: HashMap::from([(
                "relvec".to_string(),
                RelationNodeVectors {
                    vectors: vec![
                        RelationNodeVector {
                            node_value: "dog".to_string(),
                            vector: vec![0.7, 0.7, 0.0, 0.0],
                        },
                        RelationNodeVector {
                            node_value: "fish".to_string(),
                            vector: vec![0.0, 0.0, 0.7, 0.7],
                        },
                        RelationNodeVector {
                            node_value: "lion".to_string(),
                            vector: vec![0.58, 0.58, 0.0, 0.58],
                        },
                    ],
                },
            )]),
        },
    );

    resource.field_edge_vectors.insert(
        "f/graph".to_string(),
        IndexFieldEdgeVectors {
            edge_vectors: HashMap::from([(
                "relvec".to_string(),
                RelationEdgeVectors {
                    vectors: vec![RelationEdgeVector {
                        relation_label: "bigger than".to_string(),
                        vector: vec![0.6, 0.6, 0.2, 0.0],
                    }],
                },
            )]),
        },
    );

    resource
}

async fn create_full_shard(fixture: &mut NidxFixture) -> anyhow::Result<String> {
    let response = fixture
        .api_client
        .new_shard(Request::new(NewShardRequest {
            kbid: KBID.to_string(),
            vectorsets_configs: HashMap::from([
                (
                    "english".to_string(),
                    VectorIndexConfig {
                        vector_dimension: Some(3),
                        ..Default::default()
                    },
                ),
                (
                    "multilingual".to_string(),
                    VectorIndexConfig {
                        vector_dimension: Some(3),
                        ..Default::default()
                    },
                ),
            ]),
            relation_node_vectorsets_configs: HashMap::from([(
                "relvec".to_string(),
                VectorIndexConfig {
                    vector_dimension: Some(4),
                    ..Default::default()
                },
            )]),
            relation_edge_vectorsets_configs: HashMap::from([(
                "relvec".to_string(),
                VectorIndexConfig {
                    vector_dimension: Some(4),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }))
        .await?;

    Ok(response.into_inner().id)
}

#[sqlx::test]
async fn test_clone_shard_all_indexes_and_deletions(pool: PgPool) -> anyhow::Result<()> {
    let mut fixture = NidxFixture::new(pool).await?;
    let source_shard_id = create_full_shard(&mut fixture).await?;

    let kept_resource = build_full_resource(
        &source_shard_id,
        "quantum mechanics handbook",
        "science",
        120,
        vec![1.0, 0.0, 0.0],
        vec![0.0, 1.0, 0.0],
    );
    let kept_uuid = kept_resource.resource.as_ref().unwrap().uuid.clone();

    let deleted_resource = build_full_resource(
        &source_shard_id,
        "quantum mechanics obsolete edition",
        "science",
        50,
        vec![0.9, 0.1, 0.0],
        vec![0.1, 0.9, 0.0],
    );
    let deleted_uuid = deleted_resource.resource.as_ref().unwrap().uuid.clone();

    fixture.index_resource(&source_shard_id, kept_resource).await?;
    fixture.index_resource(&source_shard_id, deleted_resource).await?;
    fixture.delete_resource(&source_shard_id, &deleted_uuid).await?;

    // Verify all 7 index kinds have at least one active segment before cloning
    let source_uuid = Uuid::parse_str(&source_shard_id)?;
    let source_indexes = Index::for_shard(&fixture.settings.metadata.pool, source_uuid).await?;
    assert_eq!(source_indexes.len(), 8);
    let source_kinds: HashSet<IndexKind> = source_indexes.iter().map(|i| i.kind).collect();
    assert_eq!(
        source_kinds,
        HashSet::from([
            IndexKind::Text,
            IndexKind::Paragraph,
            IndexKind::Vector,
            IndexKind::Relation,
            IndexKind::VectorRelationNode,
            IndexKind::VectorRelationEdge,
            IndexKind::Json,
        ])
    );
    for idx in &source_indexes {
        assert!(
            !idx.segments(&fixture.settings.metadata.pool).await?.is_empty(),
            "Expected segments in source index {:?} ({})",
            idx.kind,
            idx.name
        );
    }

    // Clone the shard via gRPC
    let storage = fixture.settings.storage.as_ref().unwrap().object_store.clone();
    let blobs_before: Vec<_> = storage.list(None).try_collect().await?;

    let cloned_shard_id = fixture
        .api_client
        .clone_shard(Request::new(ShardId {
            id: source_shard_id.clone(),
        }))
        .await?
        .into_inner()
        .id;
    assert_ne!(cloned_shard_id, source_shard_id);

    // Zero-copy check: no new blobs were written to object storage
    let blobs_after: Vec<_> = storage.list(None).try_collect().await?;
    assert_eq!(blobs_before.len(), blobs_after.len());

    // Verify GetShard metadata & stats match
    let source_shard_info = fixture
        .api_client
        .get_shard(Request::new(GetShardRequest {
            shard_id: Some(ShardId {
                id: source_shard_id.clone(),
            }),
            ..Default::default()
        }))
        .await?
        .into_inner();
    let cloned_shard_info = fixture
        .api_client
        .get_shard(Request::new(GetShardRequest {
            shard_id: Some(ShardId {
                id: cloned_shard_id.clone(),
            }),
            ..Default::default()
        }))
        .await?
        .into_inner();

    assert_eq!(cloned_shard_info.shard_id, cloned_shard_id);
    assert_eq!(cloned_shard_info.metadata, source_shard_info.metadata);
    assert_eq!(cloned_shard_info.fields, source_shard_info.fields);
    assert_eq!(cloned_shard_info.paragraphs, source_shard_info.paragraphs);
    assert_eq!(cloned_shard_info.sentences, source_shard_info.sentences);
    assert_eq!(cloned_shard_info.size_bytes, source_shard_info.size_bytes);

    let source_vectorsets: HashSet<_> = fixture
        .api_client
        .list_vector_sets(Request::new(ShardId {
            id: source_shard_id.clone(),
        }))
        .await?
        .into_inner()
        .vectorsets
        .into_iter()
        .collect();
    let cloned_vectorsets: HashSet<_> = fixture
        .api_client
        .list_vector_sets(Request::new(ShardId {
            id: cloned_shard_id.clone(),
        }))
        .await?
        .into_inner()
        .vectorsets
        .into_iter()
        .collect();
    assert_eq!(cloned_vectorsets, source_vectorsets);

    fixture.wait_sync().await;

    // 1. Text (document) index search — and verify deleted resource is absent in both shards
    let doc_query = |shard: &str| SearchRequest {
        shard_ids: vec![shard.to_string()],
        document: true,
        body: "quantum".to_string(),
        result_per_page: 10,
        ..Default::default()
    };
    let src_doc = fixture
        .searcher_client
        .search(doc_query(&source_shard_id))
        .await?
        .into_inner();
    let cln_doc = fixture
        .searcher_client
        .search(doc_query(&cloned_shard_id))
        .await?
        .into_inner();
    let src_doc_uuids: Vec<_> = src_doc.document.unwrap().results.into_iter().map(|r| r.uuid).collect();
    let cln_doc_uuids: Vec<_> = cln_doc.document.unwrap().results.into_iter().map(|r| r.uuid).collect();
    assert_eq!(src_doc_uuids, vec![kept_uuid.clone()]);
    assert_eq!(cln_doc_uuids, src_doc_uuids);

    // 2. Paragraph index search
    let para_query = |shard: &str| SearchRequest {
        shard_ids: vec![shard.to_string()],
        paragraph: true,
        body: "handbook".to_string(),
        result_per_page: 10,
        ..Default::default()
    };
    let src_para = fixture
        .searcher_client
        .search(para_query(&source_shard_id))
        .await?
        .into_inner();
    let cln_para = fixture
        .searcher_client
        .search(para_query(&cloned_shard_id))
        .await?
        .into_inner();
    let src_para_uuids: Vec<_> = src_para
        .paragraph
        .unwrap()
        .results
        .into_iter()
        .map(|r| r.uuid)
        .collect();
    let cln_para_uuids: Vec<_> = cln_para
        .paragraph
        .unwrap()
        .results
        .into_iter()
        .map(|r| r.uuid)
        .collect();
    assert_eq!(src_para_uuids, vec![kept_uuid.clone()]);
    assert_eq!(cln_para_uuids, src_para_uuids);

    // 3. Vector index search (both vectorsets)
    for (vectorset, query_vec) in [("english", vec![1.0, 0.0, 0.0]), ("multilingual", vec![0.0, 1.0, 0.0])] {
        let vec_query = |shard: &str| SearchRequest {
            shard_ids: vec![shard.to_string()],
            vector: query_vec.clone(),
            vectorset: vectorset.to_string(),
            result_per_page: 10,
            min_score_semantic: 0.5,
            ..Default::default()
        };
        let src_vec = fixture
            .searcher_client
            .search(vec_query(&source_shard_id))
            .await?
            .into_inner();
        let cln_vec = fixture
            .searcher_client
            .search(vec_query(&cloned_shard_id))
            .await?
            .into_inner();
        let src_ids: Vec<_> = src_vec
            .vector
            .unwrap()
            .documents
            .into_iter()
            .map(|d| d.doc_id.unwrap().id)
            .collect();
        let cln_ids: Vec<_> = cln_vec
            .vector
            .unwrap()
            .documents
            .into_iter()
            .map(|d| d.doc_id.unwrap().id)
            .collect();
        assert_eq!(
            src_ids,
            vec![format!("{kept_uuid}/a/title/0-10")],
            "vectorset {vectorset}"
        );
        assert_eq!(cln_ids, src_ids, "vectorset {vectorset}");
    }

    // 4. JSON index search
    let json_query = |shard: &str| nodereader::SearchRequest {
        shard_ids: vec![shard.to_string()],
        paragraph: true,
        body: String::new(),
        result_per_page: 10,
        json_filter: Some(JsonFilterExpression {
            expr: Some(json_filter_expression::Expr::Path(JsonFieldPathFilter {
                field_id: "t/product".to_string(),
                json_path: "category".to_string(),
                predicate: Some(json_field_path_filter::Predicate::Text("science".to_string())),
            })),
        }),
        ..Default::default()
    };
    let src_json = fixture
        .searcher_client
        .search(json_query(&source_shard_id))
        .await?
        .into_inner();
    let cln_json = fixture
        .searcher_client
        .search(json_query(&cloned_shard_id))
        .await?
        .into_inner();
    let src_json_uuids: Vec<_> = src_json
        .paragraph
        .unwrap()
        .results
        .into_iter()
        .map(|r| r.uuid)
        .collect();
    let cln_json_uuids: Vec<_> = cln_json
        .paragraph
        .unwrap()
        .results
        .into_iter()
        .map(|r| r.uuid)
        .collect();
    assert_eq!(src_json_uuids, vec![kept_uuid.clone()]);
    assert_eq!(cln_json_uuids, src_json_uuids);

    // 5. Relation index (exact graph path search)
    let exact_graph_query = GraphQuery {
        path: Some(nidx_protos::graph_query::PathQuery {
            query: Some(nidx_protos::graph_query::path_query::Query::Path(Path {
                source: Some(Node {
                    value: Some("dog".to_string()),
                    ..Default::default()
                }),
                undirected: true,
                ..Default::default()
            })),
        }),
    };
    let src_rel = fixture
        .searcher_client
        .graph_search(GraphSearchRequest {
            shard_ids: vec![source_shard_id.clone()],
            query: Some(exact_graph_query.clone()),
            kind: QueryKind::Path as i32,
            top_k: 100,
            ..Default::default()
        })
        .await?
        .into_inner();
    let cln_rel = fixture
        .searcher_client
        .graph_search(GraphSearchRequest {
            shard_ids: vec![cloned_shard_id.clone()],
            query: Some(exact_graph_query),
            kind: QueryKind::Path as i32,
            top_k: 100,
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(src_rel.graph.len(), 2);
    assert_eq!(cln_rel.graph.len(), src_rel.graph.len());
    assert_eq!(cln_rel.nodes, src_rel.nodes);
    assert_eq!(cln_rel.relations, src_rel.relations);

    // 6. VectorRelationNode index search
    let node_vec_query = GraphQuery {
        path: Some(nidx_protos::graph_query::PathQuery {
            query: Some(nidx_protos::graph_query::path_query::Query::Path(Path {
                source: Some(Node {
                    value: Some("dog".to_string()),
                    match_kind: Some(nidx_protos::graph_query::node::MatchKind::Vector(
                        nidx_protos::graph_query::node::VectorMatch {
                            vector: vec![0.6, 0.8, 0.0, 0.0],
                        },
                    )),
                    ..Default::default()
                }),
                undirected: true,
                ..Default::default()
            })),
        }),
    };
    let src_node_vec = fixture
        .searcher_client
        .graph_search(GraphSearchRequest {
            shard_ids: vec![source_shard_id.clone()],
            query: Some(node_vec_query.clone()),
            kind: QueryKind::Nodes as i32,
            top_k: 100,
            graph_node_vectorset: Some("relvec".to_string()),
            graph_edge_vectorset: Some("relvec".to_string()),
            min_score_node_semantic: 0.7,
            min_score_edge_semantic: 0.7,
            ..Default::default()
        })
        .await?
        .into_inner();
    let cln_node_vec = fixture
        .searcher_client
        .graph_search(GraphSearchRequest {
            shard_ids: vec![cloned_shard_id.clone()],
            query: Some(node_vec_query),
            kind: QueryKind::Nodes as i32,
            top_k: 100,
            graph_node_vectorset: Some("relvec".to_string()),
            graph_edge_vectorset: Some("relvec".to_string()),
            min_score_node_semantic: 0.7,
            min_score_edge_semantic: 0.7,
            ..Default::default()
        })
        .await?
        .into_inner();
    assert!(!src_node_vec.nodes.is_empty());
    assert_eq!(cln_node_vec.nodes, src_node_vec.nodes);
    assert_eq!(cln_node_vec.scores, src_node_vec.scores);

    // 7. VectorRelationEdge index search
    let edge_vec_query = GraphQuery {
        path: Some(nidx_protos::graph_query::PathQuery {
            query: Some(nidx_protos::graph_query::path_query::Query::Path(Path {
                relation: Some(nidx_protos::graph_query::Relation {
                    value: Some("comparison".to_string()),
                    match_kind: Some(nidx_protos::graph_query::relation::MatchKind::Vector(
                        nidx_protos::graph_query::relation::VectorMatch {
                            vector: vec![0.6, 0.8, 0.0, 0.0],
                        },
                    )),
                    ..Default::default()
                }),
                undirected: true,
                ..Default::default()
            })),
        }),
    };
    let src_edge_vec = fixture
        .searcher_client
        .graph_search(GraphSearchRequest {
            shard_ids: vec![source_shard_id.clone()],
            query: Some(edge_vec_query.clone()),
            kind: QueryKind::Relations as i32,
            top_k: 100,
            graph_node_vectorset: Some("relvec".to_string()),
            graph_edge_vectorset: Some("relvec".to_string()),
            min_score_node_semantic: 0.7,
            min_score_edge_semantic: 0.7,
            ..Default::default()
        })
        .await?
        .into_inner();
    let cln_edge_vec = fixture
        .searcher_client
        .graph_search(GraphSearchRequest {
            shard_ids: vec![cloned_shard_id.clone()],
            query: Some(edge_vec_query),
            kind: QueryKind::Relations as i32,
            top_k: 100,
            graph_node_vectorset: Some("relvec".to_string()),
            graph_edge_vectorset: Some("relvec".to_string()),
            min_score_node_semantic: 0.7,
            min_score_edge_semantic: 0.7,
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(src_edge_vec.relations.len(), 1);
    assert_eq!(src_edge_vec.relations[0].label, "bigger than");
    assert_eq!(cln_edge_vec.relations, src_edge_vec.relations);
    assert_eq!(cln_edge_vec.scores, src_edge_vec.scores);

    Ok(())
}

#[sqlx::test]
async fn test_clone_shard_independent_divergence(pool: PgPool) -> anyhow::Result<()> {
    let mut fixture = NidxFixture::new(pool).await?;
    let source_shard_id = create_full_shard(&mut fixture).await?;

    let res_a = build_full_resource(
        &source_shard_id,
        "shared alpha document",
        "common",
        10,
        vec![1.0, 0.0, 0.0],
        vec![1.0, 0.0, 0.0],
    );
    let uuid_a = res_a.resource.as_ref().unwrap().uuid.clone();
    fixture.index_resource(&source_shard_id, res_a).await?;

    let cloned_shard_id = fixture
        .api_client
        .clone_shard(Request::new(ShardId {
            id: source_shard_id.clone(),
        }))
        .await?
        .into_inner()
        .id;

    // Diverge: add B to source, delete A from clone and add C to clone
    let res_b = build_full_resource(
        &source_shard_id,
        "source only beta document",
        "source",
        20,
        vec![0.0, 1.0, 0.0],
        vec![0.0, 1.0, 0.0],
    );
    let uuid_b = res_b.resource.as_ref().unwrap().uuid.clone();
    fixture.index_resource(&source_shard_id, res_b).await?;

    fixture.delete_resource(&cloned_shard_id, &uuid_a).await?;
    let res_c = build_full_resource(
        &cloned_shard_id,
        "clone only gamma document",
        "clone",
        30,
        vec![0.0, 0.0, 1.0],
        vec![0.0, 0.0, 1.0],
    );
    let uuid_c = res_c.resource.as_ref().unwrap().uuid.clone();
    fixture.index_resource(&cloned_shard_id, res_c).await?;

    fixture.wait_sync().await;

    let search_docs = |shard: &str| SearchRequest {
        shard_ids: vec![shard.to_string()],
        document: true,
        body: "document".to_string(),
        result_per_page: 10,
        ..Default::default()
    };

    let src_uuids: HashSet<_> = fixture
        .searcher_client
        .search(search_docs(&source_shard_id))
        .await?
        .into_inner()
        .document
        .unwrap()
        .results
        .into_iter()
        .map(|r| r.uuid)
        .collect();
    let cln_uuids: HashSet<_> = fixture
        .searcher_client
        .search(search_docs(&cloned_shard_id))
        .await?
        .into_inner()
        .document
        .unwrap()
        .results
        .into_iter()
        .map(|r| r.uuid)
        .collect();

    assert_eq!(src_uuids, HashSet::from([uuid_a, uuid_b]));
    assert_eq!(cln_uuids, HashSet::from([uuid_c]));

    Ok(())
}

#[sqlx::test]
async fn test_clone_shard_merge_delete_and_ref_safe_purge(pool: PgPool) -> anyhow::Result<()> {
    let mut fixture = NidxFixture::new(pool).await?;
    let meta = fixture.settings.metadata.clone();
    let storage = fixture.settings.storage.as_ref().unwrap().object_store.clone();

    let shard_a = create_full_shard(&mut fixture).await?;
    let res_1 = build_full_resource(
        &shard_a,
        "alpha research paper",
        "papers",
        10,
        vec![1.0, 0.0, 0.0],
        vec![1.0, 0.0, 0.0],
    );
    let uuid_1 = res_1.resource.as_ref().unwrap().uuid.clone();
    let res_2 = build_full_resource(
        &shard_a,
        "beta research paper",
        "papers",
        20,
        vec![0.0, 1.0, 0.0],
        vec![0.0, 1.0, 0.0],
    );
    let uuid_2 = res_2.resource.as_ref().unwrap().uuid.clone();

    fixture.index_resource(&shard_a, res_1).await?;
    fixture.index_resource(&shard_a, res_2).await?;

    // Chained clones: A -> B -> C
    let shard_b = fixture
        .api_client
        .clone_shard(Request::new(ShardId { id: shard_a.clone() }))
        .await?
        .into_inner()
        .id;
    let shard_c = fixture
        .api_client
        .clone_shard(Request::new(ShardId { id: shard_b.clone() }))
        .await?
        .into_inner()
        .id;

    // Verify B and C both point directly to A's original storage IDs (no chaining)
    let text_a = Index::find(&meta.pool, Uuid::parse_str(&shard_a)?, IndexKind::Text, "text").await?;
    let text_b = Index::find(&meta.pool, Uuid::parse_str(&shard_b)?, IndexKind::Text, "text").await?;
    let text_c = Index::find(&meta.pool, Uuid::parse_str(&shard_c)?, IndexKind::Text, "text").await?;
    let segs_a = text_a.segments(&meta.pool).await?;
    let segs_b = text_b.segments(&meta.pool).await?;
    let segs_c = text_c.segments(&meta.pool).await?;
    assert_eq!(segs_a.len(), 2);
    let a_storage_ids: HashSet<_> = segs_a.iter().map(Segment::storage_id).collect();
    assert_eq!(
        segs_b.iter().map(Segment::storage_id).collect::<HashSet<_>>(),
        a_storage_ids
    );
    assert_eq!(
        segs_c.iter().map(Segment::storage_id).collect::<HashSet<_>>(),
        a_storage_ids
    );

    // Merge shard A's text segments and immediately expire old segments so purge runs on them
    let merge_work = tempdir()?;
    let merge_ids: Vec<_> = segs_a.iter().map(|s| s.id).collect();
    let job = MergeJob::create(&meta, text_a.id, &merge_ids, 10i64.into(), 0).await?;
    worker::run_job(&meta, &job, storage.clone(), merge_work.path()).await?;

    sqlx::query("UPDATE segments SET delete_at = NOW() - INTERVAL '1 minute' WHERE delete_at IS NOT NULL")
        .execute(&meta.pool)
        .await?;
    purge_segments(&meta, &storage).await?;

    // Shared blobs must survive because B and C still reference them
    for sid in &a_storage_ids {
        assert!(
            storage.head(&sid.storage_key()).await.is_ok(),
            "Shared blob {:?} must not be deleted while clones exist",
            sid
        );
    }

    // Delete shard A and purge everything for A
    fixture
        .api_client
        .delete_shard(Request::new(ShardId { id: shard_a.clone() }))
        .await?;
    purge_segments(&meta, &storage).await?;
    purge_deletions(&meta, 100).await?;
    purge_deleted_shards_and_indexes(&meta).await?;
    assert_eq!(count_shards(&meta.pool).await?, 2);

    // Delete shard B and purge everything for B
    fixture
        .api_client
        .delete_shard(Request::new(ShardId { id: shard_b.clone() }))
        .await?;
    purge_segments(&meta, &storage).await?;
    purge_deletions(&meta, 100).await?;
    purge_deleted_shards_and_indexes(&meta).await?;
    assert_eq!(count_shards(&meta.pool).await?, 1);

    // Shard C must still be completely searchable after A and B are gone
    fixture.wait_sync().await;
    let c_docs: HashSet<_> = fixture
        .searcher_client
        .search(SearchRequest {
            shard_ids: vec![shard_c.clone()],
            document: true,
            body: "research".to_string(),
            result_per_page: 10,
            ..Default::default()
        })
        .await?
        .into_inner()
        .document
        .unwrap()
        .results
        .into_iter()
        .map(|r| r.uuid)
        .collect();
    assert_eq!(c_docs, HashSet::from([uuid_1, uuid_2]));

    // Finally delete shard C and purge — all metadata rows and all blobs must be cleaned up
    fixture
        .api_client
        .delete_shard(Request::new(ShardId { id: shard_c }))
        .await?;
    purge_segments(&meta, &storage).await?;
    purge_deletions(&meta, 100).await?;
    purge_deleted_shards_and_indexes(&meta).await?;

    assert_eq!(count_shards(&meta.pool).await?, 0);
    assert_eq!(count_indexes(&meta.pool).await?, 0);
    assert_eq!(count_segments(&meta.pool).await?, 0);
    assert_eq!(count_deletions(&meta.pool).await?, 0);
    let remaining_clone_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM segment_clones")
        .fetch_one(&meta.pool)
        .await?;
    assert_eq!(remaining_clone_rows, 0);

    let remaining_blobs: Vec<_> = storage.list(None).try_collect().await?;
    assert!(
        remaining_blobs.is_empty(),
        "Expected all blobs to be purged after last shard deleted, found {}",
        remaining_blobs.len()
    );

    Ok(())
}

#[sqlx::test]
async fn test_clone_shard_errors(pool: PgPool) -> anyhow::Result<()> {
    let mut fixture = NidxFixture::new(pool).await?;

    // Invalid UUID
    let err = fixture
        .api_client
        .clone_shard(Request::new(ShardId {
            id: "not-a-uuid".to_string(),
        }))
        .await
        .expect_err("Expected invalid argument error");
    assert_eq!(err.code(), Code::InvalidArgument);

    // Non-existent shard
    let err = fixture
        .api_client
        .clone_shard(Request::new(ShardId {
            id: Uuid::new_v4().to_string(),
        }))
        .await
        .expect_err("Expected not found error");
    assert_eq!(err.code(), Code::NotFound);

    // Deleted shard
    let shard_id = create_full_shard(&mut fixture).await?;
    fixture
        .api_client
        .delete_shard(Request::new(ShardId { id: shard_id.clone() }))
        .await?;
    let err = fixture
        .api_client
        .clone_shard(Request::new(ShardId { id: shard_id }))
        .await
        .expect_err("Expected not found error for deleted shard");
    assert_eq!(err.code(), Code::NotFound);

    Ok(())
}
