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

use std::path::Path;

use nidx_protos::lpg;
use nidx_protos::lpg::ScanNodesResponse;
use nidx_tantivy::index_reader::{DeletionQueryBuilder, open_index_with_deletions};
use nidx_tantivy::{TantivyIndexer, TantivyMeta, TantivySegmentMetadata};
use nidx_types::OpenIndexMetadata;
use tantivy::Term;
use tantivy::directory::MmapDirectory;
use tantivy::indexer::merge_indices;
use tantivy::query::{Query, TermSetQuery};
use tantivy::schema::{Field, Schema};
use tracing::instrument;

pub mod indexer;
pub mod reader;
pub mod schema;

pub struct NodeIndexer;

impl NodeIndexer {
    #[instrument(name = "lpg_nodes::index", skip_all)]
    pub fn index_nodes(
        &self,
        output_dir: &Path,
        nodes: Vec<lpg::Node>,
    ) -> anyhow::Result<Option<TantivySegmentMetadata>> {
        if nodes.is_empty() {
            return Ok(None);
        }

        let node_schema = schema::NodeSchema::new();
        let mut indexer = TantivyIndexer::new(output_dir.to_path_buf(), node_schema.schema.clone())?;

        indexer::index_lpg_nodes(&mut indexer, nodes, &node_schema)?;
        indexer.finalize()
    }

    // TODO(lpg): deletions_for_resource equivalent

    #[instrument(name = "lpg_nodes::merge", skip_all)]
    pub fn merge(
        &self,
        work_dir: &Path,
        open_index: impl OpenIndexMetadata<TantivyMeta>,
    ) -> anyhow::Result<TantivySegmentMetadata> {
        let schema = schema::NodeSchema::new().schema;
        let deletions_query = NodeDeletionQueryBuilder::new(&schema);
        let index = open_index_with_deletions(schema, open_index, deletions_query)?;

        let output_index = merge_indices(&[index], MmapDirectory::open(work_dir)?)?;
        let segment = &output_index.searchable_segment_metas()?[0];

        Ok(TantivySegmentMetadata {
            path: work_dir.to_path_buf(),
            records: segment.num_docs() as usize,
            index_metadata: TantivyMeta {
                segment_id: segment.id().uuid_string(),
            },
        })
    }
}

pub struct NodeSearcher {
    reader: reader::NodeReaderService,
}

impl NodeSearcher {
    #[instrument(name = "lpg_nodes::open", skip_all)]
    pub fn open(open_index: impl OpenIndexMetadata<TantivyMeta>) -> anyhow::Result<Self> {
        let schema = schema::NodeSchema::new().schema;
        let index = open_index_with_deletions(schema.clone(), open_index, NodeDeletionQueryBuilder::new(&schema))?;

        Ok(Self {
            reader: reader::NodeReaderService {
                index: index.clone(),
                schema: schema::NodeSchema::new(),
                reader: index
                    .reader_builder()
                    .reload_policy(tantivy::ReloadPolicy::Manual)
                    .try_into()?,
            },
        })
    }

    #[instrument(name = "lpg_nodes::scan", skip_all)]
    pub fn scan(&self, request: lpg::ScanNodesRequest) -> anyhow::Result<ScanNodesResponse> {
        let filter = request.filter.map(reader::Filter::from);
        let limit = request.limit.map(|limit| limit as usize);
        let nodes = self.reader.scan(filter, limit)?;
        Ok(ScanNodesResponse { nodes })
    }

    pub fn space_usage(&self) -> usize {
        let usage = self.reader.reader.searcher().space_usage();
        if let Ok(usage) = usage {
            usage.total().get_bytes() as usize
        } else {
            0
        }
    }
}

pub struct NodeDeletionQueryBuilder {
    id: Field,
}
impl DeletionQueryBuilder for NodeDeletionQueryBuilder {
    fn query<'a>(&self, ids: impl Iterator<Item = &'a String>) -> Box<dyn Query> {
        Box::new(TermSetQuery::new(ids.map(|id| {
            // REVIEW(lpg): improve this contract. We're kind of tight due to reuse the
            // same trait as per resource, but we could improve
            let id: u64 = id.parse().unwrap();
            Term::from_field_u64(self.id, id)
        })))
    }
}
impl NodeDeletionQueryBuilder {
    fn new(schema: &Schema) -> Self {
        NodeDeletionQueryBuilder {
            id: schema.get_field("id").unwrap(),
        }
    }
}
