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

use nidx_protos::lpg;
use tantivy::collector::TopDocs;
use tantivy::query::AllQuery;
use tantivy::schema::{Facet, OwnedValue, Value};
use tantivy::{Index, IndexReader, TantivyDocument};

use super::schema::NodeSchema;

const NODE_SCAN_LIMIT: usize = 1000;

pub struct NodeReaderService {
    pub index: Index,
    pub schema: NodeSchema,
    pub reader: IndexReader,
}

pub struct Filter {
    // TODO(lpg): node scan filters
}

impl NodeReaderService {
    pub fn scan(&self, _filter: Filter, limit: Option<usize>) -> anyhow::Result<Vec<nidx_protos::lpg::Node>> {
        let limit = std::cmp::min(limit.unwrap_or(NODE_SCAN_LIMIT), NODE_SCAN_LIMIT);

        let query = AllQuery;

        let searcher = self.reader.searcher();
        let results = searcher.search(&query, &TopDocs::with_limit(limit).order_by_score())?;

        let mut nodes = Vec::with_capacity(results.len());
        for (_score, doc_address) in results {
            let doc = searcher.doc::<TantivyDocument>(doc_address)?;

            let id = doc.get_first(self.schema.id).unwrap().as_u64().unwrap();

            let labels = doc
                .get_all(self.schema.labels)
                .map(|label| label.as_str().unwrap().to_string())
                .collect();

            let properties: serde_json::Value =
                serde_json::to_value::<OwnedValue>(doc.get_first(self.schema.properties).unwrap().into())?;
            let properties = match properties {
                serde_json::Value::Object(json) => {
                    let mut properties = Vec::with_capacity(json.len());
                    for (key, value) in json {
                        let pb_value = match value {
                            serde_json::Value::Bool(b) => lpg::property::Value::Boolean(b),
                            _ => unimplemented!(),
                        };

                        let property = lpg::Property {
                            name: key.to_string(),
                            value: Some(pb_value),
                        };
                        properties.push(property);
                    }
                    properties
                }
                _ => unreachable!("we always index properties as a JSON object"),
            };

            let taxonomies = doc
                .get_all(self.schema.taxonomies)
                .map(|taxonomy| {
                    let facet = taxonomy.as_facet().unwrap();
                    Facet::from_encoded(facet.to_string().into_bytes())
                        .unwrap()
                        .to_path_string()
                })
                .collect();

            let node = lpg::Node {
                id,
                labels,
                properties,
                taxonomies,
            };
            nodes.push(node);
        }

        Ok(nodes)
    }

    pub fn space_usage(&self) -> usize {
        match self.reader.searcher().space_usage() {
            Ok(usage) => usage.total().get_bytes() as usize,
            Err(_) => 0,
        }
    }
}
