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
use nidx_tantivy::TantivyIndexer;
use tantivy::schema::{Facet, OwnedValue};

use super::schema::NodeSchema;

pub fn index_lpg_nodes(writer: &mut TantivyIndexer, nodes: Vec<lpg::Node>, schema: &NodeSchema) -> anyhow::Result<()> {
    for node in nodes {
        let mut doc = tantivy::TantivyDocument::default();
        doc.add_u64(schema.id, node.id);

        for label in node.labels {
            doc.add_text(schema.labels, label);
        }

        let mut json: Vec<(String, OwnedValue)> = Vec::with_capacity(node.properties.len());
        for property in node.properties {
            let key = property.name;

            let value = match property.value.unwrap() {
                // REVIEW(lpg): return an error instead of unwrapping
                lpg::property::Value::Boolean(b) => serde_json::Value::Bool(b),
                _ => unimplemented!(),
            };
            json.push((key, OwnedValue::from(value)));
        }
        doc.add_field_value(schema.properties, &OwnedValue::Object(json));

        for taxonomy in node.taxonomies {
            let facet = Facet::from_text(&taxonomy)?;
            doc.add_facet(schema.taxonomies, facet);
        }

        writer.add_document(doc)?;
    }

    Ok(())
}
