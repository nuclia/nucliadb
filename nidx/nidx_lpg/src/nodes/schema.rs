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

use tantivy::schema::{FAST, FacetOptions, Field, INDEXED, STORED, STRING, Schema};

/// A labeled property graph (LPG) node
#[derive(Debug, Clone)]
pub struct NodeSchema {
    pub schema: Schema,

    /// Unique node id
    ///
    /// Uniqueness is not enforced here, and must be provided by the user
    pub id: Field,

    pub labels: Field,

    /// A single-depth JSON set of properties
    pub properties: Field,

    /// Each node can be part of diferent taxonomical classifications. We index
    /// them as /{taxonomy}/{term}, where term itself can have hierarchy
    pub taxonomies: Field,
}

impl NodeSchema {
    pub fn new() -> Self {
        let mut sb = Schema::builder();

        let id = sb.add_u64_field("id", FAST | INDEXED | STORED);
        let labels = sb.add_text_field("labels", STRING | STORED);
        let properties = sb.add_json_field("properties", FAST | STORED);
        let taxonomies = sb.add_facet_field("taxonomies", FacetOptions::default().set_stored());

        let schema = sb.build();
        Self {
            schema,
            id,
            labels,
            properties,
            taxonomies,
        }
    }
}

impl Default for NodeSchema {
    fn default() -> Self {
        Self::new()
    }
}
