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

use tantivy::schema::{FAST, Field, STORED, Schema};

/// A labeled property graph (LPG) node
#[derive(Debug, Clone)]
pub struct NodeSchema {
    pub schema: Schema,

    /// Unique node id
    ///
    /// Uniqueness is not enforced here, and must be provided by the user
    pub id: Field,

    // TODO(lpg): labels
    /// A single-depth JSON set of properties
    pub properties: Field,
    // TODO(lpg): taxonomies
}

impl NodeSchema {
    pub fn new() -> Self {
        let mut sb = Schema::builder();

        let id = sb.add_u64_field("id", STORED | FAST);
        let properties = sb.add_json_field("properties", STORED | FAST);

        let schema = sb.build();
        Self { schema, id, properties }
    }
}

impl Default for NodeSchema {
    fn default() -> Self {
        Self::new()
    }
}
