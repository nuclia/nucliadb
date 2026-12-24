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

mod date_range_search;
mod distributed_search;
mod initial_sync;
mod percolate_queries;
mod search_after;
mod search_filtering;
mod search_json_filter;
mod search_relations;
mod search_sorting;
mod searcher_cluster;
mod security_search;
mod shards;
mod shards_api;
#[cfg(feature = "sqlite")]
mod sqlite;
mod suggest;
mod synced_searcher;
mod vector_normalization;
mod vector_relation_index;
mod vectorsets;
