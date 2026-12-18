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

mod common;

use std::collections::HashSet;

use nidx_protos::lpg;

use crate::common::test_reader;

#[test]
fn test_lpg_nodes() {
    let reader = test_reader(nodes());

    // Scan all nodes

    let all = nodes();
    let nodes = reader
        .scan(lpg::ScanNodesRequest {
            filter: None,
            limit: None,
        })
        .unwrap()
        .nodes;
    let node_ids: HashSet<u64> = nodes.iter().map(|node| node.id).collect();
    assert_eq!(node_ids, HashSet::from([1, 2, 3]));
    assert_eq!(nodes, all);

    // Scan with limit

    let nodes = reader
        .scan(lpg::ScanNodesRequest {
            filter: None,
            limit: Some(1),
        })
        .unwrap()
        .nodes;
    let node_ids: HashSet<u64> = nodes.iter().map(|node| node.id).collect();
    assert_eq!(node_ids, HashSet::from([1]));

    // Filter by id

    let nodes = reader
        .scan(lpg::ScanNodesRequest {
            filter: Some(lpg::NodeFilter {
                expr: Some(lpg::node_filter::Expr::Id(lpg::node_filter::NodeId { id: 2 })),
            }),
            limit: None,
        })
        .unwrap()
        .nodes;
    let node_ids: HashSet<u64> = nodes.iter().map(|node| node.id).collect();
    assert_eq!(node_ids, HashSet::from([2]));

    println!("Nodes: {nodes:#?}");
}

fn nodes() -> Vec<lpg::Node> {
    vec![
        lpg::Node {
            id: 1,
            labels: vec!["A".to_string()],
            properties: vec![lpg::Property {
                name: "is_true".to_string(),
                value: Some(lpg::property::Value::Boolean(true)),
            }],
            taxonomies: vec!["/animals/cat".to_string(), "/color/cyan".to_string()],
        },
        lpg::Node {
            id: 2,
            labels: vec!["B".to_string()],
            properties: vec![lpg::Property {
                name: "is_true".to_string(),
                value: Some(lpg::property::Value::Boolean(true)),
            }],
            taxonomies: vec!["/animals/dog".to_string(), "/color/green".to_string()],
        },
        lpg::Node {
            id: 3,
            labels: vec!["C".to_string()],
            properties: vec![lpg::Property {
                name: "is_true".to_string(),
                value: Some(lpg::property::Value::Boolean(false)),
            }],
            taxonomies: vec![],
        },
    ]
}
