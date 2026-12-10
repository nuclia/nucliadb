# Copyright (C) 2021 Bosutech XXI S.L.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
"""Small-graph demo UI. Run with Streamlit from the repository root."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime
from html import escape
from typing import Literal, TypeAlias
from uuid import UUID, uuid4

import grpc
import streamlit as st
from nidx_protos import nidx_pb2
from pyvis.network import Network

from nidx.examples.lpg.load_data import object_map, string_list
from nidx.examples.lpg.storage import (
    DEFAULT_VECTOR_DIMENSION,
    DEFAULT_VECTORSET,
    RPC_TIMEOUT,
    Kind,
    LPGraph,
    NidxClient,
    PropertyValue,
    Record,
    Taxonomy,
)

PropertyOperator: TypeAlias = Literal["contains", "equals", "exists"]
KINDS: tuple[Kind, ...] = ("node", "edge")
OPERATORS: tuple[PropertyOperator, ...] = ("contains", "equals", "exists")


@dataclass
class GraphView:
    nodes: list[Record]
    edges: list[Record]
    truncated: list[Kind] = field(default_factory=list)
    missing_endpoints: list[str] = field(default_factory=list)
    vector_dimension: int | None = None


def read_view(graph: LPGraph, limit: int) -> GraphView:
    if not 1 <= limit <= 500:
        raise ValueError("The demo limit must be between 1 and 500 records per kind")
    records: dict[Kind, list[Record]] = {}
    truncated = []
    for kind in KINDS:
        page = graph.find_page(kind, page_size=limit)
        records[kind] = page.records
        if page.next_page_token:
            truncated.append(kind)
    nodes = {node.id: node for node in records["node"]}
    endpoint_ids = sorted(
        {
            endpoint
            for edge in records["edge"]
            for endpoint in (edge.source, edge.target)
            if endpoint is not None and endpoint not in nodes
        }
    )
    missing = []
    # Include edge endpoints even when they fall outside the initial node page.
    for offset in range(0, len(endpoint_ids), 100):
        ids = endpoint_ids[offset : offset + 100]
        for id, node in zip(ids, graph.get_many("node", ids), strict=True):
            if node is None:
                missing.append(id)
            else:
                nodes[id] = node
    return GraphView(list(nodes.values()), records["edge"], truncated, missing, graph.vector_dimension)


def open_graph(client: NidxClient, tenant: str) -> LPGraph:
    info = client.lpg_client.GetGraph(nidx_pb2.GraphRequest(tenant_id=tenant), timeout=RPC_TIMEOUT)
    if not info.vectorsets_configs:
        raise ValueError("The graph has no vector index")
    vectorset = (
        DEFAULT_VECTORSET
        if DEFAULT_VECTORSET in info.vectorsets_configs
        else sorted(info.vectorsets_configs)[0]
    )
    return LPGraph(
        client,
        tenant,
        vectorset=vectorset,
        vector_dimension=info.vectorsets_configs[vectorset].vector_dimension,
    )


def load_view(address: str, tenant: str, limit: int) -> GraphView:
    tenant = str(UUID(tenant))
    client = NidxClient(address)
    try:
        graph = open_graph(client, tenant)
        return read_view(graph, limit)
    finally:
        client.close()


def list_graphs(address: str, page_token: str = "") -> nidx_pb2.ListGraphsResponse:
    client = NidxClient(address)
    try:
        return client.list_graphs(page_token=page_token)
    finally:
        client.close()


def create_graph(address: str, tenant: str, vector_dimension: int) -> str:
    tenant = str(UUID(tenant))
    client = NidxClient(address)
    try:
        LPGraph.create(client, tenant, vector_dimension=vector_dimension)
        return tenant
    finally:
        client.close()


def parse_record(
    tenant: str,
    kind: Kind,
    id: str,
    labels: str,
    source: str,
    target: str,
    edge_type: str,
    properties: str,
    taxonomy: str,
    chunks: str,
    vectors: str,
) -> tuple[Record, dict[str, list[list[float]]]]:
    values: dict[str, PropertyValue] = {}
    for key, value in object_map(json.loads(properties)).items():
        if value is None or isinstance(value, (str, bool, int, float)):
            values[key] = value
        elif isinstance(value, list):
            values[key] = string_list(value)
        else:
            raise ValueError(
                f"Property {key!r} must be a scalar or string list; use the taxonomy field for paths"
            )
    for key, value in object_map(json.loads(taxonomy)).items():
        if key in values:
            raise ValueError(f"Property {key!r} appears in both properties and taxonomy")
        values[key] = Taxonomy(value if isinstance(value, str) else string_list(value))
    text_chunks = {key: string_list(value) for key, value in object_map(json.loads(chunks)).items()}
    embeddings: dict[str, list[list[float]]] = {}
    for key, value in object_map(json.loads(vectors)).items():
        if not isinstance(value, list):
            raise ValueError(f"Vectors for {key!r} must be a list of vectors, one per chunk")
        embeddings[key] = []
        for vector in value:
            if not isinstance(vector, list) or any(
                type(number) not in (int, float) for number in vector
            ):
                raise ValueError(f"Each vector for {key!r} must be a list of numbers")
            embeddings[key].append([float(number) for number in vector])
    return Record(
        tenant,
        kind,
        id.strip(),
        values,
        labels=string_list(json.loads(labels)) if kind == "node" else [],
        source=source.strip() if kind == "edge" else None,
        target=target.strip() if kind == "edge" else None,
        edge_type=edge_type.strip() if kind == "edge" else None,
        text_chunks=text_chunks,
    ), embeddings


def create_record(address: str, record: Record, embeddings: dict[str, list[list[float]]]) -> Record:
    client = NidxClient(address)
    try:
        graph = open_graph(client, record.tenant)
        if graph.get(record.kind, record.id) is not None:
            raise ValueError(f"{record.kind.title()} {record.id!r} already exists; choose a new ID")
        if record.kind == "node":
            return graph.upsert_node(
                record.id,
                record.labels,
                record.properties,
                text_chunks=record.text_chunks,
                embeddings=embeddings,
            )
        assert record.source is not None and record.target is not None and record.edge_type is not None
        return graph.upsert_edge(
            record.id,
            record.source,
            record.edge_type,
            record.target,
            record.properties,
            text_chunks=record.text_chunks,
            embeddings=embeddings,
        )
    finally:
        client.close()


def record_editor(address: str, tenant: str, view: GraphView) -> bool:
    created = False
    with st.expander("Create nodes and edges"):
        st.caption(
            f"Writes go to loaded tenant {tenant}. IDs must be new. "
            "Vectors are optional: provide one vector per chunk, matching the graph's vector dimension. "
            "No embeddings are generated automatically."
        )
        if view.vector_dimension is not None:
            st.caption(f"Graph vector dimension: {view.vector_dimension}")
        node_tab, edge_tab = st.tabs(["Create node", "Create edge"])
        for kind, tab in zip(KINDS, (node_tab, edge_tab), strict=True):
            prefix = f"create_{kind}"
            with tab, st.form(f"{prefix}_form"):
                id = st.text_input("Record ID", key=f"{prefix}_id")
                if kind == "node":
                    labels = st.text_input(
                        "Labels (JSON array)", value='["Person"]', key=f"{prefix}_labels"
                    )
                    source, target, edge_type = "", "", ""
                else:
                    labels = "[]"
                    node_ids = sorted(node.id for node in view.nodes)
                    source = (
                        st.selectbox(
                            "Source node ID",
                            node_ids,
                            index=None,
                            accept_new_options=True,
                            key=f"{prefix}_source",
                        )
                        or ""
                    )
                    target = (
                        st.selectbox(
                            "Target node ID",
                            node_ids,
                            index=None,
                            accept_new_options=True,
                            key=f"{prefix}_target",
                        )
                        or ""
                    )
                    edge_type = st.text_input("Edge type", key=f"{prefix}_type")
                    st.caption(
                        "Choose an existing node or type its ID if it is outside the loaded view."
                    )
                properties = st.text_area(
                    "Properties (JSON object)",
                    value="{}",
                    placeholder='{"name": "Alice", "active": true, "tags": ["demo"]}',
                    key=f"{prefix}_properties",
                )
                taxonomy = st.text_area(
                    "Taxonomy properties (JSON object)",
                    value="{}",
                    placeholder='{"discipline": ["/engineering/search", "/teams/platform"]}',
                    key=f"{prefix}_taxonomy",
                )
                chunks = st.text_area(
                    "Text chunks (JSON object)",
                    value="{}",
                    placeholder='{"bio": ["First chunk", "Second chunk"]}',
                    key=f"{prefix}_chunks",
                )
                vectors = st.text_area(
                    "Vectors (JSON object)",
                    value="{}",
                    placeholder='{"bio": [[1, 0, 0], [0, 1, 0]]}',
                    key=f"{prefix}_vectors",
                )
                submit = st.form_submit_button(f"Create {kind}", key=prefix)
            if submit:
                try:
                    record, embeddings = parse_record(
                        tenant,
                        kind,
                        id,
                        labels,
                        source,
                        target,
                        edge_type,
                        properties,
                        taxonomy,
                        chunks,
                        vectors,
                    )
                except (ValueError, OverflowError) as error:
                    st.error(f"Invalid {kind}: {error}")
                    continue
                try:
                    with st.spinner(f"Creating {kind} {record.id}..."):
                        create_record(address, record, embeddings)
                except (grpc.RpcError, ValueError, RuntimeError, TimeoutError) as error:
                    st.error(
                        f"Could not create {kind} {record.id!r}: {error}. "
                        "If the request timed out, refresh and check this ID before retrying; it may have been written."
                    )
                else:
                    st.success(f"Created {kind} {record.id!r}")
                    created = True
    return created


def clear_view() -> None:
    st.session_state.pop("graph_view", None)
    st.session_state.pop("graph_connection", None)
    for key in list(st.session_state):
        if isinstance(key, str) and (
            key.startswith(("node_", "edge_", "create_node", "create_edge")) or key == "inspect_record"
        ):
            del st.session_state[key]


def graph_controls() -> tuple[str, str, int, bool]:
    st.sidebar.subheader("Connection")
    address = st.sidebar.text_input(
        "API gRPC address", value=os.environ.get("LPG_ADDRESS", "127.0.0.1:10000"), key="api_address"
    ).strip()
    if st.session_state.get("catalog_address") != address:
        st.session_state["catalog_address"] = address
        st.session_state.pop("graph_catalog", None)
        st.session_state.pop("catalog_next", None)
        clear_view()
    refresh = st.sidebar.button("List / refresh graphs", key="list_graphs")
    next_page = st.sidebar.button(
        "More graphs", disabled=not st.session_state.get("catalog_next"), key="more_graphs"
    )
    if refresh or next_page:
        token = st.session_state.get("catalog_next", "") if next_page else ""
        if refresh:
            st.session_state.pop("graph_catalog", None)
            st.session_state.pop("catalog_next", None)
        try:
            page = list_graphs(address, token)
        except (grpc.RpcError, ValueError, RuntimeError) as error:
            st.sidebar.error(
                f"Could not list graphs: {error}. Upgrade the API if ListGraphs is unavailable."
            )
        else:
            catalog = st.session_state.get("graph_catalog", {}) if next_page else {}
            catalog.update({graph.tenant_id: graph for graph in page.graphs})
            st.session_state["graph_catalog"] = catalog
            st.session_state["catalog_next"] = page.next_page_token
            st.rerun()
    catalog = st.session_state.get("graph_catalog", {})
    if "graph_catalog" in st.session_state:
        st.sidebar.caption(
            f"{len(catalog)} existing graphs listed"
            + (" (more available)" if st.session_state.get("catalog_next") else "")
        )
    with st.sidebar.expander("Create a graph"):
        with st.form("create_graph"):
            new_tenant = st.text_input(
                "New tenant UUID (optional)", key="new_tenant", help="Leave blank to generate a UUID."
            )
            dimension = st.number_input(
                "Vector dimension", min_value=1, max_value=4096, value=DEFAULT_VECTOR_DIMENSION, step=1
            )
            create = st.form_submit_button("Create graph", key="create_graph")
        st.caption(
            "Creates an empty graph with the lpg-property-v1 vector index. Load it to create nodes and edges."
        )
        if create:
            # Include the generated ID in errors: creation/readiness timeouts may have applied.
            candidate = new_tenant.strip() or str(uuid4())
            try:
                with st.spinner("Creating graph..."):
                    created = create_graph(address, candidate, int(dimension))
            except (grpc.RpcError, ValueError, RuntimeError) as error:
                st.error(
                    f"Could not create/open graph {candidate}: {error}. A failed request may have created it; refresh the list before retrying."
                )
            else:
                st.session_state["manual_tenant"] = created
                st.session_state["selected_graph"] = None
                st.success(f"Graph ready: {created}")
                # Creating does not auto-load or clear the current visualization.
                st.session_state["created_graph"] = (address, created)
    if st.session_state.get("created_graph"):
        created_address, created_tenant = st.session_state["created_graph"]
        if created_address == address:
            st.sidebar.caption(
                f"Last created/opened graph: {created_tenant}. Refresh the list to select it."
            )
    selection = st.sidebar.selectbox(
        "Existing graph (tenant)",
        [None, *sorted(catalog)],
        format_func=lambda tenant: "Enter tenant manually" if tenant is None else tenant,
        key="selected_graph",
    )
    with st.sidebar.form("load_graph"):
        tenant = st.text_input(
            "Tenant UUID",
            value=os.environ.get("LPG_TENANT", ""),
            key="manual_tenant",
            disabled=selection is not None,
        )
        limit = st.slider("Initial records per kind", 10, 500, 200, step=10)
        submitted = st.form_submit_button("Load / refresh graph", key="load_graph")
    return address, selection or tenant.strip(), limit, submitted


def json_value(value: PropertyValue) -> object:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Taxonomy):
        return list(value.paths)
    return value


def record_details(record: Record) -> dict[str, object]:
    details: dict[str, object] = {
        "kind": record.kind,
        "id": record.id,
        "properties": {key: json_value(value) for key, value in record.properties.items()},
        "text_chunks": record.text_chunks,
    }
    if record.kind == "node":
        details["labels"] = record.labels
    else:
        details.update(type=record.edge_type, source=record.source, target=record.target)
    return details


def property_values(record: Record) -> dict[str, object]:
    return {
        **record.text_chunks,
        **{key: json_value(value) for key, value in record.properties.items()},
    }


def filter_records(
    records: list[Record],
    types: list[str],
    query: str,
    property_key: str | None,
    operator: PropertyOperator,
    value: str,
) -> list[Record]:
    matches = []
    for record in records:
        record_types = record.labels if record.kind == "node" else [record.edge_type]
        if types and not any(type in record_types for type in types):
            continue
        if query.casefold() not in json.dumps(record_details(record), ensure_ascii=False).casefold():
            continue
        if property_key is not None:
            properties = property_values(record)
            if property_key not in properties:
                continue
            actual = properties[property_key]
            if operator == "equals":
                # Compare canonical JSON so booleans are distinct from numbers.
                expected = json.loads(value)
                if json.dumps(actual, sort_keys=True) != json.dumps(expected, sort_keys=True):
                    continue
            elif operator == "contains":
                if value.casefold() not in json.dumps(actual, ensure_ascii=False).casefold():
                    continue
        matches.append(record)
    return matches


def topology_html(nodes: list[Record], edges: list[Record]) -> str:
    network = Network(height="620px", width="100%", directed=True, cdn_resources="in_line")
    for node in nodes:
        label = str(node.properties.get("name") or node.id)
        network.add_node(
            node.id,
            label=label,
            group=" / ".join(sorted(node.labels)),
            title=f"<pre>{escape(json.dumps(record_details(node), indent=2, ensure_ascii=False))}</pre>",
        )
    node_ids = {node.id for node in nodes}
    for edge in edges:
        if edge.source in node_ids and edge.target in node_ids:
            network.add_edge(
                edge.source,
                edge.target,
                id=edge.id,
                label=edge.edge_type,
                title=f"<pre>{escape(json.dumps(record_details(edge), indent=2, ensure_ascii=False))}</pre>",
                smooth={"enabled": True, "type": "dynamic"},
            )
    network.set_options(
        json.dumps(
            {
                "physics": {"solver": "forceAtlas2Based", "stabilization": {"iterations": 150}},
                "interaction": {"hover": True, "navigationButtons": True},
                "edges": {"arrows": {"to": {"enabled": True}}},
            }
        )
    )
    # PyVis's default template loads Bootstrap from a CDN even in inline mode.
    template = network.templateEnv.from_string(
        """<!doctype html>
<html><head><meta charset="utf-8">
<style>{% include 'lib/vis-9.1.2/vis-network.css' %}
body { margin: 0; } #graph { width: 100%; height: 620px; }
</style>
<script>{% include 'lib/vis-9.1.2/vis-network.min.js' %}</script>
</head><body><div id="graph"></div>
<script>
const nodes = new vis.DataSet({{ nodes | tojson }});
const edges = new vis.DataSet({{ edges | tojson }});
const network = new vis.Network(
    document.getElementById("graph"), {nodes, edges}, {{ options | safe }}
);
</script></body></html>"""
    )
    return template.render(
        nodes=network.nodes, edges=network.edges, options=network.get_network_data()[-1]
    )


def filter_box(records: list[Record], kind: Kind) -> list[Record]:
    with st.sidebar.expander(f"{kind.title()} filters", expanded=True):
        types = sorted(
            {label for record in records for label in record.labels}
            if kind == "node"
            else {record.edge_type for record in records if record.edge_type is not None}
        )
        selected_types = st.multiselect("Types (any selected type)", types, key=f"{kind}_types")
        query = st.text_input("ID or text contains", key=f"{kind}_query")
        properties = sorted({key for record in records for key in property_values(record)})
        property_key = st.selectbox(
            "Property",
            [None, *properties],
            format_func=lambda key: "(any)" if key is None else key,
            key=f"{kind}_property",
        )
        operator = st.selectbox("Operator", OPERATORS, key=f"{kind}_operator")
        value = st.text_input(
            "Value",
            key=f"{kind}_value",
            help='Equals uses JSON: "London", 42, true, null, or ["a", "b"]. Dates use ISO strings.',
            disabled=property_key is None or operator == "exists",
        )
        if property_key is not None and operator == "equals":
            try:
                json.loads(value)
            except json.JSONDecodeError:
                st.error('Enter a JSON value for equality, e.g. "London" or 42.')
                st.stop()
        return filter_records(records, selected_types, query, property_key, operator, value)


def main() -> None:
    st.set_page_config(page_title="LPGraph explorer", layout="wide")
    st.title("LPGraph explorer")
    st.caption("Create or browse small demo graphs. Drag nodes, zoom, and hover for details.")
    address, tenant, limit, submitted = graph_controls()
    if submitted:
        # Never keep displaying another tenant's data after a failed refresh.
        clear_view()
        try:
            with st.spinner("Reading graph..."):
                view = load_view(address.strip(), tenant.strip(), limit)
        except (grpc.RpcError, ValueError, RuntimeError) as error:
            st.error(f"Could not load graph: {error}")
            st.stop()
        st.session_state["graph_view"] = view
        st.session_state["graph_connection"] = (address.strip(), tenant.strip())
    if "graph_view" not in st.session_state:
        st.info("List and select an existing graph, enter its tenant UUID, or create a new graph.")
        return
    view = st.session_state["graph_view"]
    loaded_address, loaded_tenant = st.session_state["graph_connection"]
    st.caption(f"Loaded from {loaded_address} - tenant {loaded_tenant}")
    if (address, tenant) == (loaded_address, loaded_tenant):
        if record_editor(loaded_address, loaded_tenant, view):
            try:
                view = load_view(loaded_address, loaded_tenant, limit)
            except (grpc.RpcError, ValueError, RuntimeError, TimeoutError) as error:
                st.warning(
                    f"The record was created, but refreshing failed: {error}. The visualization is stale; refresh manually."
                )
            else:
                st.session_state["graph_view"] = view
    else:
        st.info("Load the selected tenant to enable node and edge creation.")
    if view.truncated:
        st.warning(
            f"Partial graph: the {', '.join(view.truncated)} limit was reached. "
            "Filters and discovered properties cover only loaded records, including fetched edge endpoints."
        )
    if view.missing_endpoints:
        st.warning(
            f"{len(view.missing_endpoints)} endpoints were unavailable; their edges cannot be drawn."
        )
    st.sidebar.subheader("Filters")
    mode = st.sidebar.radio("Show", ["Nodes and edges", "Nodes only", "Edges and endpoints"])
    nodes = filter_box(view.nodes, "node")
    edges = filter_box(view.edges, "edge")
    node_ids = {node.id for node in nodes}
    edges = [edge for edge in edges if edge.source in node_ids and edge.target in node_ids]
    if mode == "Nodes only":
        edges = []
    elif mode == "Edges and endpoints":
        endpoints = {endpoint for edge in edges for endpoint in (edge.source, edge.target)}
        nodes = [node for node in nodes if node.id in endpoints]
    st.sidebar.caption(
        "Node filters keep matching nodes and edges between them. Edge filters keep matching edges. "
        "No selected types means all types. Refresh to discover newly written properties."
    )
    st.write(f"**{len(nodes)} nodes - {len(edges)} edges**")
    if not nodes:
        st.info(
            "This graph is empty."
            if not view.nodes and not view.edges
            else "No records match the current filters."
        )
        return
    st.iframe(topology_html(nodes, edges), height=640, alt="Directed LPGraph topology")
    with st.expander("Inspect a record", expanded=True):
        records = {(record.kind, record.id): record for record in [*nodes, *edges]}
        selected = st.selectbox(
            "Record",
            list(records),
            format_func=lambda key: f"{key[0]}: {key[1]}",
            key="inspect_record",
        )
        st.json(record_details(records[selected]))


if __name__ == "__main__":
    main()
