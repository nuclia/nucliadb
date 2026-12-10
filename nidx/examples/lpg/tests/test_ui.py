# Copyright (C) 2021 Bosutech XXI S.L.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
import json
import re
from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from nidx_protos import nidx_pb2, nodewriter_pb2

from nidx.examples.lpg.storage import FindPage, LPGraph, NidxClient, PropertyValue, Record, Taxonomy

AppTest = pytest.importorskip("streamlit.testing.v1").AppTest
pytest.importorskip("pyvis")
ui = pytest.importorskip("nidx.examples.lpg.ui")

TENANT = str(uuid4())


def node(id: str, labels: list[str], **properties: PropertyValue) -> Record:
    return Record(TENANT, "node", id, properties, labels=labels)


def edge(id: str, source: str, target: str, **properties: PropertyValue) -> Record:
    return Record(TENANT, "edge", id, properties, source=source, target=target, edge_type="KNOWS")


def sample_view() -> ui.GraphView:
    return ui.GraphView(
        [
            node("a", ["Person"], name="Alice", active=True),
            node("b", ["Person", "Employee"], name="Bob", active=False),
            node("c", ["Company"], name="Acme"),
        ],
        [edge("ab", "a", "b", since=2024), edge("bc", "b", "c", since=2020)],
    )


def test_read_view_fetches_endpoints_and_reports_partial_data() -> None:
    graph = Mock(spec=LPGraph)
    graph.vector_dimension = 3
    a, b = node("a", ["Person"]), node("b", ["Company"])
    graph.find_page.side_effect = [
        FindPage([a], "more-nodes"),
        FindPage([edge("ab", "a", "b"), edge("ax", "a", "missing")], "more-edges"),
    ]
    graph.get_many.return_value = [b, None]

    view = ui.read_view(graph, 10)

    assert view.nodes == [a, b]
    assert view.truncated == ["node", "edge"]
    assert view.missing_endpoints == ["missing"]
    graph.get_many.assert_called_once_with("node", ["b", "missing"])
    assert graph.find_page.call_args_list[0].kwargs == {"page_size": 10}


def test_load_view_detects_configuration_and_closes_on_failure(monkeypatch) -> None:
    client = Mock()
    client.lpg_client.GetGraph.return_value = nidx_pb2.GraphInfo(
        tenant_id=TENANT,
        vectorsets_configs={"custom": nodewriter_pb2.VectorIndexConfig(vector_dimension=384)},
    )
    graph_constructor = Mock()
    monkeypatch.setattr(ui, "NidxClient", Mock(return_value=client))
    monkeypatch.setattr(ui, "LPGraph", graph_constructor)
    monkeypatch.setattr(ui, "read_view", Mock(side_effect=RuntimeError("read failed")))

    with pytest.raises(RuntimeError, match="read failed"):
        ui.load_view("localhost:10000", TENANT, 10)

    graph_constructor.assert_called_once_with(client, TENANT, vectorset="custom", vector_dimension=384)
    client.close.assert_called_once()


def test_filters_discover_and_match_typed_and_text_properties() -> None:
    date = datetime(2026, 1, 1, tzinfo=timezone.utc)
    a = node(
        "a",
        ["Person", "Employee"],
        active=True,
        age=1,
        absent=None,
        joined=date,
        taxonomy=Taxonomy("/teams/engineering"),
        tags=["a", "b"],
    )
    b = node("b", ["Company"], age=2)
    a.text_chunks["bio"] = ["Works on graph search"]
    a.text_chunks["age"] = ["one"]
    records = [a, b]

    assert ui.filter_records(records, ["Employee"], "GRAPH", "bio", "contains", "search") == [a]
    assert ui.filter_records(records, [], "", "absent", "exists", "") == [a]
    assert ui.filter_records(records, [], "", "absent", "equals", "null") == [a]
    assert ui.filter_records(records, [], "", "age", "equals", "true") == []
    assert ui.filter_records(records, [], "", "age", "equals", "1") == [a]
    assert ui.filter_records(records, [], "", "active", "equals", "1") == []
    assert ui.filter_records(records, [], "", "joined", "equals", json.dumps(date.isoformat())) == [a]
    assert ui.filter_records(records, [], "", "taxonomy", "contains", "/teams") == [a]
    assert ui.filter_records(records, [], "", "tags", "equals", '["a", "b"]') == [a]
    assert ui.filter_records(records, [], "", "missing", "contains", "") == []


def test_topology_retains_direction_parallel_edges_loops_and_escapes_html() -> None:
    nodes = [node("a", ["Person"], name="<script>alert(1)</script>"), node("b", ["Person"])]
    edges = [
        edge("first", "a", "b"),
        edge("second", "a", "b"),
        edge("loop", "a", "a"),
        edge("dangling", "a", "missing"),
    ]
    html = ui.topology_html(nodes, edges)
    match = re.search(r"edges = new vis.DataSet\((.*?)\);", html)
    assert match is not None
    rendered = json.loads(match.group(1))
    assert [item["id"] for item in rendered] == ["first", "second", "loop"]
    assert all(item["arrows"] == "to" for item in rendered)
    assert "<script>alert(1)</script>" not in html
    node_match = re.search(r"nodes = new vis.DataSet\((.*?)\);", html)
    assert node_match is not None
    assert "&lt;script&gt;" in json.loads(node_match.group(1))[0]["title"]
    assert not re.search(r"<(?:script|link)\b[^>]*(?:src|href)=[\"']https?://", html)


def test_ui_filters_modes_and_refresh_failure(monkeypatch) -> None:
    loader = Mock(return_value=sample_view())
    monkeypatch.setattr(ui, "load_view", loader)
    app = AppTest.from_string("from nidx.examples.lpg.ui import main\nmain()").run()
    assert not app.exception
    app.text_input(key="manual_tenant").input(TENANT)
    app.button(key="load_graph").click().run()
    assert not app.exception
    assert any("3 nodes" in item.value and "2 edges" in item.value for item in app.markdown)

    app.multiselect(key="node_types").select("Person").run()
    assert not app.exception
    assert any("2 nodes" in item.value and "1 edges" in item.value for item in app.markdown)
    app.selectbox(key="edge_property").select("since")
    app.selectbox(key="edge_operator").select("equals").run()
    app.text_input(key="edge_value").input("2020").run()
    assert not app.exception
    assert any("2 nodes" in item.value and "0 edges" in item.value for item in app.markdown)
    app.text_input(key="edge_value").input("not JSON").run()
    assert len(app.error) == 1
    assert not app.exception

    app.text_input(key="edge_value").input("2024")
    app.radio[0].set_value("Edges and endpoints").run()
    assert not app.exception
    assert any("2 nodes" in item.value and "1 edges" in item.value for item in app.markdown)
    loader.side_effect = RuntimeError("service unavailable")
    app.button(key="load_graph").click().run()
    assert not app.exception
    assert "service unavailable" in app.error[0].value
    assert "graph_view" not in app.session_state


def test_graph_client_lists_with_cursor_and_ui_helpers_close_connections(monkeypatch) -> None:
    client = NidxClient("localhost:10000")
    try:
        client.lpg_client.ListGraphs = Mock(return_value=nidx_pb2.ListGraphsResponse())
        client.list_graphs(page_size=2, page_token=TENANT)
        request = client.lpg_client.ListGraphs.call_args.args[0]
        assert request.page_size == 2 and request.page_token == TENANT
        with pytest.raises(ValueError):
            client.list_graphs(page_size=1001)
        with pytest.raises(ValueError):
            client.list_graphs(page_token="invalid")
    finally:
        client.close()

    fake = Mock()
    monkeypatch.setattr(ui, "NidxClient", Mock(return_value=fake))
    fake.list_graphs.side_effect = RuntimeError("listing failed")
    with pytest.raises(RuntimeError, match="listing failed"):
        ui.list_graphs("localhost:10000")
    fake.close.assert_called_once()
    fake.reset_mock()
    creator = Mock(side_effect=RuntimeError("creation failed"))
    monkeypatch.setattr(ui.LPGraph, "create", creator)
    with pytest.raises(RuntimeError, match="creation failed"):
        ui.create_graph("localhost:10000", TENANT, 384)
    creator.assert_called_once_with(fake, TENANT, vector_dimension=384)
    fake.close.assert_called_once()


def test_ui_lists_pages_creates_and_loads_graphs(monkeypatch) -> None:
    other = str(uuid4())
    catalog = Mock(
        side_effect=[
            nidx_pb2.ListGraphsResponse(
                graphs=[nidx_pb2.GraphInfo(tenant_id=TENANT)], next_page_token=TENANT
            ),
            nidx_pb2.ListGraphsResponse(graphs=[nidx_pb2.GraphInfo(tenant_id=other)]),
        ]
    )
    creator = Mock(side_effect=lambda address, tenant, dimension: tenant)
    loader = Mock(return_value=ui.GraphView([], []))
    monkeypatch.setattr(ui, "list_graphs", catalog)
    monkeypatch.setattr(ui, "create_graph", creator)
    monkeypatch.setattr(ui, "load_view", loader)
    app = AppTest.from_string("from nidx.examples.lpg.ui import main\nmain()").run()
    app.button(key="list_graphs").click().run()
    assert not app.exception
    assert TENANT in app.selectbox(key="selected_graph").options
    app.button(key="more_graphs").click().run()
    catalog.assert_called_with("127.0.0.1:10000", TENANT)
    assert other in app.selectbox(key="selected_graph").options
    assert app.button(key="more_graphs").disabled
    app.selectbox(key="selected_graph").select(TENANT).run()
    app.button(key="load_graph").click().run()
    loader.assert_called_with("127.0.0.1:10000", TENANT, 200)
    assert not app.exception
    assert app.info[0].value == "This graph is empty."

    app.button(key="create_graph").click().run()
    assert not app.exception
    created = creator.call_args.args[1]
    assert str(UUID(created)) == created
    assert creator.call_args.args[2] == 3
    assert app.text_input(key="manual_tenant").value == created
    assert app.selectbox(key="selected_graph").value is None
    assert len(app.success) == 1
    app.button(key="load_graph").click().run()
    loader.assert_called_with("127.0.0.1:10000", created, 200)
    creator.side_effect = RuntimeError("unavailable")
    app.text_input(key="new_tenant").input(other)
    app.button(key="create_graph").click().run()
    assert not app.exception
    assert any(other in item.value and "unavailable" in item.value for item in app.error)
    app.text_input(key="api_address").input("other:10000").run()
    assert not app.exception
    assert "graph_view" not in app.session_state
    assert "graph_catalog" not in app.session_state


def test_parse_record_typed_properties_taxonomy_chunks_and_vectors() -> None:
    record, embeddings = ui.parse_record(
        TENANT,
        "node",
        "a",
        '["Person", "Employee"]',
        "",
        "",
        "",
        '{"name":"Alice","active":true,"age":42,"tags":["demo"],"notes":null}',
        '{"team":["/engineering/search","/teams/platform"],"single":"/demo"}',
        '{"bio":["First","Second"]}',
        '{"bio":[[1,0,0],[0,1,0]]}',
    )
    assert record.labels == ["Person", "Employee"]
    assert record.properties == {
        "name": "Alice",
        "active": True,
        "age": 42,
        "tags": ["demo"],
        "notes": None,
        "team": Taxonomy(["/engineering/search", "/teams/platform"]),
        "single": Taxonomy("/demo"),
    }
    assert record.text_chunks == {"bio": ["First", "Second"]}
    assert embeddings == {"bio": [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]]}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("labels", "[]"),
        ("labels", '["Person","Person"]'),
        ("properties", '{"nested":{"key":"value"}}'),
        ("properties", '{"bad":NaN}'),
        ("taxonomy", '{"team":"relative/path"}'),
        ("taxonomy", '{"active":"/demo"}'),
        ("chunks", '{"bio":[]}'),
        ("vectors", '{"bio":[[true,0,0]]}'),
    ],
)
def test_parse_record_rejects_invalid_input(field: str, value: str) -> None:
    args = {
        "tenant": TENANT,
        "kind": "node",
        "id": "a",
        "labels": '["Person"]',
        "source": "",
        "target": "",
        "edge_type": "",
        "properties": '{"active":true}',
        "taxonomy": "{}",
        "chunks": "{}",
        "vectors": "{}",
    }
    args[field] = value
    with pytest.raises(ValueError):
        ui.parse_record(**args)


def test_create_record_uses_client_and_rejects_overwrite(monkeypatch) -> None:
    client, graph = Mock(), Mock(spec=LPGraph)
    monkeypatch.setattr(ui, "NidxClient", Mock(return_value=client))
    monkeypatch.setattr(ui, "open_graph", Mock(return_value=graph))
    record = node("a", ["Person"])
    graph.get.return_value = record
    with pytest.raises(ValueError, match="already exists"):
        ui.create_record("localhost:10000", record, {})
    graph.upsert_node.assert_not_called()
    client.close.assert_called_once()
    client.reset_mock()
    graph.get.return_value = None
    graph.upsert_node.return_value = record
    assert ui.create_record("localhost:10000", record, {}) == record
    graph.upsert_node.assert_called_once_with("a", ["Person"], {}, text_chunks={}, embeddings={})
    client.close.assert_called_once()
    edge_record = edge("ab", "a", "b")
    graph.upsert_edge.side_effect = ValueError("Endpoint missing")
    with pytest.raises(ValueError, match="Endpoint missing"):
        ui.create_record("localhost:10000", edge_record, {})
    graph.upsert_edge.assert_called_once_with("ab", "a", "KNOWS", "b", {}, text_chunks={}, embeddings={})
    assert client.close.call_count == 2


def test_record_creation_forms_refresh_and_report_failures(monkeypatch) -> None:
    loader = Mock(return_value=sample_view())
    writer = Mock()
    monkeypatch.setattr(ui, "load_view", loader)
    monkeypatch.setattr(ui, "create_record", writer)
    app = AppTest.from_string("from nidx.examples.lpg.ui import main\nmain()").run()
    app.text_input(key="manual_tenant").input(TENANT)
    app.button(key="load_graph").click().run()
    app.text_input(key="create_node_id").input("new-node")
    app.text_area(key="create_node_properties").input("not JSON")
    app.button(key="create_node").click().run()
    assert not app.exception
    assert "Invalid node" in app.error[0].value
    writer.assert_not_called()
    app.text_area(key="create_node_properties").input('{"name":"Demo"}')
    app.text_area(key="create_node_taxonomy").input('{"team":"/demo"}')
    app.text_area(key="create_node_chunks").input('{"bio":["Demo text"]}')
    app.text_area(key="create_node_vectors").input('{"bio":[[1,0,0]]}')
    app.button(key="create_node").click().run()
    assert not app.exception
    assert writer.call_args.args[0] == "127.0.0.1:10000"
    record = writer.call_args.args[1]
    assert record.tenant == TENANT and record.id == "new-node"
    assert record.properties["team"] == Taxonomy("/demo")
    assert writer.call_args.args[2] == {"bio": [[1.0, 0.0, 0.0]]}
    assert loader.call_count == 2
    assert any("Created node" in item.value for item in app.success)

    app.text_input(key="create_edge_id").input("new-edge")
    app.text_input(key="create_edge_type").input("KNOWS")
    app.selectbox(key="create_edge_source").select("a")
    app.selectbox(key="create_edge_target").select("b")
    writer.side_effect = TimeoutError("visibility timeout")
    app.button(key="create_edge").click().run()
    assert not app.exception
    assert "new-edge" in app.error[0].value and "may have been written" in app.error[0].value
    assert writer.call_args.args[1].source == "a"
    assert writer.call_args.args[1].target == "b"
    assert loader.call_count == 2
    writer.side_effect = None
    loader.side_effect = RuntimeError("refresh failed")
    app.button(key="create_edge").click().run()
    assert not app.exception
    assert any("visualization is stale" in item.value for item in app.warning)
    app.text_input(key="manual_tenant").input(str(uuid4()))
    app.button(key="load_graph").click().run()
    assert not app.exception
    assert "graph_view" not in app.session_state
