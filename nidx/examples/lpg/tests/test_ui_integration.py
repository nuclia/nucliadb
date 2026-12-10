# Copyright (C) 2021 Bosutech XXI S.L.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
from uuid import uuid4

import pytest
from nidx_protos import nidx_pb2

from nidx.examples.lpg.storage import LPGraph, NidxClient, PropertyFilter, Taxonomy

pytest.importorskip("streamlit")
pytest.importorskip("pyvis")
ui = pytest.importorskip("nidx.examples.lpg.ui")


def test_ui_creates_nodes_edges_chunks_vectors_and_taxonomy(lpg_address: str) -> None:
    tenant = str(uuid4())
    ui.create_graph(lpg_address, tenant, 3)
    client = NidxClient(lpg_address)
    try:
        a, vectors = ui.parse_record(
            tenant,
            "node",
            "a",
            '["Person","Employee"]',
            "",
            "",
            "",
            '{"name":"Alice","active":true,"age":42,"tags":["demo"],"notes":null}',
            '{"discipline":["/engineering/search","/teams/platform"]}',
            '{"bio":["First chunk","Second chunk"]}',
            '{"bio":[[1,0,0],[0,1,0]]}',
        )
        ui.create_record(lpg_address, a, vectors)
        b, _ = ui.parse_record(
            tenant,
            "node",
            "b",
            '["Person"]',
            "",
            "",
            "",
            "{}",
            "{}",
            "{}",
            "{}",
        )
        ui.create_record(lpg_address, b, {})
        e, edge_vectors = ui.parse_record(
            tenant,
            "edge",
            "ab",
            "[]",
            "a",
            "b",
            "KNOWS",
            '{"since":2026}',
            '{"relation":"/relationships/work"}',
            '{"context":["Colleagues"]}',
            '{"context":[[0,0,1]]}',
        )
        ui.create_record(lpg_address, e, edge_vectors)
        graph = LPGraph(client, tenant)
        assert graph.get_node("a").properties == a.properties
        assert graph.get_edge("ab").properties == e.properties
        assert graph.get_node("a").properties["discipline"] == Taxonomy(
            ["/engineering/search", "/teams/platform"]
        )
        assert [
            record.id
            for record in graph.find("node", PropertyFilter("discipline", "in", value="/engineering"))
        ] == ["a"]
        response = client.lpg_client.GetRecords(
            nidx_pb2.GetRecordsRequest(
                tenant_id=tenant,
                keys=[
                    nidx_pb2.LpgRecordKey(kind=nidx_pb2.LPG_NODE, id="a"),
                    nidx_pb2.LpgRecordKey(kind=nidx_pb2.LPG_EDGE, id="ab"),
                ],
            )
        )
        stored = {record.key.id: record for record in response.records}
        assert list(stored["a"].text_properties["bio"].chunks) == ["First chunk", "Second chunk"]
        assert [
            list(vector.values) for vector in stored["a"].text_properties["bio"].embeddings
        ] == vectors["bio"]
        assert list(stored["ab"].text_properties["context"].embeddings[0].values) == [0, 0, 1]
        view = ui.load_view(lpg_address, tenant, 10)
        assert {record.id for record in view.nodes} == {"a", "b"}
        assert [record.id for record in view.edges] == ["ab"]
        assert view.vector_dimension == 3
        with pytest.raises(ValueError, match="already exists"):
            ui.create_record(lpg_address, a, vectors)
        bad, _ = ui.parse_record(
            tenant,
            "node",
            "bad",
            '["Person"]',
            "",
            "",
            "",
            "{}",
            "{}",
            '{"bio":["Text"]}',
            "{}",
        )
        with pytest.raises(ValueError, match="3 dimensions"):
            ui.create_record(lpg_address, bad, {"bio": [[1, 0]]})
        assert graph.get_node("bad") is None
        missing, _ = ui.parse_record(
            tenant,
            "edge",
            "missing",
            "[]",
            "a",
            "unknown",
            "KNOWS",
            "{}",
            "{}",
            "{}",
            "{}",
        )
        with pytest.raises(ValueError, match="Endpoint"):
            ui.create_record(lpg_address, missing, {})
        assert graph.get_edge("missing") is None
    finally:
        client.lpg_client.DeleteGraph(nidx_pb2.GraphRequest(tenant_id=tenant))
        client.close()
