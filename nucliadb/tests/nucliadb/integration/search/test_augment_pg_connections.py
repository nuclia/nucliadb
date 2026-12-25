# Copyright (C) 2021 Bosutech XXI S.L.
#
# nucliadb is offered under the AGPL v3.0 and as commercial software.
# For commercial licensing, contact us at info@nuclia.com.
#
# AGPL:
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.
#
"""Measure how many PG connections an /augment request uses. Run with `-s` to
see the report."""

from typing import Any

import pytest
from httpx import AsyncClient

from nucliadb.ingest.settings import DriverSettings
from nucliadb_protos.resources_pb2 import FieldType
from nucliadb_protos.writer_pb2 import BrokerMessage
from nucliadb_protos.writer_pb2_grpc import WriterStub
from tests.utils import inject_message
from tests.utils.broker_messages import BrokerMessageBuilder
from tests.utils.dirty_index import mark_dirty, wait_for_sync
from tests.utils.pg_connections import print_report, track_pg_connections, with_large_pool

N_RESOURCES = 10
FIELDS_PER_RESOURCE = 10


@pytest.fixture(scope="function")
def pg_maindb_settings(pg_maindb_settings: DriverSettings) -> DriverSettings:
    return with_large_pool(pg_maindb_settings)


def field_text(field_index: int) -> str:
    return f"Text of field {field_index}"


async def create_resource(
    nucliadb_writer: AsyncClient,
    nucliadb_ingest_grpc: WriterStub,
    kbid: str,
    resource_index: int,
) -> str:
    texts = {
        f"text-{field_index}": {"body": field_text(field_index), "format": "PLAIN"}
        for field_index in range(FIELDS_PER_RESOURCE)
    }
    messages = [
        {
            "to": ["computer"],
            "who": "person",
            "content": {"text": f"Question {message_index}"},
            "ident": str(message_index),
            "type": "QUESTION",
        }
        for message_index in range(1, 4)
    ]
    resp = await nucliadb_writer.post(
        f"/kb/{kbid}/resources",
        json={
            "title": f"Resource {resource_index}",
            "summary": f"Summary {resource_index}",
            "usermetadata": {"classifications": [{"labelset": "topic", "label": "food"}]},
            "texts": texts,
            "conversations": {"chat": {"messages": messages}},
        },
    )
    assert resp.status_code == 201, resp.text
    rid = resp.json()["uuid"]

    # Simulate processing so text fields have paragraphs and extracted text
    bmb = BrokerMessageBuilder(kbid=kbid, rid=rid, source=BrokerMessage.MessageSource.PROCESSOR)
    bmb.with_title(f"Resource {resource_index}")
    bmb.with_summary(f"Summary {resource_index}")
    for field_index in range(FIELDS_PER_RESOURCE):
        field_builder = bmb.field_builder(f"text-{field_index}", FieldType.TEXT)
        field_builder.add_paragraph(field_text(field_index))
    await inject_message(nucliadb_ingest_grpc, bmb.build())
    return rid


def augment_payload(rids: list[str]) -> dict[str, Any]:
    return {
        "resources": [
            {
                "given": rids,
                "title": True,
                "summary": True,
                "classification_labels": True,
                "fields": {
                    "text": True,
                    "classification_labels": True,
                    "filters": [{"prop": "field", "type": "text"}],
                },
            }
        ],
        "fields": [
            {
                "given": [f"{rid}/t/text-{i}" for rid in rids for i in range(FIELDS_PER_RESOURCE)],
                "text": True,
                "classification_labels": True,
                "entities": True,
            },
            {
                "given": [f"{rid}/c/chat" for rid in rids],
                "max_conversation_messages": 2,
            },
        ],
        "paragraphs": [
            {
                "given": [{"id": f"{rid}/t/text-0/0-{len(field_text(0))}"} for rid in rids],
                "text": True,
                "neighbours_after": 1,
            }
        ],
    }


@pytest.mark.deploy_modes("standalone")
async def test_augment_pg_connections(
    nucliadb_reader: AsyncClient,
    nucliadb_writer: AsyncClient,
    nucliadb_ingest_grpc: WriterStub,
    standalone_knowledgebox: str,
) -> None:
    kbid = standalone_knowledgebox
    rids = [
        await create_resource(nucliadb_writer, nucliadb_ingest_grpc, kbid, resource_index)
        for resource_index in range(N_RESOURCES)
    ]
    # injected processing messages don't go through the writer API
    await mark_dirty()
    await wait_for_sync()
    payload = augment_payload(rids)

    # Warm up so one-time work doesn't pollute the measurement
    resp = await nucliadb_reader.post(f"/kb/{kbid}/augment", json=payload)
    assert resp.status_code == 200, resp.text

    with track_pg_connections() as stats:
        resp = await nucliadb_reader.post(f"/kb/{kbid}/augment", json=payload)
    assert resp.status_code == 200, resp.text
    body = resp.json()

    print_report(
        f"/augment: {N_RESOURCES} resources x {FIELDS_PER_RESOURCE} text fields + 1 conversation",
        stats,
    )

    assert len(body["resources"]) == N_RESOURCES
    for rid in rids:
        resource = body["resources"][rid]
        assert resource["title"].startswith("Resource ")
        assert resource["summary"].startswith("Summary ")
        assert resource["classification_labels"] == {"topic": ["food"]}

        text_field = body["fields"][f"{rid}/t/text-1"]
        assert text_field["text"] == field_text(1)
        # Field labels come from computed field classifications, which we don't inject
        assert text_field["classification_labels"] == {}

        assert body["fields"][f"{rid}/c/chat"]["messages"]

        paragraph = body["paragraphs"][f"{rid}/t/text-0/0-{len(field_text(0))}"]
        assert paragraph["text"] == field_text(0)
