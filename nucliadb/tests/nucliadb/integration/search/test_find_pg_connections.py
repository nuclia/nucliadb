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
"""Measure how many PG connections a /find request uses when hydrating
resources with many fields. Run with `-s` to see the report."""

import contextlib
import dataclasses
import re
from collections import Counter
from collections.abc import AsyncGenerator, Iterator
from typing import Any
from unittest.mock import patch

import psycopg
import pytest
from httpx import AsyncClient

from nucliadb.common.maindb.pg import PGDriver
from nucliadb.ingest.settings import DriverSettings
from nucliadb_protos.resources_pb2 import FieldType
from nucliadb_protos.writer_pb2 import BrokerMessage
from nucliadb_protos.writer_pb2_grpc import WriterStub
from tests.utils import inject_message
from tests.utils.broker_messages import BrokerMessageBuilder

N_RESOURCES = 10
LARGE_POOL_SIZE = 200


@pytest.fixture(scope="function")
def pg_maindb_settings(pg_maindb_settings: DriverSettings) -> DriverSettings:
    # The default test pool (10) would cap what we observe. Make it big enough
    # so we measure the real connection demand of the request.
    return pg_maindb_settings.model_copy(
        update={
            "driver_pg_connection_pool_max_size": LARGE_POOL_SIZE,
            "driver_pg_connection_pool_acquire_timeout_ms": 5000,
        }
    )


@dataclasses.dataclass
class PGConnectionStats:
    checkouts: int = 0
    in_flight: int = 0
    peak_in_flight: int = 0
    held: int = 0
    peak_held: int = 0
    queries: Counter[str] = dataclasses.field(default_factory=Counter)


def _normalize_query(query: Any) -> str:
    if not isinstance(query, str):
        return f"<{type(query).__name__}>"
    if query == "":
        return "<empty query: psycopg_pool check_connection on checkout>"
    single_line_query = re.sub(r"\s+", " ", query).strip()
    return single_line_query[:100]


@contextlib.contextmanager
def track_pg_connections() -> Iterator[PGConnectionStats]:
    stats = PGConnectionStats()
    original_get_connection = PGDriver._get_connection
    original_execute = psycopg.AsyncCursor.execute

    @contextlib.asynccontextmanager
    async def tracked_get_connection(self: PGDriver) -> AsyncGenerator[psycopg.AsyncConnection]:
        # in_flight counts tasks waiting for or holding a connection, which is
        # the demand the request puts on the pool, independently of its size
        stats.in_flight += 1
        stats.peak_in_flight = max(stats.peak_in_flight, stats.in_flight)
        try:
            async with original_get_connection(self) as conn:
                stats.checkouts += 1
                stats.held += 1
                stats.peak_held = max(stats.peak_held, stats.held)
                try:
                    yield conn
                finally:
                    stats.held -= 1
        finally:
            stats.in_flight -= 1

    async def tracked_execute(self: psycopg.AsyncCursor, query: Any, *args: Any, **kwargs: Any) -> Any:
        stats.queries[_normalize_query(query)] += 1
        return await original_execute(self, query, *args, **kwargs)

    with (
        patch.object(PGDriver, "_get_connection", tracked_get_connection),
        patch.object(psycopg.AsyncCursor, "execute", tracked_execute),
    ):
        yield stats


def print_report(title: str, stats: PGConnectionStats) -> None:
    print(f"\n===== {title} =====")
    print(f"total connection checkouts:            {stats.checkouts}")
    print(f"peak concurrent demand (wait or held): {stats.peak_in_flight}")
    print(f"peak concurrent connections held:      {stats.peak_held}")
    print(f"total queries:                         {sum(stats.queries.values())}")
    print("top queries:")
    for query, count in stats.queries.most_common(10):
        print(f"  {count:>6}  {query}")


async def create_resource_with_many_fields(
    nucliadb_writer: AsyncClient,
    nucliadb_ingest_grpc: WriterStub,
    kbid: str,
    resource_index: int,
    fields_per_resource: int,
) -> str:
    # Only the first field matches the query, so top_k is not exhausted by a
    # single resource and every resource gets hydrated with all its fields
    field_texts = {
        f"text-{field_index}": "Potatoes" if field_index == 0 else f"Carrots field {field_index}"
        for field_index in range(fields_per_resource)
    }
    texts = {field_id: {"body": body, "format": "PLAIN"} for field_id, body in field_texts.items()}
    resp = await nucliadb_writer.post(
        f"/kb/{kbid}/resources",
        json={"title": f"Resource {resource_index} about potatoes", "texts": texts},
    )
    assert resp.status_code == 201, resp.text
    rid = resp.json()["uuid"]

    # Simulate processing so every field gets an indexed paragraph
    bmb = BrokerMessageBuilder(kbid=kbid, rid=rid, source=BrokerMessage.MessageSource.PROCESSOR)
    bmb.with_title(f"Resource {resource_index} about potatoes")
    for field_id, body in field_texts.items():
        field_builder = bmb.field_builder(field_id, FieldType.TEXT)
        field_builder.add_paragraph(body)
    await inject_message(nucliadb_ingest_grpc, bmb.build())
    return rid


@pytest.mark.parametrize("fields_per_resource", [10, 40])
@pytest.mark.deploy_modes("standalone")
async def test_find_pg_connections_with_many_fields(
    nucliadb_reader: AsyncClient,
    nucliadb_writer: AsyncClient,
    nucliadb_ingest_grpc: WriterStub,
    standalone_knowledgebox: str,
    fields_per_resource: int,
) -> None:
    kbid = standalone_knowledgebox
    for resource_index in range(N_RESOURCES):
        await create_resource_with_many_fields(
            nucliadb_writer, nucliadb_ingest_grpc, kbid, resource_index, fields_per_resource
        )

    find_payload = {
        "query": "potatoes",
        "features": ["keyword"],
        "reranker": "noop",
        "top_k": 200,
        "show": ["basic", "values", "errors"],
    }
    # Warm up so the nidx sync and other one-time work don't pollute the measurement
    resp = await nucliadb_reader.post(f"/kb/{kbid}/find", json=find_payload)
    assert resp.status_code == 200, resp.text

    with track_pg_connections() as stats:
        resp = await nucliadb_reader.post(f"/kb/{kbid}/find", json=find_payload)
    assert resp.status_code == 200, resp.text
    body = resp.json()

    print_report(
        f"/find: {N_RESOURCES} resources x {fields_per_resource} fields, top_k=200",
        stats,
    )

    assert len(body["resources"]) == N_RESOURCES
    for resource in body["resources"].values():
        assert resource["title"].endswith("about potatoes")
        assert len(resource["data"]["texts"]) == fields_per_resource
        assert resource["data"]["texts"]["text-1"]["value"]["body"] == "Carrots field 1"

    # Resources and their fields (with values and statuses) are prefetched in
    # bulk, so the number of checkouts depends neither on the number of
    # resources nor on the number of fields
    assert stats.checkouts <= 10
