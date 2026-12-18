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

from collections.abc import AsyncIterator
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from nucliadb.common.lpg import (
    GraphAlreadyExistsError,
    GraphNotFoundError,
    LPGClient,
    Node,
    NodeNotFoundError,
    PropertyValue,
    Taxonomies,
)
from nucliadb.common.nidx import NidxUtility


@pytest.fixture(scope="function")
def lpg_client(component_nidx_utility: NidxUtility) -> LPGClient:
    return LPGClient(nidx=component_nidx_utility)


@pytest.fixture(scope="function")
async def graph(lpg_client: LPGClient) -> AsyncIterator[str]:
    """Creates a graph for a random tenant and yields the tenant id."""
    tenant_id = str(uuid4())
    await lpg_client.create_graph(tenant_id=tenant_id)
    yield tenant_id
    await lpg_client.delete_graph(tenant_id=tenant_id)


async def test_create_and_delete_graph(lpg_client: LPGClient) -> None:
    tenant_id = str(uuid4())

    await lpg_client.create_graph(tenant_id=tenant_id)
    try:
        with pytest.raises(GraphAlreadyExistsError):
            await lpg_client.create_graph(tenant_id=tenant_id)
    finally:
        await lpg_client.delete_graph(tenant_id=tenant_id)


async def test_create_and_get_node(lpg_client: LPGClient, graph: str) -> None:
    labels = frozenset({"Person", "Employee"})
    properties: dict[str, PropertyValue] = {
        "name": "Alice",
        "age": 42,
        "salary": 1234.5,
        "active": True,
        "joined_at": datetime(2020, 1, 15, tzinfo=timezone.utc),
    }
    taxonomies: Taxonomies = {
        "department": {"/engineering/backend"},
        "region": {"/europe/spain", "/europe/france"},
    }

    node_id = await lpg_client.create_node(
        tenant_id=graph, labels=labels, properties=properties, taxonomies=taxonomies
    )

    assert node_id
    stored_node = await lpg_client.get_node(tenant_id=graph, node_id=node_id)
    assert stored_node == Node(id=node_id, labels=labels, properties=properties, taxonomies=taxonomies)


async def test_create_same_node_twice_creates_two_nodes(lpg_client: LPGClient, graph: str) -> None:
    labels = frozenset({"Person"})
    properties: dict[str, PropertyValue] = {"name": "Alice"}

    first_node_id = await lpg_client.create_node(tenant_id=graph, labels=labels, properties=properties)
    second_node_id = await lpg_client.create_node(tenant_id=graph, labels=labels, properties=properties)

    assert first_node_id != second_node_id
    first_node = await lpg_client.get_node(tenant_id=graph, node_id=first_node_id)
    second_node = await lpg_client.get_node(tenant_id=graph, node_id=second_node_id)
    assert first_node == Node(id=first_node_id, labels=labels, properties=properties)
    assert second_node == Node(id=second_node_id, labels=labels, properties=properties)


async def test_create_node_without_graph(lpg_client: LPGClient) -> None:
    tenant_without_graph = str(uuid4())
    with pytest.raises(GraphNotFoundError):
        await lpg_client.create_node(tenant_id=tenant_without_graph, labels=frozenset({"Person"}))


async def test_get_missing_node(lpg_client: LPGClient, graph: str) -> None:
    with pytest.raises(NodeNotFoundError):
        await lpg_client.get_node(tenant_id=graph, node_id="missing")


async def test_update_node_properties_and_taxonomies(lpg_client: LPGClient, graph: str) -> None:
    node_id = await lpg_client.create_node(
        tenant_id=graph,
        labels=frozenset({"Person"}),
        properties={"name": "Alice", "age": 42, "nickname": "Al"},
        taxonomies={
            "department": {"/engineering", "/research"},
            "region": {"/europe/spain"},
            "skill": {"/python"},
        },
    )

    updated_node = await lpg_client.update_node(
        tenant_id=graph,
        node_id=node_id,
        set_properties={"age": 43, "email": "alice@example.com"},
        remove_properties={"nickname"},
        set_taxonomies={"department": {"/sales"}, "language": {"/spanish"}},
        remove_taxonomies={"skill"},
    )

    # "department" is replaced as a whole: "/engineering" and "/research" are gone
    expected_node = Node(
        id=node_id,
        labels=frozenset({"Person"}),
        properties={"name": "Alice", "age": 43, "email": "alice@example.com"},
        taxonomies={
            "department": {"/sales"},
            "region": {"/europe/spain"},
            "language": {"/spanish"},
        },
    )
    assert updated_node == expected_node
    assert await lpg_client.get_node(tenant_id=graph, node_id=node_id) == expected_node


async def test_update_missing_node(lpg_client: LPGClient, graph: str) -> None:
    with pytest.raises(NodeNotFoundError):
        await lpg_client.update_node(tenant_id=graph, node_id="missing", set_properties={"age": 1})
