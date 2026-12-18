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
"""
Thin client for the nidx Labeled Property Graph (LPG) API.

The client wraps nidx gRPC calls and translates gRPC errors into the Python
exceptions defined in this module, so callers never see `grpc.aio.AioRpcError`.
Each tenant can own at most one graph.

Node ids are assigned by the server on creation. Node labels are immutable,
while their properties and taxonomies can be updated.
"""

from dataclasses import dataclass, field
from datetime import datetime

from nucliadb.common.nidx import NidxUtility

PropertyValue = str | int | float | bool | datetime

# Maps a taxonomy identifier to its hierarchical terms, e.g.
# {"region": {"/europe/spain"}, "discipline": {"/science/physics", "/arts"}}
Taxonomies = dict[str, set[str]]


@dataclass
class Node:
    id: str
    labels: frozenset[str]
    properties: dict[str, PropertyValue] = field(default_factory=dict)
    taxonomies: Taxonomies = field(default_factory=dict)


class LPGError(Exception):
    """Base class for all LPG client errors."""


class InvalidNodeError(LPGError, ValueError):
    """The node is not valid, e.g. it has no labels."""


class GraphAlreadyExistsError(LPGError):
    """The tenant already has a graph."""

    def __init__(self, tenant_id: str):
        self.tenant_id = tenant_id
        super().__init__(f"Graph already exists for tenant {tenant_id}")


class GraphNotFoundError(LPGError):
    """The tenant has no graph."""

    def __init__(self, tenant_id: str):
        self.tenant_id = tenant_id
        super().__init__(f"Graph not found for tenant {tenant_id}")


class NodeNotFoundError(LPGError):
    """The graph has no node with the given id."""

    def __init__(self, tenant_id: str, node_id: str):
        self.tenant_id = tenant_id
        self.node_id = node_id
        super().__init__(f"Node {node_id} not found for tenant {tenant_id}")


class LPGClient:
    def __init__(self, nidx: NidxUtility):
        self.nidx = nidx

    async def create_graph(self, tenant_id: str) -> None:
        """
        Create the graph of a tenant.

        :raises GraphAlreadyExistsError: if the tenant already has a graph.
        :raises LPGError: on any other nidx error.
        """
        raise NotImplementedError()

    async def delete_graph(self, tenant_id: str) -> None:
        """
        Delete the graph of a tenant.

        :raises GraphNotFoundError: if the tenant has no graph.
        :raises LPGError: on any other nidx error.
        """
        raise NotImplementedError()

    async def create_node(
        self,
        tenant_id: str,
        *,
        labels: frozenset[str],
        properties: dict[str, PropertyValue] | None = None,
        taxonomies: Taxonomies | None = None,
    ) -> str:
        """
        Create a node in the graph of a tenant and return its server-assigned id.

        Every call creates a new node, even if another node has the same
        labels, properties and taxonomies.

        The node is stored immediately, but it may take a while until it is
        searchable (eventual consistency).

        :raises InvalidNodeError: if no labels are given.
        :raises GraphNotFoundError: if the tenant has no graph.
        :raises LPGError: on any other nidx error.
        """
        if not labels:
            raise InvalidNodeError("A node needs at least one label")
        raise NotImplementedError()

    async def get_node(self, tenant_id: str, node_id: str) -> Node:
        """
        Get a node from the graph of a tenant.

        :raises GraphNotFoundError: if the tenant has no graph.
        :raises NodeNotFoundError: if the graph has no node with the given id.
        :raises LPGError: on any other nidx error.
        """
        raise NotImplementedError()

    async def update_node(
        self,
        tenant_id: str,
        node_id: str,
        *,
        set_properties: dict[str, PropertyValue] | None = None,
        remove_properties: set[str] | None = None,
        set_taxonomies: Taxonomies | None = None,
        remove_taxonomies: set[str] | None = None,
    ) -> Node:
        """
        Update the mutable fields of a node: properties and taxonomies.
        Labels are immutable and cannot be updated.

        Properties in `set_properties` are added or overwritten, the rest are
        kept. Each taxonomy in `set_taxonomies` replaces all the terms of that
        taxonomy on the node (no partial updates of a taxonomy's terms); the
        rest are kept. `remove_taxonomies` removes whole taxonomies by id.
        Removing a property or taxonomy the node does not have is a no-op.

        Returns the updated node.

        :raises ValueError: if the same property or taxonomy is both set and removed.
        :raises GraphNotFoundError: if the tenant has no graph.
        :raises NodeNotFoundError: if the graph has no node with the given id.
        :raises LPGError: on any other nidx error.
        """
        properties_set_and_removed = (set_properties or {}).keys() & (remove_properties or set())
        if properties_set_and_removed:
            raise ValueError(
                f"Properties cannot be set and removed at the same time: {sorted(properties_set_and_removed)}"
            )
        taxonomies_set_and_removed = (set_taxonomies or {}).keys() & (remove_taxonomies or set())
        if taxonomies_set_and_removed:
            raise ValueError(
                f"Taxonomies cannot be set and removed at the same time: {sorted(taxonomies_set_and_removed)}"
            )
        raise NotImplementedError()
