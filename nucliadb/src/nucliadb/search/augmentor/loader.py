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
from collections.abc import Collection, Mapping
from typing import cast

from nucliadb.common import datamanagers
from nucliadb.common.datamanagers.resources import ResourceColumn
from nucliadb.common.ids import FieldId
from nucliadb.common.maindb.utils import get_driver
from nucliadb.ingest.fields.base import Field
from nucliadb.ingest.fields.conversation import Conversation
from nucliadb.ingest.orm.resource import Resource
from nucliadb_protos.resources_pb2 import FieldType, SplitsMetadata
from nucliadb_utils.utilities import get_storage

# (rid, field type, field id), i.e., a field without subfield
FieldKey = tuple[str, FieldType.ValueType, str]


def _field_key(field_id: FieldId) -> FieldKey:
    return (field_id.rid, field_id.pb_type, field_id.key)


class AugmentLoader:
    """Loads in bulk the maindb data an augment request needs, so augmenting
    each resource, field and paragraph doesn't query the DB one by one.

    Data is loaded in batches of `batch_size` resources, one batch after the
    other in a single transaction, so loading never uses more than one
    connection at a time. What has been loaded is kept for the lifetime of the
    loader (a request), so later loads only fetch what's missing.
    """

    def __init__(self, kbid: str, *, batch_size: int):
        self.kbid = kbid
        self.batch_size = max(batch_size, 1)
        # None for resources that don't exist
        self._resources: dict[str, Resource | None] = {}
        self._field_values_loaded: set[FieldKey] = set()
        self._splits_metadata_loaded: set[FieldKey] = set()

    def get_resource(self, rid: str) -> Resource | None:
        """Get a loaded resource. Returns None if it doesn't exist or it hasn't
        been loaded."""
        return self._resources.get(rid)

    async def get_field(self, field_id: FieldId) -> Field | None:
        resource = self.get_resource(field_id.rid)
        if resource is None:
            return None
        # Skip the field existence check like the augmentors do: the field will
        # exist in the vast majority of cases
        return await resource.get_field(field_id.key, field_id.pb_type, load=False)

    async def load(
        self,
        *,
        resources: Mapping[str, Collection[ResourceColumn]],
        field_values: Collection[FieldId] = (),
        conversation_splits_metadata: Collection[FieldId] = (),
    ) -> None:
        """Load resources with the requested columns (basic is always loaded),
        the values of `field_values` and the splits metadata of the
        conversations in `conversation_splits_metadata`.

        Resources of the requested fields are loaded too.
        """
        columns_by_rid: dict[str, set[ResourceColumn]] = {}
        for rid, columns in resources.items():
            columns_by_rid.setdefault(rid, set()).update(columns)

        values_by_rid: dict[str, set[FieldKey]] = {}
        for field_id in field_values:
            # generic field values live in the resource basic
            if field_id.pb_type == FieldType.GENERIC:
                continue
            key = _field_key(field_id)
            if key not in self._field_values_loaded:
                values_by_rid.setdefault(field_id.rid, set()).add(key)
                columns_by_rid.setdefault(field_id.rid, set())

        splits_by_rid: dict[str, set[FieldKey]] = {}
        for field_id in conversation_splits_metadata:
            key = _field_key(field_id)
            if key not in self._splits_metadata_loaded:
                splits_by_rid.setdefault(field_id.rid, set()).add(key)
                columns_by_rid.setdefault(field_id.rid, set())

        rids = list(columns_by_rid)
        if not rids:
            return

        storage = await get_storage()
        async with get_driver().ro_transaction() as txn:
            for batch_start in range(0, len(rids), self.batch_size):
                batch = rids[batch_start : batch_start + self.batch_size]

                to_load: dict[str, set[ResourceColumn]] = {}
                for rid in batch:
                    if rid not in self._resources:
                        to_load[rid] = {"basic", *columns_by_rid[rid]}
                        continue
                    resource = self._resources[rid]
                    if resource is not None:
                        missing = resource.columns_to_load(columns_by_rid[rid])
                        if missing:
                            to_load[rid] = missing

                if to_load:
                    resources_data = await datamanagers.resources.get_many(
                        txn, kbid=self.kbid, columns_by_rid=to_load
                    )
                    for rid in to_load:
                        resource_data = resources_data.get(rid)
                        if rid not in self._resources:
                            if resource_data is None or resource_data.basic is None:
                                # like Resource.get, a resource without basic doesn't exist
                                self._resources[rid] = None
                                continue
                            self._resources[rid] = Resource(
                                txn,
                                storage,
                                self.kbid,
                                rid,
                                basic=resource_data.basic,
                                disable_vectors=False,
                            )
                        resource = self._resources[rid]
                        if resource is not None and resource_data is not None:
                            resource.cache_resource_data(resource_data)

                field_keys = [
                    key
                    for rid in batch
                    if self._resources.get(rid) is not None
                    for key in values_by_rid.get(rid, ())
                ]
                if field_keys:
                    values = await datamanagers.fields.get_values(
                        txn, kbid=self.kbid, field_ids=field_keys
                    )
                    for key in field_keys:
                        field = await self._get_field(key)
                        raw_value = values.get(key)
                        if raw_value is not None:
                            field.cache_raw_value(raw_value)
                        self._field_values_loaded.add(key)

                conversation_keys = [
                    key
                    for rid in batch
                    if self._resources.get(rid) is not None
                    for key in splits_by_rid.get(rid, ())
                ]
                if conversation_keys:
                    splits_metadata = await datamanagers.conversations.get_many_splits_metadata(
                        txn,
                        kbid=self.kbid,
                        field_ids=[(rid, key) for rid, _, key in conversation_keys],
                    )
                    for key in conversation_keys:
                        rid, _, field_key = key
                        field = cast(Conversation, await self._get_field(key))
                        field.cache_splits_metadata(
                            splits_metadata.get((rid, field_key), SplitsMetadata())
                        )
                        self._splits_metadata_loaded.add(key)

    async def _get_field(self, key: FieldKey) -> Field:
        rid, field_type, field_key = key
        resource = self._resources[rid]
        assert resource is not None
        return await resource.get_field(field_key, field_type, load=False)
