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


import asyncio
import datetime
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from nucliadb.common.models_utils import from_proto
from nucliadb.common.settings import ResourceReadSettings
from nucliadb.ingest import serialize
from nucliadb.reader.api.models import ResourceField
from nucliadb_models.common import FieldTypeName
from nucliadb_models.search import ResourceProperties
from nucliadb_protos.resources_pb2 import Conversation as PBConversation
from nucliadb_protos.resources_pb2 import FieldRef, FieldType, Message


def test_serialize_conversation_field():
    pb = PBConversation()
    m1 = Message()
    m1.timestamp.FromDatetime(datetime.datetime.now())
    m1.content.attachments_fields.append(FieldRef(field_type=FieldType.LINK, field_id="mylink"))
    pb.messages.append(m1)
    resource_field = ResourceField(field_id="conv", field_type=FieldTypeName.CONVERSATION)
    resource_field.value = from_proto.conversation_page(pb, total=1, pages=1, page=1)
    assert resource_field.value.messages
    assert resource_field.value.messages[0].content.attachments_fields[0].field_id == "mylink"
    assert (
        resource_field.value.messages[0].content.attachments_fields[0].field_type == FieldTypeName.LINK
    )


@pytest.mark.parametrize(
    ("configured_limit", "explicit_limit", "expected_limit"),
    [(None, None, 16), ("2", None, 2), ("2", 3, 3)],
)
async def test_serialize_field_concurrency(
    monkeypatch: pytest.MonkeyPatch,
    configured_limit: str | None,
    explicit_limit: int | None,
    expected_limit: int,
) -> None:
    if configured_limit is None:
        monkeypatch.delenv("MAX_PARALLEL_FIELD_SERIALIZATIONS", raising=False)
    else:
        monkeypatch.setenv("MAX_PARALLEL_FIELD_SERIALIZATIONS", configured_limit)

    orm_resource = Mock(uuid="rid", fields={}, get_fields=AsyncMock())
    with (
        patch.object(serialize, "resource_read_settings", ResourceReadSettings()),
        patch.object(serialize, "get_driver", return_value=MagicMock()),
        patch.object(serialize, "get_orm_resource", return_value=orm_resource),
        patch.object(serialize, "serialize_resource_metadata"),
        patch.object(serialize, "serialize_fields_data") as serialize_fields,
    ):
        await serialize.serialize(
            "kbid",
            "rid",
            [ResourceProperties.ERRORS],
            [],
            [],
            max_parallel_field_serializations=explicit_limit,
        )

    (serialization_call,) = serialize_fields.await_args_list
    semaphore: asyncio.Semaphore = serialization_call.kwargs["concurrency_control"]
    for _ in range(expected_limit):
        assert not semaphore.locked()
        await semaphore.acquire()
    assert semaphore.locked()
