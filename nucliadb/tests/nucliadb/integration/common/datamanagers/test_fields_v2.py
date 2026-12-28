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
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import psycopg
import pytest

from nucliadb.common.cache import resource_cache
from nucliadb.common.datamanagers import fields, kb, resources
from nucliadb.common.maindb.driver import Driver
from nucliadb.ingest.fields.conversation import Conversation
from nucliadb.ingest.orm.knowledgebox import KnowledgeBox
from nucliadb.ingest.orm.resource import Resource
from nucliadb_protos import resources_pb2 as rpb2
from nucliadb_protos import writer_pb2 as wpb2

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

TEXT = "t"
FILE = "f"


def make_status(
    code: wpb2.FieldStatus.Status.ValueType = wpb2.FieldStatus.Status.PROCESSED,
) -> wpb2.FieldStatus:
    s = wpb2.FieldStatus()
    s.status = code
    return s


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
async def kbid(maindb_driver: Driver) -> str:
    kbid = KnowledgeBox.new_unique_kbid()
    async with maindb_driver.rw_transaction() as txn:
        await kb.set_slug(txn, kbid=kbid, slug=f"slug-{kbid}")
        await txn.commit()
    return kbid


@pytest.fixture()
async def rid(maindb_driver: Driver, kbid: str) -> str:
    rid = Resource.new_unique_rid()
    async with maindb_driver.rw_transaction() as txn:
        await resources.set_slug(txn, kbid=kbid, rid=rid, slug=f"slug-{rid}")
        await txn.commit()
    return rid


# ---------------------------------------------------------------------------
# set / get_raw
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_set_and_get_raw(maindb_driver: Driver, kbid: str, rid: str) -> None:
    payload = b"raw-field-bytes"

    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=payload)
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        result = await fields.get_raw(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body")

    assert result == payload


@pytest.mark.asyncio
async def test_set_overwrites_existing_value(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=b"v1")
        await txn.commit()

    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=b"v2")
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        result = await fields.get_raw(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body")

    assert result == b"v2"


@pytest.mark.asyncio
async def test_get_raw_returns_none_for_missing_field(
    maindb_driver: Driver, kbid: str, rid: str
) -> None:
    async with maindb_driver.ro_transaction() as txn:
        result = await fields.get_raw(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_set_with_protobuf_message(maindb_driver: Driver, kbid: str, rid: str) -> None:
    text_field = rpb2.FieldText(body="hello world", format=rpb2.FieldText.Format.PLAIN)

    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=text_field)
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        raw = await fields.get_raw(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body")

    assert raw is not None
    recovered = rpb2.FieldText()
    recovered.ParseFromString(raw)
    assert recovered.body == "hello world"


# ---------------------------------------------------------------------------
# set_status / get_status / get_statuses
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_set_and_get_status(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=b"data")
        await fields.set_status(
            txn,
            kbid=kbid,
            rid=rid,
            field_type=TEXT,
            field_id="body",
            status=make_status(wpb2.FieldStatus.Status.PROCESSED),
        )
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        result = await fields.get_status(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body")

    assert result is not None
    assert result.status == wpb2.FieldStatus.Status.PROCESSED


@pytest.mark.asyncio
async def test_get_status_returns_none_for_missing_row(
    maindb_driver: Driver, kbid: str, rid: str
) -> None:
    async with maindb_driver.ro_transaction() as txn:
        result = await fields.get_status(
            txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="no-such-field"
        )
    assert result is None


@pytest.mark.asyncio
async def test_get_statuses_returns_in_order(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.rw_transaction() as txn:
        for fid in ("f1", "f2", "f3"):
            await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id=fid, value=b"x")
        await fields.set_status(
            txn,
            kbid=kbid,
            rid=rid,
            field_type=TEXT,
            field_id="f1",
            status=make_status(wpb2.FieldStatus.Status.PROCESSED),
        )
        await fields.set_status(
            txn,
            kbid=kbid,
            rid=rid,
            field_type=TEXT,
            field_id="f3",
            status=make_status(wpb2.FieldStatus.Status.ERROR),
        )
        await txn.commit()

    field_ids = [
        rpb2.FieldID(field_type=rpb2.FieldType.TEXT, field="f1"),
        rpb2.FieldID(field_type=rpb2.FieldType.TEXT, field="f2"),
        rpb2.FieldID(field_type=rpb2.FieldType.TEXT, field="f3"),
    ]

    async with maindb_driver.ro_transaction() as txn:
        statuses = await fields.get_statuses(txn, kbid=kbid, rid=rid, fields=field_ids)

    assert len(statuses) == 3
    assert statuses[0].status == wpb2.FieldStatus.Status.PROCESSED  # f1
    assert statuses[1].status == wpb2.FieldStatus.Status.PENDING  # f2 - default empty
    assert statuses[2].status == wpb2.FieldStatus.Status.ERROR  # f3


@pytest.mark.asyncio
async def test_get_statuses_empty_input(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.ro_transaction() as txn:
        result = await fields.get_statuses(txn, kbid=kbid, rid=rid, fields=[])
    assert result == []


# ---------------------------------------------------------------------------
# has_field
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_has_field_true_after_set(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=b"x")
        await txn.commit()

    fid = rpb2.FieldID(field_type=rpb2.FieldType.TEXT, field="body")
    async with maindb_driver.ro_transaction() as txn:
        assert await fields.exists(txn, kbid=kbid, rid=rid, field_id=fid) is True


@pytest.mark.asyncio
async def test_has_field_false_for_missing(maindb_driver: Driver, kbid: str, rid: str) -> None:
    fid = rpb2.FieldID(field_type=rpb2.FieldType.TEXT, field="ghost")
    async with maindb_driver.ro_transaction() as txn:
        assert await fields.exists(txn, kbid=kbid, rid=rid, field_id=fid) is False


# ---------------------------------------------------------------------------
# get_all_field_ids
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_all_field_ids(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=b"x")
        await fields.set(txn, kbid=kbid, rid=rid, field_type=FILE, field_id="doc", value=b"y")
        # These are the special title/summary generic fields that should be excluded
        await fields.set(txn, kbid=kbid, rid=rid, field_type="a", field_id="title", value=b"t")
        await fields.set(txn, kbid=kbid, rid=rid, field_type="a", field_id="summary", value=b"s")
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        result = await fields.get_all_field_ids(txn, kbid=kbid, rid=rid)

    field_pairs = {(f.field_type, f.field) for f in result.fields}
    assert (rpb2.FieldType.TEXT, "body") in field_pairs
    assert (rpb2.FieldType.FILE, "doc") in field_pairs
    # title and summary generics must be excluded
    assert (rpb2.FieldType.GENERIC, "title") not in field_pairs
    assert (rpb2.FieldType.GENERIC, "summary") not in field_pairs


@pytest.mark.asyncio
async def test_get_all_field_ids_empty(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.ro_transaction() as txn:
        result = await fields.get_all_field_ids(txn, kbid=kbid, rid=rid)
    assert list(result.fields) == []


# ---------------------------------------------------------------------------
# delete
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_delete_removes_field(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=b"x")
        await txn.commit()

    async with maindb_driver.rw_transaction() as txn:
        await fields.delete(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body")
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        assert await fields.get_raw(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body") is None
        fid = rpb2.FieldID(field_type=rpb2.FieldType.TEXT, field="body")
        assert await fields.exists(txn, kbid=kbid, rid=rid, field_id=fid) is False


@pytest.mark.asyncio
async def test_delete_nonexistent_field_is_noop(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.rw_transaction() as txn:
        await fields.delete(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="ghost")
        await txn.commit()  # must not raise


# ---------------------------------------------------------------------------
# get_values / resources.get_many
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_values_of_exact_fields(maindb_driver: Driver, kbid: str, rid: str) -> None:
    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="a", value=b"text-a")
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="b", value=b"text-b")
        await fields.set(txn, kbid=kbid, rid=rid, field_type=FILE, field_id="a", value=b"file-a")
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        values = await fields.get_values(
            txn,
            kbid=kbid,
            field_ids=[
                (rid, rpb2.FieldType.TEXT, "a"),
                (rid, rpb2.FieldType.FILE, "a"),
                (rid, rpb2.FieldType.TEXT, "missing"),
            ],
        )

    # text "b" exists but wasn't requested
    assert values == {
        (rid, rpb2.FieldType.TEXT, "a"): b"text-a",
        (rid, rpb2.FieldType.FILE, "a"): b"file-a",
    }


@pytest.mark.asyncio
async def test_resources_get_many_selects_columns_per_resource(
    maindb_driver: Driver, kbid: str, rid: str
) -> None:
    other_rid = Resource.new_unique_rid()
    async with maindb_driver.rw_transaction() as txn:
        await resources.set_slug(txn, kbid=kbid, rid=other_rid, slug=f"slug-{other_rid}")
        for resource_id in (rid, other_rid):
            await resources.set(
                txn,
                kbid=kbid,
                rid=resource_id,
                basic=rpb2.Basic(title=f"title-{resource_id}"),
                origin=rpb2.Origin(url=f"url-{resource_id}"),
            )
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        result = await resources.get_many(
            txn,
            kbid=kbid,
            columns_by_rid={
                rid: {"basic", "origin"},
                other_rid: {"basic"},
                Resource.new_unique_rid(): {"basic"},
            },
        )

    # missing resources are not returned
    assert set(result) == {rid, other_rid}
    assert result[rid].basic is not None and result[rid].basic.title == f"title-{rid}"
    assert result[rid].origin is not None and result[rid].origin.url == f"url-{rid}"
    assert result[rid].extra is resources.UNSET
    assert result[other_rid].basic is not None
    assert result[other_rid].basic.title == f"title-{other_rid}"
    # origin is only fetched for the resources that requested it
    assert result[other_rid].origin is resources.UNSET


# ---------------------------------------------------------------------------
# bulk loading of field values and statuses
# ---------------------------------------------------------------------------


def _queries(execute: MagicMock) -> int:
    # Ignore the empty queries the pool runs to check connections on checkout
    return sum(1 for call in execute.call_args_list if str(call.args[1]).strip())


@pytest.mark.asyncio
async def test_resource_get_fields_loads_values_and_statuses_in_one_query(
    maindb_driver: Driver, kbid: str, rid: str
) -> None:
    body = rpb2.FieldText(body="hello", format=rpb2.FieldText.Format.PLAIN)
    conversation_metadata = rpb2.FieldConversation(pages=2, size=10, total=15)
    async with maindb_driver.rw_transaction() as txn:
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=body)
        await fields.set_status(
            txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", status=make_status()
        )
        await fields.set(
            txn, kbid=kbid, rid=rid, field_type="c", field_id="chat", value=conversation_metadata
        )
        # Generic title only has a status row, its value comes from the resource basic
        await fields.set_status(
            txn,
            kbid=kbid,
            rid=rid,
            field_type="a",
            field_id="title",
            status=make_status(wpb2.FieldStatus.Status.ERROR),
        )
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        resource = Resource(txn, MagicMock(), kbid=kbid, uuid=rid, basic=rpb2.Basic(title="My title"))
        with patch.object(
            psycopg.AsyncCursor, "execute", autospec=True, side_effect=psycopg.AsyncCursor.execute
        ) as execute:
            loaded = await resource.get_fields(load_values=True, load_status=True)
            assert _queries(execute) == 1

            assert set(loaded) == {
                (rpb2.FieldType.TEXT, "body"),
                (rpb2.FieldType.CONVERSATION, "chat"),
                (rpb2.FieldType.GENERIC, "title"),
            }
            text_field = loaded[(rpb2.FieldType.TEXT, "body")]
            assert await text_field.get_value() == body
            assert await text_field.get_status() == make_status()

            conversation_field = loaded[(rpb2.FieldType.CONVERSATION, "chat")]
            assert isinstance(conversation_field, Conversation)
            assert await conversation_field.get_metadata() == conversation_metadata
            assert await conversation_field.get_status() is None

            title_field = loaded[(rpb2.FieldType.GENERIC, "title")]
            assert await title_field.get_value() == "My title"
            assert await title_field.get_status() == make_status(wpb2.FieldStatus.Status.ERROR)

            # Everything was served from the bulk-loaded cache
            assert _queries(execute) == 1


@pytest.mark.asyncio
async def test_bulk_loading_with_non_hex_rid(maindb_driver: Driver, kbid: str, rid: str) -> None:
    # PG accepts other UUID forms, e.g. a rid typed by a user in a URL
    other_form = str(uuid.UUID(rid)).upper()
    async with maindb_driver.rw_transaction() as txn:
        await resources.set(txn, kbid=kbid, rid=rid, basic=rpb2.Basic(title="My title"))
        await fields.set(txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=b"x")
        await txn.commit()

    async with maindb_driver.ro_transaction() as txn:
        basics = await resources.get_basics(txn, kbid=kbid, rids=[other_form])
        assert basics[other_form].title == "My title"

        fields_data = await fields.get_fields_data(txn, kbid=kbid, rids=[other_form])
        assert [(f.field_type, f.field_id) for f in fields_data[other_form]] == [
            (rpb2.FieldType.TEXT, "body")
        ]

        resource = Resource(txn, MagicMock(), kbid=kbid, uuid=other_form, basic=basics[other_form])
        loaded = await resource.get_fields(load_values=False, load_status=True)
        assert (rpb2.FieldType.TEXT, "body") in loaded


@pytest.mark.asyncio
async def test_resource_cache_prefetch_loads_resources_and_fields_in_batches(
    maindb_driver: Driver, kbid: str
) -> None:
    rids = [Resource.new_unique_rid() for _ in range(3)]
    async with maindb_driver.rw_transaction() as txn:
        for rid in rids:
            await resources.set(txn, kbid=kbid, rid=rid, basic=rpb2.Basic(title=f"title {rid}"))
            await fields.set(
                txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", value=rpb2.FieldText(body=rid)
            )
            await fields.set_status(
                txn, kbid=kbid, rid=rid, field_type=TEXT, field_id="body", status=make_status()
            )
            await fields.set(
                txn,
                kbid=kbid,
                rid=rid,
                field_type="c",
                field_id="chat",
                value=rpb2.FieldConversation(pages=1),
            )
            await fields.set_status(
                txn, kbid=kbid, rid=rid, field_type="c", field_id="chat", status=make_status()
            )
        await txn.commit()
    missing_rid = Resource.new_unique_rid()
    text_only = {rpb2.FieldType.TEXT}

    with (
        patch("nucliadb.common.cache.get_storage", AsyncMock(return_value=MagicMock())),
        resource_cache(10) as rcache,
        patch.object(
            psycopg.AsyncCursor, "execute", autospec=True, side_effect=psycopg.AsyncCursor.execute
        ) as execute,
    ):
        await rcache.prefetch(
            kbid,
            [*rids, missing_rid],
            field_values_for=text_only,
            field_statuses_for=text_only,
            batch_size=2,
        )
        # 2 batches, with a basics and a fields query each
        assert _queries(execute) == 4

        assert await rcache.get(kbid, missing_rid) is None
        for rid in rids:
            resource = await rcache.get(kbid, rid)
            assert resource is not None
            assert (await resource.get_basic()).title == f"title {rid}"
            loaded = await resource.get_fields(load_values=True, load_status=True, field_types=text_only)
            # All fields are known, but only the requested types were loaded
            assert set(loaded) == {
                (rpb2.FieldType.TEXT, "body"),
                (rpb2.FieldType.CONVERSATION, "chat"),
                (rpb2.FieldType.GENERIC, "title"),
            }
            body = loaded[(rpb2.FieldType.TEXT, "body")]
            assert await body.get_value() == rpb2.FieldText(body=rid)
            assert await body.get_status() == make_status()
            chat = loaded[(rpb2.FieldType.CONVERSATION, "chat")]
            assert isinstance(chat, Conversation)
            assert chat.metadata is None
            assert not chat._status_loaded

        # Everything was served from the prefetched resources
        assert _queries(execute) == 4

        # Prefetching again what's already loaded doesn't query
        await rcache.prefetch(kbid, rids, field_values_for=text_only, batch_size=2)
        assert _queries(execute) == 4
