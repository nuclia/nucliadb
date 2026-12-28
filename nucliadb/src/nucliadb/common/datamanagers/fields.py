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
Datamanager for the `fields` PostgreSQL table (migration 0016).

Each row represents one field in a resource and stores:
  - kbid       - FK → kb_resources.kbid (ON DELETE CASCADE)
  - rid        - FK → kb_resources.rid  (ON DELETE CASCADE)
  - field_type - single-char abbreviation: t=text, f=file, u=link,
                 c=conversation, a=generic, k=key_value
  - field_id   - user-defined field name
  - status     - serialised writer_pb2.FieldStatus protobuf bytes; NULL when not yet set
  - value      - serialised protobuf bytes (field payload, excluding
                 anything stored in object storage)
  - md5        - optional content hash; NULL when not provided; used for
                 duplicate detection within a knowledge box

NOTE: deleting a kb_resources row (or its parent kbs row) automatically
removes all related field rows via the ON DELETE CASCADE foreign key —
there is no need for explicit bulk-delete helpers here.
"""

import dataclasses
import uuid
from collections.abc import Collection
from typing import Any, Sequence

import psycopg.sql
from google.protobuf.message import Message

from nucliadb.common.datamanagers.resources import _to_rid
from nucliadb.common.datamanagers.utils import _pg_cursor, observer
from nucliadb.common.maindb.driver import Transaction
from nucliadb.common.models_utils import from_proto, to_proto
from nucliadb_protos import resources_pb2 as rpb2
from nucliadb_protos import writer_pb2 as wpb2

# ---------------------------------------------------------------------------
# Write operations
# ---------------------------------------------------------------------------


@observer.wrap({"type": "field", "op": "set_status"})
async def set_status(
    txn: Transaction,
    *,
    kbid: str,
    rid: str,
    field_type: str,
    field_id: str,
    status: wpb2.FieldStatus,
) -> None:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            INSERT INTO kb_fields (kbid, rid, field_type, field_id, status)
            VALUES (%(kbid)s, %(rid)s, %(field_type)s, %(field_id)s, %(status)s)
            ON CONFLICT (kbid, rid, field_type, field_id) DO UPDATE SET
                status = EXCLUDED.status
            """,
            {
                "kbid": kbid,
                "rid": rid,
                "field_type": field_type,
                "field_id": field_id,
                "status": status.SerializeToString(),
            },
        )


@observer.wrap({"type": "field", "op": "set"})
async def set(
    txn: Transaction,
    *,
    kbid: str,
    rid: str,
    field_type: str,
    field_id: str,
    value: Message | bytes,
) -> None:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            INSERT INTO kb_fields (kbid, rid, field_type, field_id, value)
            VALUES (%(kbid)s, %(rid)s, %(field_type)s, %(field_id)s, %(value)s)
            ON CONFLICT (kbid, rid, field_type, field_id) DO UPDATE SET
                value = EXCLUDED.value
            """,
            {
                "kbid": kbid,
                "rid": rid,
                "field_type": field_type,
                "field_id": field_id,
                "value": value.SerializeToString() if isinstance(value, Message) else value,
            },
        )


@observer.wrap({"type": "field", "op": "delete"})
async def delete(
    txn: Transaction,
    *,
    kbid: str,
    rid: str,
    field_type: str,
    field_id: str,
) -> None:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            DELETE FROM kb_fields
            WHERE kbid = %(kbid)s AND rid = %(rid)s
              AND field_type = %(field_type)s AND field_id = %(field_id)s
            """,
            {
                "kbid": kbid,
                "rid": rid,
                "field_type": field_type,
                "field_id": field_id,
            },
        )


# ---------------------------------------------------------------------------
# Read operations
# ---------------------------------------------------------------------------


@observer.wrap({"type": "field", "op": "get_raw"})
async def get_raw(
    txn: Transaction,
    *,
    kbid: str,
    rid: str,
    field_type: str,
    field_id: str,
) -> bytes | None:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            SELECT value FROM kb_fields
            WHERE kbid = %(kbid)s AND rid = %(rid)s
              AND field_type = %(field_type)s AND field_id = %(field_id)s
            """,
            {
                "kbid": kbid,
                "rid": rid,
                "field_type": field_type,
                "field_id": field_id,
            },
        )
        row = await cur.fetchone()
        if row is None or row[0] is None:
            return None
        return bytes(row[0])


@observer.wrap({"type": "field", "op": "get_status"})
async def get_status(
    txn: Transaction,
    *,
    kbid: str,
    rid: str,
    field_type: str,
    field_id: str,
) -> wpb2.FieldStatus | None:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            SELECT status FROM kb_fields
            WHERE kbid = %(kbid)s AND rid = %(rid)s
              AND field_type = %(field_type)s AND field_id = %(field_id)s
            """,
            {
                "kbid": kbid,
                "rid": rid,
                "field_type": field_type,
                "field_id": field_id,
            },
        )
        row = await cur.fetchone()
        if row is None or row[0] is None:
            return None
        pb = wpb2.FieldStatus()
        pb.ParseFromString(bytes(row[0]))
        return pb


@observer.wrap({"type": "field", "op": "get_statuses"})
async def get_statuses(
    txn: Transaction,
    *,
    kbid: str,
    rid: str,
    fields: Sequence[rpb2.FieldID],
) -> list[wpb2.FieldStatus]:
    if not fields:
        return []

    async with _pg_cursor(txn) as cur:
        await cur.execute(
            f"""
            SELECT field_type, field_id, status
            FROM kb_fields
            WHERE kbid = %s AND rid = %s
              AND (field_type, field_id) IN (
                {",".join(["(%s, %s)"] * len(fields))}
              )
            """,
            [kbid, rid] + [item for f in fields for item in (_to_abbr(f.field_type), f.field)],
        )
        rows = await cur.fetchall()

    # Build a lookup dict for fast access
    status_lookup = {(row[0], row[1]): bytes(row[2]) if row[2] is not None else None for row in rows}

    result = []
    for f in fields:
        status_bytes = status_lookup.get((_to_abbr(f.field_type), f.field))
        if status_bytes is None:
            result.append(wpb2.FieldStatus())  # Default empty status
        else:
            pb = wpb2.FieldStatus()
            pb.ParseFromString(status_bytes)
            result.append(pb)

    return result


def _to_abbr(field_type: rpb2.FieldType.ValueType) -> str:
    """Convert a FieldType enum to its single-character abbreviation."""
    return from_proto.field_type_name(field_type).abbreviation()


@dataclasses.dataclass
class FieldData:
    field_type: rpb2.FieldType.ValueType
    field_id: str
    # Raw serialized value. None when not requested for this field type
    value: bytes | None
    # None when not requested for this field type
    status: wpb2.FieldStatus | None


@observer.wrap({"type": "field", "op": "get_fields_data"})
async def get_fields_data(
    txn: Transaction,
    *,
    kbid: str,
    rids: list[str],
    values_for: Collection[rpb2.FieldType.ValueType] = (),
    statuses_for: Collection[rpb2.FieldType.ValueType] = (),
) -> dict[str, list[FieldData]]:
    """Get all field rows of a set of resources in a single query. Raw values
    and statuses are only returned for the field types in `values_for` and
    `statuses_for`, so we don't transfer data nobody asked for. This is much
    cheaper than fetching values and statuses field by field.

    Unlike `get_all_field_ids`, generic title/summary rows are included, as
    their status is stored here (their value lives in the resource basic).

    Every requested rid is in the result, keyed as given by the caller (rids
    may come in any form PG accepts, e.g. with hyphens), with an empty list if
    it has no fields.
    """
    if not rids:
        return {}

    columns = [psycopg.sql.SQL("rid, field_type, field_id")]
    params: dict[str, Any] = {"kbid": kbid, "rids": rids}
    if values_for:
        columns.append(psycopg.sql.SQL("CASE WHEN field_type = ANY(%(value_types)s) THEN value END"))
        params["value_types"] = sorted({_to_abbr(field_type) for field_type in values_for})
    if statuses_for:
        columns.append(psycopg.sql.SQL("CASE WHEN field_type = ANY(%(status_types)s) THEN status END"))
        params["status_types"] = sorted({_to_abbr(field_type) for field_type in statuses_for})

    async with _pg_cursor(txn) as cur:
        query = psycopg.sql.SQL(
            "SELECT {columns} FROM kb_fields WHERE kbid = %(kbid)s AND rid = ANY(%(rids)s)"
        ).format(columns=psycopg.sql.SQL(", ").join(columns))
        await cur.execute(query, params)
        rows = await cur.fetchall()

    requested: dict[str, list[str]] = {}
    for rid in dict.fromkeys(rids):
        requested.setdefault(_to_rid(uuid.UUID(rid)), []).append(rid)
    fields_data: dict[str, list[FieldData]] = {rid: [] for rid in rids}
    for row in rows:
        rid, field_type, field_id, *extra = row
        raw_value = extra.pop(0) if values_for else None
        raw_status = extra.pop(0) if statuses_for else None
        status = None
        if raw_status is not None:
            status = wpb2.FieldStatus()
            status.ParseFromString(bytes(raw_status))
        for requested_rid in requested[_to_rid(rid)]:
            fields_data[requested_rid].append(
                FieldData(
                    field_type=to_proto.field_type(field_type),
                    field_id=field_id,
                    value=bytes(raw_value) if raw_value is not None else None,
                    status=status,
                )
            )
    return fields_data


@observer.wrap({"type": "field", "op": "get_values"})
async def get_values(
    txn: Transaction,
    *,
    kbid: str,
    field_ids: Collection[tuple[str, rpb2.FieldType.ValueType, str]],
) -> dict[tuple[str, rpb2.FieldType.ValueType, str], bytes]:
    """Get the raw values of a set of fields, identified by (rid, field type,
    field id), in a single query. Fields that don't exist or have no value are
    not in the result."""
    if not field_ids:
        return {}

    rids, field_types, keys = [], [], []
    for rid, field_type, key in field_ids:
        rids.append(rid)
        field_types.append(_to_abbr(field_type))
        keys.append(key)

    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            SELECT f.rid, f.field_type, f.field_id, f.value
            FROM kb_fields f
            JOIN unnest(%(rids)s::uuid[], %(field_types)s::text[], %(keys)s::text[])
                AS w(rid, field_type, field_id)
              ON f.rid = w.rid AND f.field_type = w.field_type AND f.field_id = w.field_id
            WHERE f.kbid = %(kbid)s AND f.value IS NOT NULL
            """,
            {"kbid": kbid, "rids": rids, "field_types": field_types, "keys": keys},
        )
        rows = await cur.fetchall()

    return {
        (rid.hex, to_proto.field_type(field_type), field_id): bytes(value)
        for rid, field_type, field_id, value in rows
    }


@observer.wrap({"type": "field", "op": "get_all_field_ids"})
async def get_all_field_ids(
    txn: Transaction,
    *,
    kbid: str,
    rid: str,
) -> rpb2.AllFieldIDs:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            SELECT field_type, field_id FROM kb_fields
            WHERE kbid = %(kbid)s AND rid = %(rid)s
              AND NOT (field_type = 'a' AND field_id IN ('title', 'summary'))
            """,
            {"kbid": kbid, "rid": rid},
        )
        pb = rpb2.AllFieldIDs()
        rows = await cur.fetchall()
        for row in rows:
            field = pb.fields.add()
            field.field_type = to_proto.field_type(row[0])
            field.field = row[1]
        return pb


@observer.wrap({"type": "field", "op": "exists"})
async def exists(
    txn: Transaction,
    *,
    kbid: str,
    rid: str,
    field_id: rpb2.FieldID,
) -> bool:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            SELECT 1 FROM kb_fields
            WHERE kbid = %(kbid)s AND rid = %(rid)s
              AND field_type = %(field_type)s AND field_id = %(field_id)s
            """,
            {
                "kbid": kbid,
                "rid": rid,
                "field_type": from_proto.field_type_name(field_id.field_type).abbreviation(),
                "field_id": field_id.field,
            },
        )
        return await cur.fetchone() is not None


@observer.wrap({"type": "field", "op": "exists_md5"})
async def exists_md5(
    txn: Transaction,
    *,
    kbid: str,
    md5: str,
    field_type: str,
) -> bool:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            "SELECT 1 FROM kb_fields WHERE kbid = %(kbid)s AND md5 = %(md5)s AND field_type = %(field_type)s LIMIT 1",
            {"kbid": kbid, "md5": md5, "field_type": field_type},
        )
        return await cur.fetchone() is not None


@observer.wrap({"type": "field", "op": "set_md5"})
async def set_md5(
    txn: Transaction, *, kbid: str, md5: str, rid: str, field_id: str, field_type: str
) -> None:
    async with _pg_cursor(txn) as cur:
        await cur.execute(
            """
            INSERT INTO kb_fields (kbid, rid, field_type, field_id, md5)
            VALUES (%(kbid)s, %(rid)s, %(field_type)s, %(field_id)s, %(md5)s)
            ON CONFLICT (kbid, rid, field_type, field_id) DO UPDATE SET
                md5 = EXCLUDED.md5
            """,
            {"kbid": kbid, "md5": md5, "rid": rid, "field_id": field_id, "field_type": field_type},
        )
