# Copyright 2021 Bosutech XXI S.L.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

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


from dataclasses import dataclass
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from nucliadb_protos.resources_pb2 import CloudFile
from nucliadb_utils.storages.azure import AzureObjectStore, AzureStorage, AzureStorageField

KB_BUCKET = "nucliadb-kbid"
KEY = "kbs/kbid/r/rid/f/f/file"


@dataclass
class Accounts:
    storage: AzureStorage
    main: MagicMock
    kbs: MagicMock


def object_store_mock() -> MagicMock:
    store = MagicMock()
    store.upload_multipart_start = AsyncMock()
    store.upload_multipart_append = AsyncMock(return_value=4)
    store.get_metadata = AsyncMock()
    store.copy = AsyncMock()
    store.move = AsyncMock()
    store.finalize = AsyncMock()
    return store


@pytest.fixture
def accounts() -> Accounts:
    storage = AzureStorage(
        account_url="https://main.blob.core.windows.net",
        kb_account_url="https://kbs.blob.core.windows.net",
        deadletter_bucket="deadletter",
        indexing_bucket="indexing",
    )
    main = object_store_mock()
    kbs = object_store_mock()
    storage.object_store = cast(AzureObjectStore, main)
    storage.kb_object_store = cast(AzureObjectStore, kbs)
    return Accounts(storage=storage, main=main, kbs=kbs)


def kb_field(storage: AzureStorage) -> AzureStorageField:
    return AzureStorageField(
        storage,
        bucket=KB_BUCKET,
        fullkey=KEY,
        field=CloudFile(bucket_name=KB_BUCKET, uri=KEY, upload_uri="upload"),
    )


async def test_field_downloads_from_kb_account(accounts: Accounts):
    async def stream(bucket, key, range):
        yield b"data"

    accounts.kbs.download_stream = stream
    accounts.main.download_stream = MagicMock(side_effect=AssertionError("main account used"))

    chunks = [chunk async for chunk in kb_field(accounts.storage).iter_data()]

    assert chunks == [b"data"]


async def test_field_uploads_to_kb_account(accounts: Accounts):
    field = kb_field(accounts.storage)
    field.field = None

    await field.upload(AsyncMock(), CloudFile(filename="file", size=4, content_type="text/plain"))

    accounts.kbs.upload_multipart_start.assert_awaited_once()
    accounts.kbs.upload_multipart_append.assert_awaited_once()
    accounts.main.upload_multipart_start.assert_not_awaited()
    accounts.main.upload_multipart_append.assert_not_awaited()


async def test_field_metadata_copy_and_move_use_kb_account(accounts: Accounts):
    field = kb_field(accounts.storage)

    await field.exists()
    await field.copy("a", "b", KB_BUCKET, "nucliadb-other")
    await field.move("a", "b", KB_BUCKET, "nucliadb-other")

    accounts.kbs.get_metadata.assert_awaited_once_with(KB_BUCKET, KEY)
    accounts.kbs.copy.assert_awaited_once_with(KB_BUCKET, "a", "nucliadb-other", "b")
    accounts.kbs.move.assert_awaited_once_with(KB_BUCKET, "a", "nucliadb-other", "b")
    accounts.main.get_metadata.assert_not_awaited()
    accounts.main.copy.assert_not_awaited()
    accounts.main.move.assert_not_awaited()


async def test_field_copy_between_accounts_is_refused(accounts: Accounts):
    with pytest.raises(ValueError):
        await kb_field(accounts.storage).copy("a", "b", KB_BUCKET, "indexing")


async def test_finalize_closes_both_accounts(accounts: Accounts):
    await accounts.storage.finalize()

    accounts.main.finalize.assert_awaited_once()
    accounts.kbs.finalize.assert_awaited_once()


@pytest.mark.parametrize(
    "bucket,account",
    [
        (KB_BUCKET, "kbs"),
        ("indexing", "main"),
        ("deadletter", "main"),
        ("ndb-backups", "main"),
    ],
)
def test_only_kb_buckets_use_kb_account(accounts: Accounts, bucket: str, account: str):
    expected = accounts.kbs if account == "kbs" else accounts.main
    assert accounts.storage.object_store_for_bucket(bucket) is expected
