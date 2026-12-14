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

from dataclasses import dataclass
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from nucliadb_protos.resources_pb2 import CloudFile
from nucliadb_utils.storages import azure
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


@pytest.mark.parametrize("exists", [True, False])
async def test_initialize_creates_only_missing_containers(accounts: Accounts, exists: bool):
    accounts.main.initialize = AsyncMock()
    accounts.kbs.initialize = AsyncMock()
    accounts.main.bucket_exists = AsyncMock(return_value=exists)
    accounts.main.bucket_create = AsyncMock()

    await accounts.storage.initialize()

    assert [call.args[0] for call in accounts.main.bucket_exists.await_args_list] == [
        "deadletter",
        "indexing",
    ]
    expected = [] if exists else ["deadletter", "indexing"]
    assert [call.args[0] for call in accounts.main.bucket_create.await_args_list] == expected


async def test_finalize_closes_both_accounts(accounts: Accounts):
    await accounts.storage.finalize()

    accounts.main.finalize.assert_awaited_once()
    accounts.kbs.finalize.assert_awaited_once()


@pytest.fixture
def copy_store() -> tuple[AzureObjectStore, MagicMock]:
    store = AzureObjectStore("https://kbs.blob.core.windows.net")
    destination = MagicMock()
    destination.start_copy_from_url = AsyncMock(return_value={"copy_status": "pending", "copy_id": "c1"})
    destination.abort_copy = AsyncMock()
    origin = MagicMock(url="https://kbs.blob.core.windows.net/nucliadb-kbid/a")
    service_client = MagicMock()
    service_client.get_blob_client.side_effect = lambda bucket, key: (
        origin if key == "a" else destination
    )
    store._service_client = service_client
    return store, destination


@pytest.fixture
def sleeps(monkeypatch) -> AsyncMock:
    sleep = AsyncMock()
    monkeypatch.setattr(azure.asyncio, "sleep", sleep)
    return sleep


async def test_copy_that_finishes_at_once_does_not_wait(copy_store, sleeps):
    store, destination = copy_store
    destination.start_copy_from_url.return_value = {"copy_status": "success", "copy_id": "c1"}
    destination.get_blob_properties = AsyncMock()

    await store.copy(KB_BUCKET, "a", KB_BUCKET, "b")

    destination.start_copy_from_url.assert_awaited_once_with(
        "https://kbs.blob.core.windows.net/nucliadb-kbid/a"
    )
    sleeps.assert_not_awaited()
    destination.get_blob_properties.assert_not_awaited()


async def test_copy_checks_a_pending_copy_with_backoff(copy_store, sleeps):
    store, destination = copy_store
    pending = MagicMock(copy=MagicMock(status="pending"))
    destination.get_blob_properties = AsyncMock(
        side_effect=[pending, pending, pending, pending, MagicMock(copy=MagicMock(status="success"))]
    )

    await store.copy(KB_BUCKET, "a", KB_BUCKET, "b")

    assert [call.args[0] for call in sleeps.await_args_list] == [0.2, 0.4, 0.8, 1.0, 1.0]
    assert destination.get_blob_properties.await_count == 5


async def test_copy_raises_when_the_copy_fails(copy_store, sleeps):
    store, destination = copy_store
    destination.get_blob_properties = AsyncMock(return_value=MagicMock(copy=MagicMock(status="failed")))

    with pytest.raises(RuntimeError):
        await store.copy(KB_BUCKET, "a", KB_BUCKET, "b")


async def test_copy_aborts_after_the_timeout(copy_store, sleeps, monkeypatch):
    store, destination = copy_store
    monkeypatch.setattr(azure, "COPY_TIMEOUT_SECONDS", -1)

    with pytest.raises(TimeoutError):
        await store.copy(KB_BUCKET, "a", KB_BUCKET, "b")

    destination.abort_copy.assert_awaited_once_with("c1")
