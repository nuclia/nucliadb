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

from __future__ import annotations

import asyncio
import base64
import logging
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import datetime

from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobProperties, BlobType, ContentSettings
from azure.storage.blob.aio import BlobClient, BlobServiceClient, ContainerClient

from nucliadb_protos.resources_pb2 import CloudFile
from nucliadb_telemetry import metrics
from nucliadb_utils.storages.object_store import ObjectStore
from nucliadb_utils.storages.storage import Storage, StorageField
from nucliadb_utils.storages.utils import ObjectInfo, ObjectMetadata, Range

logger = logging.getLogger(__name__)

ops_observer = metrics.Observer("azure_ops", labels={"type": ""})

# Copies within one account usually finish at once. The others are checked after 0.2 s, then
# twice as long each time, up to 1 s.
COPY_POLL_INITIAL_SECONDS = 0.2
COPY_POLL_MAX_SECONDS = 1.0
COPY_TIMEOUT_SECONDS = 3600


class AzureStorageField(StorageField):
    storage: AzureStorage

    async def move(
        self,
        origin_uri: str,
        destination_uri: str,
        origin_bucket_name: str,
        destination_bucket_name: str,
    ):
        object_store = self.storage.object_store_for_buckets(origin_bucket_name, destination_bucket_name)
        await object_store.move(origin_bucket_name, origin_uri, destination_bucket_name, destination_uri)

    async def copy(
        self,
        origin_uri: str,
        destination_uri: str,
        origin_bucket_name: str,
        destination_bucket_name: str,
    ):
        object_store = self.storage.object_store_for_buckets(origin_bucket_name, destination_bucket_name)
        await object_store.copy(origin_bucket_name, origin_uri, destination_bucket_name, destination_uri)

    async def iter_data(self, range: Range | None = None) -> AsyncGenerator[bytes]:
        if self.field is not None:
            bucket = self.field.bucket_name
            key = self.field.uri
        else:
            bucket = self.bucket
            key = self.key
        async for chunk in self.storage.object_store_for_bucket(bucket).download_stream(
            bucket, key, range
        ):
            yield chunk

    async def start(self, cf: CloudFile) -> CloudFile:
        """Init an upload.

        cf: New file to upload
        """
        if self.field is not None and self.field.upload_uri != "":
            # If there is a temporal url, delete it
            await self.storage.delete_upload(self.field.upload_uri, self.field.bucket_name)
        if self.field is not None and self.field.uri != "":
            field: CloudFile = CloudFile(
                filename=cf.filename,
                size=cf.size,
                content_type=cf.content_type,
                bucket_name=self.bucket,
                md5=cf.md5,
                source=CloudFile.AZURE,
                old_uri=self.field.uri,
                old_bucket=self.field.bucket_name,
            )
            upload_uri = f"{self.key}-{datetime.now().isoformat()}"
        else:
            field = CloudFile(
                filename=cf.filename,
                size=cf.size,
                md5=cf.md5,
                content_type=cf.content_type,
                bucket_name=self.bucket,
                source=CloudFile.AZURE,
            )
            upload_uri = self.key
        await self.storage.object_store_for_bucket(self.bucket).upload_multipart_start(
            self.bucket,
            upload_uri,
            ObjectMetadata(
                filename=cf.filename,
                size=cf.size,
                content_type=cf.content_type,
            ),
        )
        field.offset = 0
        field.upload_uri = upload_uri
        return field

    async def append(self, cf: CloudFile, iterable: AsyncIterator) -> int:
        if self.field is None:
            raise AttributeError()
        return await self.storage.object_store_for_bucket(
            self.field.bucket_name
        ).upload_multipart_append(self.field.bucket_name, self.field.upload_uri, iterable)

    async def finish(self):
        assert self.field
        self.field.uri = self.key
        self.field.ClearField("resumable_uri")
        self.field.ClearField("offset")
        self.field.ClearField("upload_uri")
        self.field.ClearField("parts")

    async def exists(self) -> ObjectMetadata | None:
        key = None
        bucket = None
        if self.field is not None and self.field.uri != "":
            key = self.field.uri
            bucket = self.field.bucket_name
        elif self.key != "":
            key = self.key
            bucket = self.bucket
        else:
            return None
        try:
            return await self.storage.object_store_for_bucket(bucket).get_metadata(bucket, key)
        except KeyError:
            return None

    async def upload(self, iterator: AsyncIterator, origin: CloudFile) -> CloudFile:
        self.field = await self.start(origin)
        if self.field is None:
            raise AttributeError()
        await self.append(origin, iterator)
        await self.finish()
        return self.field

    def __repr__(self):
        return f"{self.storage.source}: {self.bucket}/{self.key}"


class AzureStorage(Storage):
    field_klass = AzureStorageField
    object_store: AzureObjectStore
    kb_object_store: AzureObjectStore
    source = CloudFile.AZURE

    def __init__(
        self,
        account_url: str,
        kb_account_url: str,
        deadletter_bucket: str | None = "deadletter",
        indexing_bucket: str | None = "indexing",
        connection_string: str | None = None,
    ):
        self.object_store = AzureObjectStore(account_url, connection_string=connection_string)
        self.kb_object_store = AzureObjectStore(kb_account_url, connection_string=connection_string)
        self.deadletter_bucket = deadletter_bucket
        self.indexing_bucket = indexing_bucket

    def object_store_for_bucket(self, bucket_name: str) -> AzureObjectStore:
        if bucket_name in [self.indexing_bucket, self.deadletter_bucket]:
            return self.object_store
        else:
            return self.kb_object_store

    def object_store_for_buckets(self, origin_bucket: str, destination_bucket: str) -> AzureObjectStore:
        object_store = self.object_store_for_bucket(origin_bucket)
        if object_store is not self.object_store_for_bucket(destination_bucket):
            raise ValueError(
                f"Cannot copy between {origin_bucket} and {destination_bucket}: they are in different storage accounts"
            )
        return object_store

    async def initialize(self, service_name: str | None = None):
        await self.object_store.initialize()
        await self.kb_object_store.initialize()
        for bucket in [
            self.deadletter_bucket,
            self.indexing_bucket,
        ]:
            if bucket is None or bucket == "":
                continue
            try:
                # Container-scoped identities get 403, not 409, when creating an existing container
                if not await self.object_store.bucket_exists(bucket):
                    await self.object_store.bucket_create(bucket)
            except Exception:
                logger.exception(f"Could not create bucket {bucket}", exc_info=True)

    async def finalize(self):
        await self.object_store.finalize()
        await self.kb_object_store.finalize()

    async def delete_upload(self, uri: str, bucket_name: str):
        try:
            await self.object_store_for_bucket(bucket_name).delete(bucket_name, uri)
        except KeyError:
            pass

    async def create_bucket(self, bucket_name: str, kbid: str | None = None):
        if await self.object_store_for_bucket(bucket_name).bucket_exists(bucket_name):
            return
        await self.object_store_for_bucket(bucket_name).bucket_create(bucket_name)

    def get_bucket_name(self, kbid: str):
        return f"nucliadb-{kbid}"

    async def create_kb(self, kbid: str) -> bool:
        bucket_name = self.get_bucket_name(kbid)
        return await self.kb_object_store.bucket_create(bucket_name)

    async def schedule_delete_kb(self, kbid: str) -> bool:
        bucket_name = self.get_bucket_name(kbid)
        # Azure has no lifecycle-managed bucket deletion, so scheduling means
        # eagerly deleting the whole container (blobs + container) right away.
        await self.kb_object_store.bucket_schedule_delete(bucket_name)
        return True

    async def delete_kb(self, kbid: str) -> tuple[bool, bool]:
        bucket_name = self.get_bucket_name(kbid)
        return await self.kb_object_store.bucket_delete(bucket_name)

    async def iterate_objects(
        self, bucket: str, prefix: str, start: str | None = None
    ) -> AsyncGenerator[ObjectInfo]:
        async for obj in self.object_store_for_bucket(bucket).iterate(bucket, prefix, start):
            yield obj

    async def insert_object(self, bucket: str, key: str, data: bytes) -> None:
        await self.object_store_for_bucket(bucket).insert(bucket, key, data)


class AzureObjectStore(ObjectStore):
    def __init__(self, account_url: str, connection_string: str | None = None):
        self.account_url = account_url
        self.connection_string = connection_string
        self._service_client: BlobServiceClient | None = None

    @property
    def service_client(self) -> BlobServiceClient:
        if self._service_client is None:
            raise AttributeError("Service client not initialized")
        return self._service_client

    async def initialize(self):
        if self.connection_string:
            # For testing purposes
            self._service_client = BlobServiceClient.from_connection_string(self.connection_string)
        else:
            self._service_client = BlobServiceClient(
                self.account_url,
                credential=DefaultAzureCredential(),  # type: ignore[ty:invalid-argument-type]
            )

    async def finalize(self):
        try:
            if self._service_client is not None:
                await self._service_client.close()
        except Exception:
            logger.warning("Error closing Azure client", exc_info=True)
        self._service_client = None

    @ops_observer.wrap({"type": "bucket_create"})
    async def bucket_create(self, bucket: str, labels: dict[str, str] | None = None) -> bool:
        container_client = self.service_client.get_container_client(bucket)
        try:
            await container_client.create_container()
            return True
        except ResourceExistsError:
            return False

    @ops_observer.wrap({"type": "bucket_delete"})
    async def bucket_delete(self, bucket: str) -> tuple[bool, bool]:
        container_client = self.service_client.get_container_client(bucket)
        # There's never a conflict on Azure
        conflict = False
        deleted = False
        try:
            await container_client.delete_container()
            deleted = True
        except ResourceNotFoundError:
            deleted = False
        return deleted, conflict

    @ops_observer.wrap({"type": "bucket_exists"})
    async def bucket_exists(self, bucket: str) -> bool:
        container_client = self.service_client.get_container_client(bucket)
        try:
            await container_client.get_container_properties()
            return True
        except ResourceNotFoundError:
            return False

    @ops_observer.wrap({"type": "bucket_schedule_delete"})
    async def bucket_schedule_delete(self, bucket: str) -> None:
        # In Azure, there is no option to schedule for deletion
        await self.bucket_delete(bucket)

    @ops_observer.wrap({"type": "move"})
    async def move(
        self,
        origin_bucket: str,
        origin_key: str,
        destination_bucket: str,
        destination_key: str,
    ) -> None:
        await self.copy(origin_bucket, origin_key, destination_bucket, destination_key)
        await self.delete(origin_bucket, origin_key)

    @ops_observer.wrap({"type": "copy"})
    async def copy(
        self,
        origin_bucket: str,
        origin_key: str,
        destination_bucket: str,
        destination_key: str,
    ) -> None:
        origin_blob_client = self.service_client.get_blob_client(origin_bucket, origin_key)
        origin_url = origin_blob_client.url
        destination_blob_client = self.service_client.get_blob_client(
            destination_bucket, destination_key
        )
        # The asynchronous Copy Blob authorizes the source with the caller's own access when both
        # blobs are in the same account. The synchronous Copy Blob From URL would need a separate
        # source token with Entra ID and is limited to 256 MiB.
        result = await destination_blob_client.start_copy_from_url(origin_url)
        status = result["copy_status"]
        loop = asyncio.get_running_loop()
        deadline = loop.time() + COPY_TIMEOUT_SECONDS
        delay = COPY_POLL_INITIAL_SECONDS
        while status == "pending":
            if loop.time() > deadline:
                await destination_blob_client.abort_copy(str(result["copy_id"]))
                raise TimeoutError(f"Copy of {origin_bucket}/{origin_key} did not finish in time")
            await asyncio.sleep(delay)
            delay = min(delay * 2, COPY_POLL_MAX_SECONDS)
            properties = await destination_blob_client.get_blob_properties()
            status = properties.copy.status
        if status != "success":
            raise RuntimeError(f"Copy of {origin_bucket}/{origin_key} failed: {status}")

    @ops_observer.wrap({"type": "delete"})
    async def delete(self, bucket: str, key: str) -> None:
        container_client = self.service_client.get_container_client(bucket)
        try:
            await container_client.delete_blob(key, delete_snapshots="include")
        except ResourceNotFoundError:
            raise KeyError(f"Not found: {bucket}/{key}")

    @ops_observer.wrap({"type": "upload"})
    async def upload(
        self,
        bucket: str,
        key: str,
        data: bytes | AsyncGenerator[bytes],
        metadata: ObjectMetadata,
    ) -> None:
        container_client = self.service_client.get_container_client(bucket)
        length: int | None = None
        if isinstance(data, bytes):
            length = len(data)
            metadata.size = length
        else:
            length = metadata.size or None
        custom_metadata = {key: str(value) for key, value in metadata.model_dump().items()}
        await container_client.upload_blob(
            name=key,
            data=data,
            length=length,
            overwrite=True,
            blob_type=BlobType.BLOCKBLOB,
            metadata=custom_metadata,
            content_settings=ContentSettings(
                content_type=metadata.content_type,
                content_disposition=f"attachment; filename={metadata.filename}",
            ),
        )

    @ops_observer.wrap({"type": "insert"})
    async def insert(self, bucket: str, key: str, data: bytes) -> None:
        container_client = self.service_client.get_container_client(bucket)
        await container_client.upload_blob(name=key, data=data, length=len(data), overwrite=True)

    @ops_observer.wrap({"type": "download"})
    async def download(self, bucket: str, key: str) -> bytes:
        container_client = self.service_client.get_container_client(bucket)
        blob_client = container_client.get_blob_client(key)
        try:
            downloader = await blob_client.download_blob()
        except ResourceNotFoundError:
            raise KeyError(f"Not found: {bucket}/{key}")
        return await downloader.readall()

    async def download_stream(
        self, bucket: str, key: str, range: Range | None = None
    ) -> AsyncGenerator[bytes]:
        range = range or Range()
        container_client = self.service_client.get_container_client(bucket)
        blob_client = container_client.get_blob_client(key)
        offset = None
        length = None
        if range.any():
            offset = range.start or 0
            length = range.end - offset + 1 if range.end is not None else None
        try:
            downloader = await blob_client.download_blob(
                offset=offset,  # type: ignore[arg-type]
                length=length,  # type: ignore[arg-type]
            )
        except ResourceNotFoundError:
            raise KeyError(f"Not found: {bucket}/{key}")
        async for chunk in downloader.chunks():
            yield chunk

    async def iterate(
        self, bucket: str, prefix: str, start: str | None = None
    ) -> AsyncGenerator[ObjectInfo]:
        container_client = self.service_client.get_container_client(bucket)
        async for blob in container_client.list_blobs(name_starts_with=prefix):
            if start and blob.name <= start:
                continue
            yield ObjectInfo(name=blob.name)

    @ops_observer.wrap({"type": "get_metadata"})
    async def get_metadata(self, bucket: str, key: str) -> ObjectMetadata:
        container_client = self.service_client.get_container_client(bucket)
        blob_client = container_client.get_blob_client(key)
        try:
            properties: BlobProperties = await blob_client.get_blob_properties()
            return parse_object_metadata(properties, key)
        except ResourceNotFoundError:
            raise KeyError(f"Not found: {bucket}/{key}")

    @ops_observer.wrap({"type": "multipart_start"})
    async def upload_multipart_start(self, bucket: str, key: str, metadata: ObjectMetadata) -> None:
        container_client = self.service_client.get_container_client(bucket)
        custom_metadata = {
            "base64_filename": base64.b64encode(metadata.filename.encode()).decode(),
            "content_type": metadata.content_type,
            "size": str(metadata.size),
        }
        blob_client = container_client.get_blob_client(key)
        safe_filename = (
            metadata.filename.encode("ascii", "replace").decode().replace('"', "").replace("\n", "")
        )
        await blob_client.create_append_blob(
            metadata=custom_metadata,
            content_settings=ContentSettings(
                content_type=metadata.content_type,
                content_disposition=f'attachment; filename="{safe_filename}"',
            ),
        )

    @ops_observer.wrap({"type": "multipart_append"})
    async def upload_multipart_append(
        self, bucket: str, key: str, iterable: AsyncIterator[bytes]
    ) -> int:
        container_client: ContainerClient = self.service_client.get_container_client(bucket)
        blob_client: BlobClient = container_client.get_blob_client(key)
        bytes_appended = 0
        async for chunk in iterable:
            bytes_appended += len(chunk)
            await blob_client.append_block(data=chunk)  # type: ignore[misc]
        return bytes_appended

    async def upload_multipart_finish(self, bucket: str, key: str) -> None:
        # No need to do anything in Azure
        pass


def parse_object_metadata(properties: BlobProperties, key: str) -> ObjectMetadata:
    custom_metadata = properties.metadata or {}
    custom_metadata_size = custom_metadata.get("size")
    if custom_metadata_size and custom_metadata_size != "0":
        size = int(custom_metadata_size)
    else:
        size = properties.size

    b64_filename = custom_metadata.get("base64_filename")
    if b64_filename:
        filename = base64.b64decode(b64_filename.encode()).decode()
    else:
        filename = key.split("/")[-1]
    content_type = custom_metadata.get("content_type") or properties.content_settings.content_type or ""
    return ObjectMetadata(
        filename=filename,
        size=size,
        content_type=content_type,
    )
