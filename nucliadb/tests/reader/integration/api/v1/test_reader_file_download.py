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

import pytest
from httpx import AsyncClient

from nucliadb.ingest.orm.resource import Resource
from nucliadb.reader.api.v1.download import (
    inline_content_type,
    parse_media_range,
    safe_http_header_encode,
)
from nucliadb.reader.api.v1.router import KB_PREFIX, RESOURCE_PREFIX, RSLUG_PREFIX
from nucliadb_protos.resources_pb2 import FieldType
from tests.ndbfixtures.ingest import INGEST_TESTS_DIR, TEST_CLOUDFILE, THUMBNAIL


@pytest.mark.deploy_modes("component")
async def test_resource_download_extracted_file(
    local_files,
    nucliadb_reader: AsyncClient,
    full_resource: Resource,
) -> None:
    resource = full_resource
    kbid = resource.kbid
    rid = resource.uuid
    field_type = "text"
    field_id = "text1"
    download_type = "extracted"
    download_field = "thumbnail"

    resp = await nucliadb_reader.get(
        f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}/{field_type}/{field_id}/download/{download_type}/{download_field}",
    )
    assert resp.status_code == 200
    filename = f"{INGEST_TESTS_DIR}{THUMBNAIL.bucket_name}/{THUMBNAIL.uri}"

    open(filename, "rb").read() == resp.content


@pytest.mark.deploy_modes("component")
async def test_resource_download_field_file(
    local_files,
    nucliadb_reader: AsyncClient,
    test_resource: Resource,
) -> None:
    rsc = test_resource
    kbid = rsc.kbid
    rid = rsc.uuid
    field_id = "file1"

    resp = await nucliadb_reader.get(
        f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}?show=values",
    )
    assert resp.json()["data"]["files"]["file1"]["value"]["file"]["filename"] == "text.pb"

    # Check that invalid range is handled
    resp = await nucliadb_reader.get(
        f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}/file/{field_id}/download/field",
        headers={"range": "bytes=invalid-range"},
    )
    assert resp.status_code == 416
    assert resp.json()["detail"]["reason"] == "rangeNotParsable"

    # Check that multipart ranges not implemented is handled
    resp = await nucliadb_reader.get(
        f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}/file/{field_id}/download/field",
        headers={"range": "bytes=0-50, 100-150"},
    )
    assert resp.status_code == 416
    assert resp.json()["detail"]["reason"] == "rangeNotSupported"

    resp = await nucliadb_reader.get(
        f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}/file/{field_id}/download/field",
        headers={"range": "bytes=0-"},
    )
    assert resp.status_code == 206
    assert resp.headers["Content-Disposition"]

    filename = f"{INGEST_TESTS_DIR}/{TEST_CLOUDFILE.bucket_name}/{TEST_CLOUDFILE.uri}"

    open(filename, "rb").read() == resp.content

    resp = await nucliadb_reader.get(
        f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}?show=values",
    )
    assert resp.status_code == 200

    assert resp.json()["data"]["texts"]["text1"]["value"]["md5"] == "74a3187271f1d526b1f6271bfb7df52e"
    assert (
        resp.json()["data"]["files"]["file1"]["value"]["file"]["md5"]
        == "01cca3f53edb934a445a3112c6caa652"
    )


@pytest.mark.deploy_modes("component")
async def test_resource_download_field_conversation(
    local_files, nucliadb_reader: AsyncClient, test_resource: Resource
) -> None:
    rsc = test_resource
    kbid = rsc.kbid
    rid = rsc.uuid
    field_id = "conv1"

    msg_id, file_id = await _get_message_with_file(test_resource)

    resp = await nucliadb_reader.get(
        f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}/conversation/{field_id}/download/field/{msg_id}/{file_id}",
    )
    assert resp.status_code == 200
    filename = f"{INGEST_TESTS_DIR}/{THUMBNAIL.bucket_name}/{THUMBNAIL.uri}"
    assert open(filename, "rb").read() == resp.content


@pytest.mark.parametrize(
    "endpoint_part,endpoint_params",
    [
        [
            "{field_type}/{field_id}/download/extracted/{download_field}",
            {"field_type": "text", "field_id": "text1", "download_field": "thumbnail"},
        ],
        ["file/{field_id}/download/field", {"field_id": "file1"}],
        [
            "conversation/{field_id}/download/field/{message_id}/{file_num}",
            {"field_id": "conv1"},
        ],
    ],
)
@pytest.mark.deploy_modes("component")
async def test_download_fields_by_resource_slug(
    local_files, nucliadb_reader: AsyncClient, test_resource, endpoint_part, endpoint_params
):
    rsc = test_resource
    kbid = rsc.kbid
    slug = rsc.basic.slug
    if endpoint_part.startswith("conversation"):
        # For conversations, we need to get a message id and a file number
        msg_id, file_num = await _get_message_with_file(test_resource)
        endpoint_params["message_id"] = msg_id
        endpoint_params["file_num"] = file_num

    resource_path = f"/{KB_PREFIX}/{kbid}/{RSLUG_PREFIX}/{slug}"
    endpoint = endpoint_part.format(**endpoint_params)
    resp = await nucliadb_reader.get(
        f"{resource_path}/{endpoint}",
    )
    assert resp.status_code == 200

    # Check that 404 is returned when a slug does not exist
    unexisting_resource_path = f"/{KB_PREFIX}/{kbid}/{RSLUG_PREFIX}/idonotexist"
    resp = await nucliadb_reader.get(
        f"{unexisting_resource_path}/{endpoint}",
    )
    assert resp.status_code == 404
    assert resp.json()["detail"] == "Resource does not exist"


async def _get_message_with_file(test_resource):
    conversation_field = await test_resource.get_field("conv1", FieldType.CONVERSATION)
    conversations = await conversation_field.get_value(page=1)
    message_with_files = conversations.messages[33]
    msg_id, file_num = message_with_files.content.attachments[1].uri.split("/")[-2:]
    return msg_id, file_num


@pytest.mark.parametrize(
    "range_request,filesize,start,end,range_size,exception",
    [
        # No end range specified
        ("bytes=0-", 10, 0, 9, 10, None),
        # End range == file size
        (f"bytes=0-10", 10, 0, 9, 10, None),
        # End range < file size
        (f"bytes=0-5", 10, 0, 5, 6, None),
        # End range > file size
        (f"bytes=0-11", 10, 0, 9, 10, None),
        # Starting at a middle point until the end
        (f"bytes=2-", 10, 2, 9, 8, None),
        # A slice of bytes in the middle of the file
        (f"bytes=2-8", 10, 2, 8, 7, None),
        # Invalid range
        ("bytes=something", 10, None, None, None, ValueError),
        # Multi-part ranges not supported yet
        ("bytes=0-50, 100-150", 10, None, None, None, NotImplementedError),
        # Only the first byte
        ("bytes=0-0", 10, 0, 0, 1, None),
    ],
)
def test_parse_media_range(range_request, filesize, start, end, range_size, exception):
    if not exception:
        result = parse_media_range(range_request, filesize)
        assert result == (start, end, range_size)
    else:
        with pytest.raises(exception):
            parse_media_range(range_request, filesize)


@pytest.mark.deploy_modes("component")
async def test_resource_download_field_file_content_disposition(
    local_files, nucliadb_reader: AsyncClient, test_resource: Resource
) -> None:
    rsc = test_resource
    kbid = rsc.kbid
    rid = rsc.uuid
    field_id = "file1"
    download_url = f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}/file/{field_id}/download/field"
    # Defaults to attachment
    resp = await nucliadb_reader.get(download_url)
    assert resp.status_code == 200
    assert resp.headers["Content-Disposition"].startswith("attachment; filename=")

    assert resp.headers["X-Content-Type-Options"] == "nosniff"

    # The test file is application/octet-stream, which is not safe to render inline
    resp = await nucliadb_reader.get(f"{download_url}?inline=true")
    assert resp.status_code == 200
    assert resp.headers["Content-Disposition"].startswith("attachment; filename=")
    assert resp.headers["X-Content-Type-Options"] == "nosniff"


@pytest.mark.parametrize(
    "content_type,expected",
    [
        ("application/pdf", True),
        ("application/pdf+aitable", True),
        ("text/plain; charset=utf-8", True),
        ("text/plain+blankline", True),
        ("IMAGE/PNG", True),
        ("image/jpeg", True),
        ("audio/mpeg", True),
        ("video/mp4", True),
        ("text/html", False),
        ("text/html; charset=utf-8", False),
        ("image/svg+xml", False),
        ("application/xhtml+xml", False),
        ("text/xml", False),
        ("application/javascript", False),
        ("application/octet-stream", False),
        ("text/plain+blankline; p=x, text/html; p=+blankline", False),
        ("image/png, text/html", False),
        ("audio/mpeg+aitable+xml; p=+aitable", False),
        ("video/mp4+xml", False),
        ("audio/svg+xml", False),
        ("audio/x-wav", True),
    ],
)
def test_inline_content_type_allowed(content_type, expected):
    assert (inline_content_type(content_type) is not None) is expected


@pytest.mark.parametrize(
    "content_type,expected",
    [
        ("application/pdf+aitable", "application/pdf"),
        ("IMAGE/PNG", "image/png"),
        ("image/png; name=x", "image/png"),
        ("video/mp4; codecs=avc1", "video/mp4"),
        ("text/plain+blankline", "text/plain"),
        ("text/plain; charset=utf-8", "text/plain; charset=utf-8"),
        ('text/plain; format=flowed; charset="UTF-8"', "text/plain; charset=UTF-8"),
        ("text/plain; charset=<script>", "text/plain"),
        ("text/html", None),
    ],
)
def test_inline_content_type(content_type, expected):
    assert inline_content_type(content_type) == expected


@pytest.mark.parametrize("text", ["ÇŞĞIİÖÜ"])
def test_safe_http_header_encode(text):
    safe_text = safe_http_header_encode(text)
    # This is how startette encodes the headers
    safe_text.lower().encode("latin-1")


@pytest.mark.deploy_modes("component")
async def test_resource_download_field_file_first_byte(
    local_files,
    nucliadb_reader: AsyncClient,
    test_resource: Resource,
) -> None:
    rsc = test_resource
    kbid = rsc.kbid
    rid = rsc.uuid
    field_id = "file1"

    # Check that downloading of the first byte works
    resp = await nucliadb_reader.get(
        f"/{KB_PREFIX}/{kbid}/{RESOURCE_PREFIX}/{rid}/file/{field_id}/download/field",
        headers={"range": "bytes=0-0"},
    )
    assert resp.status_code == 206
    assert resp.headers["Content-Disposition"].startswith("attachment; filename=")
    assert resp.headers["Content-Length"] == "1"
    assert len(resp.content) == 1
