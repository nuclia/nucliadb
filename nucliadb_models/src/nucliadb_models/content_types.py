# Copyright 2025 Bosutech XXI S.L.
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


import mimetypes

GENERIC_MIME_TYPE = "application/generic"

NUCLIA_CUSTOM_CONTENT_TYPES = {
    GENERIC_MIME_TYPE,
    "application/stf-link",
    "application/conversation",
}

EXTRA_VALID_CONTENT_TYPES = {
    "application/font-woff",
    "application/javascript",
    "application/mp4",
    "application/rtf",
    "application/toml",
    "application/vnd.jgraph.mxfile",
    "application/vnd.ms-excel.sheet.macroEnabled.12",
    "application/vnd.ms-outlook",
    "application/vnd.ms-word.document.macroEnabled.12",
    "application/vnd.rar",
    "application/x-aportisdoc",
    "application/x-archive",
    "application/x-git",
    "application/x-gzip",
    "application/x-iwork-pages-sffpages",
    "application/x-javascript",
    "application/x-mach-binary",
    "application/x-mobipocket-ebook",
    "application/x-ms-shortcut",
    "application/x-msdownload",
    "application/x-ndjson",
    "application/x-openscad",
    "application/x-sql",
    "application/x-zip-compressed",
    "application/x-zip",
    "application/zstd",
    "audio/m4a",
    "audio/vnd.dlna.adts",
    "audio/wav",
    "audio/x-m4a",
    "image/svg+xml",
    "image/tif",
    "image/x-ico",
    "model/stl",
    "multipart/form-data",
    "text/jsx",
    "text/markdown",
    "text/mdx",
    "text/rtf",
    "text/x-c++",
    "text/x-java-source",
    "text/x-javascript",
    "text/x-log",
    "text/x-python-script",
    "text/x-ruby-script",
    "text/yaml",
    "video/mkv",
    "video/qt",
    "video/webp",
    "video/x-m4v",
    "video/x-msvideo",
    "video/YouTube",
} | NUCLIA_CUSTOM_CONTENT_TYPES

EXTRA_VALID_CONTENT_TYPES_LOWER = {ct.lower() for ct in EXTRA_VALID_CONTENT_TYPES}


def guess(filename: str) -> str | None:
    """
    Guess the content type of a file based on its filename.
    Returns None if the content type could not be guessed.
    >>> guess("example.jpg")
    'image/jpeg'
    >>> guess("example")
    None
    """
    guessed, _ = mimetypes.guess_type(filename, strict=False)
    return guessed


# WARNING: These are custom hacks to flag some features at processing time.
# Please DO NOT add new content types here, use the proper mimetype instead
# and find a better solution for flagging processing options to the pipeline.
PROCESSING_FEATURE_CONTENT_TYPE_SUFFIXES = {
    # This triggers table processing with visual LLMs when added to application/pdf
    "+aitable",
    # This makes processing split paragraphs by blank lines when added to text/plain
    "+blankline",
}


def valid(content_type: str) -> bool:
    """
    Check if a content type is valid.
    >>> valid("image/jpeg")
    True
    >>> valid("invalid")
    False
    """
    for feature_suffix in PROCESSING_FEATURE_CONTENT_TYPE_SUFFIXES:
        if content_type.endswith(feature_suffix):
            # Remove only the trailing suffix. Splitting on the suffix would keep whatever comes
            # before its first occurrence, so "audio/mpeg+aitable+xml; p=+aitable" would be
            # validated as "audio/mpeg".
            content_type = content_type[: -len(feature_suffix)]
            break
    in_standard = mimetypes.guess_extension(content_type, strict=False) is not None
    return in_standard or content_type.lower() in EXTRA_VALID_CONTENT_TYPES_LOWER
