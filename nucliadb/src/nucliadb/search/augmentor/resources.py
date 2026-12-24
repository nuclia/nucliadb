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
from typing import assert_never

import nucliadb_models.resource
from nucliadb.common import datamanagers
from nucliadb.common.models_utils import from_proto
from nucliadb.ingest.orm.resource import Resource
from nucliadb.ingest.serialize import (
    get_fields_to_load,
    serialize_resource,
)
from nucliadb.models.internal.augment import (
    AugmentedResource,
    ResourceClassificationLabels,
    ResourceExtra,
    ResourceOrigin,
    ResourceProp,
    ResourceSecurity,
    ResourceSummary,
    ResourceTitle,
)
from nucliadb.search.augmentor.metrics import augmentor_observer
from nucliadb.search.augmentor.models import ResourceHydrationOptions
from nucliadb.search.augmentor.utils import limited_concurrency
from nucliadb.search.search import cache
from nucliadb_models.search import ResourceProperties
from nucliadb_protos import resources_pb2
from nucliadb_utils import const
from nucliadb_utils.utilities import has_feature


@augmentor_observer.wrap({"type": "resource"})
async def augment_resource(
    kbid: str,
    rid: str,
    select: list[ResourceProp],
) -> AugmentedResource | None:
    resource = await cache.get_resource(kbid, rid)
    if resource is None:
        # skip resources that aren't in the DB
        return None

    return await db_augment_resource(resource, select)


@augmentor_observer.wrap({"type": "db_resource"})
async def db_augment_resource(
    resource: Resource,
    select: list[ResourceProp],
) -> AugmentedResource:
    select = dedup_resource_select(select)

    requested_resource_columns = resource_columns(select)
    resource_data = None
    if requested_resource_columns:
        resource_data = await resource.get_data(columns=tuple(requested_resource_columns))

    title = None
    summary = None
    labels = None
    origin = None
    extra = None
    security = None

    basic = resource_data.basic if resource_data is not None else None
    for prop in select:
        if isinstance(prop, ResourceTitle):
            if basic is not None:
                title = basic.title

        elif isinstance(prop, ResourceSummary):
            if basic is not None:
                summary = basic.summary

        elif isinstance(prop, ResourceOrigin):
            if resource_data is not None and resource_data.origin is not None:
                origin = from_proto.origin(resource_data.origin)

        elif isinstance(prop, ResourceExtra):
            if resource_data is not None and resource_data.extra is not None:
                extra = from_proto.extra(resource_data.extra)

        elif isinstance(prop, ResourceSecurity):
            if resource_data is not None and resource_data.security is not None:
                security = from_proto.security(resource_data.security)

        elif isinstance(prop, ResourceClassificationLabels):
            labels = await classification_labels(resource)

        else:  # pragma: no cover
            assert_never(prop)

    augmented = AugmentedResource(
        id=resource.uuid,
        title=title,
        summary=summary,
        origin=origin,
        extra=extra,
        security=security,
        classification_labels=labels,
    )
    return augmented


def resource_columns(select: list[ResourceProp]) -> set[datamanagers.resources.ResourceColumn]:
    """Resource columns needed to augment a resource with `select`"""
    columns: set[datamanagers.resources.ResourceColumn] = set()
    for prop in select:
        if isinstance(prop, (ResourceTitle, ResourceSummary, ResourceClassificationLabels)):
            columns.add("basic")
        elif isinstance(prop, ResourceOrigin):
            columns.add("origin")
        elif isinstance(prop, ResourceExtra):
            columns.add("extra")
        elif isinstance(prop, ResourceSecurity):
            columns.add("security")
    return columns


def dedup_resource_select(select: list[ResourceProp]) -> list[ResourceProp]:
    # there's no resource prop with fields that need special treatement to
    # merge, just get by unique prop id
    merged: dict[str, ResourceProp] = {}
    for prop in select:
        merged.setdefault(prop.prop, prop)
    return list(merged.values())


async def get_basic(resource: Resource) -> resources_pb2.Basic | None:
    # resource.get_basic() always returns a pb, even if it's not in the DB.
    # Here we really want to know if there's basic or not. Resources are loaded
    # with their basic, so this doesn't query the DB
    resource_data = await resource.get_data(columns=("basic",))
    return resource_data.basic if resource_data is not None else None


async def classification_labels(resource: Resource) -> dict[str, set[str]] | None:
    basic = await get_basic(resource)
    if basic is None:
        return None

    labels: dict[str, set[str]] = {}
    for classification in basic.usermetadata.classifications:
        labels.setdefault(classification.labelset, set()).add(classification.label)
    return labels


async def augment_resources_deep(
    kbid: str,
    given: list[str],
    opts: ResourceHydrationOptions,
    *,
    concurrency_control: asyncio.Semaphore | None = None,
) -> dict[str, nucliadb_models.resource.Resource]:
    """Augment resources using the Resource model. Depending on the options,
    this can serialize resource fields, extracted data like text, vectors...

    Thus, this operation can be quite expensive.

    """

    if ResourceProperties.EXTRACTED in opts.show and has_feature(
        const.Features.IGNORE_EXTRACTED_IN_SEARCH, context={"kbid": kbid}, default=False
    ):
        # Returning extracted metadata in search results is deprecated and this flag
        # will be set to True for all KBs in the future.
        opts.show.remove(ResourceProperties.EXTRACTED)
        opts.extracted.clear()

    fields_to_load = get_fields_to_load(opts.show, opts.field_type_filter, opts.extracted)
    await cache.prefetch_resources(
        kbid,
        given,
        load_fields=fields_to_load.fields,
        field_values_for=fields_to_load.values_for,
        field_statuses_for=fields_to_load.statuses_for,
    )

    ops = []
    for rid in given:
        task = asyncio.create_task(
            limited_concurrency(
                augment_resource_deep(kbid, rid, opts),
                max_ops=concurrency_control,
            )
        )
        ops.append(task)
    results: list[nucliadb_models.resource.Resource | None] = await asyncio.gather(*ops)

    augmented: dict[str, nucliadb_models.resource.Resource] = {}
    for rid, augmentation in zip(given, results):
        if augmentation is not None:
            augmented[rid] = augmentation

    return augmented


@augmentor_observer.wrap({"type": "serialize_resource"})
async def augment_resource_deep(
    kbid: str,
    rid: str,
    opts: ResourceHydrationOptions,
) -> nucliadb_models.resource.Resource | None:
    """Augment a resource using the Resource model. Depending on the options,
    this can serialize resource fields, extracted data like text, vectors...

    Thus, this operation can be quite expensive.

    """
    resource = await cache.get_resource(kbid, rid)
    if resource is None:
        # skip resources that aren't in the DB
        return None

    serialized = await serialize_resource(
        resource,
        show=opts.show,
        field_type_filter=opts.field_type_filter,
        extracted=opts.extracted,
        vectorset=opts.vectorset,
    )
    return serialized
