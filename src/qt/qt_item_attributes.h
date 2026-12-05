#pragma once
#include <QVariant>

#include "item_attributes.h"
#include "qt_uuid.h"

inline ItemAttributes itemAttributesFromQVariantMap(const QVariantMap& map)
{
    ItemAttributes attributes;

    if (const auto name = map.constFind("name"); name != map.cend() && !name->isNull())
        attributes.name = name->toString().toStdString();

    if (const auto parentId = map.constFind("parentId"); parentId != map.cend() && !parentId->isNull())
        attributes.parent_id = fromQUuid(parentId->toUuid());

    if (const auto comment = map.constFind("comment"); comment != map.cend() && !comment->isNull())
        attributes.comment = comment->toString().toStdString();

    if (const auto eventAt = map.constFind("eventAt"); eventAt != map.cend() && !eventAt->isNull())
        attributes.event_at = eventAt->toLongLong();

    if (const auto appScope = map.constFind("appScope"); appScope != map.cend() && !appScope->isNull())
        attributes.app_scope = static_cast<std::int16_t>(appScope->toInt());

    if (const auto encrypted = map.constFind("encrypted"); encrypted != map.cend() && !encrypted->isNull())
        attributes.encrypted = encrypted->toBool();

    return attributes;
}
