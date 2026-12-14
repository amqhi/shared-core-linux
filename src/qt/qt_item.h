#pragma once

#include <QVariant>

#include "qt_uuid.h"
#include "item.h"

// Keys match itemAttributesFromQVariantMap. An unset comment is an empty string. An unset timestamp is null.
inline QVariantMap itemToQVariantMap(const Item& item)
{
    QVariantMap result;
    result["id"] = toQUuid(item.id);
    result["name"] = QString::fromStdString(item.name);
    result["comment"] = item.comment.has_value() ? QString::fromStdString(item.comment.value()) : QString();
    result["parentId"] = toQUuid(item.parent_id);
    result["createdAt"] = static_cast<qlonglong>(item.created_at);
    result["updatedAt"] = static_cast<qlonglong>(item.updated_at);
    result["eventAt"] = item.event_at.has_value() ? QVariant(static_cast<qlonglong>(item.event_at.value())) : QVariant();
    result["deletedAt"] = item.deleted_at.has_value() ? QVariant(static_cast<qlonglong>(item.deleted_at.value())) : QVariant();
    result["appScope"] = item.app_scope;
    result["type"] = static_cast<int>(item.type);
    result["iconType"] = static_cast<int>(item.icon_type);
    result["encrypted"] = item.encrypted;
    result["status"] = static_cast<int>(item.status);
    return result;
}
