#pragma once

#include <QVariant>

#include "folder_metadata.h"
#include "qt_uuid.h"

// An unset color is null. viewMode and sortOption are the char values from view_mode and sort_option.
inline QVariantMap folderMetadataToQVariantMap(const FolderMetadata& metadata)
{
    QVariantMap result;
    result["backgroundId"] = toQUuid(metadata.background_id);
    result["iconId"] = toQUuid(metadata.icon_id);
    result["backgroundColor"] = metadata.background_color.has_value()
                                    ? QVariant(static_cast<quint32>(metadata.background_color.value()))
                                    : QVariant();
    result["iconColor"] = metadata.icon_color.has_value()
                              ? QVariant(static_cast<quint32>(metadata.icon_color.value()))
                              : QVariant();
    result["viewMode"] = static_cast<int>(metadata.view_mode);
    result["sortOption"] = static_cast<int>(metadata.sort_option);
    return result;
}

// A missing key keeps the default: unknown ids, no colors, and the default view mode and sort option.
inline FolderMetadata folderMetadataFromQVariantMap(const QVariantMap& map)
{
    FolderMetadata metadata;
    metadata.view_mode = view_mode::DEFAULT_MODE;
    metadata.sort_option = sort_option::DEFAULT_OPTION;

    if (const auto backgroundId = map.constFind("backgroundId"); backgroundId != map.cend() && !backgroundId->isNull())
        metadata.background_id = fromQUuid(backgroundId->toUuid());

    if (const auto iconId = map.constFind("iconId"); iconId != map.cend() && !iconId->isNull())
        metadata.icon_id = fromQUuid(iconId->toUuid());

    if (const auto backgroundColor = map.constFind("backgroundColor");
        backgroundColor != map.cend() && !backgroundColor->isNull())
        metadata.background_color = backgroundColor->toUInt();

    if (const auto iconColor = map.constFind("iconColor"); iconColor != map.cend() && !iconColor->isNull())
        metadata.icon_color = iconColor->toUInt();

    if (const auto viewMode = map.constFind("viewMode"); viewMode != map.cend() && !viewMode->isNull())
        metadata.view_mode = static_cast<char>(viewMode->toInt());

    if (const auto sortOption = map.constFind("sortOption"); sortOption != map.cend() && !sortOption->isNull())
        metadata.sort_option = static_cast<char>(sortOption->toInt());

    return metadata;
}
