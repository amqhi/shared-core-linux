#pragma once

#include <QVariant>

#include "file_metadata.h"
#include "qt_uuid.h"

inline QVariantMap fileMetadataToQVariantMap(const FileMetadata& metadata)
{
    QVariantMap result;
    result["id"] = toQUuid(metadata.id);
    result["checksum"] = QString::fromStdString(metadata.checksum);
    result["mimeType"] = QString::fromStdString(metadata.mime_type);
    result["size"] = static_cast<qulonglong>(metadata.size);
    return result;
}

// A missing key keeps the default: an unknown id, an empty checksum and mime type, and a size of 0.
inline FileMetadata fileMetadataFromQVariantMap(const QVariantMap& map)
{
    FileMetadata metadata;
    metadata.id = special_folder::UNKNOWN;
    metadata.size = 0;

    if (const auto id = map.constFind("id"); id != map.cend() && !id->isNull())
        metadata.id = fromQUuid(id->toUuid());

    if (const auto checksum = map.constFind("checksum"); checksum != map.cend() && !checksum->isNull())
        metadata.checksum = checksum->toString().toStdString();

    if (const auto mimeType = map.constFind("mimeType"); mimeType != map.cend() && !mimeType->isNull())
        metadata.mime_type = mimeType->toString().toStdString();

    if (const auto size = map.constFind("size"); size != map.cend() && !size->isNull())
        metadata.size = size->toULongLong();

    return metadata;
}
