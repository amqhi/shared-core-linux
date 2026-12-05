#pragma once

#include <QUuid>

#include "uuid.h"

/**
 * Conversions between the core's amqhi::UUID and QUuid.
 *
 * amqhi::UUID::high / low hold the hex digits of the UUID string in order (see uuid.h), which is the same
 * big-endian layout as QUuid's data1, data2, data3 and data4. The special folders and UUID::UNKNOWN are
 * all-zero or fixed values, and UUID::UNKNOWN maps to the null QUuid.
 */
inline QUuid toQUuid(const amqhi::UUID& id)
{
    return QUuid(static_cast<uint>(id.high >> 32),
                 static_cast<ushort>(id.high >> 16),
                 static_cast<ushort>(id.high),
                 static_cast<uchar>(id.low >> 56),
                 static_cast<uchar>(id.low >> 48),
                 static_cast<uchar>(id.low >> 40),
                 static_cast<uchar>(id.low >> 32),
                 static_cast<uchar>(id.low >> 24),
                 static_cast<uchar>(id.low >> 16),
                 static_cast<uchar>(id.low >> 8),
                 static_cast<uchar>(id.low));
}

inline amqhi::UUID fromQUuid(const QUuid& id)
{
    quint64 high = (static_cast<quint64>(id.data1) << 32) | (static_cast<quint64>(id.data2) << 16) | id.data3;
    quint64 low = 0;
    for (const uchar byte : id.data4)
        low = (low << 8) | byte;

    return amqhi::UUID{high, low};
}
