#pragma once

#include <cstdint>

#include <QVariant>
#include <QVariantMap>
#include <QVariantList>

#include "json.hpp"

inline QVariant jsonToVariant(const nlohmann::json& j)
{
    if (j.is_object()) {
        QVariantMap map;

        for (auto it = j.begin(); it != j.end(); ++it) {
            map.insert(
                QString::fromStdString(it.key()),
                jsonToVariant(it.value())
            );
        }

        return map;
    }

    if (j.is_array()) {
        QVariantList list;

        for (const auto& item : j) {
            list.append(jsonToVariant(item));
        }

        return list;
    }

    if (j.is_string())
        return QString::fromStdString(j.get<std::string>());

    if (j.is_boolean())
        return j.get<bool>();

    if (j.is_number_integer())
        return QVariant::fromValue<qlonglong>(
            j.get<std::int64_t>()
        );

    if (j.is_number_unsigned())
        return QVariant::fromValue<qulonglong>(
            j.get<std::uint64_t>()
        );

    if (j.is_number_float())
        return j.get<double>();

    return {};
}

inline QVariantMap jsonToVariantMap(const nlohmann::json& j)
{
    if (!j.is_object())
        return {};

    return jsonToVariant(j).toMap();
}