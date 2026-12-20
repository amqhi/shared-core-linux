#pragma once

#include <QtQml/qqmlregistration.h>
#include <cstdint>

#include "item.h"

namespace AppType
{
    Q_NAMESPACE
    QML_ELEMENT

    enum Flag : std::int8_t {
        CLOUD  = app_type::CLOUD,
        NOTES  = app_type::NOTES,
        MUSIC  = app_type::MUSIC,
        PHOTOS = app_type::PHOTOS,
        WEB    = app_type::WEB,
        AI     = app_type::AI,

        ALL = 63
    };
    Q_ENUM_NS(Flag)
}
