// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#ifndef SHARED_CORE_LINUX_GTK_NOTIFIER_SHARED_H
#define SHARED_CORE_LINUX_GTK_NOTIFIER_SHARED_H
#include "json.hpp"

class GtkNotifierShared
{
public:
    void notify_shared(std::int16_t code);
    void notify_shared(std::int16_t code, const std::string& data);
    void notify_shared(std::int16_t code, const nlohmann::json& data);
};

#endif // SHARED_CORE_LINUX_GTK_NOTIFIER_SHARED_H
