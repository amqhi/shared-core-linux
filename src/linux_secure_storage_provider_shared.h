// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#ifndef SHARED_CORE_LINUX_SECURE_STORAGE_PROVIDER_SHARED_H
#define SHARED_CORE_LINUX_SECURE_STORAGE_PROVIDER_SHARED_H

#include <string>
#include <string_view>

class LinuxSecureStorageProviderShared
{
public:
    bool set_secure_string_shared(const std::string& schema_name, const std::string& label, const std::string_view& key, const std::string& value);
    std::string get_secure_string_shared(const std::string& schema_name, const std::string_view& key, const std::string& default_value);
    void remove_secure_string_shared(const std::string& schema_name, const std::string_view& key);
};

#endif // SHARED_CORE_LINUX_SECURE_STORAGE_PROVIDER_SHARED_H
