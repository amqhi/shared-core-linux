// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#include "linux_secure_storage_provider_shared.h"

#include <libsecret/secret.h>
#include <utility>

namespace
{

SecretSchema* make_schema(const std::string& schema_name)
{
    return secret_schema_new(
        schema_name.c_str(),
        SECRET_SCHEMA_NONE,
        "key",
        SECRET_SCHEMA_ATTRIBUTE_STRING,
        nullptr);
}
    
}

bool LinuxSecureStorageProviderShared::set_secure_string_shared(const std::string& schema_name, const std::string& label,
    const std::string_view& key, const std::string& value)
{
    SecretSchema* schema = make_schema(schema_name);
    if (schema == nullptr)
    {
        return false;
    }
    const std::string key_string(key);
    GError* error = nullptr;
    const gboolean stored = secret_password_store_sync(
        schema,
        SECRET_COLLECTION_DEFAULT,
        label.c_str(),
        value.c_str(),
        nullptr,
        &error,
        "key",
        key_string.c_str(),
        nullptr);
    secret_schema_unref(schema);
    if (error != nullptr)
    {
        g_error_free(error);
        return false;
    }
    return stored == TRUE;
}

std::string LinuxSecureStorageProviderShared::get_secure_string_shared(const std::string& schema_name, const std::string_view& key, const std::string& default_value)
{
    SecretSchema* schema = make_schema(schema_name);
    if (schema == nullptr)
    {
        return default_value;
    }
    const std::string key_string(key);
    GError* error = nullptr;
    gchar* password = secret_password_lookup_sync(
        schema,
        nullptr,
        &error,
        "key",
        key_string.c_str(),
        nullptr);
    secret_schema_unref(schema);
    if (error != nullptr)
    {
        g_error_free(error);
        secret_password_free(password);
        return default_value;
    }
    if (password == nullptr)
    {
        return default_value;
    }
    std::string result(password);
    secret_password_free(password);
    return result;
}

void LinuxSecureStorageProviderShared::remove_secure_string_shared(const std::string& schema_name, const std::string_view& key)
{
    SecretSchema* schema = make_schema(schema_name);
    if (schema == nullptr)
    {
        return;
    }
    const std::string key_string(key);
    GError* error = nullptr;
    secret_password_clear_sync(
        schema,
        nullptr,
        &error,
        "key",
        key_string.c_str(),
        nullptr);
    secret_schema_unref(schema);
    if (error != nullptr)
    {
        g_error_free(error);
    }
}
