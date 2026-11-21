// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#include "linux_platform_utils_shared.h"

#include <unistd.h>

#include <cstring>
#include <fstream>
#include <iomanip>
#include <memory>
#include <sstream>
#include <vector>

#include <openssl/evp.h>

namespace {

struct EvpMdCtxDeleter
{
    void operator()(EVP_MD_CTX* context) const
    {
        EVP_MD_CTX_free(context);
    }
};

using EvpMdCtxPtr = std::unique_ptr<EVP_MD_CTX, EvpMdCtxDeleter>;

}

std::string LinuxPlatformUtilsShared::get_device_name_shared()
{
    long host_name_max = sysconf(_SC_HOST_NAME_MAX);
    if (host_name_max < 0)
    {
        host_name_max = 255;
    }

    std::string name(static_cast<std::size_t>(host_name_max) + 1, '\0');
    if (gethostname(name.data(), name.size()) != 0)
    {
        return {};
    }

    name.back() = '\0';
    name.resize(std::strlen(name.c_str()));
    return name;
}

std::string LinuxPlatformUtilsShared::get_file_sha256_checksum_shared(const std::string& file_path)
{
    std::ifstream input(file_path, std::ios::binary);
    if (!input)
    {
        return {};
    }

    EvpMdCtxPtr context(EVP_MD_CTX_new());
    if (!context || EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1)
    {
        return {};
    }

    std::vector<char> buffer(64 * 1024);
    while (input)
    {
        input.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
        const std::streamsize count = input.gcount();
        if (count > 0 && EVP_DigestUpdate(context.get(), buffer.data(), static_cast<std::size_t>(count)) != 1)
        {
            return {};
        }
    }

    if (input.bad())
    {
        return {};
    }

    unsigned char hash[EVP_MAX_MD_SIZE];
    unsigned int hash_length = 0;
    if (EVP_DigestFinal_ex(context.get(), hash, &hash_length) != 1)
    {
        return {};
    }

    std::ostringstream hex;
    hex << std::hex << std::setfill('0');
    for (unsigned int i = 0; i < hash_length; ++i)
    {
        hex << std::setw(2) << static_cast<unsigned int>(hash[i]);
    }
    return hex.str();
}
