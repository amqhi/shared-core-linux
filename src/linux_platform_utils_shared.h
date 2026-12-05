#ifndef SHARED_CORE_LINUX_PLATFORM_UTILS_SHARED_H
#define SHARED_CORE_LINUX_PLATFORM_UTILS_SHARED_H

#include <string>

class LinuxPlatformUtilsShared
{
public:
    [[nodiscard]] static std::string get_device_name_shared();
    [[nodiscard]] static std::string get_file_sha256_checksum_shared(const std::string& file_path);
};

#endif // SHARED_CORE_LINUX_PLATFORM_UTILS_SHARED_H
