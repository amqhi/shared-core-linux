// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#ifndef SHARED_CORE_LINUX_BEAST_NETWORK_PROVIDER_SHARED_H
#define SHARED_CORE_LINUX_BEAST_NETWORK_PROVIDER_SHARED_H

#include <memory>
#include <thread>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/beast/http/verb.hpp>

#include "network_provider_base.h"

struct BeastConnectionPool;

class BeastNetworkProviderShared
{
public:
    BeastNetworkProviderShared();
    virtual ~BeastNetworkProviderShared();

    void
    get_shared(const std::string& url,
               const std::map<std::string, std::string>& headers,
               const std::function<void(const amqhi::HttpResponse& response)>
               & on_response,
               const std::function<void(std::int16_t error_code,
                                        const std::string& data)>& on_failure);
    void
    post_shared(const std::string& url,
                const std::map<std::string, std::string>& headers,
                const std::function<void(const amqhi::HttpResponse& response)>
                & on_response,
                const std::function<void(std::int16_t error_code,
                                         const std::string& data)>& on_failure);
    void
    post_shared(const std::string& url,
                const std::map<std::string, std::string>& headers,
                const nlohmann::json& body,
                const std::function<void(const amqhi::HttpResponse& response)>
                & on_response,
                const std::function<void(std::int16_t error_code,
                                         const std::string& data)>& on_failure);
    void put_file_shared(
        const std::string& url, const std::map<std::string, std::string>& headers,
        const std::string& file_path, const nlohmann::json& task_info,
        const std::function<void(const amqhi::HttpResponse& response)>
        & on_response,
        const std::function<void(std::int16_t error_code,
                                 const std::string& data)>& on_failure);
    void download_file_shared(
        const std::string& url, const std::map<std::string, std::string>& headers,
        const std::string& file_path, const nlohmann::json& task_info,
        const std::function<void(const amqhi::HttpResponse& response)>
        & on_response,
        const std::function<void(std::int16_t error_code,
                                 const std::string& data)>& on_failure);
    void
    patch_shared(const std::string& url,
                 const std::map<std::string, std::string>& headers,
                 const nlohmann::json& body,
                 const std::function<void(const amqhi::HttpResponse& response)>
                 & on_response,
                 const std::function<void(std::int16_t error_code,
                                          const std::string& data)>& on_failure);
    void
    put_shared(const std::string& url,
               const std::map<std::string, std::string>& headers,
               const nlohmann::json& body,
               const std::function<void(const amqhi::HttpResponse& response)>
               & on_response,
               const std::function<void(std::int16_t error_code,
                                        const std::string& data)>& on_failure);
    void destroy_shared(
        const std::string& url, const std::map<std::string, std::string>& headers,
        const std::function<void(const amqhi::HttpResponse& response)>
        & on_response,
        const std::function<void(std::int16_t error_code,
                                 const std::string& data)>& on_failure);

protected:
    // Run callback on the UI toolkit's main thread. Return without waiting; a blocking call deadlocks with the I/O thread join in the destructor.
    virtual void post_to_caller(std::function<void()> callback) = 0;
    void send_request(boost::beast::http::verb method, const std::string& url,
                      const std::map<std::string, std::string>& headers,
                      const std::function<void(const amqhi::HttpResponse& response)>& on_response,
                      const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);
    void send_request(boost::beast::http::verb method, const std::string& url,
                      const std::map<std::string, std::string>& headers,
                      const std::string& body,
                      const std::function<void(const amqhi::HttpResponse& response)>& on_response,
                      const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);

private:
    boost::asio::ssl::context m_ssl_context;
    boost::asio::io_context m_io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> m_work_guard;
    std::thread m_io_thread;
    std::unique_ptr<BeastConnectionPool> m_connection_pool;
};

#endif // SHARED_CORE_LINUX_BEAST_NETWORK_PROVIDER_SHARED_H
