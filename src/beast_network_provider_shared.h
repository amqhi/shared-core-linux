// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#ifndef SHARED_CORE_LINUX_BEAST_NETWORK_PROVIDER_SHARED_H
#define SHARED_CORE_LINUX_BEAST_NETWORK_PROVIDER_SHARED_H

#include <map>
#include <memory>
#include <thread>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/beast/http/verb.hpp>

#include "network_provider_base.h"
#include "uuid.h"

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

    void set_on_download_started(std::function<void (amqhi::UUID item_id, amqhi::UUID parent_id)> on_download_started)
    {
        m_on_download_started = std::move(on_download_started);
    }

    void set_on_upload_started(std::function<void(amqhi::UUID item_id, amqhi::UUID parent_id)> on_upload_started)
    {
        m_on_upload_started = std::move(on_upload_started);
    }

    void set_on_download_progress(std::function<void(amqhi::UUID item_id, amqhi::UUID parent_id, double fraction)> on_download_progress)
    {
        m_on_download_progress = std::move(on_download_progress);
    }

    void set_on_upload_progress(std::function<void(amqhi::UUID item_id, amqhi::UUID parent_id, double fraction)> on_upload_progress)
    {
        m_on_upload_progress = std::move(on_upload_progress);
    }

    void set_on_download_finished(std::function<void(amqhi::UUID item_id, amqhi::UUID parent_id)> on_download_finished)
    {
        m_on_download_finished = std::move(on_download_finished);
    }

    void set_on_upload_finished(std::function<void(amqhi::UUID item_id, amqhi::UUID parent_id)> on_upload_finished)
    {
        m_on_upload_finished = std::move(on_upload_finished);
    }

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

    std::function<void (amqhi::UUID item_id, amqhi::UUID parent_id)> m_on_download_started;
    std::function<void (amqhi::UUID item_id, amqhi::UUID parent_id)> m_on_upload_started;
    std::function<void (amqhi::UUID item_id, amqhi::UUID parent_id, double fraction)> m_on_download_progress;
    std::function<void (amqhi::UUID item_id, amqhi::UUID parent_id, double fraction)> m_on_upload_progress;
    std::function<void (amqhi::UUID item_id, amqhi::UUID parent_id)> m_on_download_finished;
    std::function<void (amqhi::UUID item_id, amqhi::UUID parent_id)> m_on_upload_finished;

private:
    boost::asio::ssl::context m_ssl_context;
    boost::asio::io_context m_io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> m_work_guard;
    std::thread m_io_thread;
    std::unique_ptr<BeastConnectionPool> m_connection_pool;
    // Bytes already accepted for a multipart item. Touched only on the I/O thread.
    std::map<amqhi::UUID, std::uint64_t> m_completed_multipart_bytes;
};

#endif // SHARED_CORE_LINUX_BEAST_NETWORK_PROVIDER_SHARED_H
