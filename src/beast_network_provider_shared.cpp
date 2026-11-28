// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#include "beast_network_provider_shared.h"

#include <cctype>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <stdexcept>
#include <vector>

#include <boost/asio/post.hpp>
#include <boost/asio/ssl/host_name_verification.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>

#include "notifier_base.h"
#include "uuid.h"

using namespace amqhi;

namespace {

constexpr std::chrono::seconds connect_timeout{10};
constexpr std::chrono::seconds idle_timeout{30};
constexpr std::chrono::seconds pool_idle_timeout{60};
constexpr int max_connections_per_host = 6;

bool contains_close(boost::beast::string_view value)
{
    std::string lower(value);
    for (char& character : lower)
    {
        character = static_cast<char>(std::tolower(static_cast<unsigned char>(character)));
    }
    return lower.find("close") != std::string::npos;
}

bool connection_closed(const boost::system::error_code& ec)
{
    return ec == boost::asio::error::eof || ec == boost::asio::error::connection_reset || ec == boost::asio::error::connection_aborted
        || ec == boost::asio::error::broken_pipe || ec == boost::asio::error::not_connected;
}

struct UrlParts
{
    bool https = false;
    std::string host;
    std::string port;
    std::string target;
};

bool header_present(const std::map<std::string, std::string>& headers, const std::string& name)
{
    for (const auto& header : headers)
    {
        if (header.first.size() != name.size())
        {
            continue;
        }
        bool matches = true;
        for (std::size_t i = 0; i < name.size(); ++i)
        {
            if (std::tolower(static_cast<unsigned char>(header.first[i])) != std::tolower(static_cast<unsigned char>(name[i])))
            {
                matches = false;
                break;
            }
        }
        if (matches)
        {
            return true;
        }
    }
    return false;
}

bool parse_url(const std::string& url, UrlParts& parts)
{
    const std::string https = "https://";
    const std::string http = "http://";
    std::string rest;
    if (url.compare(0, https.size(), https) == 0)
    {
        parts.https = true;
        parts.port = "443";
        rest = url.substr(https.size());
    }
    else if (url.compare(0, http.size(), http) == 0)
    {
        parts.https = false;
        parts.port = "80";
        rest = url.substr(http.size());
    }
    else
    {
        return false;
    }

    const auto slash = rest.find('/');
    const std::string authority = slash == std::string::npos ? rest : rest.substr(0, slash);
    parts.target = slash == std::string::npos ? "/" : rest.substr(slash);
    if (authority.empty())
    {
        return false;
    }

    if (authority.front() == '[')
    {
        const auto closing = authority.find(']');
        if (closing == std::string::npos)
        {
            return false;
        }
        parts.host = authority.substr(0, closing + 1);
        if (closing + 1 < authority.size() && authority[closing + 1] == ':')
        {
            parts.port = authority.substr(closing + 2);
        }
    }
    else
    {
        const auto colon = authority.rfind(':');
        if (colon != std::string::npos)
        {
            parts.host = authority.substr(0, colon);
            parts.port = authority.substr(colon + 1);
        }
        else
        {
            parts.host = authority;
        }
    }
    return !parts.host.empty() && !parts.port.empty();
}

std::string connection_key(const UrlParts& parts)
{
    return (parts.https ? "https://" : "http://") + parts.host + ":" + parts.port;
}

std::string host_header(const UrlParts& parts)
{
    const bool default_port = (parts.https && parts.port == "443") || (!parts.https && parts.port == "80");
    if (default_port)
    {
        return parts.host;
    }
    return parts.host + ":" + parts.port;
}

}

struct BeastConnectionPool
{
    using Stream = boost::asio::ssl::stream<boost::beast::tcp_stream>;
    using Ready = std::function<void(std::unique_ptr<Stream>)>;

    explicit BeastConnectionPool(boost::asio::io_context& io_context) : m_timer(io_context)
    {
        sweep();
    }

    void acquire(const std::string& key, Ready ready)
    {
        purge(key);
        auto& idle = m_idle[key];
        if (!idle.empty())
        {
            auto stream = std::move(idle.back().stream);
            idle.pop_back();
            ++m_in_use[key];
            ready(std::move(stream));
            return;
        }
        if (m_in_use[key] < max_connections_per_host)
        {
            ++m_in_use[key];
            ready(nullptr);
            return;
        }
        m_waiters[key].push_back(std::move(ready));
    }

    void release(const std::string& key, std::unique_ptr<Stream> stream, bool reusable)
    {
        if (stream && !reusable)
        {
            close_stream(*stream);
            stream.reset();
        }

        auto& waiters = m_waiters[key];
        if (!waiters.empty())
        {
            Ready ready = std::move(waiters.front());
            waiters.erase(waiters.begin());
            ready(std::move(stream));
            return;
        }

        if (m_in_use[key] > 0)
        {
            --m_in_use[key];
        }
        if (stream)
        {
            m_idle[key].push_back(IdleConnection{std::move(stream), std::chrono::steady_clock::now()});
        }
    }

    void close()
    {
        m_timer.cancel();
        for (auto& entry : m_idle)
        {
            for (auto& connection : entry.second)
            {
                close_stream(*connection.stream);
            }
        }
        m_idle.clear();
        m_waiters.clear();
    }

private:
    struct IdleConnection
    {
        std::unique_ptr<Stream> stream;
        std::chrono::steady_clock::time_point idle_at;
    };

    void purge(const std::string& key)
    {
        auto& idle = m_idle[key];
        const auto now = std::chrono::steady_clock::now();
        std::vector<IdleConnection> fresh;
        for (auto& connection : idle)
        {
            if (now - connection.idle_at >= pool_idle_timeout)
            {
                close_stream(*connection.stream);
            }
            else
            {
                fresh.push_back(std::move(connection));
            }
        }
        idle = std::move(fresh);
    }

    void sweep()
    {
        m_timer.expires_after(pool_idle_timeout);
        m_timer.async_wait([this](const boost::system::error_code& ec)
        {
            if (ec)
            {
                return;
            }
            std::vector<std::string> keys;
            for (const auto& entry : m_idle)
            {
                keys.push_back(entry.first);
            }
            for (const std::string& key : keys)
            {
                purge(key);
            }
            sweep();
        });
    }

    static void close_stream(Stream& stream)
    {
        boost::system::error_code ec;
        boost::beast::get_lowest_layer(stream).socket().close(ec);
    }

    boost::asio::steady_timer m_timer;
    std::map<std::string, std::vector<IdleConnection>> m_idle;
    std::map<std::string, int> m_in_use;
    std::map<std::string, std::vector<Ready>> m_waiters;
};

BeastNetworkProviderShared::BeastNetworkProviderShared() :
    m_ssl_context(boost::asio::ssl::context::tls_client),
    m_work_guard(boost::asio::make_work_guard(m_io_context)),
    m_connection_pool(std::make_unique<BeastConnectionPool>(m_io_context))
{
    m_ssl_context.set_default_verify_paths();
    m_ssl_context.set_verify_mode(boost::asio::ssl::verify_peer);
    m_io_thread = std::thread([this]()
    {
        m_io_context.run();
    });
}

BeastNetworkProviderShared::~BeastNetworkProviderShared()
{
    m_io_context.stop();
    if (m_io_thread.joinable())
    {
        m_io_thread.join();
    }
    m_connection_pool->close();
}

namespace {

class HttpSession
{
public:
    HttpSession(boost::asio::io_context& io_context, boost::asio::ssl::context& ssl_context, BeastConnectionPool& pool,
      std::function<void(std::function<void()>)> post_to_caller, UrlParts parts, boost::beast::http::verb method,
      std::map<std::string, std::string> headers,
      std::function<void(const HttpResponse&)> on_response,
      std::function<void(std::int16_t, const std::string&)> on_failure) :
      m_io_context(io_context), m_ssl_context(ssl_context), m_pool(pool), m_resolver(io_context), m_timer(io_context),
      m_parts(std::move(parts)), m_key(connection_key(m_parts)), m_post_to_caller(std::move(post_to_caller)),
      m_on_response(std::move(on_response)), m_on_failure(std::move(on_failure))
    {
        prepare_request(method, headers);
    }

    HttpSession(boost::asio::io_context& io_context, boost::asio::ssl::context& ssl_context, BeastConnectionPool& pool,
        std::function<void(std::function<void()>)> post_to_caller, UrlParts parts, boost::beast::http::verb method,
        std::map<std::string, std::string> headers, std::string body,
        std::function<void(const HttpResponse&)> on_response,
        std::function<void(std::int16_t, const std::string&)> on_failure) :
        m_io_context(io_context), m_ssl_context(ssl_context), m_pool(pool), m_resolver(io_context), m_timer(io_context),
        m_parts(std::move(parts)), m_key(connection_key(m_parts)), m_post_to_caller(std::move(post_to_caller)),
        m_on_response(std::move(on_response)), m_on_failure(std::move(on_failure))
    {
        prepare_request(method, headers);
        if (!body.empty())
        {
            m_request.body() = std::move(body);
            m_request.prepare_payload();
        }
    }

    void start()
    {
        m_pool.acquire(m_key, [this](std::unique_ptr<BeastConnectionPool::Stream> stream)
        {
            if (m_done)
            {
                if (stream)
                {
                    m_pool.release(m_key, std::move(stream), true);
                }
                else
                {
                    m_pool.release(m_key, nullptr, false);
                }
                return;
            }
            m_holding = true;
            if (stream)
            {
                m_stream = std::move(stream);
                m_reused = true;
                write_request();
                return;
            }
            m_reused = false;
            m_stream = std::make_unique<BeastConnectionPool::Stream>(m_io_context, m_ssl_context);
            connect();
        });
    }

    void connect()
    {
        const std::string host_name = m_parts.host.front() == '[' ? m_parts.host.substr(1, m_parts.host.size() - 2) : m_parts.host;
        if (m_parts.https)
        {
            if (!SSL_set_tlsext_host_name(m_stream->native_handle(), host_name.c_str()))
            {
                finish_failure("failed to handshake: failed to set tls host name");
                return;
            }
            m_stream->set_verify_callback(boost::asio::ssl::host_name_verification(host_name));
        }

        m_timer.expires_after(connect_timeout);
        m_timer.async_wait([this](const boost::system::error_code& ec)
        {
            if (ec || m_done || m_connected)
            {
                return;
            }
            finish_failure("failed to connect: timed out");
        });

        m_resolver.async_resolve(host_name, m_parts.port, [this](const boost::system::error_code& ec, boost::asio::ip::tcp::resolver::results_type results)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                finish_failure("failed to resolve host: " + ec.message());
                return;
            }
            boost::beast::get_lowest_layer(*m_stream).async_connect(results, [this](const boost::system::error_code& connect_ec, const boost::asio::ip::tcp::endpoint&)
            {
                if (m_done)
                {
                    return;
                }
                if (connect_ec)
                {
                    finish_failure("failed to connect: " + connect_ec.message());
                    return;
                }
                if (!m_parts.https)
                {
                    write_request();
                    return;
                }
                m_stream->async_handshake(boost::asio::ssl::stream_base::client, [this](const boost::system::error_code& handshake_ec)
                {
                    if (m_done)
                    {
                        return;
                    }
                    if (handshake_ec)
                    {
                        finish_failure("failed to handshake: " + handshake_ec.message());
                        return;
                    }
                    write_request();
                });
            });
        });
    }

private:
    void write_request()
    {
        m_connected = true;
        m_timer.cancel();
        boost::beast::get_lowest_layer(*m_stream).expires_after(idle_timeout);
        auto on_write = [this](const boost::system::error_code& ec, std::size_t)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                if (m_reused && !m_retried && connection_closed(ec))
                {
                    retry_on_new_connection();
                    return;
                }
                finish_failure(ec == boost::beast::error::timeout ? "failed to write request: timed out" : "failed to write request: " + ec.message());
                return;
            }
            read_response();
        };
        if (m_parts.https)
        {
            boost::beast::http::async_write(*m_stream, m_request, on_write);
        }
        else
        {
            boost::beast::http::async_write(boost::beast::get_lowest_layer(*m_stream), m_request, on_write);
        }
    }

    void read_response()
    {
        boost::beast::get_lowest_layer(*m_stream).expires_after(idle_timeout);
        auto on_read = [this](const boost::system::error_code& ec, std::size_t)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                finish_failure(ec == boost::beast::error::timeout ? "failed to read response: timed out" : "failed to read response: " + ec.message());
                return;
            }
            finish_response();
        };
        if (m_parts.https)
        {
            boost::beast::http::async_read(*m_stream, m_buffer, m_response, on_read);
        }
        else
        {
            boost::beast::http::async_read(boost::beast::get_lowest_layer(*m_stream), m_buffer, m_response, on_read);
        }
    }

    void finish_response()
    {
        HttpResponse response;
        m_response_ready = true;
        response.status_code = m_response.result_int();
        response.body = m_response.body();
        for (const auto& field : m_response.base())
        {
            response.headers.insert_or_assign(std::string(field.name_string()), std::string(field.value()));
        }
        auto on_response = std::move(m_on_response);
        finish([on_response = std::move(on_response), response = std::move(response)]()
        {
            on_response(response);
        });
    }

    void finish_failure(const std::string& message)
    {
        auto on_failure = std::move(m_on_failure);
        finish([on_failure = std::move(on_failure), message]()
        {
            on_failure(event_code::NETWORK_CONNECTION_FAILURE, message);
        });
    }

    void retry_on_new_connection()
    {
        m_retried = true;
        m_reused = false;
        m_timer.cancel();
        m_buffer.clear();
        m_response = {};
        if (m_holding)
        {
            m_pool.release(m_key, std::move(m_stream), false);
            m_holding = false;
        }
        start();
    }

    bool can_reuse() const
    {
        if (m_request_closes || contains_close(m_response[boost::beast::http::field::connection]))
        {
            return false;
        }
        if (m_response.version() < 11 && !contains_close(m_response[boost::beast::http::field::connection]))
        {
            const auto connection = m_response[boost::beast::http::field::connection];
            std::string lower(connection);
            for (char& character : lower)
            {
                character = static_cast<char>(std::tolower(static_cast<unsigned char>(character)));
            }
            if (lower.find("keep-alive") == std::string::npos)
            {
                return false;
            }
        }
        return true;
    }

    void prepare_request(boost::beast::http::verb method, const std::map<std::string, std::string>& headers)
    {
        m_request.method(method);
        m_request.target(m_parts.target);
        m_request.version(11);
        for (const auto& header : headers)
        {
            m_request.set(header.first, header.second);
        }
        if (!header_present(headers, "Host"))
        {
            m_request.set(boost::beast::http::field::host, host_header(m_parts));
        }
        m_request_closes = contains_close(m_request[boost::beast::http::field::connection]);
    }

    void finish(std::function<void()> notify)
    {
        if (m_done)
        {
            return;
        }
        m_done = true;
        m_timer.cancel();
        m_resolver.cancel();
        if (m_holding)
        {
            const bool reuse = m_response_ready && can_reuse();
            m_pool.release(m_key, std::move(m_stream), reuse);
            m_holding = false;
        }
        m_post_to_caller(std::move(notify));
        boost::asio::post(m_io_context, [this]()
        {
            delete this;
        });
    }

    boost::asio::io_context& m_io_context;
    boost::asio::ssl::context& m_ssl_context;
    BeastConnectionPool& m_pool;
    boost::asio::ip::tcp::resolver m_resolver;
    std::unique_ptr<BeastConnectionPool::Stream> m_stream;
    boost::asio::steady_timer m_timer;
    boost::beast::flat_buffer m_buffer;
    boost::beast::http::request<boost::beast::http::string_body> m_request;
    boost::beast::http::response<boost::beast::http::string_body> m_response;
    UrlParts m_parts;
    std::string m_key;
    std::function<void(std::function<void()>)> m_post_to_caller;
    std::function<void(const HttpResponse&)> m_on_response;
    std::function<void(std::int16_t, const std::string&)> m_on_failure;
    bool m_done = false;
    bool m_connected = false;
    bool m_holding = false;
    bool m_reused = false;
    bool m_retried = false;
    bool m_request_closes = false;
    bool m_response_ready = false;
};

class PutFileSession
{
public:
    PutFileSession(boost::asio::io_context& io_context, boost::asio::ssl::context& ssl_context, BeastConnectionPool& pool,
        std::function<void(std::function<void()>)> post_to_caller, UrlParts parts, std::map<std::string, std::string> headers,
        const std::string& file_path, std::function<void(const HttpResponse&)> on_response,
        std::function<void(std::int16_t, const std::string&)> on_failure,
        std::function<void(std::uint64_t written, std::uint64_t total)> on_progress,
        std::function<void(std::uint64_t part_size)> on_part_response) :
        m_io_context(io_context), m_ssl_context(ssl_context), m_pool(pool), m_resolver(io_context), m_timer(io_context),
        m_parts(std::move(parts)), m_key(connection_key(m_parts)), m_post_to_caller(std::move(post_to_caller)),
        m_on_response(std::move(on_response)), m_on_failure(std::move(on_failure)),
        m_on_progress(std::move(on_progress)), m_on_part_response(std::move(on_part_response))
    {
        m_request.method(boost::beast::http::verb::put);
        m_request.target(m_parts.target);
        m_request.version(11);
        for (const auto& header : headers)
        {
            m_request.set(header.first, header.second);
        }
        if (!header_present(headers, "Host"))
        {
            m_request.set(boost::beast::http::field::host, host_header(m_parts));
        }
        m_request_closes = contains_close(m_request[boost::beast::http::field::connection]);

        boost::system::error_code ec;
        m_request.body().open(file_path.c_str(), boost::beast::file_mode::read, ec);
        if (ec)
        {
            m_open_error = ec.message();
            return;
        }
        m_request.prepare_payload();
        m_serializer = std::make_unique<boost::beast::http::request_serializer<boost::beast::http::file_body>>(m_request);
    }

    void start()
    {
        if (!m_open_error.empty())
        {
            finish_failure(event_code::FILE_READ_FAILURE, "failed to read file: " + m_open_error);
            return;
        }
        m_pool.acquire(m_key, [this](std::unique_ptr<BeastConnectionPool::Stream> stream)
        {
            if (m_done)
            {
                if (stream)
                {
                    m_pool.release(m_key, std::move(stream), true);
                }
                else
                {
                    m_pool.release(m_key, nullptr, false);
                }
                return;
            }
            m_holding = true;
            if (stream)
            {
                m_stream = std::move(stream);
                m_reused = true;
                write_request();
                return;
            }
            m_reused = false;
            m_stream = std::make_unique<BeastConnectionPool::Stream>(m_io_context, m_ssl_context);
            connect();
        });
    }

    void connect()
    {
        const std::string host_name = m_parts.host.front() == '[' ? m_parts.host.substr(1, m_parts.host.size() - 2) : m_parts.host;
        if (m_parts.https)
        {
            if (!SSL_set_tlsext_host_name(m_stream->native_handle(), host_name.c_str()))
            {
                finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to handshake: failed to set tls host name");
                return;
            }
            m_stream->set_verify_callback(boost::asio::ssl::host_name_verification(host_name));
        }

        m_timer.expires_after(connect_timeout);
        m_timer.async_wait([this](const boost::system::error_code& ec)
        {
            if (ec || m_done || m_connected)
            {
                return;
            }
            finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to connect: timed out");
        });

        m_resolver.async_resolve(host_name, m_parts.port, [this](const boost::system::error_code& ec, boost::asio::ip::tcp::resolver::results_type results)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to resolve host: " + ec.message());
                return;
            }
            boost::beast::get_lowest_layer(*m_stream).async_connect(results, [this](const boost::system::error_code& connect_ec, const boost::asio::ip::tcp::endpoint&)
            {
                if (m_done)
                {
                    return;
                }
                if (connect_ec)
                {
                    finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to connect: " + connect_ec.message());
                    return;
                }
                if (!m_parts.https)
                {
                    write_request();
                    return;
                }
                m_stream->async_handshake(boost::asio::ssl::stream_base::client, [this](const boost::system::error_code& handshake_ec)
                {
                    if (m_done)
                    {
                        return;
                    }
                    if (handshake_ec)
                    {
                        finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to handshake: " + handshake_ec.message());
                        return;
                    }
                    write_request();
                });
            });
        });
    }

private:
    void write_request()
    {
        m_connected = true;
        m_timer.cancel();
        write_some();
    }

    void write_some()
    {
        boost::beast::get_lowest_layer(*m_stream).expires_after(idle_timeout);
        auto on_write = [this](const boost::system::error_code& ec, std::size_t bytes)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                if (m_bytes_written == 0 && m_reused && !m_retried && connection_closed(ec))
                {
                    retry_on_new_connection();
                    return;
                }
                if (ec == boost::beast::error::timeout)
                {
                    finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to write request: timed out");
                    return;
                }
                if (m_serializer->is_header_done() && !connection_closed(ec))
                {
                    finish_failure(event_code::FILE_READ_FAILURE, "failed to read file: " + ec.message());
                    return;
                }
                finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to write request: " + ec.message());
                return;
            }
            m_bytes_written += bytes;
            report_progress();
            if (m_serializer->is_done())
            {
                read_response();
                return;
            }
            write_some();
        };
        if (m_parts.https)
        {
            boost::beast::http::async_write_some(*m_stream, *m_serializer, on_write);
        }
        else
        {
            boost::beast::http::async_write_some(boost::beast::get_lowest_layer(*m_stream), *m_serializer, on_write);
        }
    }

    void read_response()
    {
        boost::beast::get_lowest_layer(*m_stream).expires_after(idle_timeout);
        auto on_read = [this](const boost::system::error_code& ec, std::size_t)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                finish_failure(event_code::NETWORK_CONNECTION_FAILURE, ec == boost::beast::error::timeout ? "failed to read response: timed out" : "failed to read response: " + ec.message());
                return;
            }
            finish_response();
        };
        if (m_parts.https)
        {
            boost::beast::http::async_read(*m_stream, m_buffer, m_response, on_read);
        }
        else
        {
            boost::beast::http::async_read(boost::beast::get_lowest_layer(*m_stream), m_buffer, m_response, on_read);
        }
    }

    void finish_response()
    {
        if (m_on_part_response)
        {
            m_on_part_response(m_request.body().size());
        }
        HttpResponse response;
        m_response_ready = true;
        response.status_code = m_response.result_int();
        response.body = m_response.body();
        for (const auto& field : m_response.base())
        {
            response.headers.insert_or_assign(std::string(field.name_string()), std::string(field.value()));
        }
        auto on_response = std::move(m_on_response);
        finish([on_response = std::move(on_response), response = std::move(response)]()
        {
            on_response(response);
        });
    }

    void finish_failure(std::int16_t error_code, const std::string& message)
    {
        auto on_failure = std::move(m_on_failure);
        finish([on_failure = std::move(on_failure), error_code, message]()
        {
            on_failure(error_code, message);
        });
    }

    void retry_on_new_connection()
    {
        m_retried = true;
        m_reused = false;
        m_bytes_written = 0;
        m_last_progress = {};
        m_timer.cancel();
        m_buffer.clear();
        m_response = {};
        m_serializer = std::make_unique<boost::beast::http::request_serializer<boost::beast::http::file_body>>(m_request);
        if (m_holding)
        {
            m_pool.release(m_key, std::move(m_stream), false);
            m_holding = false;
        }
        start();
    }

    bool can_reuse() const
    {
        if (m_request_closes || contains_close(m_response[boost::beast::http::field::connection]))
        {
            return false;
        }
        if (m_response.version() < 11)
        {
            const auto connection = m_response[boost::beast::http::field::connection];
            std::string lower(connection);
            for (char& character : lower)
            {
                character = static_cast<char>(std::tolower(static_cast<unsigned char>(character)));
            }
            if (lower.find("keep-alive") == std::string::npos)
            {
                return false;
            }
        }
        return true;
    }

    void report_progress()
    {
        if (!m_on_progress)
        {
            return;
        }
        boost::system::error_code ec;
        const auto written = m_request.body().file().pos(ec);
        const auto total = m_request.body().size();
        if (ec || total <= 0 || written <= 0)
        {
            return;
        }
        const auto now = std::chrono::steady_clock::now();
        if (written != total && now - m_last_progress < std::chrono::milliseconds(100))
        {
            return;
        }
        m_last_progress = now;
        m_on_progress(written, total);
    }

    void finish(std::function<void()> notify)
    {
        if (m_done)
        {
            return;
        }
        m_done = true;
        m_timer.cancel();
        m_resolver.cancel();
        if (m_holding)
        {
            const bool reuse = m_response_ready && can_reuse();
            m_pool.release(m_key, std::move(m_stream), reuse);
            m_holding = false;
        }
        m_post_to_caller(std::move(notify));
        boost::asio::post(m_io_context, [this]()
        {
            delete this;
        });
    }

    boost::asio::io_context& m_io_context;
    boost::asio::ssl::context& m_ssl_context;
    BeastConnectionPool& m_pool;
    boost::asio::ip::tcp::resolver m_resolver;
    std::unique_ptr<BeastConnectionPool::Stream> m_stream;
    boost::asio::steady_timer m_timer;
    boost::beast::flat_buffer m_buffer;
    boost::beast::http::request<boost::beast::http::file_body> m_request;
    std::unique_ptr<boost::beast::http::request_serializer<boost::beast::http::file_body>> m_serializer;
    boost::beast::http::response<boost::beast::http::string_body> m_response;
    UrlParts m_parts;
    std::string m_key;
    std::string m_open_error;
    std::function<void(std::function<void()>)> m_post_to_caller;
    std::function<void(const HttpResponse&)> m_on_response;
    std::function<void(std::int16_t, const std::string&)> m_on_failure;
    std::function<void(std::uint64_t, std::uint64_t)> m_on_progress;
    std::function<void(std::uint64_t)> m_on_part_response;
    std::chrono::steady_clock::time_point m_last_progress{};
    std::size_t m_bytes_written = 0;
    bool m_done = false;
    bool m_connected = false;
    bool m_holding = false;
    bool m_reused = false;
    bool m_retried = false;
    bool m_request_closes = false;
    bool m_response_ready = false;
};

class DownloadFileSession
{
public:
    DownloadFileSession(boost::asio::io_context& io_context, boost::asio::ssl::context& ssl_context, BeastConnectionPool& pool,
        std::function<void(std::function<void()>)> post_to_caller, UrlParts parts, std::map<std::string, std::string> headers,
        std::string file_path, std::function<void(const HttpResponse&)> on_response,
        std::function<void(std::int16_t, const std::string&)> on_failure,
        std::function<void()> on_started,
        std::function<void(std::uint64_t downloaded, std::uint64_t total)> on_progress) :
        m_io_context(io_context), m_ssl_context(ssl_context), m_pool(pool), m_resolver(io_context), m_timer(io_context),
        m_parts(std::move(parts)), m_key(connection_key(m_parts)), m_file_path(std::move(file_path)),
        m_post_to_caller(std::move(post_to_caller)), m_on_response(std::move(on_response)), m_on_failure(std::move(on_failure)),
        m_on_started(std::move(on_started)), m_on_progress(std::move(on_progress))
    {
        m_request.method(boost::beast::http::verb::get);
        m_request.target(m_parts.target);
        m_request.version(11);
        for (const auto& header : headers)
        {
            m_request.set(header.first, header.second);
        }
        if (!header_present(headers, "Host"))
        {
            m_request.set(boost::beast::http::field::host, host_header(m_parts));
        }
        m_request_closes = contains_close(m_request[boost::beast::http::field::connection]);
    }

    void start()
    {
        m_pool.acquire(m_key, [this](std::unique_ptr<BeastConnectionPool::Stream> stream)
        {
            if (m_done)
            {
                if (stream)
                {
                    m_pool.release(m_key, std::move(stream), true);
                }
                else
                {
                    m_pool.release(m_key, nullptr, false);
                }
                return;
            }
            m_holding = true;
            if (stream)
            {
                m_stream = std::move(stream);
                m_reused = true;
                write_request();
                return;
            }
            m_reused = false;
            m_stream = std::make_unique<BeastConnectionPool::Stream>(m_io_context, m_ssl_context);
            connect();
        });
    }

private:
    void connect()
    {
        const std::string host_name = m_parts.host.front() == '[' ? m_parts.host.substr(1, m_parts.host.size() - 2) : m_parts.host;
        if (m_parts.https)
        {
            if (!SSL_set_tlsext_host_name(m_stream->native_handle(), host_name.c_str()))
            {
                finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to handshake: failed to set tls host name");
                return;
            }
            m_stream->set_verify_callback(boost::asio::ssl::host_name_verification(host_name));
        }

        m_timer.expires_after(connect_timeout);
        m_timer.async_wait([this](const boost::system::error_code& ec)
        {
            if (ec || m_done || m_connected)
            {
                return;
            }
            finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to connect: timed out");
        });

        m_resolver.async_resolve(host_name, m_parts.port, [this](const boost::system::error_code& ec, boost::asio::ip::tcp::resolver::results_type results)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to resolve host: " + ec.message());
                return;
            }
            boost::beast::get_lowest_layer(*m_stream).async_connect(results, [this](const boost::system::error_code& connect_ec, const boost::asio::ip::tcp::endpoint&)
            {
                if (m_done)
                {
                    return;
                }
                if (connect_ec)
                {
                    finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to connect: " + connect_ec.message());
                    return;
                }
                if (!m_parts.https)
                {
                    write_request();
                    return;
                }
                m_stream->async_handshake(boost::asio::ssl::stream_base::client, [this](const boost::system::error_code& handshake_ec)
                {
                    if (m_done)
                    {
                        return;
                    }
                    if (handshake_ec)
                    {
                        finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to handshake: " + handshake_ec.message());
                        return;
                    }
                    write_request();
                });
            });
        });
    }

    void write_request()
    {
        m_connected = true;
        m_timer.cancel();
        boost::beast::get_lowest_layer(*m_stream).expires_after(idle_timeout);
        auto on_write = [this](const boost::system::error_code& ec, std::size_t)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                if (m_reused && !m_retried && connection_closed(ec))
                {
                    retry_on_new_connection();
                    return;
                }
                finish_failure(event_code::NETWORK_CONNECTION_FAILURE, ec == boost::beast::error::timeout ? "failed to write request: timed out" : "failed to write request: " + ec.message());
                return;
            }
            read_response();
        };
        if (m_parts.https)
        {
            boost::beast::http::async_write(*m_stream, m_request, on_write);
        }
        else
        {
            boost::beast::http::async_write(boost::beast::get_lowest_layer(*m_stream), m_request, on_write);
        }
    }

    void read_response()
    {
        const std::filesystem::path path(m_file_path);
        if (path.has_parent_path() && !path.parent_path().empty())
        {
            std::error_code ec;
            std::filesystem::create_directories(path.parent_path(), ec);
            if (ec)
            {
                finish_failure(event_code::FILE_WRITE_FAILURE, "failed to write file: " + ec.message());
                return;
            }
        }

        m_parser = std::make_unique<boost::beast::http::response_parser<boost::beast::http::file_body>>();
        m_parser->body_limit((std::numeric_limits<std::uint64_t>::max)());
        boost::system::error_code ec;
        m_parser->get().body().open(m_file_path.c_str(), boost::beast::file_mode::write, ec);
        if (ec)
        {
            m_parser.reset();
            finish_failure(event_code::FILE_WRITE_FAILURE, "failed to write file: " + ec.message());
            return;
        }
        m_file_opened = true;
        read_some();
    }

    void read_some()
    {
        boost::beast::get_lowest_layer(*m_stream).expires_after(idle_timeout);
        auto on_read = [this](const boost::system::error_code& ec, std::size_t)
        {
            if (m_done)
            {
                return;
            }
            if (ec)
            {
                if (!m_parser->is_header_done() && m_reused && !m_retried && connection_closed(ec))
                {
                    retry_on_new_connection();
                    return;
                }
                if (ec == boost::beast::error::timeout)
                {
                    finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to read response: timed out");
                    return;
                }
                if (m_parser->is_header_done() && !connection_closed(ec))
                {
                    finish_failure(event_code::FILE_WRITE_FAILURE, "failed to write file: " + ec.message());
                    return;
                }
                finish_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to read response: " + ec.message());
                return;
            }
            note_download();
            if (m_parser->is_done())
            {
                finish_response();
                return;
            }
            read_some();
        };
        if (m_parts.https)
        {
            boost::beast::http::async_read_some(*m_stream, m_buffer, *m_parser, on_read);
        }
        else
        {
            boost::beast::http::async_read_some(boost::beast::get_lowest_layer(*m_stream), m_buffer, *m_parser, on_read);
        }
    }

    void finish_response()
    {
        auto& message = m_parser->get();
        m_response_ready = true;
        m_version = message.version();
        m_connection_header = std::string(message[boost::beast::http::field::connection]);
        HttpResponse response;
        response.status_code = message.result_int();
        for (const auto& field : message.base())
        {
            response.headers.insert_or_assign(std::string(field.name_string()), std::string(field.value()));
        }
        m_parser.reset();
        m_file_opened = false;
        if (response.status_code < 200 || response.status_code >= 300)
        {
            std::ifstream input(m_file_path, std::ios::binary);
            response.body.assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
        }
        auto on_response = std::move(m_on_response);
        finish([on_response = std::move(on_response), response = std::move(response)]()
        {
            on_response(response);
        });
    }

    void finish_failure(std::int16_t error_code, const std::string& message)
    {
        discard_partial_file();
        auto on_failure = std::move(m_on_failure);
        finish([on_failure = std::move(on_failure), error_code, message]()
        {
            on_failure(error_code, message);
        });
    }

    void discard_partial_file()
    {
        m_parser.reset();
        if (!m_file_opened)
        {
            return;
        }
        std::error_code ec;
        std::filesystem::remove(m_file_path, ec);
        m_file_opened = false;
    }

    void retry_on_new_connection()
    {
        m_retried = true;
        m_reused = false;
        m_started = false;
        m_last_progress = {};
        m_timer.cancel();
        m_buffer.clear();
        discard_partial_file();
        if (m_holding)
        {
            m_pool.release(m_key, std::move(m_stream), false);
            m_holding = false;
        }
        start();
    }

    bool can_reuse() const
    {
        if (m_request_closes || contains_close(m_connection_header))
        {
            return false;
        }
        if (m_version < 11)
        {
            std::string lower = m_connection_header;
            for (char& character : lower)
            {
                character = static_cast<char>(std::tolower(static_cast<unsigned char>(character)));
            }
            if (lower.find("keep-alive") == std::string::npos)
            {
                return false;
            }
        }
        return true;
    }

    void note_download()
    {
        if ((!m_on_started && !m_on_progress) || !m_parser->is_header_done())
        {
            return;
        }
        const auto status = m_parser->get().result_int();
        if (status < 200 || status >= 300)
        {
            return;
        }
        if (!m_started)
        {
            m_started = true;
            if (m_on_started)
            {
                m_on_started();
            }
        }
        if (!m_on_progress)
        {
            return;
        }
        const auto length = m_parser->content_length();
        if (!length || *length == 0)
        {
            return;
        }
        boost::system::error_code ec;
        const auto downloaded = m_parser->get().body().file().pos(ec);
        if (ec || downloaded == 0)
        {
            return;
        }
        const auto now = std::chrono::steady_clock::now();
        if (downloaded < *length && now - m_last_progress < std::chrono::milliseconds(100))
        {
            return;
        }
        m_last_progress = now;
        m_on_progress(downloaded, *length);
    }

    void finish(std::function<void()> notify)
    {
        if (m_done)
        {
            return;
        }
        m_done = true;
        m_timer.cancel();
        m_resolver.cancel();
        if (m_holding)
        {
            const bool reuse = m_response_ready && can_reuse();
            m_pool.release(m_key, std::move(m_stream), reuse);
            m_holding = false;
        }
        m_post_to_caller(std::move(notify));
        boost::asio::post(m_io_context, [this]()
        {
            delete this;
        });
    }

    boost::asio::io_context& m_io_context;
    boost::asio::ssl::context& m_ssl_context;
    BeastConnectionPool& m_pool;
    boost::asio::ip::tcp::resolver m_resolver;
    std::unique_ptr<BeastConnectionPool::Stream> m_stream;
    boost::asio::steady_timer m_timer;
    boost::beast::flat_buffer m_buffer;
    boost::beast::http::request<boost::beast::http::string_body> m_request;
    std::unique_ptr<boost::beast::http::response_parser<boost::beast::http::file_body>> m_parser;
    UrlParts m_parts;
    std::string m_key;
    std::string m_file_path;
    std::string m_connection_header;
    std::function<void(std::function<void()>)> m_post_to_caller;
    std::function<void(const HttpResponse&)> m_on_response;
    std::function<void(std::int16_t, const std::string&)> m_on_failure;
    std::function<void()> m_on_started;
    std::function<void(std::uint64_t, std::uint64_t)> m_on_progress;
    std::chrono::steady_clock::time_point m_last_progress{};
    unsigned m_version = 11;
    bool m_file_opened = false;
    bool m_started = false;
    bool m_done = false;
    bool m_connected = false;
    bool m_holding = false;
    bool m_reused = false;
    bool m_retried = false;
    bool m_request_closes = false;
    bool m_response_ready = false;
};

}

void BeastNetworkProviderShared::get_shared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::function<void(const HttpResponse&)>& on_response,
    const std::function<void(std::int16_t, const std::string&)>& on_failure)
{
    send_request(boost::beast::http::verb::get, url, headers, on_response, on_failure);
}

void BeastNetworkProviderShared::post_shared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::function<void(const HttpResponse&)>& on_response,
    const std::function<void(std::int16_t, const std::string&)>& on_failure)
{
    send_request(boost::beast::http::verb::post, url, headers, on_response, on_failure);
}

void BeastNetworkProviderShared::post_shared(const std::string& url, const std::map<std::string, std::string>& headers,
    const nlohmann::json& body, const std::function<void(const HttpResponse&)>& on_response,
    const std::function<void(std::int16_t, const std::string&)>& on_failure)
{
    send_request(boost::beast::http::verb::post, url, headers, body.dump(), on_response, on_failure);
}

void BeastNetworkProviderShared::put_shared(const std::string& url, const std::map<std::string, std::string>& headers,
    const nlohmann::json& body, const std::function<void(const HttpResponse&)>& on_response,
    const std::function<void(std::int16_t, const std::string&)>& on_failure)
{
    send_request(boost::beast::http::verb::put, url, headers, body.dump(), on_response, on_failure);
}

void BeastNetworkProviderShared::patch_shared(const std::string& url, const std::map<std::string, std::string>& headers,
    const nlohmann::json& body, const std::function<void(const HttpResponse&)>& on_response,
    const std::function<void(std::int16_t, const std::string&)>& on_failure)
{
    send_request(boost::beast::http::verb::patch, url, headers, body.dump(), on_response, on_failure);
}

void BeastNetworkProviderShared::destroy_shared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::function<void(const HttpResponse&)>& on_response,
    const std::function<void(std::int16_t, const std::string&)>& on_failure)
{
    send_request(boost::beast::http::verb::delete_, url, headers, on_response, on_failure);
}

void BeastNetworkProviderShared::put_file_shared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::string& file_path, const nlohmann::json& task_info, const std::function<void(const HttpResponse&)>& on_response,
    const std::function<void(std::int16_t, const std::string&)>& on_failure)
{
    const auto type = task_info.value("type", std::int8_t{-1});
    const bool tracked = (type == transfer_type::FILE || type == transfer_type::MULTIPART_FILE)
        && task_info.contains("id") && task_info["id"].is_string()
        && task_info.contains("parent_id") && task_info["parent_id"].is_string();
    UUID id{};
    UUID parent_id{};
    std::uint64_t file_size = 0;
    if (tracked)
    {
        id = UUID::from_string(task_info["id"].get<std::string>());
        parent_id = UUID::from_string(task_info["parent_id"].get<std::string>());
        if (type == transfer_type::MULTIPART_FILE && task_info.contains("file_size") && task_info["file_size"].is_string())
        {
            try
            {
                file_size = std::stoull(task_info["file_size"].get<std::string>());
            }
            catch (const std::exception&)
            {
                file_size = 0;
            }
        }
    }

    boost::asio::post(m_io_context, [this, url, headers, file_path, on_response, on_failure, tracked, type, id, parent_id, file_size]()
    {
        UrlParts parts;
        if (!parse_url(url, parts))
        {
            post_to_caller([on_failure, url]()
            {
                on_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to parse url: " + url);
            });
            return;
        }

        if (tracked && m_on_upload_started)
        {
            post_to_caller([this, id, parent_id]()
            {
                if (m_on_upload_started)
                {
                    m_on_upload_started(id, parent_id);
                }
            });
        }

        std::function<void(std::uint64_t, std::uint64_t)> on_progress;
        std::function<void(std::uint64_t)> on_part_response;
        if (tracked && type == transfer_type::MULTIPART_FILE && file_size > 0)
        {
            if (!m_completed_multipart_bytes.contains(id))
            {
                m_completed_multipart_bytes.emplace(id, 0);
            }
            on_progress = [this, id, parent_id, file_size](std::uint64_t written, std::uint64_t)
            {
                if (!m_on_upload_progress)
                {
                    return;
                }
                const auto done = m_completed_multipart_bytes.contains(id) ? m_completed_multipart_bytes.at(id) : std::uint64_t{0};
                const double fraction = static_cast<double>(written + done) / static_cast<double>(file_size);
                post_to_caller([this, id, parent_id, fraction]()
                {
                    if (m_on_upload_progress)
                    {
                        m_on_upload_progress(id, parent_id, fraction);
                    }
                });
            };
            on_part_response = [this, id, file_size](std::uint64_t part_size)
            {
                auto& done = m_completed_multipart_bytes[id];
                done += part_size;
                if (done >= file_size)
                {
                    m_completed_multipart_bytes.erase(id);
                }
            };
        }
        else if (tracked)
        {
            on_progress = [this, id, parent_id](std::uint64_t written, std::uint64_t total)
            {
                if (!m_on_upload_progress || total <= 0)
                {
                    return;
                }
                const double fraction = static_cast<double>(written) / static_cast<double>(total);
                post_to_caller([this, id, parent_id, fraction]()
                {
                    if (m_on_upload_progress)
                    {
                        m_on_upload_progress(id, parent_id, fraction);
                    }
                });
            };
        }

        auto* session = new PutFileSession(m_io_context, m_ssl_context, *m_connection_pool, [this](std::function<void()> callback)
        {
            post_to_caller(std::move(callback));
        }, std::move(parts), headers, file_path, on_response, on_failure, std::move(on_progress), std::move(on_part_response));
        session->start();
    });
}

void BeastNetworkProviderShared::download_file_shared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::string& file_path, const nlohmann::json& task_info, const std::function<void(const HttpResponse&)>& on_response,
    const std::function<void(std::int16_t, const std::string&)>& on_failure)
{
    const auto type = task_info.value("type", std::int8_t{-1});
    const bool tracked = type == transfer_type::FILE
        && task_info.contains("id") && task_info["id"].is_string()
        && task_info.contains("parent_id") && task_info["parent_id"].is_string();
    amqhi::UUID id{};
    amqhi::UUID parent_id{};
    if (tracked)
    {
        id = amqhi::UUID::from_string(task_info["id"].get<std::string>());
        parent_id = amqhi::UUID::from_string(task_info["parent_id"].get<std::string>());
    }

    boost::asio::post(m_io_context, [this, url, headers, file_path, on_response, on_failure, tracked, id, parent_id]()
    {
        UrlParts parts;
        if (!parse_url(url, parts))
        {
            post_to_caller([on_failure, url]()
            {
                on_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to parse url: " + url);
            });
            return;
        }

        std::function<void()> on_started;
        std::function<void(std::uint64_t, std::uint64_t)> on_progress;
        if (tracked)
        {
            on_started = [this, id, parent_id]()
            {
                if (!m_on_download_started)
                {
                    return;
                }
                post_to_caller([this, id, parent_id]()
                {
                    if (m_on_download_started)
                    {
                        m_on_download_started(id, parent_id);
                    }
                });
            };
            on_progress = [this, id, parent_id](std::uint64_t downloaded, std::uint64_t total)
            {
                if (!m_on_download_progress || total == 0)
                {
                    return;
                }
                const double fraction = static_cast<double>(downloaded) / static_cast<double>(total);
                post_to_caller([this, id, parent_id, fraction]()
                {
                    if (m_on_download_progress)
                    {
                        m_on_download_progress(id, parent_id, fraction);
                    }
                });
            };
        }

        auto* session = new DownloadFileSession(m_io_context, m_ssl_context, *m_connection_pool, [this](std::function<void()> callback)
        {
            post_to_caller(std::move(callback));
        }, std::move(parts), headers, file_path, on_response, on_failure, std::move(on_started), std::move(on_progress));
        session->start();
    });
}

void BeastNetworkProviderShared::send_request(boost::beast::http::verb method, const std::string& url,
    const std::map<std::string, std::string>& headers,
    const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    boost::asio::post(m_io_context, [this, method, url, headers, on_response, on_failure]()
{
    UrlParts parts;
    if (!parse_url(url, parts))
    {
        post_to_caller([on_failure, url]()
        {
            on_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to parse url: " + url);
        });
        return;
    }

    auto* session = new HttpSession(m_io_context, m_ssl_context, *m_connection_pool, [this](std::function<void()> callback)
    {
        post_to_caller(std::move(callback));
    }, std::move(parts), method, headers, on_response, on_failure);
    session->start();
});
}

void BeastNetworkProviderShared::send_request(boost::beast::http::verb method, const std::string& url,
                                              const std::map<std::string, std::string>& headers, const std::string& body,
                                              const std::function<void(const HttpResponse& response)>& on_response,
                                              const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    boost::asio::post(m_io_context, [this, method, url, headers, body, on_response, on_failure]()
   {
       UrlParts parts;
       if (!parse_url(url, parts))
       {
           post_to_caller([on_failure, url]()
           {
               on_failure(event_code::NETWORK_CONNECTION_FAILURE, "failed to parse url: " + url);
           });
           return;
       }

       auto* session = new HttpSession(m_io_context, m_ssl_context, *m_connection_pool, [this](std::function<void()> callback)
       {
           post_to_caller(std::move(callback));
       }, std::move(parts), method, headers, body, on_response, on_failure);
       session->start();
   });
}

