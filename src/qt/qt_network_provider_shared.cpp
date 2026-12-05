#include "qt_network_provider_shared.h"

#include <filesystem>
#include <fstream>
#include <optional>
#include <utility>

#include <QByteArray>
#include <QFile>
#include <QNetworkReply>
#include <QNetworkRequest>
#include <QUrl>

#include "notifier_base.h"

using namespace amqhi;

QtNetworkProviderShared::QtNetworkProviderShared(QObject* parent)
    : QObject(parent)
{
}

QtNetworkProviderShared::~QtNetworkProviderShared()
{
    const auto replies = manager->findChildren<QNetworkReply*>(Qt::FindDirectChildrenOnly);
    for (QNetworkReply* reply : replies)
    {
        reply->disconnect(manager.get());
        reply->abort();
    }
}

namespace {
constexpr int transfer_timeout_ms = 30000;

struct TransferTrack
{
    bool tracked = false;
    std::int8_t type = -1;
    UUID id{};
    UUID parent_id{};
    std::uint64_t file_size = 0;
};

class DownloadBody : public QObject
{
public:
    explicit DownloadBody(const QString& path, QObject* parent = nullptr) : QObject(parent), file(path) {}

    QFile file;
    bool failed = false;
    bool started = false;
};

QNetworkRequest makeRequest(const QUrl& url, const std::map<std::string, std::string>& headers)
{

    QNetworkRequest request(url);
    request.setAttribute(QNetworkRequest::RedirectPolicyAttribute, QNetworkRequest::ManualRedirectPolicy);
    request.setTransferTimeout(transfer_timeout_ms);
    for (const auto& [key, value] : headers)
    {
        request.setRawHeader(QByteArray::fromStdString(key), QByteArray::fromStdString(value));
    }
    return request;
}

bool isEtag(const std::string& name)
{
    return name.size() == 4
        && (name[0] == 'E' || name[0] == 'e')
        && (name[1] == 'T' || name[1] == 't')
        && (name[2] == 'A' || name[2] == 'a')
        && (name[3] == 'G' || name[3] == 'g');
}

HttpResponse responseFromReply(const QNetworkReply* reply, std::string body)
{
    HttpResponse response;
    response.status_code = reply->attribute(QNetworkRequest::HttpStatusCodeAttribute).toInt();
    response.body = std::move(body);
    for (const auto& header : reply->rawHeaderPairs())
    {
        response.headers.insert_or_assign(header.first.toStdString(), header.second.toStdString());
    }
    if (!response.headers.contains("ETag"))
    {
        std::optional<std::string> etag;
        for (const auto& [name, value] : response.headers)
        {
            if (isEtag(name))
            {
                etag = value;
                break;
            }
        }
        if (etag)
        {
            response.headers.emplace("ETag", *etag);
        }
    }
    return response;
}

std::string read_file(const std::string& path)
{
    std::ifstream input(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

TransferTrack track_from(const nlohmann::json& task_info, bool download)
{
    TransferTrack track;
    track.type = task_info.value("type", std::int8_t{-1});
    const bool type_matches = download
        ? track.type == transfer_type::FILE
        : track.type == transfer_type::FILE || track.type == transfer_type::MULTIPART_FILE;
    track.tracked = type_matches
        && task_info.contains("id") && task_info["id"].is_string()
        && task_info.contains("parent_id") && task_info["parent_id"].is_string();
    if (!track.tracked)
    {
        return track;
    }

    track.id = UUID::from_string(task_info["id"].get<std::string>());
    track.parent_id = UUID::from_string(task_info["parent_id"].get<std::string>());
    if (!download && track.type == transfer_type::MULTIPART_FILE
        && task_info.contains("file_size") && task_info["file_size"].is_string())
    {
        try
        {
            track.file_size = std::stoull(task_info["file_size"].get<std::string>());
        }
        catch (const std::exception&)
        {
            track.file_size = 0;
        }
    }
    return track;
}

bool prepare_parent_directory(const std::string& file_path, std::string& error)
{
    const std::filesystem::path path(file_path);
    if (!path.has_parent_path() || path.parent_path().empty())
    {
        return true;
    }

    std::error_code ec;
    std::filesystem::create_directories(path.parent_path(), ec);
    if (ec)
    {
        error = ec.message();
        return false;
    }
    return true;
}
}

auto QtNetworkProviderShared::onRequestFinished(const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure, QNetworkReply* reply)
{
    return [reply, on_response, on_failure]()
    {
        if (reply->attribute(QNetworkRequest::HttpStatusCodeAttribute).isValid())
        {
            if (on_response)
            {
                on_response(responseFromReply(reply, reply->readAll().toStdString()));
            }
        }
        else
        {
            on_failure(event_code::NETWORK_CONNECTION_FAILURE, reply->errorString().toStdString());
        }
        reply->deleteLater();
    };
}

void QtNetworkProviderShared::getShared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    QUrl qUrl = QUrl(QString::fromStdString(url));
    const QNetworkRequest request = makeRequest(qUrl, headers);
    QNetworkReply* reply = nullptr;
    reply = manager->get(request);
    reply->setParent(manager.get());

    QObject::connect(reply, &QNetworkReply::finished, manager.get(), onRequestFinished(on_response, on_failure, reply));
}

void QtNetworkProviderShared::postShared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    QUrl qUrl = QUrl(QString::fromStdString(url));
    const QNetworkRequest request = makeRequest(qUrl, headers);
    const QByteArray payload = QByteArray();
    QNetworkReply* reply = nullptr;
    reply = manager->post(request, payload);
    reply->setParent(manager.get());

    QObject::connect(reply, &QNetworkReply::finished, manager.get(), onRequestFinished(on_response, on_failure, reply));
}

void QtNetworkProviderShared::postShared(const std::string& url, const std::map<std::string, std::string>& headers,
    const nlohmann::json& body, const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    QUrl qUrl = QUrl(QString::fromStdString(url));
    const QNetworkRequest request = makeRequest(qUrl, headers);
    const QByteArray payload = QByteArray::fromStdString(body.dump());
    QNetworkReply* reply = nullptr;
    reply = manager->post(request, payload);
    reply->setParent(manager.get());

    QObject::connect(reply, &QNetworkReply::finished, manager.get(), onRequestFinished(on_response, on_failure, reply));
}

void QtNetworkProviderShared::putShared(const std::string& url, const std::map<std::string, std::string>& headers,
    const nlohmann::json& body, const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    QUrl qUrl = QUrl(QString::fromStdString(url));
    const QNetworkRequest request = makeRequest(qUrl, headers);
    const QByteArray payload = QByteArray::fromStdString(body.dump());
    QNetworkReply* reply = nullptr;
    reply = manager->put(request, payload);
    reply->setParent(manager.get());

    QObject::connect(reply, &QNetworkReply::finished, manager.get(), onRequestFinished(on_response, on_failure, reply));
}

void QtNetworkProviderShared::patchShared(const std::string& url, const std::map<std::string, std::string>& headers,
    const nlohmann::json& body, const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    QUrl qUrl = QUrl(QString::fromStdString(url));
    const QNetworkRequest request = makeRequest(qUrl, headers);
    const QByteArray payload = QByteArray::fromStdString(body.dump());
    QNetworkReply* reply = nullptr;
    reply = manager->sendCustomRequest(request, QByteArrayLiteral("PATCH"), payload);
    reply->setParent(manager.get());

    QObject::connect(reply, &QNetworkReply::finished, manager.get(), onRequestFinished(on_response, on_failure, reply));
}

void QtNetworkProviderShared::destroyShared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    QUrl qUrl = QUrl(QString::fromStdString(url));
    const QNetworkRequest request = makeRequest(qUrl, headers);
    QNetworkReply* reply = nullptr;
    reply = manager->deleteResource(request);
    reply->setParent(manager.get());

    QObject::connect(reply, &QNetworkReply::finished, manager.get(), onRequestFinished(on_response, on_failure, reply));
}

void QtNetworkProviderShared::putFileShared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::string& file_path, const nlohmann::json& task_info,
    const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    const TransferTrack track = track_from(task_info, false);
    QUrl qUrl = QUrl(QString::fromStdString(url));

    if (track.tracked)
    {
        emit uploadStarted(track.id, track.parent_id);
    }

    auto* file = new QFile(QString::fromStdString(file_path));
    if (!file->open(QIODevice::ReadOnly))
    {
        const std::string message = file->errorString().toStdString();
        delete file;
        if (on_failure)
        {
            on_failure(event_code::FILE_READ_FAILURE, "failed to read file: " + message);
        }
        return;
    }

    const auto part_size = static_cast<std::uint64_t>(file->size());
    QNetworkReply* reply = manager->put(makeRequest(qUrl, headers), file);
    file->setParent(reply);
    reply->setParent(manager.get());

    QObject::connect(reply, &QNetworkReply::uploadProgress, manager.get(), [this, track](qint64 sent, qint64 total)
    {
        if (!track.tracked)
        {
            return;
        }

        double fraction = 0;
        if (track.type == transfer_type::MULTIPART_FILE && track.file_size > 0)
        {
            const auto done = completedMultipartBytes.contains(track.id) ? completedMultipartBytes.at(track.id) : std::uint64_t{0};
            const auto written = sent > 0 ? static_cast<std::uint64_t>(sent) : std::uint64_t{0};
            fraction = static_cast<double>(written + done) / static_cast<double>(track.file_size);
        }
        else if (total > 0)
        {
            fraction = static_cast<double>(sent) / static_cast<double>(total);
        }
        else
        {
            return;
        }
        emit uploadProgress(track.id, track.parent_id, fraction);
    });

    QObject::connect(reply, &QNetworkReply::finished, manager.get(), [this, reply, track, part_size, on_response, on_failure]()
    {
        const QVariant status_attribute = reply->attribute(QNetworkRequest::HttpStatusCodeAttribute);
        if (!status_attribute.isValid())
        {
            if (on_failure)
            {
                on_failure(event_code::NETWORK_CONNECTION_FAILURE, reply->errorString().toStdString());
            }
            reply->deleteLater();
            return;
        }

        const int status_code = status_attribute.toInt();
        const bool success = status_code >= 200 && status_code < 300;
        bool whole_file = track.type != transfer_type::MULTIPART_FILE;
        if (track.type == transfer_type::MULTIPART_FILE && track.file_size > 0)
        {
            auto& done = completedMultipartBytes[track.id];
            done += part_size;
            whole_file = done >= track.file_size;
            if (whole_file)
            {
                completedMultipartBytes.erase(track.id);
            }
        }
        if (track.tracked && success && whole_file)
        {
            emit uploadFinished(track.id, track.parent_id);
        }
        if (on_response)
        {
            on_response(responseFromReply(reply, reply->readAll().toStdString()));
        }
        reply->deleteLater();
    });
}

void QtNetworkProviderShared::downloadFileShared(const std::string& url, const std::map<std::string, std::string>& headers,
    const std::string& file_path, const nlohmann::json& task_info,
    const std::function<void(const HttpResponse& response)>& on_response,
    const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure)
{
    const TransferTrack track = track_from(task_info, true);
    QUrl qUrl = QUrl(QString::fromStdString(url));

    std::string directory_error;
    if (!prepare_parent_directory(file_path, directory_error))
    {
        if (on_failure)
        {
            on_failure(event_code::FILE_WRITE_FAILURE, "failed to write file: " + directory_error);
        }
        return;
    }

    auto* body = new DownloadBody(QString::fromStdString(file_path));
    if (!body->file.open(QIODevice::WriteOnly | QIODevice::Truncate))
    {
        const std::string message = body->file.errorString().toStdString();
        delete body;
        if (on_failure)
        {
            on_failure(event_code::FILE_WRITE_FAILURE, "failed to write file: " + message);
        }
        return;
    }

    QNetworkReply* reply = manager->get(makeRequest(qUrl, headers));
    body->setParent(reply);
    reply->setParent(manager.get());

    QObject::connect(reply, &QNetworkReply::metaDataChanged, manager.get(), [this, track, body]()
    {
        if (!track.tracked || body->started)
        {
            return;
        }
        body->started = true;
        emit downloadStarted(track.id, track.parent_id);
    });

    QObject::connect(reply, &QNetworkReply::downloadProgress, manager.get(), [this, track](qint64 received, qint64 total)
    {
        if (!track.tracked || total <= 0)
        {
            return;
        }
        const double fraction = static_cast<double>(received) / static_cast<double>(total);
        emit downloadProgress(track.id, track.parent_id, fraction);
    });

    QObject::connect(reply, &QNetworkReply::readyRead, manager.get(), [reply, body, file_path, on_failure]()
    {
        if (body->failed)
        {
            return;
        }
        const QByteArray chunk = reply->readAll();
        if (chunk.isEmpty())
        {
            return;
        }
        if (body->file.write(chunk) == chunk.size())
        {
            return;
        }
        body->failed = true;
        body->file.close();
        std::error_code ec;
        std::filesystem::remove(file_path, ec);
        reply->abort();
        if (on_failure)
        {
            on_failure(event_code::FILE_WRITE_FAILURE, "failed to write file: " + file_path);
        }
    });

    QObject::connect(reply, &QNetworkReply::finished, manager.get(), [this, reply, body, track, file_path, on_response, on_failure]()
    {
        if (!body->failed)
        {
            const QByteArray chunk = reply->readAll();
            if (!chunk.isEmpty() && body->file.write(chunk) != chunk.size())
            {
                body->failed = true;
                body->file.close();
                std::error_code ec;
                std::filesystem::remove(file_path, ec);
                if (on_failure)
                {
                    on_failure(event_code::FILE_WRITE_FAILURE, "failed to write file: " + file_path);
                }
            }
        }
        if (body->failed)
        {
            reply->deleteLater();
            return;
        }

        body->file.close();
        const QVariant status_attribute = reply->attribute(QNetworkRequest::HttpStatusCodeAttribute);
        if (!status_attribute.isValid())
        {
            std::error_code ec;
            std::filesystem::remove(file_path, ec);
            if (on_failure)
            {
                on_failure(event_code::NETWORK_CONNECTION_FAILURE, reply->errorString().toStdString());
            }
            reply->deleteLater();
            return;
        }

        const int status_code = status_attribute.toInt();
        std::string response_body;
        if (status_code < 200 || status_code >= 300)
        {
            response_body = read_file(file_path);
        }
        else if (track.tracked)
        {
            emit downloadFinished(track.id, track.parent_id);
        }
        if (on_response)
        {
            on_response(responseFromReply(reply, std::move(response_body)));
        }
        reply->deleteLater();
    });
}
