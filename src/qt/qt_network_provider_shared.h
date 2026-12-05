#ifndef SHARED_CORE_LINUX_QT_NETWORK_PROVIDER_SHARED_H
#define SHARED_CORE_LINUX_QT_NETWORK_PROVIDER_SHARED_H

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <QNetworkAccessManager>
#include <QObject>
#include <QUuid>
#include <string>

#include "network_provider_base.h"
#include "uuid.h"

class QtNetworkProviderShared : public QObject {
    Q_OBJECT

public:
    explicit QtNetworkProviderShared(QObject* parent = nullptr);
    ~QtNetworkProviderShared() override;

    void getShared(const std::string& url, const std::map<std::string, std::string>& headers,
        const std::function<void(const amqhi::HttpResponse& response)>& on_response,
        const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);
    void postShared(const std::string& url, const std::map<std::string, std::string>& headers,
        const std::function<void(const amqhi::HttpResponse& response)>& on_response,
        const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);
    void postShared(const std::string& url, const std::map<std::string, std::string>& headers,
        const nlohmann::json& body,
        const std::function<void(const amqhi::HttpResponse& response)>& on_response,
        const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);
    void putShared(const std::string& url, const std::map<std::string, std::string>& headers,
        const nlohmann::json& body,
        const std::function<void(const amqhi::HttpResponse& response)>& on_response,
        const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);
    void patchShared(const std::string& url, const std::map<std::string, std::string>& headers,
        const nlohmann::json& body,
        const std::function<void(const amqhi::HttpResponse& response)>& on_response,
        const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);
    void destroyShared(const std::string& url, const std::map<std::string, std::string>& headers,
        const std::function<void(const amqhi::HttpResponse& response)>& on_response,
        const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);
    void putFileShared(const std::string& url, const std::map<std::string, std::string>& headers,
        const std::string& file_path, const nlohmann::json& task_info,
        const std::function<void(const amqhi::HttpResponse& response)>& on_response,
        const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);
    void downloadFileShared(const std::string& url, const std::map<std::string, std::string>& headers,
        const std::string& file_path, const nlohmann::json& task_info,
        const std::function<void(const amqhi::HttpResponse& response)>& on_response,
        const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure);

signals:
    void downloadStarted(amqhi::UUID itemId, amqhi::UUID parentId);
    void uploadStarted(amqhi::UUID itemId, amqhi::UUID parentId);
    void downloadProgress(amqhi::UUID itemId, amqhi::UUID parentId, double fraction);
    void uploadProgress(amqhi::UUID itemId, amqhi::UUID parentId, double fraction);
    void downloadFinished(amqhi::UUID itemId, amqhi::UUID parentId);
    void uploadFinished(amqhi::UUID itemId, amqhi::UUID parentId);

protected:
    static auto onRequestFinished(const std::function<void(const amqhi::HttpResponse& response)>& on_response,
                                  const std::function<void(std::int16_t error_code, const std::string& data)>& on_failure,
                                  QNetworkReply* reply);

    // Bytes already accepted for a multipart item. Touched only on the thread that owns manager.
    std::map<amqhi::UUID, std::uint64_t> completedMultipartBytes;
    // Core owns this provider. The manager is the QObject whose thread receives finished.
    std::unique_ptr<QNetworkAccessManager> manager = std::make_unique<QNetworkAccessManager>();

};

#endif // SHARED_CORE_LINUX_QT_NETWORK_PROVIDER_SHARED_H
