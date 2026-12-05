#pragma once

#include <QtQml/qqmlregistration.h>
#include <QObject>
#include "item.h"

// 아이템의 상태 큐에멜에서 쓸려고 만든거
// QML 에서 써야 되니까 앞에 qml 안 붙임
class ItemStatus : public QObject
{
    Q_OBJECT
    QML_ELEMENT
    QML_UNCREATABLE("")

public:
    enum Status {
        AVAILABLE_OFFLINE = item_status::AVAILABLE_OFFLINE,
        ONLINE_ONLY = item_status::ONLINE_ONLY,
        PENDING_UPLOAD = item_status::PENDING_UPLOAD,
        UPLOADING = item_status::UPLOADING,
    };
    Q_ENUM(Status)

private:
    explicit ItemStatus(QObject* parent = nullptr)
    {

    }
};
