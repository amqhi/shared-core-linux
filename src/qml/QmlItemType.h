#pragma once

#include <QtQml/qqmlregistration.h>
#include <QObject>
#include "item.h"

// 아이템의 타입 큐에멜에서 쓸려고 만든거
// QML 에서 써야 되니까 앞에 qml 안 붙임
class ItemType : public QObject
{
    Q_OBJECT
    QML_ELEMENT
    QML_UNCREATABLE("")

public:
    enum Type {
        FILE = item_type::FILE,
        FOLDER = item_type::FOLDER,
        NOTE = item_type::NOTE,
        SONG = item_type::SONG,
        ARTIST = item_type::ARTIST,
        ALBUM = item_type::ALBUM,
        ALIAS = item_type::ALIAS,
        PHOTO = item_type::PHOTO,
        UNKNOWN = item_type::UNKNOWN,
  };
    Q_ENUM(Type)

private:
    explicit ItemType(QObject* parent = nullptr)
    {

    }
};
