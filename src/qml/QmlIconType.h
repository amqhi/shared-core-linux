#pragma once

#include <QtQml/qqmlregistration.h>
#include <QObject>
#include "item.h"

// 아이템의 아이콘 타입 큐에멜에서 쓸려고 만든거
// QML 에서 써야 되니까 앞에 qml 안 붙임
class IconType : public QObject
{
    Q_OBJECT
    QML_ELEMENT
    QML_UNCREATABLE("")

// icon_type::DEFINE_ICON_TYPE 매크로 목록에서 복붙하기 좋으라고 value, alias_value 쓰지도 않는데 넣어둠
#define ICON_TYPE_ENUM_ENTRIES(name, value, alias_value) name = icon_type::name, \
name##_ALIAS = icon_type::name##_ALIAS, \

public:
    enum Type {
          ICON_TYPE_ENUM_ENTRIES(FILE, 'f', 'F')
          ICON_TYPE_ENUM_ENTRIES(FOLDER, 'o', 'O')
          ICON_TYPE_ENUM_ENTRIES(STYLED_FOLDER, 's', 'S')
          ICON_TYPE_ENUM_ENTRIES(TEXT_FILE, 't', 'T')
          ICON_TYPE_ENUM_ENTRIES(IMAGE, 'i', 'I')
          ICON_TYPE_ENUM_ENTRIES(VIDEO, 'v', 'V')
          ICON_TYPE_ENUM_ENTRIES(AUDIO, 'a', 'A')
          ICON_TYPE_ENUM_ENTRIES(MARKDOWN, 'm', 'M')
          ICON_TYPE_ENUM_ENTRIES(PDF, 'p', 'P')
          ICON_TYPE_ENUM_ENTRIES(DOCUMENT, 'd', 'D')
          ICON_TYPE_ENUM_ENTRIES(ARTIST, 'r', 'R')
          ICON_TYPE_ENUM_ENTRIES(ALBUM, 'l', 'L')
          ICON_TYPE_ENUM_ENTRIES(ARCHIVE, 'h', 'H')
          ICON_TYPE_ENUM_ENTRIES(CODE, 'c', 'C')
          ICON_TYPE_ENUM_ENTRIES(WEB, 'w', 'W')
          ICON_TYPE_ENUM_ENTRIES(PLAYLIST, 'y', 'Y')
          ICON_TYPE_ENUM_ENTRIES(EXECUTABLE, 'e', 'E')
          ICON_TYPE_ENUM_ENTRIES(DATABASE, 'b', 'B')
          ICON_TYPE_ENUM_ENTRIES(BOOK, 'k', 'K')
          ICON_TYPE_ENUM_ENTRIES(SPREADSHEET, 'x', 'X')
          ICON_TYPE_ENUM_ENTRIES(PRESENTATION, 'n', 'N')
          ICON_TYPE_ENUM_ENTRIES(FONT, 'q', 'Q')
          ICON_TYPE_ENUM_ENTRIES(SUBTITLE, 'u', 'U')
    };
    Q_ENUM(Type)

private:
    explicit IconType(QObject* parent = nullptr)
    {

    }
};
