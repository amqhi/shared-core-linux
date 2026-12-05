#pragma once

#include <qqmlintegration.h>
#include <qtmetamacros.h>
#include <QAbstractListModel>

// 맨위에 선택된 유저 띄우고 그 밑에 다른 유저들 띄워야 되니까 inactive 목록인거임
class QmlInactiveUserListModel : public QAbstractListModel
{
    Q_OBJECT
    QML_ELEMENT

public:
    enum Roles {
        LocalIdRole = Qt::UserRole + 1,
        NameRole,
        EmailRole,
        AvatarUrlRole
    };

    explicit QmlInactiveUserListModel(QObject* parent = nullptr);

    [[nodiscard]] int rowCount(const QModelIndex& parent = QModelIndex()) const override;
    [[nodiscard]] QVariant data(const QModelIndex& index, int role) const override;
    [[nodiscard]] QHash<int, QByteArray> roleNames() const override;
    Q_INVOKABLE void reload();
};
