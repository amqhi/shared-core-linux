
#include "qml_inactive_user_list_model.h"

#include "core_base.h"
#include "qml_core.h"

namespace
{
    CoreBase& core()
    {
        return QmlCore::instance()->getInstance();
    }

}

QmlInactiveUserListModel::QmlInactiveUserListModel(QObject* parent) : QAbstractListModel(parent)
{
}

int QmlInactiveUserListModel::rowCount(const QModelIndex& parent) const
{
    return static_cast<int>(core().unselected_users().size());
}

QVariant QmlInactiveUserListModel::data(const QModelIndex& index, int role) const
{
    if (!checkIndex(index, CheckIndexOption::IndexIsValid | CheckIndexOption::ParentIsInvalid))
        return {};
    const auto row = static_cast<std::size_t>(index.row());
    if (row >= core().unselected_users().size())
        return {};

    switch (role)
    {
        case LocalIdRole:
        return static_cast<int>(core().unselected_users()[row].local_id);
    case NameRole:
        return QString::fromStdString(core().unselected_users()[row].name.empty() ? "?" : core().unselected_users()[row].name);
    case EmailRole:
        return QString::fromStdString(core().unselected_users()[row].email);
    case AvatarUrlRole:
        return QString::fromStdString(core().unselected_users()[row].cached_picture_path);
    default:
        return {};
    }
}

QHash<int, QByteArray> QmlInactiveUserListModel::roleNames() const
{
    return {
            {LocalIdRole, "localId"},
            {NameRole, "name"},
            {EmailRole, "email"},
            {AvatarUrlRole, "avatarUrl"},
        };
}

void QmlInactiveUserListModel::reload()
{
    beginResetModel();
    endResetModel();
}
