
#include "qt_file_utils.h"

#include <QDir>
#include <QFileInfo>
#include <QStandardPaths>
#include <QUrl>
#include <QUuid>

QString QtFileUtils::copyFileToTemp(const QString& filePath)
{
    QFileInfo srcInfo(filePath);
    if (!srcInfo.exists() || !srcInfo.isFile()) {
        return {};
    }

    QDir tempDir(QStandardPaths::writableLocation(QStandardPaths::TempLocation));
    if (!tempDir.exists() && !tempDir.mkpath(QStringLiteral("."))) {
        return {};
    }

    const QString uniquePrefix = QUuid::createUuid().toString(QUuid::WithoutBraces);
    const QString destPath = tempDir.filePath(
        QStringLiteral("%1_%2").arg(uniquePrefix, srcInfo.fileName())
    );

    if (!QFile::copy(filePath, destPath)) {
        return {};
    }
    return destPath;
}
