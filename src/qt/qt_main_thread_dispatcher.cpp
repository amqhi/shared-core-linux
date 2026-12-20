#include <QCoreApplication>
#include <QMetaObject>

#include "async_executor.h"

void post_to_main(std::function<void()> task)
{
    QMetaObject::invokeMethod(
           QCoreApplication::instance(),
           std::move(task),
           Qt::QueuedConnection
       );
}
