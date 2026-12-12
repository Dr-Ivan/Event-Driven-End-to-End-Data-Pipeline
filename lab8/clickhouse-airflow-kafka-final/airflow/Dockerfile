# Укажите ту версию Airflow, которая у вас сейчас используется
FROM apache/airflow:2.11.2

# Переключаемся на пользователя root для установки системных зависимостей (если нужны)
USER root

# Возвращаемся к пользователю airflow для установки python-пакетов
USER airflow

# Устанавливаем плагин
RUN pip install --no-cache-dir apache-airflow-providers-clickhousedb
RUN pip install --no-cache-dir apache-airflow-providers-apache-kafka
