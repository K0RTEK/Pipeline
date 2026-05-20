
## Архитектура и технологии

- Data Lake: MinIO (S3-совместимое хранилище, формат Parquet)
- Data Warehouse: PostgreSQL (схемы `raw`, `marts`)
- Оркестрация: Apache Airflow (BashOperator для Spark-джобов)
- Трансформация: PySpark (Spark 3.5.8)
- Аналитика и ML: RandomForest, LinearRegression, z-score (через PySpark)
- Визуализация: Apache Superset
- Контейнеризация: Docker + Docker Compose

## Структура проекта

```
Pipeline/
├── infra/                     # конфигурации сервисов
│   ├── airflow/               # DAG, плагины, Dockerfile Airflow
│   ├── pgadmin/               # настройки pgAdmin
│   ├── postgres/              # init.sql для PostgreSQL
│   ├── Superset/              # Dockerfile, entrypoint, конфиг Superset
│   ├── trino/                 # конфигурация Trino (опционально)
│   └── docker-compose.yaml
├── spark/                     # Spark-приложения
│   ├── common/                # общие модули (spark_common.py)
│   └── jobs/                  # ETL и ML скрипты
│       ├── pg_to_s3_transfer.py     # перенос сырых данных в MinIO
│       ├── ml_training.py           # обучение модели прогноза дебита
│       ├── anomaly_failure.py       # анализ отказов насосов
│       └── deliveries_analysis.py   # анализ доставок
├── screenshots/               # скриншоты для отчёта
└── .venv/                     # виртуальное окружение
```

## Запуск

```bash
cd Pipeline/infra
docker-compose up -d
```

Запуск Spark-обработки (изнутри контейнера airflow-webserver):

```bash
docker exec -it airflow-webserver bash
cd /opt/airflow
python spark/jobs/pg_to_s3_transfer.py
python spark/jobs/ml_training.py
python spark/jobs/anomaly_failure.py
python spark/jobs/deliveries_analysis.py
```

## Доступ к сервисам

| Сервис        | Адрес                  | Учётные данные        |
|---------------|------------------------|-----------------------|
| Airflow       | http://localhost:8080  | admin / admin         |
| MinIO Console | http://localhost:9001  | minioadmin / minioadmin|
| Superset      | http://localhost:8088  | admin / admin         |
| pgAdmin       | http://localhost:5050  | admin@example.com / admin |

## Выполненные задания

### Задание 1. Аналитика добычи

Исходные таблицы: `production`, `well_telemetry`. Построены витрины `production_daily`, `well_telemetry_daily`. Созданы графики в Superset: линия общей добычи по дням, столбцы топ-скважин по среднему дебиту.

### Задание 2. Прогноз дебита (ML)

Целевая переменная: `daily_oil_ton` из `well_targets`. Признаки: давление, температура, энергопотребление, часы работы насосов. Модель: RandomForestRegressor. Сохранены метрики (RMSE, MAE) и таблица `predictions` (actual, predicted, error). Графики: Actual vs Predicted, ошибка по времени.

### Задание 3. Отказы насосов

Данные: `pump_sensors`, `pump_failures`. Методы: z-score для аномалий, агрегация перед отказом, RandomForestClassifier для вероятности отказа. Витрины: `anomalies`, `vibration_before_failure`, `pump_risk_scores`. Графики: аномалии по времени, рост вибрации перед отказом, риск по насосам.

### Задание 4. Анализ доставок

Данные: `deliveries`, `drivers`, `vehicles`. Факторы задержек: погода, расстояние, опыт водителя. Расчёт `cost_per_km`. Оптимизация маршрутов на основе `route_efficiency`. Графики: Delay vs Weather, Cost vs Distance (scatter), KPI по водителям.

## Скриншоты

Все графики и структуры данных зафиксированы в папке `screenshots/` по соответствующим заданиям.

## Примечания по реализации

- Модели машинного обучения (RandomForestRegressor, RandomForestClassifier) обучались непосредственно из Spark-скриптов, запускаемых внутри контейнера `airflow-webserver`. Jupyter-ноутбуки не использовались. Обучение и инференс выполняются в рамках единого пайплайна на PySpark.

- Изначально предполагалось, что витрины данных будут храниться в MinIO в формате Parquet, а доступ к ним для Superset будет осуществляться через Trino. Однако из-за длительной настройки Trino (ошибки с конфигурацией hive metastore, правами доступа и сетевыми подключениями) от этого подхода пришлось отказаться.

- В качестве итогового хранилища для графиков была использована реляционная база данных PostgreSQL (схема `marts`). Все агрегированные витрины и результаты моделей записываются в PostgreSQL, откуда Superset напрямую строит визуализации. Это решение не является идеальным с точки зрения архитектуры Data Lake, но оно стабильно работает, позволяет завершить проект в срок и демонстрирует все требуемые аналитические возможности.

- Trino в проекте остаётся настроенным, но не задействован в финальной сдаче. В будущем, при наличии времени, можно вернуться к его настройке и переключить Superset на чтение данных непосредственно из MinIO.
