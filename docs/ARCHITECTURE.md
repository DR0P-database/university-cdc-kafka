# Архитектура University CDC Harness

Этот документ простым и понятным языком объясняет, как устроен потоковый конвейер **Change Data Capture (CDC)** поверх баз данных проекта `university-reports-system`, зачем нужен каждый контейнер и как читать все подписи на диаграммах [`docs/C4.drawio`](C4.drawio) и [`docs/DFD.puml`](DFD.puml).

---

## 1. Зачем нужна эта архитектура (и как она связана с ЛР1–ЛР3)

В исходном проекте `university-reports-system` есть 5 баз данных:
- **PostgreSQL (`university_db`)** — единый источник истины (12 реляционных таблиц);
- **Elasticsearch, Redis, Neo4j, MongoDB** — специализированные хранилища для поиска, кэша, графа и документов.

Раньше синхронизация между ними работала **вручную батчем** (`tools/data-seeder sync-projections` полностью пересобирал проекции заново). В реальной системе при появлении нового студента, переводе в другую группу или удалении лекции так делать нельзя, а писать из приложения сразу в 5 баз опасно (если одна база моргнула, данные навсегда разъедутся).

**University CDC Harness** решает эту задачу как отдельная неинвазивная надстройка:
1. Приложения и SQL-клиенты пишут **только в PostgreSQL**.
2. Все изменения (`INSERT`, `UPDATE`, `DELETE`) автоматически перехватываются из журнала транзакций PostgreSQL (**WAL**) и попадают в **Apache Kafka**.
3. Из Kafka изменения параллельно и независимо доставляются во все 4 целевых хранилища через **Kafka Connect**.
4. **Предыдущая архитектура ЛР1–ЛР3 не сломана:** мы не дублируем 5 баз данных, а подключаем один контейнер `kafka-connect` к существующей сети `university-reports-database-network` и разводим данные по отдельным индексам/ключам/БД:

| Хранилище | Что используют ЛР1–ЛР3 | Куда пишет CDC | Почему нет конфликтов |
|---|---|---|---|
| **PostgreSQL** | 12 таблиц `university_db` | Включён `wal_level=logical`, `REPLICA IDENTITY FULL` и `PUBLICATION pub` | Обычные SQL-запросы работают точно так же |
| **Elasticsearch** | Индекс `lectures_ru_v1` | 12 индексов `university.public.*` | Разные имена индексов |
| **Redis** | Строки (`STRING`) `student:id:*` и `student:card:*` | Хэши (`HASH`) `cdc:student:id:*` | Разные префиксы ключей (нет ошибки `WRONGTYPE`) |
| **Neo4j** | Граф 8 сущностей (`University`..`Schedule`) | Те же самые узлы и связи (`MERGE`) | Живой граф ЛР2/ЛР3 обновляется в реальном времени |
| **MongoDB** | БД `academic_content` | Отдельная БД `university_cdc` (`students_cdc`, `lectures_hierarchy`) | Разные базы внутри одного сервера MongoDB |

---

## 2. Как работает каждый компонент (простыми словами)

### PostgreSQL 16 (`wal_level = logical` + `pub` + `slot`)
- **WAL (Write-Ahead Log)** — внутренний журнал транзакций PostgreSQL. По умолчанию (`wal_level = replica`) в нём лежат низкоуровневые байты дисковых страниц, понятные только другому Postgres. При **`wal_level = logical`** Postgres дописывает в WAL логический смысл каждой операции (таблица, операция, значения колонок).
- **`REPLICA IDENTITY FULL`** — заставляет Postgres при `UPDATE` и `DELETE` записывать в WAL не только первичный ключ, но и **полную старую строку (`before`)**. Это нужно Neo4j (чтобы при переводе студента знать старый `group_id` и удалить старую связь `HAS_STUDENT`) и MongoDB (`$unset` вложенного материала по `before.lecture_id`).
- **`CREATE PUBLICATION pub FOR ALL TABLES;`** — «витрина» логической репликации, сообщающая встроенному плагину **`pgoutput`**, что нужно транслировать изменения по всем таблицам базы.
- **`ALTER PUBLICATION pub SET (publish_via_partition_root = true);`** — таблица `attendance` разбита на недельные физические партиции (`attendance_w_20260907`, `attendance_w_20260914`, ...). Эта настройка прячет физические партиции и направляет все изменения в один общий топик `university.public.attendance` вместо 52 новых топиков в год.
- **Replication Slot (`debezium_university_slot`)** — «закладка» в WAL: Postgres не удаляет старые сегменты WAL, пока Debezium не подтвердит, что дочитал их до позиции `LSN`. Предохранитель `max_slot_wal_keep_size = 1024MB` защищает диск от переполнения, если Kafka Connect долго выключен.

### Apache Kafka + Zookeeper + Schema Registry + Kafka UI
- **Zookeeper** — координатор кластера Kafka: отслеживает живых брокеров, выбирает контроллер и лидеров партиций, хранит метаданные топиков. Сами сообщения данных через него не проходят.
- **Apache Kafka Broker** — распределённый журнал событий. Хранит 12 топиков по правилу **1 таблица = 1 топик** (`university.public.students`, `university.public.lectures`, ...), а также служебные топики Kafka Connect (`docker-connect-configs`, `docker-connect-offsets`, `docker-connect-status`) и Schema Registry (`_schemas`).
- **Schema Registry (Avro)** — словарь схем. Напрямую с PostgreSQL он не связан: Debezium сам читает структуру таблиц и регистрирует 24 Avro-схемы (`-key` и `-value` для каждой из 12 таблиц). В сообщениях Kafka летит не JSON с повторением имён полей, а компактный бинарник `[schema_id + данные]`. При `ALTER TABLE` регистрируется новая версия схемы (`v2`), не ломая чтение старых записей.
- **Kafka UI (`http://localhost:8080`)** — веб-админка (лёгкая замена Confluent Control Center). Единственный сервис Kafka-кластера, чей порт открыт наружу; остальные (`2181`, `29092`, `8081`, `8083`) работают только внутри Docker-сети `university-cdc-network`.

### Единый Kafka Connect Worker (`cp-kafka-connect:7.8.0`, Java 17)
Вместо 5 тяжёлых контейнеров работает **один** JVM-воркер `kafka-connect`, внутри которого в изолированных `PluginClassLoader` параллельно крутятся 6 коннекторов (1 Source + 5 Sinks):

1. **`university-postgres-cdc` (Debezium PostgreSQL Source 2.5.4):**
   - **Фаза 1 — Initial Snapshot (`snapshot.mode = initial`):** вычитывает существующие строки всех 12 таблиц батчами и кладёт **каждую строку отдельным маленьким сообщением** (`op = "r"`). Поэтому даже большая база спокойно проходит через Kafka.
   - **Фаза 2 — WAL Streaming:** непрерывно шлёт каждое `INSERT` (`op = "c"`), `UPDATE` (`op = "u"`) и `DELETE` (`op = "d"` + `null`-tombstone).
   - Исключает технические таблицы (`attendance_w_.*`, `alembic_version`), чтобы в Kafka было ровно 12 доменных топиков.
   - *Связь с SCD:* сам Debezium не хранит SCD-таблицы, но его поток `{before, after, op, source.ts_ms}` — готовая основа для построения **SCD Type 2** (полная история версий строк), Type 1 или Type 4 на стороне приёмника.

2. **`sink-elasticsearch` (официальный `confluentinc/kafka-connect-elasticsearch:16.0.1`):**
   - Подписан на **все 12 топиков** (`topics.regex = university\.public\..*`).
   - SMT `ExtractNewRecordState` разворачивает конверт Debezium в плоский документ (оставляя `tombstone` для удалений: `drop.tombstones = false`).
   - Наш компактный SMT **`StructKeyToString`** превращает Avro-ключ `Struct` (как одиночный `id`, так и составные PK в `department_specialties` и `attendance`) в строку `_id`, чтобы `key.ignore = false` и `behavior.on.null.values = delete` одинаково надёжно делали `Create`, `Update` и `Delete` по всем 12 индексам.

3. **`sink-redis` (официальный `redis-redis-kafka-connect-1.2.0.zip`):**
   - Подписан **только на `university.public.students`** (таблица, кэшируемая в Redis).
   - Пишет поля студента в `HASH` по ключу `cdc:student:id:<uuid>` (`ExtractNewRecordState` + `ExtractField$Key(id)`).
   - При удалении строки в Postgres `null`-tombstone нативно выполняет `DEL cdc:student:id:<uuid>`.

4. **`sink-neo4j` (официальный `neo4j/kafka-connect-neo4j:6.1.0`):**
   - Подписан **только на 8 графовых таблиц** (`universities`, `institutes`, `departments`, `specialties`, `department_specialties`, `student_groups`, `students`, `schedule`).
   - Использует Cypher-стратегию `neo4j.cypher.topic.<topic>` с конструкцией `OPTIONAL MATCH` + `FOREACH`:
     - при `op <> 'd'` создаёт/обновляет узлы и рёбра (`HAS_INSTITUTE`, `HAS_DEPARTMENT`, `OFFERS_SPECIALTY`, `HAS_GROUP`, `STUDIES_SPECIALTY`, `HAS_STUDENT`, `HAS_SCHEDULE`);
     - при `UPDATE` студента со сменой `group_id` автоматически удаляет старую связь `HAS_STUDENT` и привязывает студента к новой группе;
     - при `op = 'd'` удаляет узел (`DETACH DELETE`) или ребро (`DELETE r_del`).

5. **`sink-mongodb-postgres-handler` (официальный `mongodb/kafka-connect-mongodb:1.16.0`):**
   - Классическая схема **1 таблица → 1 плоский документ**: `university.public.students` → `university_cdc.students_cdc` через встроенный `com.mongodb.kafka.connect.sink.cdc.debezium.rdbms.postgres.PostgresHandler` (`Create`, `Update`, `Delete`).

6. **`sink-mongodb-hierarchy` (кастомный Java `UniversityHierarchyCdcHandler`):**
   - Реализует `com.mongodb.kafka.connect.sink.cdc.CdcHandler` ([`UniversityHierarchyCdcHandler.java`](../mongodb-cdc-handler/src/main/java/edu/university/cdc/UniversityHierarchyCdcHandler.java)) и склеивает **3 таблицы PostgreSQL** (`lectures`, `lecture_materials`, `schedule`) в **один иерархический документ** на лекцию в `university_cdc.lectures_hierarchy`:
     - `lectures`: `r/c/u` → `$set` полей корня (`_id = lecture.id`, `upsert = true`); `d` → `DeleteOneModel`.
     - `lecture_materials`: `r/c/u` → `$set: { "materials.<id>": { ... } }` в документе `_id = lecture_id`; `d` → `$unset: { "materials.<id>": "" }` (удаляет только один материал, не трогая саму лекцию!).
     - `schedule`: `r/c/u` → `$set: { "schedules.<id>": { ... } }` в документе `_id = lecture_id`; `d` → `$unset: { "schedules.<id>": "" }`.
