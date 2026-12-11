# University CDC Harness (PostgreSQL → Kafka → Elasticsearch / Redis / Neo4j / MongoDB)

CDC-надстройка (harness) из **5 контейнеров Apache Kafka (Confluent Platform)**, которая подключается напрямую к уже существующим 5 базам данных проекта `../university-reports-system` через общую Docker-сеть `university-reports-database-network` и автоматически доставляет все изменения (`INSERT`, `UPDATE`, `DELETE`) из PostgreSQL в Elasticsearch, Redis, Neo4j и MongoDB в реальном времени — не ломая отчёты ЛР1–ЛР3.

---

## Что внутри

- **Apache Kafka Stack (`docker-compose.yml`):** `zookeeper`, `broker`, `schema-registry`, `kafka-connect` (Java 17 + 5 плагинов), `kafka-ui` (`:8080`).
- **6 коннекторов Kafka Connect (`connectors/`):**
  1. `university-postgres-cdc` — Debezium PostgreSQL Source (`pgoutput` + `PUBLICATION pub FOR ALL TABLES`).
  2. `sink-elasticsearch` — официальный `confluentinc/kafka-connect-elasticsearch:16.0.1` (все 12 топиков) + SMT `StructKeyToString`.
  3. `sink-redis` — официальный `redis-redis-kafka-connect-1.2.0.zip` (`university.public.students` → `HASH cdc:student:id:*` + `DEL` по tombstone).
  4. `sink-neo4j` — официальный `neo4j/kafka-connect-neo4j:6.1.0` (8 графовых таблиц, Cypher `MERGE` / перенос `HAS_STUDENT` / `DETACH DELETE`).
  5. `sink-mongodb-postgres-handler` — официальный `mongodb/kafka-connect-mongodb:1.16.0` (`PostgresHandler` → `university_cdc.students_cdc`).
  6. `sink-mongodb-hierarchy` — кастомный Java-обработчик `UniversityHierarchyCdcHandler` (`lectures` + `lecture_materials` + `schedule` → один иерархический документ в `university_cdc.lectures_hierarchy`).

---

## Пошаговый запуск с нуля

### Шаг 1. Поднять исходные БД (если ещё не запущены)

В папке исходного проекта `university-reports-system` должны работать все 5 БД (`postgres` уже настроен с `wal_level=logical`), миграции и тестовые данные:

```bash
cd /home/rtx/Work/university-reports-system
docker compose up -d postgres elasticsearch redis neo4j mongodb db-migrate mongodb-academic-init

# Если база ещё пустая — наполнить её генератором из исходного проекта:
docker compose --profile tools run --rm seed-data
```

*(Если хочешь одновременно показывать и отчёты ЛР1–ЛР3 — запускай полный `docker compose up -d`, конфликтов нет.)*

### Шаг 2. Настроить публикацию и `REPLICA IDENTITY FULL` в PostgreSQL

Выполняется один раз (скрипт идемпотентный, безопасно запускать повторно):

```bash
cd /home/rtx/Work/university-cdc-kafka
cp -n .env.example .env

docker exec -i university-reports-system-postgres-1 \
  psql -U postgres -d university_db < postgres/cdc-setup.sql

# Проверить wal_level=logical, 12 таблиц и CREATE PUBLICATION pub FOR ALL TABLES:
./scripts/check-postgres-cdc.sh
```

### Шаг 3. Собрать `kafka-connect` и поднять 5 контейнеров Kafka

```bash
cd /home/rtx/Work/university-cdc-kafka
docker compose up -d --build
```

Что происходит при сборке:
- Maven автоматически компилирует `UniversityHierarchyCdcHandler.java` и `StructKeyToString.java` в JAR;
- в образ `cp-kafka-connect:7.8.0` ставятся все 5 плагинов (Debezium, Confluent ES, Redis 1.2.0, Neo4j, MongoDB 1.16.0).

Дождись статуса `(healthy)` у `cdc-kafka-connect` (первый старт ~1 минута):

```bash
docker compose ps
```

### Шаг 4. Зарегистрировать все 6 коннекторов

```bash
./scripts/register-connector.sh
```

Скрипт последовательно зарегистрирует Debezium Source (выполнит Initial Snapshot всех 12 таблиц в Kafka и зарегистрирует 24 Avro-схемы в Schema Registry) и все 5 Sink-коннекторов, после чего выведет их статусы — у всех должно быть **`RUNNING`**.

### Шаг 5. Проверить Create / Update / Delete во всех 4 целевых БД

```bash
./scripts/verify-sinks-cud.sh
```

Скрипт вставит тестовых студента, лекцию, материал и занятие в PostgreSQL, затем обновит их (включая перевод студента в другую группу) и удалит — проверяя каждый шаг в Elasticsearch, Redis, Neo4j и MongoDB (`students_cdc` и `lectures_hierarchy`). В конце выведет:
`ALL 4 SINKS CREATE / UPDATE / DELETE VERIFIED!`

---

## Где смотреть результат в браузере

| Интерфейс | URL | Что смотреть |
|---|---|---|
| **Kafka UI** | http://localhost:8080 | 12 топиков `university.public.*`, декодированные Avro-сообщения, 24 схемы в **Schema Registry**, все 6 коннекторов в **Kafka Connect** |
| **Kibana** *(из исходного проекта)* | http://localhost:5601 | 12 индексов `university.public.*` (рядом с `lectures_ru_v1`) |
| **Redis Commander** *(из исходного проекта)* | http://localhost:8081 | Ключи `cdc:student:id:*` (HASH) |
| **Neo4j Browser** *(из исходного проекта)* | http://localhost:7474 | Живой граф 8 сущностей (`MATCH (g:StudentGroup)-[r]->(n) RETURN g,r,n LIMIT 50`) |
| **Mongo Express** *(из исходного проекта)* | http://localhost:8082 | БД `university_cdc` → коллекции `students_cdc` и `lectures_hierarchy` |

---

## Остановка и чистый сброс

```bash
# Остановить только CDC-кластер (исходные БД и ЛР1–ЛР3 остаются работать)
cd /home/rtx/Work/university-cdc-kafka
docker compose down

# Полностью сбросить состояние Kafka / Connect (при следующем запуске повтори шаг 4)
docker compose down -v
```

---

## Документация и схемы

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — подробное объяснение архитектуры простым языком + расшифровка всех блоков и стрелок со схем C4 и DFD
- [docs/C4.drawio](docs/C4.drawio) — диаграмма C4 в draw.io (3 вкладки: `C1 - Контекст`, `C2 - Контейнеры CDC`, `C3 - Компоненты Kafka Connect`)
- [docs/DFD.puml](docs/DFD.puml) — PlantUML DFD уровня 0, 1 и 2 (`UniversityHierarchyCdcHandler`)
- [docs/C4.dsl](docs/C4.dsl) — Structurizr C4 DSL
- [docs/UML.puml](docs/UML.puml) — Class-диаграмма `UniversityHierarchyCdcHandler` и Sequence-диаграмма C/U/D
