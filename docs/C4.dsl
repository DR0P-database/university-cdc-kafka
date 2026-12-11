# https://playground.structurizr.com/
workspace "University CDC Harness" "C4-модель Polyglot CDC Harness поверх существующих 5 БД university-reports-system" {
    model {
        client = person "SQL-клиент / data-seeder" "Выполняет INSERT / UPDATE / DELETE в PostgreSQL (university_db)."
        operator = person "Инженер / Оператор" "Управляет коннекторами и проверяет CDC-потоки в Kafka UI и админках БД."

        cdcHarness = softwareSystem "University CDC Harness" "Confluent Kafka CP + Debezium + 4 Sink-коннектора (ES, Redis, Neo4j, MongoDB), подключённый к БД university-reports-system." {
            postgres = container "PostgreSQL 16 (university_db)" "Исходная БД: 12 таблиц, wal_level=logical, REPLICA IDENTITY FULL, PUBLICATION pub FOR ALL TABLES." "PostgreSQL 16" "Database"
            zookeeper = container "Zookeeper" "Координатор кластера Kafka." "Confluent CP 7.6.1" "Infra"
            broker = container "Apache Kafka Broker" "12 топиков university.public.* и служебные топики Connect/_schemas." "Confluent CP 7.6.1" "Queue"
            schemaRegistry = container "Schema Registry" "24 Avro-схемы (-key/-value) с контролем совместимости." "Confluent CP 7.6.1" "Database"
            kafkaUi = container "Kafka UI (:8080)" "Веб-интерфейс для топиков, декодированного Avro, Schema Registry и Kafka Connect." "Kafbat v1.1.0" "UI"

            kafkaConnect = container "Kafka Connect" "Исполняет Debezium Source и 5 Sink-коннекторов; подключён к cdc-network и university-reports-database-network." "Confluent CP 7.6.1" {
                debezium = component "university-postgres-cdc" "Debezium 2.5.4 (pgoutput, slot debezium_university_slot, snapshot.mode=initial)." "Debezium Source"
                sinkEs = component "sink-elasticsearch" "Confluent Elasticsearch Sink: все 12 топиков, ExtractNewRecordState + delete по tombstone." "Elasticsearch Sink"
                sinkRedis = component "sink-redis" "Redis Kafka Connect 1.2.0: students -> HASH cdc:student:id:<id> + DEL по tombstone." "Redis Sink"
                sinkNeo4j = component "sink-neo4j" "Neo4j 5 Sink (Cypher): 8 графовых таблиц, MERGE/перепривязка/DETACH DELETE." "Neo4j Sink"
                sinkMongoPg = component "sink-mongodb-postgres-handler" "MongoDB Sink (PostgresHandler): students -> university_cdc.students_cdc." "MongoDB Sink"
                sinkMongoHier = component "sink-mongodb-hierarchy" "MongoDB Sink (UniversityHierarchyCdcHandler): lectures + lecture_materials + schedule -> lectures_hierarchy." "Custom Java CdcHandler"
            }

            elasticsearch = container "Elasticsearch 8.16" "12 CDC-индексов university.public.* (изолированно от lectures_ru_v1 ЛР1)." "Elasticsearch 8.16" "Database"
            redis = container "Redis 7" "HASH cdc:student:id:* (изолированно от STRING student:id:* ЛР1/ЛР3)." "Redis 7" "Database"
            neo4j = container "Neo4j 5" "Живой граф 8 сущностей (University..Schedule) и связей." "Neo4j 5" "Database"
            mongodb = container "MongoDB 7 (university_cdc)" "students_cdc + иерархические документы lectures_hierarchy (изолированно от academic_content ЛР1)." "MongoDB 7" "Database"
        }

        client -> postgres "INSERT / UPDATE / DELETE" "SQL"
        operator -> kafkaUi "Мониторинг топиков, схем и коннекторов" "HTTP :8080"

        postgres -> debezium "Initial Snapshot + WAL (pgoutput / pub)" "Logical Replication"
        debezium -> broker "Публикация в 12 топиков" "Kafka Avro"
        debezium -> schemaRegistry "Регистрация Avro-схем" "HTTP :8081"
        broker -> zookeeper "Координация" "TCP :2181"
        kafkaUi -> broker "Чтение топиков"
        kafkaUi -> schemaRegistry "Декодирование Avro"
        kafkaUi -> kafkaConnect "Статус коннекторов" "HTTP :8083"

        broker -> sinkEs "12 топиков"
        broker -> sinkRedis "students"
        broker -> sinkNeo4j "8 графовых топиков"
        broker -> sinkMongoPg "students"
        broker -> sinkMongoHier "lectures, lecture_materials, schedule"

        sinkEs -> elasticsearch "Bulk Upsert / Delete" "HTTP :9200"
        sinkRedis -> redis "HSET / DEL cdc:student:id:*" "RESP :6379"
        sinkNeo4j -> neo4j "Cypher MERGE / DETACH DELETE" "Bolt :7687"
        sinkMongoPg -> mongodb "PostgresHandler C/U/D" "MongoDB Wire :27017"
        sinkMongoHier -> mongodb "$set / $unset / DeleteOneModel" "MongoDB Wire :27017"
    }

    views {
        systemContext cdcHarness "C4_CDC_Context" {
            include *
            autoLayout lr
        }
        container cdcHarness "C4_CDC_Containers" {
            include *
            autoLayout lr
        }
        component kafkaConnect "C4_CDC_KafkaConnect" {
            include *
            autoLayout lr
        }
    }
}
