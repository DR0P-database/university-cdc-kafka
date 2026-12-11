package edu.university.cdc;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.transforms.Transformation;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Converts a Kafka Connect Struct key (single or composite primary key from Debezium)
 * into a deterministic String key so Elasticsearch Sink can index and delete documents
 * across all 12 tables (including composite-PK tables) using key.ignore=false.
 */
public class StructKeyToString<R extends ConnectRecord<R>> implements Transformation<R> {

    @Override
    public R apply(final R record) {
        Object key = record.key();
        if (key == null || key instanceof String) {
            return record;
        }
        if (key instanceof Struct) {
            Struct struct = (Struct) key;
            List<Field> fields = struct.schema().fields();
            String stringKey = fields.size() == 1
                    ? String.valueOf(struct.get(fields.get(0)))
                    : fields.stream()
                            .map(f -> String.valueOf(struct.get(f)))
                            .collect(Collectors.joining("_"));
            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    Schema.OPTIONAL_STRING_SCHEMA,
                    stringKey,
                    record.valueSchema(),
                    record.value(),
                    record.timestamp(),
                    record.headers()
            );
        }
        return record.newRecord(
                record.topic(),
                record.kafkaPartition(),
                Schema.OPTIONAL_STRING_SCHEMA,
                String.valueOf(key),
                record.valueSchema(),
                record.value(),
                record.timestamp(),
                record.headers()
        );
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }

    @Override
    public void close() {
        // no-op
    }

    @Override
    public void configure(final Map<String, ?> configs) {
        // no-op
    }
}
