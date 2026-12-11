package edu.university.cdc;

import com.mongodb.client.model.DeleteOneModel;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.kafka.connect.sink.MongoSinkTopicConfig;
import com.mongodb.kafka.connect.sink.cdc.CdcHandler;
import com.mongodb.kafka.connect.sink.converter.SinkDocument;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;

/**
 * Custom MongoDB Kafka Sink CdcHandler that aggregates Debezium PostgreSQL CDC events
 * from three tables (lectures, lecture_materials, schedule) into one hierarchical
 * MongoDB document per lecture (_id = lecture_id) with embedded maps:
 *   - materials.<material_id>
 *   - schedules.<schedule_id>
 */
public class UniversityHierarchyCdcHandler extends CdcHandler {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(UniversityHierarchyCdcHandler.class);

    private static final List<String> LECTURE_FIELDS = List.of(
            "course_id",
            "title",
            "annotation",
            "tags",
            "lecture_type",
            "order_number",
            "duration_minutes",
            "requirements",
            "created_at",
            "updated_at"
    );

    private static final List<String> MATERIAL_FIELDS = List.of(
            "id",
            "content_type",
            "title",
            "file_url",
            "content_ref",
            "created_at",
            "updated_at"
    );

    private static final List<String> SCHEDULE_FIELDS = List.of(
            "id",
            "group_id",
            "scheduled_date",
            "week_start_date",
            "start_time",
            "end_time",
            "classroom",
            "teacher_name",
            "status",
            "created_at",
            "updated_at"
    );

    public UniversityHierarchyCdcHandler(final MongoSinkTopicConfig config) {
        super(config);
    }

    @Override
    public Optional<WriteModel<BsonDocument>> handle(final SinkDocument doc) {
        Optional<BsonDocument> valueOpt = doc.getValueDoc();
        if (valueOpt.isEmpty()) {
            // Tombstone record emitted after a Debezium delete event; delete already handled on op='d'.
            return Optional.empty();
        }

        BsonDocument value = valueOpt.get();
        if (!value.containsKey("op") || !value.get("op").isString()) {
            return Optional.empty();
        }
        String op = value.getString("op").getValue();

        String table = extractSourceTable(value);
        if (table == null) {
            LOGGER.warn("Skipping CDC event without source.table: {}", value.toJson());
            return Optional.empty();
        }

        switch (table) {
            case "lectures":
                return handleLecture(op, value);
            case "lecture_materials":
                return handleNestedChild(op, value, "materials", MATERIAL_FIELDS);
            case "schedule":
                return handleNestedChild(op, value, "schedules", SCHEDULE_FIELDS);
            default:
                LOGGER.debug("Ignoring table {} in UniversityHierarchyCdcHandler", table);
                return Optional.empty();
        }
    }

    private Optional<WriteModel<BsonDocument>> handleLecture(
            final String op, final BsonDocument event) {
        if ("d".equals(op)) {
            BsonDocument before = getNestedDoc(event, "before");
            if (before == null || !before.containsKey("id")) {
                return Optional.empty();
            }
            return Optional.of(new DeleteOneModel<>(new BsonDocument("_id", before.get("id"))));
        }

        if ("r".equals(op) || "c".equals(op) || "u".equals(op)) {
            BsonDocument after = getNestedDoc(event, "after");
            if (after == null || !after.containsKey("id")) {
                return Optional.empty();
            }
            BsonDocument setDoc = copyFields(after, LECTURE_FIELDS);
            BsonDocument setOnInsert = new BsonDocument()
                    .append("materials", new BsonDocument())
                    .append("schedules", new BsonDocument());

            BsonDocument update = new BsonDocument()
                    .append("$set", setDoc)
                    .append("$setOnInsert", setOnInsert);

            return Optional.of(
                    new UpdateOneModel<>(
                            new BsonDocument("_id", after.get("id")),
                            update,
                            new UpdateOptions().upsert(true)
                    )
            );
        }
        return Optional.empty();
    }

    private Optional<WriteModel<BsonDocument>> handleNestedChild(
            final String op,
            final BsonDocument event,
            final String nestedMapName,
            final List<String> fields) {
        if ("d".equals(op)) {
            BsonDocument before = getNestedDoc(event, "before");
            if (before == null || !before.containsKey("lecture_id") || !before.containsKey("id")) {
                return Optional.empty();
            }
            String childKey = nestedMapName + "." + asKeyString(before.get("id"));
            BsonDocument update = new BsonDocument(
                    "$unset", new BsonDocument(childKey, new BsonString(""))
            );
            return Optional.of(
                    new UpdateOneModel<>(new BsonDocument("_id", before.get("lecture_id")), update)
            );
        }

        if ("r".equals(op) || "c".equals(op) || "u".equals(op)) {
            BsonDocument after = getNestedDoc(event, "after");
            if (after == null || !after.containsKey("lecture_id") || !after.containsKey("id")) {
                return Optional.empty();
            }
            String childKey = nestedMapName + "." + asKeyString(after.get("id"));
            BsonDocument childDoc = copyFields(after, fields);
            BsonDocument update = new BsonDocument(
                    "$set", new BsonDocument(childKey, childDoc)
            );
            return Optional.of(
                    new UpdateOneModel<>(
                            new BsonDocument("_id", after.get("lecture_id")),
                            update,
                            new UpdateOptions().upsert(true)
                    )
            );
        }
        return Optional.empty();
    }

    private static String extractSourceTable(final BsonDocument event) {
        BsonDocument source = getNestedDoc(event, "source");
        if (source == null || !source.containsKey("table") || !source.get("table").isString()) {
            return null;
        }
        return source.getString("table").getValue();
    }

    private static BsonDocument getNestedDoc(final BsonDocument parent, final String field) {
        if (!parent.containsKey(field)) {
            return null;
        }
        BsonValue val = parent.get(field);
        return (val != null && val.isDocument()) ? val.asDocument() : null;
    }

    private static BsonDocument copyFields(final BsonDocument source, final List<String> fields) {
        BsonDocument target = new BsonDocument();
        for (String field : fields) {
            if (source.containsKey(field)) {
                target.append(field, source.get(field));
            }
        }
        return target;
    }

    private static String asKeyString(final BsonValue value) {
        return value.isString() ? value.asString().getValue() : value.toString();
    }
}
