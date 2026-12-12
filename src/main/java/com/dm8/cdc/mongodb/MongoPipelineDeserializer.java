package com.dm8.cdc.mongodb;

import static org.apache.flink.cdc.connectors.mongodb.internal.MongoDBEnvelope.*;

import java.util.HashSet;
import java.util.Set;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.source.SourceRecord;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.util.Collector;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class MongoPipelineDeserializer implements DebeziumDeserializationSchema<Event> {
    private static final long serialVersionUID = 1L;
    static final Schema SCHEMA = Schema.newBuilder()
            .physicalColumn("_id", DataTypes.STRING().notNull())
            .physicalColumn("document_json", DataTypes.STRING())
            .primaryKey("_id")
            .build();
    private static final JsonWriterSettings JSON =
            JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();
    private static final Logger LOG = LoggerFactory.getLogger(MongoPipelineDeserializer.class);

    private transient Set<TableId> announced;
    private transient BinaryRecordDataGenerator rows;

    @Override
    public void deserialize(SourceRecord record, Collector<Event> out) {
        if (record.value() == null
                || HEARTBEAT_TOPIC_NAME.equals(record.topic())
                || WATERMARK_TOPIC_NAME.equals(record.topic())) {
            return;
        }
        var value = (Struct) record.value();
        var ns = value.getStruct(NAMESPACE_FIELD);
        if (ns == null || ns.getString(NAMESPACE_COLLECTION_FIELD) == null) {
            throw new IllegalStateException("MongoDB change has no collection namespace");
        }
        var table = TableId.tableId(ns.getString(NAMESPACE_DATABASE_FIELD), ns.getString(NAMESPACE_COLLECTION_FIELD));
        if (announced == null) {
            announced = new HashSet<>();
            rows = new BinaryRecordDataGenerator((RowType) SCHEMA.toRowDataType());
        }
        var operation = value.getString(OPERATION_TYPE_FIELD);
        if ("update".equals(operation) && isBlank(value.getString(FULL_DOCUMENT_FIELD))) {
            // UPDATE_LOOKUP found no document: it was deleted after this update, and that delete follows.
            LOG.info(
                    "Skipping MongoDB update of {} key {}: document no longer exists at lookup time",
                    table,
                    value.getString(DOCUMENT_KEY_FIELD));
            return;
        }
        DataChangeEvent event =
                switch (operation) {
                    case "insert" -> DataChangeEvent.insertEvent(
                            table, row(document(value, FULL_DOCUMENT_FIELD), false));
                    case "replace", "update" -> DataChangeEvent.replaceEvent(
                            table, row(document(value, FULL_DOCUMENT_FIELD), false));
                    case "delete" -> DataChangeEvent.deleteEvent(table, row(document(value, DOCUMENT_KEY_FIELD), true));
                    default -> throw new IllegalStateException(
                            "Unsupported MongoDB operation " + operation + " for " + table);
                };
        if (announced.add(table)) {
            out.collect(new CreateTableEvent(table, SCHEMA));
        }
        out.collect(event);
    }

    private static BsonDocument document(Struct value, String field) {
        String json = value.getString(field);
        if (isBlank(json)) {
            throw new IllegalStateException("MongoDB change is missing " + field);
        }
        return BsonDocument.parse(json);
    }

    private static boolean isBlank(String json) {
        return json == null || json.isBlank();
    }

    private RecordData row(BsonDocument doc, boolean keyOnly) {
        BsonValue id = doc.get("_id");
        if (id == null || (!id.isString() && !id.isObjectId())) {
            throw new IllegalArgumentException("MongoDB _id must be a string or ObjectId");
        }
        String key = id.isObjectId()
                ? "oid:" + id.asObjectId().getValue().toHexString()
                : "str:" + id.asString().getValue();
        return rows.generate(new Object[] {
            BinaryStringData.fromString(key), keyOnly ? null : BinaryStringData.fromString(doc.toJson(JSON))
        });
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return new EventTypeInfo();
    }
}
