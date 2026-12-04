package com.alibaba.datax.plugin.writer.mongodbwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.ColumnCast;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson.JSONArray;
import com.mongodb.BasicDBObject;
import com.mongodb.DefaultDBEncoder;
import com.mongodb.client.MongoCollection;
import org.bson.BsonType;
import org.bson.RawBsonDocument;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.*;

public class MongoTemporalBindingTest {
    @Test
    public void textBoundToDateUsesJobFormatAndRejectsTheWholeInvalidRecord() {
        Configuration config = Configuration.newDefault();
        config.set("common.column.dateFormat", "dd/MM/yyyy");
        config.set("common.column.timeZone", "UTC");
        ColumnCast.bind(config);

        List<RawBsonDocument> inserted = new ArrayList<>();
        MongoCollection<BasicDBObject> collection = collectingInto(inserted);
        Record invalid = row("invalid");
        List<Record> dirty = new ArrayList<>();
        MongoDBWriter.Task task = new MongoDBWriter.Task();
        task.setTaskPluginCollector(new TaskPluginCollector() {
            @Override public void collectDirtyRecord(Record record, Throwable cause, String message) { dirty.add(record); }
            @Override public void collectMessage(String key, String value) {}
        });
        JSONArray fields = JSONArray.parseArray("[{\"name\":\"text\",\"type\":\"string\"},{\"name\":\"d\",\"type\":\"date\"}]");
        task.doBatchInsert(collection, Arrays.asList(row("03/12/2026"), invalid, row(null)), fields);
        task.doBatchInsert(collection, Collections.singletonList(invalid), fields);

        assertEquals(Arrays.asList(invalid, invalid), dirty);
        assertEquals(2, inserted.size());
        assertEquals("03/12/2026", inserted.get(0).getString("text").getValue());
        assertEquals(Instant.parse("2026-12-03T00:00:00Z").toEpochMilli(), inserted.get(0).getDateTime("d").getValue());
        assertEquals(BsonType.NULL, inserted.get(1).get("d").getBsonType());
    }

    @SuppressWarnings("unchecked")
    private static MongoCollection<BasicDBObject> collectingInto(List<RawBsonDocument> inserted) {
        return (MongoCollection<BasicDBObject>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(),
                new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
                    assertEquals("insertMany", method.getName());
                    List<BasicDBObject> batch = (List<BasicDBObject>) args[0];
                    assertFalse(batch.isEmpty());
                    for (BasicDBObject doc : batch) {
                        inserted.add(new RawBsonDocument(new DefaultDBEncoder().encode(doc)));
                    }
                    return null;
                });
    }

    private static Record row(String text) {
        Column column = new StringColumn(text);
        return new Record() {
            @Override public Column getColumn(int i) { return column; }
            @Override public int getColumnNumber() { return 2; }
            @Override public void addColumn(Column c) { throw new UnsupportedOperationException(); }
            @Override public void setColumn(int i, Column c) { throw new UnsupportedOperationException(); }
            @Override public int getByteSize() { return column.getByteSize() * 2; }
            @Override public int getMemorySize() { return getByteSize(); }
        };
    }
}
