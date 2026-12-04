package com.alibaba.datax.plugin.writer.mongodbwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.fastjson.JSONArray;
import com.mongodb.BasicDBObject;
import com.mongodb.DefaultDBEncoder;
import com.mongodb.client.MongoCollection;
import org.bson.BsonType;
import org.bson.RawBsonDocument;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.*;

public class MongoTemporalBindingTest {
    @Test
    public void untypedStringsKeepDistinctValuesEvenForDateTargets() {
        List<RawBsonDocument> inserted = new ArrayList<>();
        JSONArray fields = JSONArray.parseArray("[{\"name\":\"d\",\"type\":\"date\"}]");
        String first = "2024-03-04T12:34:56Z";
        String second = "2024-03-04T17:01:02Z";
        new MongoDBWriter.Task().doBatchInsert(collectingInto(inserted),
                Arrays.asList(row(first), row(second), row("2024-02-30"), row(""), row(null)), fields);

        assertEquals(5, inserted.size());
        assertEquals(first, inserted.get(0).getString("d").getValue());
        assertEquals(second, inserted.get(1).getString("d").getValue());
        assertEquals("2024-02-30", inserted.get(2).getString("d").getValue());
        assertEquals("", inserted.get(3).getString("d").getValue());
        assertEquals(BsonType.NULL, inserted.get(4).get("d").getBsonType());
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
            @Override public int getColumnNumber() { return 1; }
            @Override public void addColumn(Column c) { throw new UnsupportedOperationException(); }
            @Override public void setColumn(int i, Column c) { throw new UnsupportedOperationException(); }
            @Override public int getByteSize() { return column.getByteSize(); }
            @Override public int getMemorySize() { return getByteSize(); }
        };
    }
}
