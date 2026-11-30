/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.runtime.typeutils.benchmark;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.ExternalSerializer;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Objects;
import java.util.SplittableRandom;

import static org.apache.flink.table.api.DataTypes.FIELD;

/**
 * Benchmark for {@link ExternalSerializer}, which converts between external types and internal rows
 * for every record that crosses the Table API / DataStream API boundary, and for the state of
 * process table functions and data views of aggregate functions. Every method writes and reads back
 * {@link #ROWS_PER_INVOCATION} records.
 */
public class ExternalSerializationBenchmark {

    public static final int ROWS_PER_INVOCATION = 256;

    static final int DISTINCT_ROWS = 1024;

    /** Every fourth {@link Row} uses name-based field access, the others position-based. */
    static final int NAMED_ROW_EVERY = 4;

    static final DataType ROW_TYPE =
            DataTypes.ROW(
                    FIELD("id", DataTypes.BIGINT().notNull()),
                    FIELD("name", DataTypes.STRING()),
                    FIELD("city", DataTypes.STRING()),
                    FIELD("amount", DataTypes.DECIMAL(10, 2)),
                    FIELD("ts", DataTypes.TIMESTAMP(3)),
                    FIELD("day", DataTypes.DATE()),
                    FIELD("score", DataTypes.DOUBLE()),
                    FIELD("tags", DataTypes.ARRAY(DataTypes.STRING())));

    static final DataType POJO_TYPE =
            DataTypes.STRUCTURED(
                    Order.class,
                    FIELD("id", DataTypes.BIGINT().notNull().bridgedTo(long.class)),
                    FIELD("name", DataTypes.STRING()),
                    FIELD("city", DataTypes.STRING()),
                    FIELD("amount", DataTypes.DECIMAL(10, 2)),
                    FIELD("ts", DataTypes.TIMESTAMP(3)),
                    FIELD("day", DataTypes.DATE()),
                    FIELD("score", DataTypes.DOUBLE()),
                    FIELD("tags", DataTypes.ARRAY(DataTypes.STRING())));

    private final Object[] results = new Object[ROWS_PER_INVOCATION];

    private final DataOutputSerializer output = new DataOutputSerializer(1024 * 1024);

    private final DataInputDeserializer input = new DataInputDeserializer();

    private int offset;

    private ExternalSerializer<RowData, Row> rowSerializer;
    private Row[] rows;

    private ExternalSerializer<RowData, Order> pojoSerializer;
    private Order[] pojos;

    public void setUp() {
        rowSerializer = ExternalSerializer.of(ROW_TYPE);
        pojoSerializer = ExternalSerializer.of(POJO_TYPE);

        final SplittableRandom random = new SplittableRandom(SqlSerializationBenchmarkData.SEED);
        rows = new Row[DISTINCT_ROWS];
        pojos = new Order[DISTINCT_ROWS];
        for (int i = 0; i < DISTINCT_ROWS; i++) {
            final Order order = Order.random(random);
            pojos[i] = order;
            rows[i] = order.toRow(i % NAMED_ROW_EVERY == 0);
        }
    }

    public Object[] serializeAndDeserializeRows() throws IOException {
        return roundTrip(rowSerializer, rows);
    }

    public Object[] serializeAndDeserializePojos() throws IOException {
        return roundTrip(pojoSerializer, pojos);
    }

    private <T> Object[] roundTrip(ExternalSerializer<RowData, T> serializer, T[] records)
            throws IOException {
        final int start = offset;
        offset = (offset + ROWS_PER_INVOCATION) % DISTINCT_ROWS;
        output.clear();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            serializer.serialize(records[start + i], output);
        }
        input.setBuffer(output.getSharedBuffer(), 0, output.length());
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            results[i] = serializer.deserialize(input);
        }
        return results;
    }

    Row[] rows() {
        return rows;
    }

    Order[] pojos() {
        return pojos;
    }

    ExternalSerializer<RowData, Row> rowSerializer() {
        return rowSerializer;
    }

    ExternalSerializer<RowData, Order> pojoSerializer() {
        return pojoSerializer;
    }

    /** POJO converted through a generated structured type converter. */
    public static class Order {
        public long id;
        public String name;
        public String city;
        public BigDecimal amount;
        public LocalDateTime ts;
        public LocalDate day;
        public Double score;
        public String[] tags;

        public Order() {}

        static Order random(SplittableRandom random) {
            final Order order = new Order();
            order.id = random.nextLong();
            order.name = nullOr(random, text(random, 8, 24));
            order.city = nullOr(random, text(random, 3, 7));
            order.amount = nullOr(random, BigDecimal.valueOf(random.nextInt(10_000_000), 2));
            order.ts =
                    nullOr(
                            random,
                            LocalDateTime.of(2026, 1, 1, 0, 0)
                                    .plusNanos(random.nextLong(31_536_000_000L) * 1_000_000L));
            order.day = nullOr(random, LocalDate.ofEpochDay(random.nextInt(20_000)));
            order.score = nullOr(random, random.nextDouble());
            final String[] tags = new String[random.nextInt(5)];
            for (int i = 0; i < tags.length; i++) {
                tags[i] = text(random, 4, 12);
            }
            order.tags = nullOr(random, tags);
            return order;
        }

        Row toRow(boolean named) {
            final Object[] values = {id, name, city, amount, ts, day, score, tags};
            if (!named) {
                return Row.of(values);
            }
            final Row row = Row.withNames();
            final String[] names = {"id", "name", "city", "amount", "ts", "day", "score", "tags"};
            for (int i = 0; i < names.length; i++) {
                row.setField(names[i], values[i]);
            }
            return row;
        }

        private static <T> T nullOr(SplittableRandom random, T value) {
            return random.nextDouble() < SqlSerializationBenchmarkData.NULL_RATIO ? null : value;
        }

        private static String text(SplittableRandom random, int minLength, int maxLength) {
            final char[] chars = new char[minLength + random.nextInt(maxLength - minLength + 1)];
            for (int i = 0; i < chars.length; i++) {
                chars[i] = (char) ('a' + random.nextInt(26));
            }
            return new String(chars);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            final Order that = (Order) o;
            return id == that.id
                    && Objects.equals(name, that.name)
                    && Objects.equals(city, that.city)
                    && Objects.equals(amount, that.amount)
                    && Objects.equals(ts, that.ts)
                    && Objects.equals(day, that.day)
                    && Objects.equals(score, that.score)
                    && Arrays.equals(tags, that.tags);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, name, city, amount, ts, day, score, Arrays.hashCode(tags));
        }
    }
}
