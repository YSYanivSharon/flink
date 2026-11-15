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

package org.apache.flink.connector.tcp.format;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

/** Decodes every Avro binary datum in a message, each a row of the table's schema. */
final class AvroBatchDeserializationSchema implements DeserializationSchema<RowData> {

    private final RowType rowType;
    private final TypeInformation<RowData> producedType;

    AvroBatchDeserializationSchema(RowType rowType, TypeInformation<RowData> producedType) {
        this.rowType = rowType;
        this.producedType = producedType;
        rowType.getChildren().forEach(AvroBatchDeserializationSchema::checkSupported);
    }

    @Override
    public RowData deserialize(byte[] message) {
        throw new UnsupportedOperationException(
                "an avro-batch message holds many rows; use deserialize(byte[], Collector)");
    }

    @Override
    public void deserialize(byte[] message, Collector<RowData> out) throws IOException {
        ByteBuffer in = ByteBuffer.wrap(message).order(ByteOrder.LITTLE_ENDIAN);
        List<LogicalType> fields = rowType.getChildren();
        while (in.hasRemaining()) {
            GenericRowData row = new GenericRowData(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                LogicalType type = fields.get(i);
                if (type.isNullable() && readLong(in) == 0) {
                    continue;
                }
                row.setField(i, read(in, type));
            }
            out.collect(row);
        }
    }

    private static Object read(ByteBuffer in, LogicalType type) throws IOException {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
                return in.get() != 0;
            case TINYINT:
                return (byte) readLong(in);
            case SMALLINT:
                return (short) readLong(in);
            case INTEGER:
                return (int) readLong(in);
            case BIGINT:
                return readLong(in);
            case FLOAT:
                return in.getFloat();
            case DOUBLE:
                return in.getDouble();
            case CHAR:
            case VARCHAR:
                int length = (int) readLong(in);
                StringData value =
                        StringData.fromBytes(in.array(), in.arrayOffset() + in.position(), length);
                in.position(in.position() + length);
                return value;
            default:
                throw new IllegalStateException("unchecked type " + type);
        }
    }

    private static long readLong(ByteBuffer in) throws IOException {
        long raw = 0;
        for (int shift = 0; shift < 64; shift += 7) {
            byte b = in.get();
            raw |= (long) (b & 0x7F) << shift;
            if (b >= 0) {
                return (raw >>> 1) ^ -(raw & 1);
            }
        }
        throw new IOException("Avro varint longer than 10 bytes");
    }

    private static void checkSupported(LogicalType type) {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case CHAR:
            case VARCHAR:
                return;
            default:
                throw new IllegalArgumentException("avro-batch cannot decode " + type);
        }
    }

    @Override
    public boolean isEndOfStream(RowData nextElement) {
        return false;
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return producedType;
    }
}
