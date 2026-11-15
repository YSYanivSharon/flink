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

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AvroBatchDeserializationSchemaTest {

    private static final RowType ROW =
            (RowType)
                    DataTypes.ROW(
                                    DataTypes.FIELD("auction", DataTypes.BIGINT().notNull()),
                                    DataTypes.FIELD("bidder", DataTypes.INT().notNull()),
                                    DataTypes.FIELD("price", DataTypes.DOUBLE().notNull()),
                                    DataTypes.FIELD("url", DataTypes.STRING().notNull()),
                                    DataTypes.FIELD("extra", DataTypes.STRING()))
                            .getLogicalType();

    private static byte[] doubleBytes(double value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(value).array();
    }

    @Test
    void decodesEveryRowOfAMessage() throws Exception {
        // Laid out as NebulaStream's Avro formatter writes them: zig-zag varints, little-endian
        // doubles, length-prefixed strings and a union branch before each nullable value.
        ByteArrayOutputStream message = new ByteArrayOutputStream();
        message.write(new byte[] {(byte) 0xD8, 0x04, 0x01});
        message.write(doubleBytes(0.5));
        message.write(new byte[] {0x04, 'a', 'b', 0x00});
        message.write(new byte[] {0x01, 0x02});
        message.write(doubleBytes(2.0));
        message.write(new byte[] {0x00, 0x02, 0x02, 'x'});

        AvroBatchDeserializationSchema schema = new AvroBatchDeserializationSchema(ROW, null);
        schema.open(null);
        List<RowData> rows = new ArrayList<>();
        schema.deserialize(message.toByteArray(), new ListCollector<>(rows));

        assertThat(rows).hasSize(2);
        RowData first = rows.get(0);
        assertThat(first.getLong(0)).isEqualTo(300L);
        assertThat(first.getInt(1)).isEqualTo(-1);
        assertThat(first.getDouble(2)).isEqualTo(0.5);
        assertThat(first.getString(3).toString()).isEqualTo("ab");
        assertThat(first.isNullAt(4)).isTrue();
        RowData second = rows.get(1);
        assertThat(second.getLong(0)).isEqualTo(-1L);
        assertThat(second.getInt(1)).isEqualTo(1);
        assertThat(second.getString(3).toString()).isEmpty();
        assertThat(second.getString(4).toString()).isEqualTo("x");
    }
}
