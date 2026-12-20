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

package org.apache.flink.connector.tcp.sink;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class TcpSinkWriterTest {

    @Test
    void quotesOnlyTheFieldsThatNeedIt() throws Exception {
        final RowType type = RowType.of(new BigIntType(), new VarCharType(VarCharType.MAX_LENGTH));
        try (ServerSocket server = new ServerSocket(0)) {
            final CompletableFuture<Socket> peer =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return server.accept();
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            final TcpSinkWriter writer =
                    new TcpSinkWriter("localhost", server.getLocalPort(), 0, type, null);
            writer.write(GenericRowData.of(1L, StringData.fromString("plain")), null);
            writer.write(GenericRowData.of(2L, StringData.fromString("a,\"b\"\nc")), null);
            writer.write(GenericRowData.of(null, null), null);
            writer.close();
            try (Socket socket = peer.get(5, TimeUnit.SECONDS);
                    InputStream in = socket.getInputStream()) {
                assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8))
                        .isEqualTo("+I,1,plain\n+I,2,\"a,\"\"b\"\"\nc\"\n+I,,\n");
            }
        }
    }
}
