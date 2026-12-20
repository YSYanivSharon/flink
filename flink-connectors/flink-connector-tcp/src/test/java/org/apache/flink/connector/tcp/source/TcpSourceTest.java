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

package org.apache.flink.connector.tcp.source;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.tcp.source.TcpSource.DummySplit;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.groups.SourceReaderMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.data.RowData;

import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class TcpSourceTest {

    @Test
    void pollNextReturnsWhileTheSocketIsIdle() throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            final SourceReader<RowData, DummySplit> reader = reader(server, new Lines());
            try (Socket peer = server.accept()) {
                assertThat(poll(reader).get(5, TimeUnit.SECONDS))
                        .isEqualTo(InputStatus.MORE_AVAILABLE);
            }
        }
    }

    @Test
    void keepsTheStartOfALineAcrossAnIdleSocket() throws Exception {
        final Lines lines = new Lines();
        try (ServerSocket server = new ServerSocket(0)) {
            final SourceReader<RowData, DummySplit> reader = reader(server, lines);
            try (Socket peer = server.accept()) {
                final OutputStream out = peer.getOutputStream();
                out.write("ab".getBytes(StandardCharsets.UTF_8));
                out.flush();
                poll(reader).get(5, TimeUnit.SECONDS);
                assertThat(lines.seen).isEmpty();

                out.write("c\n".getBytes(StandardCharsets.UTF_8));
                out.flush();
                while (lines.seen.isEmpty()) {
                    poll(reader).get(5, TimeUnit.SECONDS);
                }
                assertThat(lines.seen).containsExactly("abc");
            }
        }
    }

    @Test
    void parallelReadersEachOpenAConnection() throws Exception {
        final Lines first = new Lines();
        final Lines second = new Lines();
        try (ServerSocket server = new ServerSocket(0)) {
            final SourceReader<RowData, DummySplit> a = reader(server, first, 2);
            final SourceReader<RowData, DummySplit> b = reader(server, second, 2);
            try (Socket toA = server.accept();
                    Socket toB = server.accept()) {
                toA.getOutputStream().write("a\n".getBytes(StandardCharsets.UTF_8));
                toB.getOutputStream().write("b\n".getBytes(StandardCharsets.UTF_8));
                while (first.seen.isEmpty() || second.seen.isEmpty()) {
                    poll(a).get(5, TimeUnit.SECONDS);
                    poll(b).get(5, TimeUnit.SECONDS);
                }
                assertThat(first.seen).containsExactly("a");
                assertThat(second.seen).containsExactly("b");
            }
        }
    }

    @Test
    void emitsEveryLineOfARead() throws Exception {
        final Lines lines = new Lines();
        try (ServerSocket server = new ServerSocket(0)) {
            final SourceReader<RowData, DummySplit> reader = reader(server, lines);
            try (Socket peer = server.accept()) {
                final OutputStream out = peer.getOutputStream();
                out.write("a\n\nbc\nd".getBytes(StandardCharsets.UTF_8));
                out.flush();
                while (lines.seen.size() < 3) {
                    poll(reader).get(5, TimeUnit.SECONDS);
                }
                assertThat(lines.seen).containsExactly("a", "", "bc");
            }
        }
    }

    @Test
    void readsALineLongerThanTheBuffer() throws Exception {
        final Lines lines = new Lines();
        final String line = "x".repeat(200_000);
        try (ServerSocket server = new ServerSocket(0)) {
            final SourceReader<RowData, DummySplit> reader = reader(server, lines);
            try (Socket peer = server.accept()) {
                final OutputStream out = peer.getOutputStream();
                final CompletableFuture<Void> written =
                        CompletableFuture.runAsync(
                                () -> {
                                    try {
                                        out.write(
                                                (line + "\ny\n").getBytes(StandardCharsets.UTF_8));
                                        out.flush();
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                });
                while (lines.seen.size() < 2) {
                    poll(reader).get(5, TimeUnit.SECONDS);
                }
                written.get(5, TimeUnit.SECONDS);
                assertThat(lines.seen).containsExactly(line, "y");
            }
        }
    }

    @Test
    void dropsARecordLongerThanTheCap() throws Exception {
        final Lines lines = new Lines();
        try (ServerSocket server = new ServerSocket(0)) {
            final SourceReader<RowData, DummySplit> reader = reader(server, lines, 1, 4);
            try (Socket peer = server.accept()) {
                final OutputStream out = peer.getOutputStream();
                out.write("abcd\nabcde\nxyz\n".getBytes(StandardCharsets.UTF_8));
                out.flush();
                while (lines.seen.size() < 2) {
                    poll(reader).get(5, TimeUnit.SECONDS);
                }
                assertThat(lines.seen).containsExactly("abcd", "xyz");
            }
        }
    }

    @Test
    void endsWhenThePeerCloses() throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            final SourceReader<RowData, DummySplit> reader = reader(server, new Lines());
            server.accept().close();
            InputStatus status;
            do {
                status = poll(reader).get(5, TimeUnit.SECONDS);
            } while (status == InputStatus.MORE_AVAILABLE);
            assertThat(status).isEqualTo(InputStatus.END_OF_INPUT);
        }
    }

    private static SourceReader<RowData, DummySplit> reader(ServerSocket server, Lines lines)
            throws Exception {
        return reader(server, lines, 1);
    }

    private static SourceReader<RowData, DummySplit> reader(
            ServerSocket server, Lines lines, int parallelism) throws Exception {
        return reader(server, lines, parallelism, 1 << 20);
    }

    private static SourceReader<RowData, DummySplit> reader(
            ServerSocket server, Lines lines, int parallelism, int maxRecordBytes)
            throws Exception {
        final SourceReader<RowData, DummySplit> reader =
                new TcpSource(
                                "localhost",
                                server.getLocalPort(),
                                (byte) '\n',
                                maxRecordBytes,
                                null,
                                lines)
                        .createReader(proxy(SourceReaderContext.class, parallelism));
        reader.start();
        return reader;
    }

    private static CompletableFuture<InputStatus> poll(SourceReader<RowData, DummySplit> reader) {
        return CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return reader.pollNext(proxy(ReaderOutput.class, null));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
    }

    private static <T> T proxy(Class<T> type, Object intResult) {
        return type.cast(
                Proxy.newProxyInstance(
                        type.getClassLoader(),
                        new Class<?>[] {type},
                        (proxy, method, args) -> {
                            if (method.getReturnType() == SourceReaderMetricGroup.class) {
                                return UnregisteredMetricsGroup.createSourceReaderMetricGroup();
                            }
                            return method.getReturnType() == int.class ? intResult : null;
                        }));
    }

    private static final class Lines implements DeserializationSchema<RowData> {
        private final List<String> seen = new ArrayList<>();

        @Override
        public void open(InitializationContext context) {}

        @Override
        public RowData deserialize(byte[] message) {
            seen.add(new String(message, StandardCharsets.UTF_8));
            return null;
        }

        @Override
        public boolean isEndOfStream(RowData nextElement) {
            return false;
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return null;
        }
    }
}
