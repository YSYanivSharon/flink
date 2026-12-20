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
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.connector.tcp.source.TcpSource.DummyCheckpoint;
import org.apache.flink.connector.tcp.source.TcpSource.DummySplit;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.UserCodeClassLoader;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * The {@link TcpSource} opens a socket and consumes bytes.
 *
 * <p>It splits records by the given byte delimiter (`\n` by default) and delegates the decoding to
 * a pluggable {@link DeserializationSchema}.
 *
 * <p>Copied from the table examples' {@code SocketSource}. It is not fault-tolerant. Every parallel
 * reader opens its own connection, so the server has to give each connection its own records.
 */
public final class TcpSource
        implements Source<RowData, DummySplit, DummyCheckpoint>, ResultTypeQueryable<RowData> {

    private static final Logger LOG = LoggerFactory.getLogger(TcpSource.class);

    private final String hostname;
    private final int port;
    private final byte byteDelimiter;
    private final int maxRecordBytes;
    @Nullable private final String sourceName;
    private final DeserializationSchema<RowData> deserializer;

    public TcpSource(
            String hostname,
            int port,
            byte byteDelimiter,
            int maxRecordBytes,
            @Nullable String sourceName,
            DeserializationSchema<RowData> deserializer) {
        if (maxRecordBytes < 1 || maxRecordBytes > Integer.MAX_VALUE - 16) {
            throw new IllegalArgumentException("Invalid max record bytes: " + maxRecordBytes);
        }
        this.hostname = hostname;
        this.port = port;
        this.byteDelimiter = byteDelimiter;
        this.maxRecordBytes = maxRecordBytes;
        this.sourceName = sourceName;
        this.deserializer = deserializer;
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return deserializer.getProducedType();
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.CONTINUOUS_UNBOUNDED;
    }

    @Override
    public SplitEnumerator<DummySplit, DummyCheckpoint> createEnumerator(
            SplitEnumeratorContext<DummySplit> enumContext) throws Exception {
        return new NoOpEnumerator();
    }

    @Override
    public SplitEnumerator<DummySplit, DummyCheckpoint> restoreEnumerator(
            SplitEnumeratorContext<DummySplit> enumContext, DummyCheckpoint checkpoint)
            throws Exception {
        return new NoOpEnumerator();
    }

    @Override
    public SimpleVersionedSerializer<DummySplit> getSplitSerializer() {
        return new NoOpDummySplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<DummyCheckpoint> getEnumeratorCheckpointSerializer() {
        return new NoOpDummyCheckpointSerializer();
    }

    @Override
    public SourceReader<RowData, DummySplit> createReader(SourceReaderContext readerContext)
            throws Exception {
        deserializer.open(
                new DeserializationSchema.InitializationContext() {
                    @Override
                    public MetricGroup getMetricGroup() {
                        return readerContext.metricGroup().addGroup("deserializer");
                    }

                    @Override
                    public UserCodeClassLoader getUserCodeClassLoader() {
                        return readerContext.getUserCodeClassLoader();
                    }
                });
        return new SocketReader(readerContext.metricGroup());
    }

    /**
     * Placeholder because the socket itself implicitly represents the only split and does not
     * require an actual split object.
     */
    public static class DummySplit implements SourceSplit {
        @Override
        public String splitId() {
            return "dummy";
        }
    }

    /**
     * Placeholder because the TcpSource does not support fault-tolerance and thus does not require
     * actual checkpointing.
     */
    public static class DummyCheckpoint {}

    private class SocketReader implements SourceReader<RowData, DummySplit> {

        private final Counter malformed;
        private final Counter oversized;
        private Socket socket;
        private InputStream stream;
        // Room for a record of the maximum size and its delimiter.
        private final int capacity = maxRecordBytes + 1;
        private byte[] buffer = new byte[Math.min(1 << 16, capacity)];
        // [start, end) is the beginning of a line whose end is unread.
        private int start;
        private int end;
        // Set while skipping the rest of a record that outgrew the buffer.
        private boolean discarding;

        SocketReader(MetricGroup metrics) {
            malformed = metrics.counter("numRecordsMalformed");
            oversized = metrics.counter("numRecordsOversized");
        }

        @Override
        public void start() {
            while (socket == null) {
                try {
                    socket = new Socket();
                    socket.connect(new InetSocketAddress(hostname, port), 0);
                    // A read that blocked on an idle socket would keep the task from checkpointing.
                    socket.setSoTimeout(10);
                    stream = socket.getInputStream();
                    if (sourceName != null) {
                        OutputStream out = socket.getOutputStream();
                        out.write((sourceName + "\n").getBytes(StandardCharsets.UTF_8));
                        out.flush();
                    }
                } catch (Throwable t) {
                    socket = null;
                    try {
                        System.err.printf("Cannot connect to %s:%d. Retrying...%n", hostname, port);
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        }

        @Override
        public InputStatus pollNext(ReaderOutput<RowData> output) throws Exception {
            if (end == buffer.length) {
                if (buffer.length == capacity) {
                    end = 0;
                    if (!discarding) {
                        discarding = true;
                        oversized.inc();
                        if (isPowerOfTwo(oversized)) {
                            LOG.warn(
                                    "Dropped {} records longer than {} bytes",
                                    oversized.getCount(),
                                    maxRecordBytes);
                        }
                    }
                } else {
                    buffer = Arrays.copyOf(buffer, (int) Math.min(2L * buffer.length, capacity));
                }
            }
            final int read;
            try {
                read = stream.read(buffer, end, buffer.length - end);
            } catch (SocketTimeoutException e) {
                return InputStatus.MORE_AVAILABLE;
            }
            if (read < 0) {
                return InputStatus.END_OF_INPUT;
            }
            final int unscanned = end;
            end += read;
            for (int i = unscanned; i < end; i++) {
                if (buffer[i] == byteDelimiter) {
                    if (discarding) {
                        discarding = false;
                    } else {
                        emit(output, Arrays.copyOfRange(buffer, start, i));
                    }
                    start = i + 1;
                }
            }
            if (start > 0) {
                System.arraycopy(buffer, start, buffer, 0, end - start);
                end -= start;
                start = 0;
            }
            return InputStatus.MORE_AVAILABLE;
        }

        private void emit(ReaderOutput<RowData> output, byte[] line) {
            try {
                output.collect(deserializer.deserialize(line));
            } catch (Exception e) {
                malformed.inc();
                if (isPowerOfTwo(malformed)) {
                    LOG.warn(
                            "Dropped {} malformed records, the last of {} bytes: {}",
                            malformed.getCount(),
                            line.length,
                            e.getClass().getName());
                }
            }
        }

        @Override
        public List<DummySplit> snapshotState(long checkpointId) {
            // This source is not fault-tolerant.
            return Collections.emptyList();
        }

        @Override
        public CompletableFuture<Void> isAvailable() {
            // Not used. The socket is read in a blocking manner until it is closed.
            return null;
        }

        @Override
        public void addSplits(List<DummySplit> splits) {
            // Ignored. The socket itself implicitly represents the only split.
        }

        @Override
        public void notifyNoMoreSplits() {
            // Ignored. The socket itself implicitly represents the only split.
        }

        @Override
        public void close() throws Exception {
            try {
                stream.close();
            } catch (Throwable t) {
                // ignore
            }

            try {
                socket.close();
            } catch (Throwable t) {
                // ignore
            }
        }
    }

    private static boolean isPowerOfTwo(Counter counter) {
        return Long.bitCount(counter.getCount()) == 1;
    }

    /**
     * Assigns nothing because the socket is the only split. A job's checkpoints never complete
     * without an enumerator to snapshot.
     */
    private static class NoOpEnumerator implements SplitEnumerator<DummySplit, DummyCheckpoint> {
        @Override
        public void start() {}

        @Override
        public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {}

        @Override
        public void addSplitsBack(List<DummySplit> splits, int subtaskId) {}

        @Override
        public void addReader(int subtaskId) {}

        @Override
        public DummyCheckpoint snapshotState(long checkpointId) {
            return new DummyCheckpoint();
        }

        @Override
        public void close() {}
    }

    private static class NoOpDummyCheckpointSerializer
            implements SimpleVersionedSerializer<DummyCheckpoint> {
        @Override
        public int getVersion() {
            return 0;
        }

        @Override
        public byte[] serialize(DummyCheckpoint checkpoint) {
            return new byte[0];
        }

        @Override
        public DummyCheckpoint deserialize(int version, byte[] serialized) {
            return new DummyCheckpoint();
        }
    }

    /**
     * Not used - only required to avoid NullPointerException. The split is not transferred from the
     * enumerator, it is implicitly represented by the socket.
     */
    private static class NoOpDummySplitSerializer implements SimpleVersionedSerializer<DummySplit> {
        @Override
        public int getVersion() {
            return 0;
        }

        @Override
        public byte[] serialize(DummySplit split) throws IOException {
            return new byte[0];
        }

        @Override
        public DummySplit deserialize(int version, byte[] serialized) throws IOException {
            return new DummySplit();
        }
    }
}
