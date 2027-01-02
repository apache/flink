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

package org.apache.flink.fs.s3native;

import org.apache.flink.core.fs.ByteBufferReadable;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.Abortable;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link NativeS3InputStream}. */
class NativeS3InputStreamTest {

    private static final String BUCKET = "test-bucket";
    private static final String KEY = "test-key";

    private static final byte[] DATA;

    static {
        DATA = new byte[256];
        for (int i = 0; i < DATA.length; i++) {
            DATA[i] = (byte) i;
        }
    }

    /** Larger than the 64 KiB chunk that a read into a direct buffer copies through. */
    private static final byte[] LARGE_DATA;

    static {
        LARGE_DATA = new byte[200_000];
        new Random(42).nextBytes(LARGE_DATA);
    }

    /** Hands out at most 1000 bytes per read and reports nothing available, like a slow socket. */
    private static final class TricklingInputStream extends TrackingInputStream {

        TricklingInputStream(byte[] data, int offset, int maxAvailable) {
            super(data, offset, 0);
        }

        @Override
        public int read(byte[] b, int off, int len) {
            return super.read(b, off, Math.min(len, 1000));
        }
    }

    private static class TrackingInputStream extends InputStream implements Abortable {
        private final ByteArrayInputStream delegate;
        private final AtomicBoolean aborted = new AtomicBoolean();
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile boolean abortedBeforeClose;
        private final int maxAvailable;
        private final AtomicLong bytesRead = new AtomicLong();
        private final AtomicLong bytesSkipped = new AtomicLong();

        TrackingInputStream(byte[] data, int offset) {
            this(data, offset, Integer.MAX_VALUE);
        }

        TrackingInputStream(byte[] data, int offset, int maxAvailable) {
            this.delegate = new ByteArrayInputStream(data, offset, data.length - offset);
            this.maxAvailable = maxAvailable;
        }

        @Override
        public int read() {
            int b = delegate.read();
            if (b != -1) {
                bytesRead.incrementAndGet();
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            int n = delegate.read(b, off, len);
            if (n > 0) {
                bytesRead.addAndGet(n);
            }
            return n;
        }

        @Override
        public long skip(long n) {
            long skipped = delegate.skip(n);
            bytesSkipped.addAndGet(skipped);
            return skipped;
        }

        @Override
        public int available() {
            return Math.min(delegate.available(), maxAvailable);
        }

        @Override
        public void abort() {
            aborted.set(true);
        }

        @Override
        public void close() throws IOException {
            if (aborted.get()) {
                abortedBeforeClose = true;
            }
            closed.set(true);
            delegate.close();
        }

        boolean wasAborted() {
            return aborted.get();
        }

        boolean wasClosed() {
            return closed.get();
        }

        boolean wasAbortedBeforeClose() {
            return abortedBeforeClose;
        }

        long bytesReadFromUnderlying() {
            return bytesRead.get();
        }

        long bytesSkippedFromUnderlying() {
            return bytesSkipped.get();
        }
    }

    /**
     * A {@link TrackingInputStream} whose first {@link #skip} call returns {@code 0}, simulating a
     * stalled/closed underlying HTTP connection during in-buffer skipping.
     */
    private static final class FailFirstSkipTrackingInputStream extends TrackingInputStream {
        private final AtomicBoolean firstSkipFailed = new AtomicBoolean();

        FailFirstSkipTrackingInputStream(byte[] data, int offset, int maxAvailable) {
            super(data, offset, maxAvailable);
        }

        @Override
        public long skip(long n) {
            if (firstSkipFailed.compareAndSet(false, true)) {
                return 0;
            }
            return super.skip(n);
        }
    }

    @FunctionalInterface
    private interface StreamFactory {
        TrackingInputStream create(byte[] data, int offset, int maxAvailable);
    }

    /** {@link S3Client} stub. */
    private static final class StubS3Client implements S3Client {
        private final byte[] data;
        private final AtomicInteger getObjectCalls = new AtomicInteger();
        private volatile TrackingInputStream lastStream;
        private final int maxAvailable;
        private final StreamFactory factory;
        private final List<String> requestedRanges = new CopyOnWriteArrayList<>();
        private volatile int statusOverride;
        private volatile String contentRangeOverride;
        private volatile int truncateBodyTo = -1;
        private volatile RuntimeException failure;

        StubS3Client(byte[] data) {
            this(data, Integer.MAX_VALUE);
        }

        StubS3Client(byte[] data, int maxAvailable) {
            this(data, maxAvailable, TrackingInputStream::new);
        }

        StubS3Client(byte[] data, int maxAvailable, StreamFactory factory) {
            this.data = data;
            this.maxAvailable = maxAvailable;
            this.factory = factory;
        }

        @Override
        public ResponseInputStream<GetObjectResponse> getObject(GetObjectRequest request) {
            getObjectCalls.incrementAndGet();
            requestedRanges.add(request.range());
            if (failure != null) {
                throw failure;
            }
            int offset = 0;
            int end = data.length - 1;
            String range = request.range();
            boolean ranged = range != null && range.startsWith("bytes=");
            if (ranged) {
                int dash = range.indexOf('-');
                offset = Integer.parseInt(range.substring(6, dash));
                if (dash + 1 < range.length()) {
                    end = Math.min(Integer.parseInt(range.substring(dash + 1)), end);
                }
            }
            String contentRange =
                    ranged ? String.format("bytes %d-%d/%d", offset, end, data.length) : null;
            if (truncateBodyTo >= 0) {
                end = Math.min(end, offset + truncateBodyTo - 1);
            }
            byte[] body = end == data.length - 1 ? data : Arrays.copyOf(data, end + 1);
            TrackingInputStream tracking = factory.create(body, offset, maxAvailable);
            lastStream = tracking;
            AbortableInputStream abortable = AbortableInputStream.create(tracking, tracking);
            GetObjectResponse.Builder response = GetObjectResponse.builder();
            response.contentRange(
                    contentRangeOverride != null ? contentRangeOverride : contentRange);
            response.sdkHttpResponse(
                    SdkHttpResponse.builder()
                            .statusCode(statusOverride != 0 ? statusOverride : ranged ? 206 : 200)
                            .build());
            return new ResponseInputStream<>(response.build(), abortable, Duration.ZERO);
        }

        @Override
        public String serviceName() {
            return "s3";
        }

        @Override
        public void close() {}

        TrackingInputStream lastStream() {
            return lastStream;
        }

        int getObjectCalls() {
            return getObjectCalls.get();
        }

        List<String> requestedRanges() {
            return requestedRanges;
        }
    }

    // --- close behavior ---

    @Test
    void closeAbortsUnderlyingStream() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThat(in.read()).isEqualTo(0);
            assertThat(in.getPos()).isEqualTo(1);
        }
        assertThat(client.lastStream().wasAborted()).isTrue();
    }

    @Test
    void closeAbortsAndThenClosesUnderlyingStream() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read();
        }
        TrackingInputStream stream = client.lastStream();
        assertThat(stream.wasAborted()).isTrue();
        assertThat(stream.wasClosed()).isTrue();
        assertThat(stream.wasAbortedBeforeClose()).isTrue();
    }

    @Test
    void closeWithoutReadNeverOpensStream() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {}
        assertThat(client.getObjectCalls()).isEqualTo(0);
    }

    @Test
    void doubleCloseIsIdempotent() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length);
        in.read();

        in.close();
        assertThat(client.getObjectCalls()).isEqualTo(1);
        assertThat(client.lastStream().wasAborted()).isTrue();

        in.close();
        assertThat(client.getObjectCalls()).isEqualTo(1);
        assertThat(client.lastStream().wasAborted()).isTrue();
    }

    // --- lazy seek: seek() does no I/O ---

    @Test
    void seekBeforeFirstReadUpdatesPositionOnly() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.seek(50);
            assertThat(in.getPos()).isEqualTo(50);
            assertThat(client.getObjectCalls()).isEqualTo(0);
        }
    }

    @Test
    void seekDoesNotTriggerStreamOperations() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read();
            TrackingInputStream first = client.lastStream();
            assertThat(client.getObjectCalls()).isEqualTo(1);

            in.seek(0);
            assertThat(first.wasAborted()).isFalse();
            assertThat(first.wasClosed()).isFalse();
            assertThat(client.getObjectCalls()).isEqualTo(1);
            assertThat(in.getPos()).isEqualTo(0);
        }
    }

    @Test
    void multipleSeeksWithoutReadCoalesce() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read();
            assertThat(client.getObjectCalls()).isEqualTo(1);

            in.seek(200);
            in.seek(0);
            in.seek(100);
            in.seek(50);

            assertThat(client.getObjectCalls()).isEqualTo(1);

            assertThat(in.read()).isEqualTo(50);
            assertThat(in.getPos()).isEqualTo(51);
        }
    }

    // --- seek + read: forward within buffer ---

    @Test
    void seekForwardWithinBufferReusesStream() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read();
            TrackingInputStream first = client.lastStream();

            in.seek(100);
            assertThat(in.read()).isEqualTo(100);

            assertThat(first.wasAborted()).isFalse();
            assertThat(first.wasClosed()).isFalse();
            assertThat(client.getObjectCalls()).isEqualTo(1);
            assertThat(in.getPos()).isEqualTo(101);

            in.seek(101);
            assertThat(in.read()).isEqualTo(101);
            assertThat(client.getObjectCalls()).isEqualTo(1);
        }
    }

    @Test
    void seekForwardWithinBufferReturnsCorrectData() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThat(in.read()).isEqualTo(0);
            assertThat(in.read()).isEqualTo(1);

            in.seek(10);
            assertThat(in.read()).isEqualTo(10);

            in.seek(50);
            byte[] buf = new byte[5];
            assertThat(in.read(buf, 0, 5)).isEqualTo(5);
            for (int i = 0; i < 5; i++) {
                assertThat(buf[i]).isEqualTo(DATA[50 + i]);
            }

            in.seek(200);
            assertThat(in.read()).isEqualTo(200 & 0xFF);

            assertThat(client.getObjectCalls()).isEqualTo(1);
        }
    }

    @Test
    void sequentialSmallSeeksReuseStream() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            for (int i = 0; i < 100; i++) {
                in.seek(i * 2);
                assertThat(in.read()).isEqualTo((i * 2) & 0xFF);
            }
            assertThat(client.getObjectCalls()).isEqualTo(1);
        }
    }

    // --- seek + read: forward beyond buffer ---

    @Test
    void seekForwardBeyondBufferReopensStream() throws Exception {
        StubS3Client client = new StubS3Client(DATA, 0);
        int smallBuffer = 16;
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, DATA.length, smallBuffer)) {
            in.read();
            TrackingInputStream first = client.lastStream();

            in.seek(1 + smallBuffer + 1);
            assertThat(first.wasAborted()).isFalse();

            assertThat(in.read()).isEqualTo(1 + smallBuffer + 1);
            assertThat(first.wasAborted()).isTrue();
            assertThat(first.wasClosed()).isTrue();
            assertThat(first.wasAbortedBeforeClose()).isTrue();
            assertThat(client.getObjectCalls()).isEqualTo(2);
        }
    }

    // --- seek + read: backward ---

    @Test
    void seekBackwardReopensStreamOnRead() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            byte[] buf = new byte[50];
            in.read(buf, 0, 50);
            TrackingInputStream first = client.lastStream();

            in.seek(10);
            assertThat(first.wasAborted()).isFalse();
            assertThat(client.getObjectCalls()).isEqualTo(1);

            assertThat(in.read()).isEqualTo(10);
            assertThat(first.wasAborted()).isTrue();
            assertThat(first.wasClosed()).isTrue();
            assertThat(first.wasAbortedBeforeClose()).isTrue();
            assertThat(client.getObjectCalls()).isEqualTo(2);
            assertThat(in.getPos()).isEqualTo(11);
        }
    }

    // --- seek to EOF ---

    @Test
    void seekToContentLengthReleasesStreamOnRead() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read();
            TrackingInputStream first = client.lastStream();
            assertThat(client.getObjectCalls()).isEqualTo(1);

            in.seek(DATA.length);
            assertThat(first.wasAborted()).isFalse();

            assertThat(in.read()).isEqualTo(-1);
            assertThat(in.read(new byte[4], 0, 4)).isEqualTo(-1);
            assertThat(client.getObjectCalls()).isEqualTo(1);
        }
    }

    @Test
    void seekPastEofThrowsEofException() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThatThrownBy(() -> in.seek(DATA.length + 1))
                    .isInstanceOf(EOFException.class)
                    .hasMessageContaining("past end of stream");
            in.seek(DATA.length);
            assertThat(in.getPos()).isEqualTo(DATA.length);
            assertThat(client.getObjectCalls()).isEqualTo(0);
        }
    }

    @Test
    void readAtEofReturnsMinusOne() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.seek(DATA.length);
            assertThat(in.read()).isEqualTo(-1);
            assertThat(in.read(new byte[8], 0, 8)).isEqualTo(-1);
            assertThat(in.getPos()).isEqualTo(DATA.length);
            assertThat(in.available()).isZero();
            assertThat(client.getObjectCalls()).isZero();
        }
    }

    // --- skip (also lazy) ---

    @Test
    void skipForwardWithinBufferReusesStream() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read();
            TrackingInputStream first = client.lastStream();

            assertThat(in.skip(50)).isEqualTo(50);
            assertThat(in.getPos()).isEqualTo(51);

            assertThat(first.wasAborted()).isFalse();
            assertThat(client.getObjectCalls()).isEqualTo(1);

            assertThat(in.read()).isEqualTo(51);
            assertThat(first.wasAborted()).isFalse();
            assertThat(client.getObjectCalls()).isEqualTo(1);
        }
    }

    @Test
    void skipForwardBeyondBufferReopensStreamOnRead() throws Exception {
        StubS3Client client = new StubS3Client(DATA, 0);
        int smallBuffer = 16;
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, DATA.length, smallBuffer)) {
            in.read();
            TrackingInputStream first = client.lastStream();

            assertThat(in.skip(smallBuffer + 1)).isEqualTo(smallBuffer + 1);
            assertThat(first.wasAborted()).isFalse();

            assertThat(in.read()).isEqualTo(1 + smallBuffer + 1);
            assertThat(first.wasAborted()).isTrue();
            assertThat(first.wasClosed()).isTrue();
            assertThat(first.wasAbortedBeforeClose()).isTrue();
            assertThat(client.getObjectCalls()).isEqualTo(2);
        }
    }

    @Test
    void skipToEofReleasesStreamOnRead() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read();
            TrackingInputStream first = client.lastStream();
            assertThat(client.getObjectCalls()).isEqualTo(1);

            assertThat(in.skip(DATA.length)).isEqualTo(DATA.length - 1);
            assertThat(in.getPos()).isEqualTo(DATA.length);
            assertThat(first.wasAborted()).isFalse();

            assertThat(in.read()).isEqualTo(-1);
        }
    }

    @Test
    void skipZeroAndNegativeAreNoOps() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read();
            assertThat(in.skip(0)).isZero();
            assertThat(in.skip(-5)).isZero();
            assertThat(client.getObjectCalls()).isEqualTo(1);
        }
    }

    // --- read + seek integration ---

    @Test
    void readAndSeekReturnCorrectData() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThat(in.read()).isEqualTo(0);
            assertThat(in.getPos()).isEqualTo(1);
            byte[] buf = new byte[10];
            assertThat(in.read(buf, 0, 10)).isEqualTo(10);
            assertThat(in.getPos()).isEqualTo(11);
            for (int i = 0; i < 10; i++) {
                assertThat(buf[i]).isEqualTo(DATA[i + 1]);
            }
            assertThat(in.available()).isEqualTo(DATA.length - 11);
            in.seek(200);
            assertThat(in.read()).isEqualTo(200);
            assertThat(in.getPos()).isEqualTo(201);
            in.seek(250);
            byte[] tail = new byte[20];
            assertThat(in.read(tail, 0, 20)).isEqualTo(6);
            assertThat(in.getPos()).isEqualTo(256);
            assertThat(in.read()).isEqualTo(-1);
            assertThat(in.read(new byte[1], 0, 1)).isEqualTo(-1);
        }
    }

    // --- buffer-efficiency: skip stays in local buffer vs. underlying stream ---

    @Test
    void seekWithinBuffer_afterSmallRead_doesNotTouchUnderlyingStream() throws Exception {
        int smallBuffer = 32;
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, DATA.length, smallBuffer)) {
            // single-byte read opens the S3 stream and advances position to 1
            assertThat(in.read()).isEqualTo(0);
            TrackingInputStream underlying = client.lastStream();
            long initialBytesRead = underlying.bytesReadFromUnderlying();

            // forward seek of 9 bytes — fits in the local buffer, no underlying access needed
            in.seek(10);
            assertThat(in.read()).isEqualTo(10);
            assertThat(in.getPos()).isEqualTo(11);

            assertThat(client.getObjectCalls()).isEqualTo(1);
            assertThat(underlying.bytesSkippedFromUnderlying()).isEqualTo(0);
            assertThat(underlying.bytesReadFromUnderlying()).isEqualTo(initialBytesRead);
        }
    }

    @Test
    void seekWithinBuffer_afterLargeRead_touchesUnderlyingStream() throws Exception {
        int smallBuffer = 16;
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, DATA.length, smallBuffer)) {
            // bulk read >= bufferSize bypasses BufferedInputStream's local array entirely,
            // leaving the local buffer empty afterward
            byte[] buf = new byte[smallBuffer];
            in.read(buf, 0, smallBuffer);
            TrackingInputStream underlying = client.lastStream();

            // forward seek of 10 bytes — within readBufferSize but buffer is empty, so
            // BufferedInputStream.skip() delegates directly to the underlying stream
            in.seek((long) smallBuffer + 10);
            assertThat(in.read()).isEqualTo(DATA[smallBuffer + 10] & 0xFF);

            assertThat(client.getObjectCalls()).isEqualTo(1);
            assertThat(underlying.bytesSkippedFromUnderlying()).isEqualTo(10);
        }
    }

    @Test
    void seekBeyondReadBufferSize_inflatedByUnderlyingAvailable_reopensWithRangeRequest()
            throws Exception {
        int smallBuffer = 16;
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, DATA.length, smallBuffer)) {
            in.read();
            TrackingInputStream first = client.lastStream();

            // seek 50 bytes forward — exceeds readBufferSize=16, must reopen with range request
            in.seek(51);
            assertThat(in.read()).isEqualTo(51);

            assertThat(client.getObjectCalls()).isEqualTo(2);
            assertThat(first.bytesSkippedFromUnderlying()).isEqualTo(0);
        }
    }

    @Test
    void skipBytesInBuffer_skipFailureTriggersRangeRequest() throws Exception {
        int smallBuffer = 32;
        // FailFirstSkipTrackingInputStream returns 0 on the first skip() call, simulating a
        // stalled/closed HTTP connection. BufferedInputStream propagates 0 when its internal
        // buffer is empty, so skipBytesInBuffer() falls back to openStreamAtCurrentPosition().
        StubS3Client client =
                new StubS3Client(DATA, Integer.MAX_VALUE, FailFirstSkipTrackingInputStream::new);
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, DATA.length, smallBuffer)) {
            // Read exactly one buffer-worth: BufferedInputStream bypasses its internal array for
            // len >= bufSize reads, leaving the buffer empty after the call.
            byte[] buf = new byte[smallBuffer];
            in.read(buf, 0, smallBuffer);
            assertThat(client.getObjectCalls()).isEqualTo(1);

            // Seek 10 bytes forward — within readBufferSize, so skipBytesInBuffer() is chosen.
            // With the buffer empty, BufferedInputStream delegates to the underlying skip(),
            // which returns 0 on the first call, triggering openStreamAtCurrentPosition().
            int seekTarget = smallBuffer + 10;
            in.seek(seekTarget);

            assertThat(in.read()).isEqualTo(DATA[seekTarget] & 0xFF);
            assertThat(in.getPos()).isEqualTo(seekTarget + 1);
            assertThat(client.getObjectCalls()).isEqualTo(2);
        }
    }

    // --- positional reads: ByteBufferReadable#read(long, ByteBuffer) ---

    private static byte[] slice(int from, int toExclusive) {
        return Arrays.copyOfRange(DATA, from, toExclusive);
    }

    private static byte[] bytesOf(ByteBuffer buffer, int from, int toExclusive) {
        byte[] out = new byte[toExclusive - from];
        ByteBuffer copy = buffer.duplicate();
        copy.clear();
        copy.position(from);
        copy.get(out);
        return out;
    }

    @Test
    void streamIsByteBufferReadable() throws Exception {
        try (NativeS3InputStream in =
                new NativeS3InputStream(new StubS3Client(DATA), BUCKET, KEY, DATA.length)) {
            assertThat(in).isInstanceOf(ByteBufferReadable.class);
        }
    }

    @Test
    void positionalReadRequestsExactlyTheBoundedRange() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocate(20);

            assertThat(in.read(10, buffer)).isEqualTo(20);

            assertThat(client.requestedRanges()).containsExactly("bytes=10-29");
            assertThat(bytesOf(buffer, 0, 20)).isEqualTo(slice(10, 30));
            assertThat(buffer.position()).isEqualTo(20);
            assertThat(buffer.limit()).isEqualTo(20);
        }
    }

    @Test
    void positionalReadAtOffsetZeroStillSendsBoundedRange() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocate(8);

            assertThat(in.read(0, buffer)).isEqualTo(8);

            assertThat(client.requestedRanges()).containsExactly("bytes=0-7");
            assertThat(bytesOf(buffer, 0, 8)).isEqualTo(slice(0, 8));
        }
    }

    @Test
    void positionalReadHonorsBufferPositionAndLimit() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocate(30);
            buffer.position(5).limit(15);

            assertThat(in.read(100, buffer)).isEqualTo(10);

            assertThat(client.requestedRanges()).containsExactly("bytes=100-109");
            assertThat(buffer.position()).isEqualTo(15);
            assertThat(buffer.limit()).isEqualTo(15);
            assertThat(bytesOf(buffer, 5, 15)).isEqualTo(slice(100, 110));
            assertThat(bytesOf(buffer, 0, 5)).containsOnly(0);
            assertThat(bytesOf(buffer, 15, 30)).containsOnly(0);
        }
    }

    @Test
    void positionalReadFillsDirectBuffer() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocateDirect(200);

            assertThat(in.read(30, buffer)).isEqualTo(200);

            assertThat(bytesOf(buffer, 0, 200)).isEqualTo(slice(30, 230));
        }
    }

    @Test
    void positionalReadFillsDirectBufferLargerThanOneCopyChunk() throws Exception {
        StubS3Client client =
                new StubS3Client(LARGE_DATA, Integer.MAX_VALUE, TricklingInputStream::new);
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, LARGE_DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocateDirect(150_000);

            assertThat(in.read(1_000, buffer)).isEqualTo(150_000);

            assertThat(bytesOf(buffer, 0, 150_000))
                    .isEqualTo(Arrays.copyOfRange(LARGE_DATA, 1_000, 151_000));
        }
    }

    @Test
    void positionalReadDoesNotMoveStreamOrDisturbOpenConnection() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThat(in.read()).isEqualTo(0);
            TrackingInputStream sequential = client.lastStream();
            in.seek(100);

            assertThat(in.read(200, ByteBuffer.allocate(10))).isEqualTo(10);

            assertThat(in.getPos()).isEqualTo(100);
            assertThat(sequential.wasAborted()).isFalse();
            assertThat(sequential.wasClosed()).isFalse();
            assertThat(client.getObjectCalls()).isEqualTo(2);

            // The sequential stream carries on from the seek target on its own connection.
            assertThat(in.read()).isEqualTo(DATA[100] & 0xFF);
            assertThat(client.getObjectCalls()).isEqualTo(2);
        }
    }

    @Test
    void positionalReadOnFreshStreamLeavesPositionAtZero() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read(50, ByteBuffer.allocate(5));

            assertThat(in.getPos()).isZero();
            assertThat(in.read()).isEqualTo(0);
        }
    }

    @Test
    void positionalReadReleasesItsConnection() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.read(0, ByteBuffer.allocate(10));

            assertThat(client.lastStream().wasClosed()).isTrue();
        }
    }

    @Test
    void positionalReadClampsAtEndOfObject() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocate(20);

            assertThat(in.read(250, buffer)).isEqualTo(6);

            assertThat(client.requestedRanges()).containsExactly("bytes=250-255");
            assertThat(buffer.position()).isEqualTo(6);
            assertThat(bytesOf(buffer, 0, 6)).isEqualTo(slice(250, 256));
        }
    }

    @Test
    void positionalReadAtOrPastEndOfObjectReturnsMinusOneWithoutRequest() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocate(10);

            assertThat(in.read(DATA.length, buffer)).isEqualTo(-1);
            assertThat(in.read(DATA.length + 1000L, buffer)).isEqualTo(-1);

            assertThat(buffer.position()).isZero();
            assertThat(client.getObjectCalls()).isZero();
        }
    }

    @Test
    void zeroLengthPositionalReadReturnsZeroWithoutRequest() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocate(10);
            buffer.position(10);

            assertThat(in.read(5, buffer)).isZero();
            assertThat(in.read(DATA.length, buffer)).isZero();

            assertThat(client.getObjectCalls()).isZero();
        }
    }

    @Test
    void positionalReadRejectsNegativePosition() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThatThrownBy(() -> in.read(-1, ByteBuffer.allocate(1)))
                    .isInstanceOf(EOFException.class)
                    .hasMessage("Cannot read from negative position: -1");
            assertThat(client.getObjectCalls()).isZero();
        }
    }

    @Test
    void positionalReadOnClosedStreamFails() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length);
        in.close();

        assertThatThrownBy(() -> in.read(0, ByteBuffer.allocate(1)))
                .isInstanceOf(IOException.class)
                .hasMessage("Stream is closed");
        assertThat(client.getObjectCalls()).isZero();
    }

    @Test
    void positionalReadFailsRatherThanReturningAShortRead() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        client.truncateBodyTo = 5;
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocate(20);

            assertThatThrownBy(() -> in.read(10, buffer))
                    .isInstanceOf(EOFException.class)
                    .hasMessage(
                            "S3 response for test-bucket/test-key ended after 5 of 20 bytes"
                                    + " requested at position 10");
            assertThat(client.lastStream().wasAborted()).isTrue();
        }
    }

    @Test
    void positionalReadRejectsNonPartialContentStatus() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        client.statusOverride = 200;
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThatThrownBy(() -> in.read(10, ByteBuffer.allocate(20)))
                    .isInstanceOf(IOException.class)
                    .hasMessage(
                            "Expected status 206 for range bytes=10-29 of test-bucket/test-key,"
                                    + " got 200");
            assertThat(client.lastStream().wasAborted()).isTrue();
        }
    }

    @Test
    void positionalReadRejectsMismatchedContentRange() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        client.contentRangeOverride = "bytes 0-19/256";
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThatThrownBy(() -> in.read(10, ByteBuffer.allocate(20)))
                    .isInstanceOf(IOException.class)
                    .hasMessage(
                            "Expected Content-Range 'bytes 10-29/256' for test-bucket/test-key,"
                                    + " got 'bytes 0-19/256'");
            assertThat(client.lastStream().wasAborted()).isTrue();
        }
    }

    @Test
    void positionalReadReportsTheStatusOfAFailedRequest() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        client.failure =
                S3Exception.builder()
                        .statusCode(403)
                        .awsErrorDetails(
                                AwsErrorDetails.builder().errorMessage("Access Denied").build())
                        .build();
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThatThrownBy(() -> in.read(10, ByteBuffer.allocate(20)))
                    .isInstanceOf(IOException.class)
                    .hasMessage(
                            "Failed to read bytes=10-29 of test-bucket/test-key"
                                    + " (HTTP 403: Access Denied)")
                    .hasCause(client.failure);
        }
    }

    @Test
    void positionalReadWrapsAFailedRequest() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        client.failure = new IllegalStateException("Connection pool shut down");
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThatThrownBy(() -> in.read(10, ByteBuffer.allocate(20)))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Failed to read bytes=10-29 of test-bucket/test-key")
                    .hasCause(client.failure);
        }
    }

    @Test
    void positionalReadRejectsContentRangeOfAReplacedObject() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        client.contentRangeOverride = "bytes 10-29/512";
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThatThrownBy(() -> in.read(10, ByteBuffer.allocate(20)))
                    .isInstanceOf(IOException.class)
                    .hasMessage(
                            "Expected Content-Range 'bytes 10-29/256' for test-bucket/test-key,"
                                    + " got 'bytes 10-29/512'");
        }
    }

    @Test
    void positionalReadsDoNotWaitForASequentialReadHoldingTheStreamLock() throws Exception {
        CountDownLatch blockedInRead = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger streams = new AtomicInteger();
        StubS3Client client =
                new StubS3Client(
                        DATA,
                        Integer.MAX_VALUE,
                        (data, offset, maxAvailable) ->
                                streams.getAndIncrement() == 0
                                        ? new BlockingTrackingInputStream(
                                                data, offset, blockedInRead, release)
                                        : new TrackingInputStream(data, offset, maxAvailable));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            Future<Integer> sequential = executor.submit(() -> in.read());
            assertThat(blockedInRead.await(10, TimeUnit.SECONDS)).isTrue();

            ByteBuffer buffer = ByteBuffer.allocate(10);
            Future<Integer> positional = executor.submit(() -> in.read(40, buffer));

            assertThat(positional.get(10, TimeUnit.SECONDS)).isEqualTo(10);
            assertThat(bytesOf(buffer, 0, 10)).isEqualTo(slice(40, 50));

            release.countDown();
            assertThat(sequential.get(10, TimeUnit.SECONDS)).isEqualTo(0);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentPositionalReadsEachGetTheirOwnBytes() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        int threads = 8;
        int readsPerThread = 100;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            List<Future<Void>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int seed = t;
                futures.add(
                        executor.submit(
                                () -> {
                                    Random random = new Random(seed);
                                    for (int i = 0; i < readsPerThread; i++) {
                                        int position = random.nextInt(DATA.length - 1);
                                        int length = 1 + random.nextInt(DATA.length - position - 1);
                                        ByteBuffer buffer = ByteBuffer.allocate(length);
                                        assertThat(in.read(position, buffer)).isEqualTo(length);
                                        assertThat(bytesOf(buffer, 0, length))
                                                .isEqualTo(slice(position, position + length));
                                    }
                                    return null;
                                }));
            }
            for (Future<Void> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
            assertThat(client.getObjectCalls()).isEqualTo(threads * readsPerThread);
            assertThat(in.getPos()).isZero();
        } finally {
            executor.shutdownNow();
        }
    }

    /** A stream whose first read announces itself and then blocks until released. */
    private static final class BlockingTrackingInputStream extends TrackingInputStream {
        private final CountDownLatch blockedInRead;
        private final CountDownLatch release;

        BlockingTrackingInputStream(
                byte[] data, int offset, CountDownLatch blockedInRead, CountDownLatch release) {
            super(data, offset);
            this.blockedInRead = blockedInRead;
            this.release = release;
        }

        @Override
        public int read() {
            blockUntilReleased();
            return super.read();
        }

        @Override
        public int read(byte[] b, int off, int len) {
            blockUntilReleased();
            return super.read(b, off, len);
        }

        private void blockUntilReleased() {
            blockedInRead.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    // --- sequential ByteBuffer reads: ByteBufferReadable#read(ByteBuffer) ---

    @Test
    void sequentialByteBufferReadAdvancesPosition() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.seek(10);
            ByteBuffer buffer = ByteBuffer.allocate(5);

            assertThat(in.read(buffer)).isEqualTo(5);

            assertThat(bytesOf(buffer, 0, 5)).isEqualTo(slice(10, 15));
            assertThat(buffer.position()).isEqualTo(5);
            assertThat(in.getPos()).isEqualTo(15);

            buffer.clear();
            assertThat(in.read(buffer)).isEqualTo(5);
            assertThat(bytesOf(buffer, 0, 5)).isEqualTo(slice(15, 20));
            assertThat(in.getPos()).isEqualTo(20);
        }
    }

    @Test
    void sequentialByteBufferReadIntoDirectBuffer() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocateDirect(16);

            assertThat(in.read(buffer)).isEqualTo(16);

            assertThat(bytesOf(buffer, 0, 16)).isEqualTo(slice(0, 16));
            assertThat(in.getPos()).isEqualTo(16);
        }
    }

    @Test
    void sequentialByteBufferReadFillsHeapBufferAcrossShortReads() throws Exception {
        StubS3Client client =
                new StubS3Client(LARGE_DATA, Integer.MAX_VALUE, TricklingInputStream::new);
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, LARGE_DATA.length)) {
            in.seek(500);
            ByteBuffer buffer = ByteBuffer.allocate(5_000);

            assertThat(in.read(buffer)).isEqualTo(5_000);

            assertThat(bytesOf(buffer, 0, 5_000))
                    .isEqualTo(Arrays.copyOfRange(LARGE_DATA, 500, 5_500));
            assertThat(in.getPos()).isEqualTo(5_500);
        }
    }

    @Test
    void sequentialByteBufferReadFillsDirectBufferLargerThanOneCopyChunk() throws Exception {
        StubS3Client client =
                new StubS3Client(LARGE_DATA, Integer.MAX_VALUE, TricklingInputStream::new);
        try (NativeS3InputStream in =
                new NativeS3InputStream(client, BUCKET, KEY, LARGE_DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocateDirect(150_000);

            assertThat(in.read(buffer)).isEqualTo(150_000);

            assertThat(bytesOf(buffer, 0, 150_000))
                    .isEqualTo(Arrays.copyOfRange(LARGE_DATA, 0, 150_000));
            assertThat(in.getPos()).isEqualTo(150_000);
        }
    }

    @Test
    void sequentialByteBufferReadStopsAtEndOfObject() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            in.seek(250);
            ByteBuffer buffer = ByteBuffer.allocate(20);

            assertThat(in.read(buffer)).isEqualTo(6);
            assertThat(bytesOf(buffer, 0, 6)).isEqualTo(slice(250, 256));
            assertThat(in.read(buffer)).isEqualTo(-1);
            assertThat(in.getPos()).isEqualTo(DATA.length);
        }
    }

    @Test
    void sequentialByteBufferReadWithNoRemainingSpaceReturnsZero() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            ByteBuffer buffer = ByteBuffer.allocate(4);
            buffer.position(4);

            assertThat(in.read(buffer)).isZero();
            assertThat(client.getObjectCalls()).isZero();
        }
    }

    @Test
    void sequentialByteBufferReadOnClosedStreamFails() throws Exception {
        NativeS3InputStream in =
                new NativeS3InputStream(new StubS3Client(DATA), BUCKET, KEY, DATA.length);
        in.close();

        assertThatThrownBy(() -> in.read(ByteBuffer.allocate(1)))
                .isInstanceOf(IOException.class)
                .hasMessage("Stream is closed");
    }

    // --- argument validation ---

    @Test
    void rejectsInvalidArguments() throws Exception {
        StubS3Client client = new StubS3Client(DATA);
        try (NativeS3InputStream in = new NativeS3InputStream(client, BUCKET, KEY, DATA.length)) {
            assertThatThrownBy(() -> in.read(null, 0, 1)).isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> in.read(new byte[5], -1, 1))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> in.read(new byte[5], 0, 6))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> in.seek(-1))
                    .isInstanceOf(EOFException.class)
                    .hasMessageContaining("negative");
            assertThat(in.read(new byte[5], 0, 0)).isZero();
        }
        NativeS3InputStream closed = new NativeS3InputStream(client, BUCKET, KEY, DATA.length);
        closed.close();
        assertThatThrownBy(closed::read).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> closed.read(new byte[1], 0, 1)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> closed.seek(0)).isInstanceOf(IOException.class);
        assertThatThrownBy(closed::available).isInstanceOf(IOException.class);
    }
}
