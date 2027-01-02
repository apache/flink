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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.ByteBufferReadable;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.fs.RecoverableFsDataOutputStream;
import org.apache.flink.core.fs.RecoverableWriter;
import org.apache.flink.core.testutils.AllCallbackWrapper;
import org.apache.flink.core.testutils.TestContainerExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Exercises native S3 filesystem operations directly. Tests that send requests run with the default
 * HTTP client and with the CRT client.
 */
class NativeS3FileSystemITCase {

    @RegisterExtension
    private static final AllCallbackWrapper<TestContainerExtension<SeaweedFsNativeS3TestContainer>>
            SEAWEEDFS_EXTENSION =
                    new AllCallbackWrapper<>(
                            new TestContainerExtension<>(SeaweedFsNativeS3TestContainer::new));

    private NativeS3FileSystem fs;

    private static SeaweedFsNativeS3TestContainer container() {
        return SEAWEEDFS_EXTENSION.getCustomExtension().getTestContainer();
    }

    private void createFs(boolean crtEnabled) throws Exception {
        createFs(crtEnabled, NativeS3FileSystemFactory.DELETE_BATCH_ENABLED.defaultValue());
    }

    private void createFs(boolean crtEnabled, boolean batchingEnabled) throws Exception {
        final Configuration config = new Configuration();
        container().setS3ConfigOptions(config);
        config.set(NativeS3FileSystemFactory.CRT_ENABLED, crtEnabled);
        config.set(NativeS3FileSystemFactory.DELETE_BATCH_ENABLED, batchingEnabled);

        final NativeS3FileSystemFactory factory = new NativeS3FileSystemFactory();
        factory.configure(config);
        fs = (NativeS3FileSystem) factory.create(URI.create(bucketUri() + "/"));
    }

    @AfterEach
    void closeFs() throws Exception {
        if (fs != null) {
            fs.closeAsync().get();
        }
    }

    @ParameterizedTest(name = "crt={0}")
    @ValueSource(booleans = {false, true})
    void testWriteReadAndStat(boolean crtEnabled) throws Exception {
        createFs(crtEnabled);
        final Path file = path("dir/" + UUID.randomUUID() + ".txt");
        final byte[] data = "hello seaweedfs".getBytes(StandardCharsets.UTF_8);
        write(file, data);

        assertThat(fs.exists(file)).isTrue();
        assertThat(fs.getFileStatus(file).getLen()).isEqualTo(data.length);
        assertThat(read(file, data.length)).isEqualTo(data);
    }

    @ParameterizedTest(name = "crt={0}")
    @ValueSource(booleans = {false, true})
    void testListRenameDelete(boolean crtEnabled) throws Exception {
        createFs(crtEnabled);
        final String dir = "listdir-" + UUID.randomUUID();
        final Path a = path(dir + "/a.txt");
        final Path b = path(dir + "/b.txt");
        write(a, "a".getBytes(StandardCharsets.UTF_8));
        write(b, "b".getBytes(StandardCharsets.UTF_8));

        final FileStatus[] listed = fs.listStatus(path(dir));
        assertThat(listed)
                .extracting(status -> status.getPath().getName())
                .containsExactlyInAnyOrder("a.txt", "b.txt");

        final Path renamed = path(dir + "/c.txt");
        assertThat(fs.rename(a, renamed)).isTrue();
        assertThat(fs.exists(a)).isFalse();
        assertThat(fs.exists(renamed)).isTrue();

        assertThat(fs.delete(path(dir), true)).isTrue();
        assertThat(fs.exists(renamed)).isFalse();
    }

    @ParameterizedTest(name = "crt={0}")
    @ValueSource(booleans = {false, true})
    void testPositionalReadsFetchBoundedRanges(boolean crtEnabled) throws Exception {
        createFs(crtEnabled);
        final Path file = path("positional-" + UUID.randomUUID() + ".bin");
        final byte[] data = new byte[1024 * 1024];
        new Random(42).nextBytes(data);
        write(file, data);

        try (FSDataInputStream in = fs.open(file)) {
            assertThat(in).isInstanceOf(ByteBufferReadable.class);
            final ByteBufferReadable positional = (ByteBufferReadable) in;
            in.seek(7);

            assertPositionalRead(positional, data, 0, 4096);
            assertPositionalRead(positional, data, 123_457, 65_536);
            assertPositionalRead(positional, data, data.length - 1, 1);
            assertPositionalRead(positional, data, 0, data.length);

            // A read crossing the end of the object returns the bytes up to it.
            final ByteBuffer tail = ByteBuffer.allocate(100);
            assertThat(positional.read(data.length - 40, tail)).isEqualTo(40);
            assertThat(Arrays.copyOf(tail.array(), 40))
                    .isEqualTo(Arrays.copyOfRange(data, data.length - 40, data.length));

            assertThat(positional.read(data.length, ByteBuffer.allocate(10))).isEqualTo(-1);

            // Positional reads leave the position of the sequential stream untouched.
            assertThat(in.getPos()).isEqualTo(7);
            assertThat(in.read()).isEqualTo(data[7] & 0xFF);
        }
    }

    @ParameterizedTest(name = "crt={0}")
    @ValueSource(booleans = {false, true})
    void testConcurrentPositionalReadsOnOneStream(boolean crtEnabled) throws Exception {
        createFs(crtEnabled);
        final Path file = path("positional-concurrent-" + UUID.randomUUID() + ".bin");
        final byte[] data = new byte[512 * 1024];
        new Random(7).nextBytes(data);
        write(file, data);

        final int threads = 4;
        final ExecutorService executor = Executors.newFixedThreadPool(threads);
        try (FSDataInputStream in = fs.open(file)) {
            final ByteBufferReadable positional = (ByteBufferReadable) in;
            final List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final Random random = new Random(t);
                futures.add(
                        executor.submit(
                                () -> {
                                    for (int i = 0; i < 20; i++) {
                                        final int length = 1 + random.nextInt(64 * 1024);
                                        final int position =
                                                random.nextInt(data.length - length + 1);
                                        assertPositionalRead(positional, data, position, length);
                                    }
                                    return null;
                                }));
            }
            for (Future<?> future : futures) {
                future.get(60, TimeUnit.SECONDS);
            }
            assertThat(in.getPos()).isZero();
        } finally {
            executor.shutdownNow();
        }
    }

    private static void assertPositionalRead(
            ByteBufferReadable in, byte[] data, int position, int length) throws Exception {
        final ByteBuffer buffer = ByteBuffer.allocate(length);
        assertThat(in.read(position, buffer)).isEqualTo(length);
        assertThat(buffer.position()).isEqualTo(length);
        assertThat(buffer.array()).isEqualTo(Arrays.copyOfRange(data, position, position + length));
    }

    @Test
    void testMkdirsDoesNotThrowOnObjectStore() throws Exception {
        createFs(false);
        // S3 has no real directories, so mkdirs() on an object store is a no-op that must not
        // throw, even though nothing is actually created.
        assertThatCode(() -> fs.mkdirs(path("mkdir-" + UUID.randomUUID())))
                .doesNotThrowAnyException();
    }

    private static Stream<Arguments> crtAndBatching() {
        return Stream.of(
                Arguments.of(false, false),
                Arguments.of(false, true),
                Arguments.of(true, false),
                Arguments.of(true, true));
    }

    @ParameterizedTest(name = "crt={0}, batching={1}")
    @MethodSource("crtAndBatching")
    void testRecursiveDeleteManyFiles(boolean crtEnabled, boolean batchingEnabled)
            throws Exception {
        createFs(crtEnabled, batchingEnabled);

        final String dir = "bulk-delete-" + UUID.randomUUID();
        final int numFiles = 25;
        for (int i = 0; i < numFiles; i++) {
            write(
                    path(dir + "/file-" + i + ".txt"),
                    ("data-" + i).getBytes(StandardCharsets.UTF_8));
        }

        assertThat(fs.listStatus(path(dir))).hasSize(numFiles);
        assertThat(fs.delete(path(dir), true)).isTrue();
        assertThat(fs.exists(path(dir))).isFalse();
    }

    @ParameterizedTest(name = "crt={0}")
    @ValueSource(booleans = {false, true})
    void testRecoverableWriterMultipartCommit(boolean crtEnabled) throws Exception {
        createFs(crtEnabled);
        final Path file = path("recoverable-" + UUID.randomUUID() + ".bin");
        // Bigger than the S3 multipart minimum part size so the commit exercises a real
        // multipart upload rather than a single-shot put.
        final byte[] data =
                payload((int) NativeS3FileSystemFactory.S3_MULTIPART_MIN_PART_SIZE + (1024 * 1024));

        final RecoverableWriter writer = fs.createRecoverableWriter();
        final RecoverableFsDataOutputStream out = writer.open(file);
        out.write(data);
        out.persist();
        out.closeForCommit().commit();

        assertThat(fs.getFileStatus(file).getLen()).isEqualTo(data.length);
        assertThat(read(file, data.length)).isEqualTo(data);
    }

    private static String bucketUri() {
        return container().getS3UriForDefaultBucket();
    }

    private static Path path(String name) {
        return new Path(bucketUri() + "/" + name);
    }

    private void write(Path path, byte[] data) throws Exception {
        try (FSDataOutputStream out = fs.create(path, FileSystem.WriteMode.OVERWRITE)) {
            out.write(data);
        }
    }

    private byte[] read(Path path, int length) throws Exception {
        final byte[] target = new byte[length];
        try (FSDataInputStream in = fs.open(path)) {
            int offset = 0;
            while (offset < length) {
                final int read = in.read(target, offset, length - offset);
                if (read <= 0) {
                    // read == 0 is treated as EOF.
                    // To avoid spinning without progress just breakout.
                    break;
                }
                offset += read;
            }
            assertThat(offset).isEqualTo(length);
        }
        return target;
    }

    private static byte[] payload(int size) {
        final byte[] data = new byte[size];
        for (int i = 0; i < size; i++) {
            data[i] = (byte) (i % 127);
        }
        return data;
    }
}
