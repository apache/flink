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

package org.apache.flink.changelog.fs;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.FileSystemFactory;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.fs.local.LocalFileSystem;
import org.apache.flink.core.plugin.TestingPluginManager;
import org.apache.flink.core.testutils.CommonTestUtils;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.util.IOUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Collections.singletonMap;
import static org.apache.flink.changelog.fs.FsStateChangelogOptions.CACHE_IDLE_TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** {@link ChangelogStreamHandleReaderWithCache} test. */
class ChangelogStreamHandleReaderWithCacheTest {

    @TempDir java.nio.file.Path tempFolder;

    @Test
    void testCloseStreamTwice() throws Exception {
        String tempFolderPath = tempFolder.toUri().getPath();

        registerFileSystem(
                new LocalFileSystem() {
                    @Override
                    public boolean isDistributedFS() {
                        return true;
                    }
                },
                tempFolder.toUri().getScheme());

        byte[] data = {0x00}; // not compressed, empty data
        Path handlePath = new Path(tempFolderPath, UUID.randomUUID().toString());
        FileStateHandle stateHandle = prepareFileStateHandle(handlePath, data);

        Configuration configuration = new Configuration();
        configuration.set(CACHE_IDLE_TIMEOUT, Duration.ofDays(365)); // cache forever
        configuration.set(CoreOptions.TMP_DIRS, tempFolderPath);

        try (ChangelogStreamHandleReaderWithCache reader =
                new ChangelogStreamHandleReaderWithCache(configuration)) {

            DataInputStream inputStream = reader.openAndSeek(stateHandle, 0L);

            inputStream.close();
            inputStream.close(); // close twice

            reader.openAndSeek(stateHandle, 0L); // should not throw FileNotFoundException
        }
    }

    @Test
    void testFailedDownloadDeletesPartialCacheFile() throws Exception {
        registerDistributedFileSystem();
        FileStateHandle stateHandle =
                spy(
                        prepareFileStateHandle(
                                new Path(tempFolder.toUri().getPath(), "state"),
                                new byte[] {0, 1, 2}));
        FSDataInputStream source = mock(FSDataInputStream.class);
        IOException failure = new IOException("Failed to read changelog");
        when(source.read(any(byte[].class), anyInt(), anyInt()))
                .thenAnswer(
                        invocation -> {
                            byte[] buffer = invocation.getArgument(0);
                            int offset = invocation.getArgument(1);
                            int length = invocation.getArgument(2);
                            Arrays.fill(buffer, offset, offset + length, (byte) 1);
                            buffer[offset] = 0; // uncompressed stream
                            return length;
                        })
                .thenAnswer(
                        invocation -> {
                            assertThat(cacheDirectory().listFiles())
                                    .singleElement()
                                    .satisfies(file -> assertThat(file.length()).isPositive());
                            throw failure;
                        });
        doReturn(source).doCallRealMethod().when(stateHandle).openInputStream();

        try (ChangelogStreamHandleReaderWithCache reader =
                new ChangelogStreamHandleReaderWithCache(
                        cacheConfiguration(Duration.ofDays(365)))) {
            assertThatThrownBy(() -> reader.openAndSeek(stateHandle, 0L))
                    .isInstanceOf(RuntimeException.class)
                    .hasCause(failure);
            verify(source).close();
            // Check before closing the reader so shutdown cannot mask a cache leak.
            assertThat(cacheDirectory().list()).isEmpty();

            try (DataInputStream stream = reader.openAndSeek(stateHandle, 0L)) {
                assertThat(stream.read()).isEqualTo(1);
                assertThat(stream.read()).isEqualTo(2);
                assertThat(stream.read()).isEqualTo(-1);
            }
        }
    }

    @Test
    void testFailedSeekClosesFileAndEvictsCacheEntry() throws Exception {
        registerDistributedFileSystem();
        FileStateHandle stateHandle =
                prepareFileStateHandle(
                        new Path(tempFolder.toUri().getPath(), "state"), new byte[] {0, 1, 2});
        FileChannel channel = mock(FileChannel.class);
        IOException failure = new IOException("Failed to position cached file");
        when(channel.position(1L)).thenThrow(failure);
        AtomicReference<FileInputStream> openedStream = new AtomicReference<>();

        try (ChangelogStreamHandleReaderWithCache reader =
                new ChangelogStreamHandleReaderWithCache(cacheConfiguration(Duration.ZERO)) {
                    @Override
                    FileInputStream openCacheFile(File file) throws IOException {
                        FileInputStream stream =
                                new FileInputStream(file) {
                                    @Override
                                    public FileChannel getChannel() {
                                        return channel;
                                    }
                                };
                        openedStream.set(stream);
                        return stream;
                    }
                }) {
            try {
                assertThatThrownBy(() -> reader.openAndSeek(stateHandle, 1L)).isSameAs(failure);
                verify(channel).position(1L);
                assertThat(openedStream.get()).isNotNull();
                assertThat(openedStream.get().getFD().valid()).isFalse();
                waitForCacheEviction();
            } finally {
                if (openedStream.get() != null) {
                    openedStream.get().close();
                }
            }
        }
    }

    @Test
    void testFailedOpenEvictsCacheEntry() throws Exception {
        registerDistributedFileSystem();
        FileStateHandle stateHandle =
                prepareFileStateHandle(
                        new Path(tempFolder.toUri().getPath(), "state"), new byte[] {0, 1, 2});
        IOException failure = new IOException("Failed to open cached file");

        try (ChangelogStreamHandleReaderWithCache reader =
                new ChangelogStreamHandleReaderWithCache(cacheConfiguration(Duration.ZERO)) {
                    @Override
                    FileInputStream openCacheFile(File file) throws IOException {
                        assertThat(file).isFile();
                        throw failure;
                    }
                }) {
            assertThatThrownBy(() -> reader.openAndSeek(stateHandle, 0L)).isSameAs(failure);
            waitForCacheEviction();
        }
    }

    private File cacheDirectory() {
        return tempFolder.resolve("dstl-cache-file").toFile();
    }

    private void waitForCacheEviction() throws Exception {
        CommonTestUtils.waitUtil(
                () -> {
                    String[] files = cacheDirectory().list();
                    return files != null && files.length == 0;
                },
                Duration.ofSeconds(10),
                "Cache file was not evicted after the failed open or seek");
    }

    private Configuration cacheConfiguration(Duration idleTimeout) {
        Configuration configuration = new Configuration();
        configuration.set(CACHE_IDLE_TIMEOUT, idleTimeout);
        configuration.set(CoreOptions.TMP_DIRS, tempFolder.toUri().getPath());
        return configuration;
    }

    private void registerDistributedFileSystem() {
        registerFileSystem(
                new LocalFileSystem() {
                    @Override
                    public boolean isDistributedFS() {
                        return true;
                    }
                },
                tempFolder.toUri().getScheme());
    }

    private FileStateHandle prepareFileStateHandle(Path path, byte[] data) throws IOException {
        try (InputStream inputStream = new ByteArrayInputStream(data);
                OutputStream outputStream =
                        path.getFileSystem().create(path, FileSystem.WriteMode.OVERWRITE)) {

            IOUtils.copyBytes(inputStream, outputStream);
        }
        return new FileStateHandle(path, data.length);
    }

    private static void registerFileSystem(FileSystem fs, String scheme) {
        FileSystem.initialize(
                new Configuration(),
                new TestingPluginManager(
                        singletonMap(
                                FileSystemFactory.class,
                                Collections.singleton(
                                                new FileSystemFactory() {
                                                    @Override
                                                    public FileSystem create(URI fsUri) {
                                                        return fs;
                                                    }

                                                    @Override
                                                    public String getScheme() {
                                                        return scheme;
                                                    }
                                                })
                                        .iterator())));
    }
}
