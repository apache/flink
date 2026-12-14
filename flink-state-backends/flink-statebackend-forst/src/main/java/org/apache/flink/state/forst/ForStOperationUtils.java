/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.state.forst;

import org.apache.flink.configuration.ConfigConstants;
import org.apache.flink.core.fs.ICloseableRegistry;
import org.apache.flink.runtime.execution.CancelTaskException;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.memory.OpaqueMemoryResource;
import org.apache.flink.runtime.state.RegisteredKeyValueStateBackendMetaInfo;
import org.apache.flink.runtime.state.RegisteredStateMetaInfoBase;
import org.apache.flink.state.forst.sync.ForStIteratorWrapper;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.IOUtils;
import org.apache.flink.util.OperatingSystem;
import org.apache.flink.util.Preconditions;

import org.forstdb.AbstractSlice;
import org.forstdb.ColumnFamilyDescriptor;
import org.forstdb.ColumnFamilyHandle;
import org.forstdb.ColumnFamilyOptions;
import org.forstdb.DBOptions;
import org.forstdb.ExportImportFilesMetaData;
import org.forstdb.ImportColumnFamilyOptions;
import org.forstdb.ReadOptions;
import org.forstdb.RocksDB;
import org.forstdb.RocksDBException;
import org.forstdb.Slice;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Utils for ForSt Operations. */
public class ForStOperationUtils {

    private static final Logger LOG = LoggerFactory.getLogger(ForStOperationUtils.class);

    /**
     * The name of the merge operator in ForSt. Do not change except you know exactly what you do.
     */
    public static final String MERGE_OPERATOR_NAME = "stringappendtest";

    public static RocksDB openDB(
            String path,
            List<ColumnFamilyDescriptor> stateColumnFamilyDescriptors,
            List<ColumnFamilyHandle> stateColumnFamilyHandles,
            ColumnFamilyOptions columnFamilyOptions,
            DBOptions dbOptions)
            throws IOException {
        List<ColumnFamilyDescriptor> columnFamilyDescriptors =
                new ArrayList<>(1 + stateColumnFamilyDescriptors.size());

        // we add the required descriptor for the default CF in FIRST position, see
        // https://github.com/facebook/rocksdb/wiki/RocksJava-Basics#opening-a-database-with-column-families
        columnFamilyDescriptors.add(
                new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, columnFamilyOptions));
        columnFamilyDescriptors.addAll(stateColumnFamilyDescriptors);

        RocksDB dbRef;

        try {
            dbRef =
                    RocksDB.open(
                            Preconditions.checkNotNull(dbOptions),
                            Preconditions.checkNotNull(path),
                            columnFamilyDescriptors,
                            stateColumnFamilyHandles);
        } catch (RocksDBException e) {
            IOUtils.closeQuietly(columnFamilyOptions);
            columnFamilyDescriptors.forEach((cfd) -> IOUtils.closeQuietly(cfd.getOptions()));

            // improve error reporting on Windows
            throwExceptionIfPathLengthExceededOnWindows(path, e);

            throw new IOException("Error while opening ForSt instance.", e);
        }

        // requested + default CF
        Preconditions.checkState(
                1 + stateColumnFamilyDescriptors.size() == stateColumnFamilyHandles.size(),
                "Not all requested column family handles have been created");
        return dbRef;
    }

    private static ColumnFamilyHandle createColumnFamily(
            ColumnFamilyDescriptor columnDescriptor,
            RocksDB db,
            List<ExportImportFilesMetaData> importFilesMetaData,
            ICloseableRegistry cancelStreamRegistryForRestore)
            throws RocksDBException, InterruptedException {
        if (Thread.currentThread().isInterrupted()) {
            // abort recovery if the task thread was already interrupted
            // e.g. because the task was cancelled
            throw new InterruptedException("The thread was interrupted, aborting recovery");
        } else if (cancelStreamRegistryForRestore.isClosed()) {
            throw new CancelTaskException("The stream was closed, aborting recovery");
        }

        if (importFilesMetaData.isEmpty()) {
            return db.createColumnFamily(columnDescriptor);
        } else {
            try (ImportColumnFamilyOptions importColumnFamilyOptions =
                    new ImportColumnFamilyOptions().setMoveFiles(true)) {
                return db.createColumnFamilyWithImport(
                        columnDescriptor, importColumnFamilyOptions, importFilesMetaData);
            }
        }
    }

    public static ColumnFamilyOptions createColumnFamilyOptions(
            Function<String, ColumnFamilyOptions> columnFamilyOptionsFactory, String stateName) {

        // ensure that we use the right merge operator, because other code relies on this
        return columnFamilyOptionsFactory
                .apply(stateName)
                .setMergeOperatorName(MERGE_OPERATOR_NAME);
    }

    @Nullable
    public static OpaqueMemoryResource<ForStSharedResources> allocateSharedCachesIfConfigured(
            ForStMemoryConfiguration jobMemoryConfig,
            Environment env,
            double memoryFraction,
            Logger logger,
            ForStMemoryControllerUtils.ForStMemoryFactory forStMemoryFactory)
            throws IOException {

        try {
            ForStSharedResourcesFactory factory =
                    ForStSharedResourcesFactory.from(jobMemoryConfig, env);
            if (factory == null) {
                return null;
            }

            return factory.create(jobMemoryConfig, env, memoryFraction, logger, forStMemoryFactory);

        } catch (Exception e) {
            throw new IOException("Failed to acquire shared cache resource for ForSt", e);
        }
    }

    public static ForStIteratorWrapper getForStIterator(
            RocksDB db, ColumnFamilyHandle columnFamilyHandle, ReadOptions readOptions) {
        return new ForStIteratorWrapper(db.newIterator(columnFamilyHandle, readOptions));
    }

    /**
     * Creates an iterator that stops at the end of the key range starting with {@code prefix}.
     *
     * <p>Without the bound, a seek that finds no live key under the prefix keeps reading into
     * neighboring key ranges, possibly through many tombstones, before it reports the end. For a
     * map with prefix {@code [0x12, 0x34]}, the bound {@code [0x12, 0x35]} stops the iterator
     * before the next map's keys. The prefix only sets the bound; callers still position the
     * iterator with {@code seek}.
     *
     * <p>The iterator uses a private copy of {@code readOptions} with the upper bound set,
     * auto-prefix mode enabled, and {@code prefixSameAsStart} and any lower bound cleared. The
     * caller's options are not modified. If the prefix has no exclusive upper bound (see {@code
     * getPrefixEnd}), the caller's options are used as they are and the iterator is unbounded: no
     * key outside such a prefix can follow it, so nothing extra is visited.
     *
     * <p>Code that creates an iterator per state access can use a {@code
     * ForStPrefixBoundedIteratorFactory} to reuse the native upper-bound slice and the bounded read
     * options.
     */
    public static ForStIteratorWrapper getForStIteratorBoundedByPrefix(
            RocksDB db,
            ColumnFamilyHandle columnFamilyHandle,
            ReadOptions readOptions,
            byte[] prefix) {
        final byte[] prefixEnd = getPrefixEnd(prefix);
        if (prefixEnd == null) {
            return getForStIterator(db, columnFamilyHandle, readOptions);
        }

        final Slice upperBound = new Slice(prefixEnd);
        ReadOptions boundedReadOptions = null;
        try {
            boundedReadOptions = copyForPrefixBoundedIterators(readOptions, upperBound);
            return new ForStIteratorWrapper(
                    db.newIterator(columnFamilyHandle, boundedReadOptions),
                    boundedReadOptions,
                    upperBound);
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(boundedReadOptions);
            IOUtils.closeQuietly(upperBound);
            throw e;
        }
    }

    /**
     * Copies {@code readOptions} for an iterator bounded by a key prefix. The caller owns both the
     * copy and the upper bound.
     */
    public static ReadOptions copyForPrefixBoundedIterators(
            ReadOptions readOptions, AbstractSlice<?> upperBound) {
        final ReadOptions boundedReadOptions = new ReadOptions(readOptions);
        try {
            // Auto-prefix mode is needed because, with a prefix extractor configured, the default
            // seek mode honors the upper bound only if it shares the seek key's extracted prefix.
            boundedReadOptions.setAutoPrefixMode(true);
            // prefix_same_as_start would invalidate the iterator as soon as the extracted prefix
            // changes. With an extractor longer than the seek prefix that happens inside the map
            // or key group, or immediately for the initial seek from the bare prefix. Neither
            // auto_prefix_mode nor total_order_seek disables it, so it is cleared on the copy.
            boundedReadOptions.setPrefixSameAsStart(false);
            // The seek key is the lower end of every bounded scan. A configured lower bound above
            // it would silently skip entries, so the copy carries none.
            boundedReadOptions.setIterateLowerBound(null);
            boundedReadOptions.setIterateUpperBound(upperBound);
            return boundedReadOptions;
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(boundedReadOptions);
            throw e;
        }
    }

    /**
     * Creates default read options for an iterator bounded by a key prefix. The caller owns both
     * the options and the upper bound.
     *
     * <p>They differ from a bounded copy of default read options only in what they skip: new read
     * options have neither {@code prefixSameAsStart} nor a lower bound to clear.
     */
    static ReadOptions createForPrefixBoundedIterators(AbstractSlice<?> upperBound) {
        final ReadOptions boundedReadOptions = new ReadOptions();
        try {
            // See copyForPrefixBoundedIterators for why auto-prefix mode is needed.
            boundedReadOptions.setAutoPrefixMode(true);
            boundedReadOptions.setIterateUpperBound(upperBound);
            return boundedReadOptions;
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(boundedReadOptions);
            throw e;
        }
    }

    /**
     * Returns the exclusive upper bound of a scan over all keys that start with {@code prefix}, or
     * {@code null} if the scan needs no upper bound. A scan from {@code prefix} up to this bound
     * visits exactly the keys that start with {@code prefix}.
     *
     * <p>The bound is the smallest key that is greater than every key starting with the prefix.
     * ForSt compares keys as unsigned bytes, so incrementing the last byte of the prefix gives that
     * key. A {@code 0xFF} byte cannot be incremented, so trailing {@code 0xFF} bytes are dropped
     * first and the byte before them is incremented. Examples:
     *
     * <ul>
     *   <li>{@code [0x12, 0x34]} gives {@code [0x12, 0x35]}.
     *   <li>{@code [0x12, 0x7F]} gives {@code [0x12, 0x80]}, which is greater because bytes compare
     *       as unsigned.
     *   <li>{@code [0x12, 0xFE, 0xFF]} gives {@code [0x12, 0xFF]}.
     *   <li>{@code [0x12, 0xFF, 0xFF]} gives {@code [0x13]}.
     *   <li>{@code [0xFF, 0xFF]} and the empty prefix give {@code null}: every key at or after such
     *       a prefix starts with it, so no key outside the prefix can follow it.
     * </ul>
     */
    @Nullable
    public static byte[] getPrefixEnd(byte[] prefix) {
        final int length = getPrefixEndLength(prefix);
        if (length == 0) {
            return null;
        }
        final byte[] prefixEnd = Arrays.copyOf(prefix, length);
        ++prefixEnd[length - 1];
        return prefixEnd;
    }

    /**
     * Returns the length of the key that {@link #getPrefixEnd} returns, or zero if there is none.
     * That key is the prefix cut to this length, with its last byte incremented. See {@link
     * #getPrefixEnd} for more information.
     */
    public static int getPrefixEndLength(byte[] prefix) {
        int length = prefix.length;
        while (length > 0 && prefix[length - 1] == (byte) 0xFF) {
            --length;
        }
        return length;
    }

    public static void addColumnFamilyOptionsToCloseLater(
            List<ColumnFamilyOptions> columnFamilyOptions, ColumnFamilyHandle columnFamilyHandle) {
        try {
            // IMPORTANT NOTE: Do not call ColumnFamilyHandle#getDescriptor() just to judge if it
            // return null and then call it again when it return is not null. That will cause
            // task manager native memory used by RocksDB can't be released timely after job
            // restart.
            // The problem can find in : https://issues.apache.org/jira/browse/FLINK-21986
            if (columnFamilyHandle != null) {
                ColumnFamilyDescriptor columnFamilyDescriptor = columnFamilyHandle.getDescriptor();
                if (columnFamilyDescriptor != null) {
                    columnFamilyOptions.add(columnFamilyDescriptor.getOptions());
                }
            }
        } catch (RocksDBException e) {
            // ignore
        }
    }

    /**
     * Creates a state info from a new meta info to use with a k/v state.
     *
     * <p>Creates the column family for the state. Sets TTL compaction filter if {@code
     * ttlCompactFiltersManager} is not {@code null}.
     *
     * @param importFilesMetaData if not empty, we import the files specified in the metadata to the
     *     column family.
     */
    public static ForStKvStateInfo createStateInfo(
            RegisteredStateMetaInfoBase metaInfoBase,
            RocksDB db,
            Function<String, ColumnFamilyOptions> columnFamilyOptionsFactory,
            @Nullable ForStDBTtlCompactFiltersManager ttlCompactFiltersManager,
            @Nullable Long writeBufferManagerCapacity,
            List<ExportImportFilesMetaData> importFilesMetaData,
            ICloseableRegistry cancelStreamRegistryForRestore) {

        ColumnFamilyDescriptor columnFamilyDescriptor =
                createColumnFamilyDescriptor(
                        metaInfoBase,
                        columnFamilyOptionsFactory,
                        ttlCompactFiltersManager,
                        writeBufferManagerCapacity);

        try {
            ColumnFamilyHandle columnFamilyHandle =
                    createColumnFamily(
                            columnFamilyDescriptor,
                            db,
                            importFilesMetaData,
                            cancelStreamRegistryForRestore);
            return new ForStKvStateInfo(columnFamilyHandle, metaInfoBase);
        } catch (Exception ex) {
            IOUtils.closeQuietly(columnFamilyDescriptor.getOptions());
            throw new FlinkRuntimeException("Error creating ColumnFamilyHandle.", ex);
        }
    }

    /**
     * Create RocksDB-backed KV-state, including RocksDB ColumnFamily.
     *
     * @param cancelStreamRegistryForRestore {@link ICloseableRegistry#close closing} it interrupts
     *     KV state creation
     */
    public static ForStKvStateInfo createStateInfo(
            RegisteredStateMetaInfoBase metaInfoBase,
            RocksDB db,
            Function<String, ColumnFamilyOptions> columnFamilyOptionsFactory,
            @Nullable ForStDBTtlCompactFiltersManager ttlCompactFiltersManager,
            @Nullable Long writeBufferManagerCapacity,
            ICloseableRegistry cancelStreamRegistryForRestore) {
        return createStateInfo(
                metaInfoBase,
                db,
                columnFamilyOptionsFactory,
                ttlCompactFiltersManager,
                writeBufferManagerCapacity,
                Collections.emptyList(),
                cancelStreamRegistryForRestore);
    }

    /**
     * Creates a column descriptor for a state column family.
     *
     * <p>Sets TTL compaction filter if {@code ttlCompactFiltersManager} is not {@code null}.
     */
    public static ColumnFamilyDescriptor createColumnFamilyDescriptor(
            RegisteredStateMetaInfoBase metaInfoBase,
            Function<String, ColumnFamilyOptions> columnFamilyOptionsFactory,
            @Nullable ForStDBTtlCompactFiltersManager ttlCompactFiltersManager,
            @Nullable Long writeBufferManagerCapacity) {

        byte[] nameBytes = metaInfoBase.getName().getBytes(ConfigConstants.DEFAULT_CHARSET);
        Preconditions.checkState(
                !Arrays.equals(RocksDB.DEFAULT_COLUMN_FAMILY, nameBytes),
                "The chosen state name 'default' collides with the name of the default column family!");

        ColumnFamilyOptions options =
                createColumnFamilyOptions(columnFamilyOptionsFactory, metaInfoBase.getName());

        if (ttlCompactFiltersManager != null) {
            if (metaInfoBase instanceof RegisteredKeyValueStateBackendMetaInfo) {
                ttlCompactFiltersManager.setAndRegisterCompactFilterIfStateTtl(
                        metaInfoBase, options);
            } else {
                ttlCompactFiltersManager.setAndRegisterCompactFilterIfStateTtlV2(
                        metaInfoBase, options);
            }
        }

        if (writeBufferManagerCapacity != null) {
            // It'd be great to perform the check earlier, e.g. when creating write buffer manager.
            // Unfortunately the check needs write buffer size that was just calculated.
            sanityCheckArenaBlockSize(
                    options.writeBufferSize(),
                    options.arenaBlockSize(),
                    writeBufferManagerCapacity);
        }

        return new ColumnFamilyDescriptor(nameBytes, options);
    }

    /**
     * Logs a warning if the arena block size is too high causing RocksDB to flush constantly.
     * Essentially, the condition <a
     * href="https://github.com/dataArtisans/frocksdb/blob/49bc897d5d768026f1eb816d960c1f2383396ef4/include/rocksdb/write_buffer_manager.h#L47">
     * here</a> will always be true.
     *
     * @param writeBufferSize the size of write buffer (bytes)
     * @param arenaBlockSizeConfigured the manually configured arena block size, zero or less means
     *     not configured
     * @param writeBufferManagerCapacity the size of the write buffer manager (bytes)
     * @return true if sanity check passes, false otherwise
     */
    static boolean sanityCheckArenaBlockSize(
            long writeBufferSize, long arenaBlockSizeConfigured, long writeBufferManagerCapacity) {

        long defaultArenaBlockSize =
                ForStMemoryControllerUtils.calculateForStDefaultArenaBlockSize(writeBufferSize);
        long arenaBlockSize =
                arenaBlockSizeConfigured <= 0 ? defaultArenaBlockSize : arenaBlockSizeConfigured;
        long mutableLimit =
                ForStMemoryControllerUtils.calculateForStMutableLimit(writeBufferManagerCapacity);
        if (ForStMemoryControllerUtils.validateArenaBlockSize(arenaBlockSize, mutableLimit)) {
            return true;
        } else {
            LOG.warn(
                    "ForStStateBackend performance will be poor because of the current Flink memory configuration! "
                            + "RocksDB will flush memtable constantly, causing high IO and CPU. "
                            + "Typically the easiest fix is to increase task manager managed memory size. "
                            + "If running locally, see the parameter taskmanager.memory.managed.size. "
                            + "Details: arenaBlockSize {} > mutableLimit {} (writeBufferSize = {}, arenaBlockSizeConfigured = {},"
                            + " defaultArenaBlockSize = {}, writeBufferManagerCapacity = {})",
                    arenaBlockSize,
                    mutableLimit,
                    writeBufferSize,
                    arenaBlockSizeConfigured,
                    defaultArenaBlockSize,
                    writeBufferManagerCapacity);
            return false;
        }
    }

    public static void registerKvStateInformation(
            Map<String, ForStKvStateInfo> kvStateInformation,
            ForStNativeMetricMonitor nativeMetricMonitor,
            String columnFamilyName,
            ForStKvStateInfo registeredColumn) {

        kvStateInformation.put(columnFamilyName, registeredColumn);
        if (nativeMetricMonitor != null) {
            nativeMetricMonitor.registerColumnFamily(
                    columnFamilyName, registeredColumn.columnFamilyHandle);
        }
    }

    private static void throwExceptionIfPathLengthExceededOnWindows(String path, Exception cause)
            throws IOException {
        // max directory path length on Windows is 247.
        // the maximum path length is 260, subtracting one file name length (12 chars) and one NULL
        // terminator.
        final int maxWinDirPathLen = 247;

        if (path.length() > maxWinDirPathLen && OperatingSystem.isWindows()) {
            throw new IOException(
                    String.format(
                            "The directory path length (%d) is longer than the directory path length limit for Windows (%d): %s",
                            path.length(), maxWinDirPathLen, path),
                    cause);
        }
    }

    /** ForSt specific information about the k/v states. */
    public static class ForStKvStateInfo implements AutoCloseable {
        public final ColumnFamilyHandle columnFamilyHandle;
        public final RegisteredStateMetaInfoBase metaInfo;

        public ForStKvStateInfo(
                ColumnFamilyHandle columnFamilyHandle, RegisteredStateMetaInfoBase metaInfo) {
            this.columnFamilyHandle = columnFamilyHandle;
            this.metaInfo = metaInfo;
        }

        @Override
        public void close() throws Exception {
            this.columnFamilyHandle.close();
        }
    }
}
