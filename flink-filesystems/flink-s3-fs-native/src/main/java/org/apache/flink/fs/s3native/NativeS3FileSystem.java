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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.core.fs.BlockLocation;
import org.apache.flink.core.fs.EntropyInjectingFileSystem;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.fs.PathsCopyingFileSystem;
import org.apache.flink.core.fs.RecoverableWriter;
import org.apache.flink.fs.s3native.writer.NativeS3ObjectOperations;
import org.apache.flink.fs.s3native.writer.NativeS3RecoverableWriter;
import org.apache.flink.util.AutoCloseableAsync;
import org.apache.flink.util.ExecutorUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.apache.flink.util.concurrent.FutureUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Native S3 FileSystem implementation using AWS SDK v2.
 *
 * <p>This file system uses an {@link AtomicBoolean} guard ({@code closed}) checked at the start of
 * every public operation via {@link #checkNotClosed()}. The close lifecycle works as follows:
 *
 * <ul>
 *   <li>New operations started after {@link #closeAsync()} will throw {@link
 *       IllegalStateException}.
 *   <li>Operations already past the {@code checkNotClosed()} barrier are allowed to complete
 *       naturally. There is a small race window where an operation may pass the check just before
 *       {@code closeAsync()} sets the flag. In this case, the operation either completes normally
 *       (the underlying clients have not been torn down yet) or fails with an {@link IOException}
 *       from the AWS SDK, which callers are already expected to handle.
 *   <li>The {@link #closeAsync()} teardown sequence (part upload pool, bulkCopyHelper,
 *       transferManager, asyncClient, syncClient) provides a natural grace period bounded by the
 *       configurable close timeout.
 * </ul>
 *
 * <p>A thread-pool-routed approach would provide stricter guarantees but introduces latency
 * overhead on every call and risks deadlocks from nested filesystem calls (e.g., {@code create()}
 * calling {@code exists()} calling {@code getFileStatus()}).
 *
 * <p><b>Permission Considerations:</b> Some operations require specific IAM permissions:
 *
 * <ul>
 *   <li>{@link #getFileStatus}: Returns 403 for non-existent objects if ListBucket permission is
 *       not granted (to prevent object enumeration). On a bucket-root path it issues HeadBucket
 *       instead, which also requires ListBucket permission
 *   <li>{@link #listStatus}: Requires ListBucket permission
 *   <li>{@link #delete}: With only DeleteObject permission, deleting non-existent objects may
 *       return errors
 * </ul>
 */
class NativeS3FileSystem extends FileSystem
        implements EntropyInjectingFileSystem, PathsCopyingFileSystem, AutoCloseableAsync {

    private static final Logger LOG = LoggerFactory.getLogger(NativeS3FileSystem.class);

    private final S3ClientProvider clientProvider;
    private final URI uri;
    private final String bucketName;

    @Nullable private final String entropyInjectionKey;
    private final int entropyLength;

    @Nullable private final NativeS3ObjectOperations s3AccessHelper;
    private final long s3uploadPartSize;
    private final int maxConcurrentUploadsPerStream;
    private final String localTmpDir;

    private final ThreadPoolExecutor uploadThreadPool;

    @Nullable private final NativeS3BulkCopyHelper bulkCopyHelper;
    private final boolean useAsyncOperations;
    private final int readBufferSize;
    private final Duration fsCloseTimeout;
    private final boolean deleteBatchEnabled;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public NativeS3FileSystem(
            S3ClientProvider clientProvider,
            URI uri,
            @Nullable String entropyInjectionKey,
            int entropyLength,
            String localTmpDir,
            long s3uploadPartSize,
            int maxConcurrentUploadsPerStream,
            int maxConcurrentUploadsTotal,
            @Nullable NativeS3BulkCopyHelper bulkCopyHelper,
            boolean useAsyncOperations,
            int readBufferSize,
            Duration fsCloseTimeout,
            boolean deleteBatchEnabled) {
        this.clientProvider =
                Preconditions.checkNotNull(clientProvider, "clientProvider must not be null");
        this.uri = uri;
        this.bucketName = uri.getHost();
        this.entropyInjectionKey = entropyInjectionKey;
        this.entropyLength = entropyLength;
        this.localTmpDir = localTmpDir;
        this.s3uploadPartSize = s3uploadPartSize;
        this.maxConcurrentUploadsPerStream = maxConcurrentUploadsPerStream;
        this.uploadThreadPool = createUploadThreadPool(maxConcurrentUploadsTotal);
        this.useAsyncOperations = useAsyncOperations;
        this.readBufferSize = readBufferSize;
        this.fsCloseTimeout = fsCloseTimeout;
        this.deleteBatchEnabled = deleteBatchEnabled;
        this.s3AccessHelper =
                new NativeS3ObjectOperations(
                        clientProvider.getS3Client(),
                        clientProvider.getTransferManager(),
                        bucketName,
                        useAsyncOperations,
                        clientProvider.getEncryptionConfig());
        this.bulkCopyHelper = bulkCopyHelper;

        if (entropyInjectionKey != null && entropyLength <= 0) {
            throw new IllegalArgumentException(
                    "Entropy length must be >= 0 when entropy injection key is set");
        }

        LOG.info(
                "Created Native S3 FileSystem for bucket: {}, entropy injection: {}, bulk copy: {}, read buffer: {} KB, delete batching: {}",
                bucketName,
                entropyInjectionKey != null,
                bulkCopyHelper != null,
                readBufferSize / 1024,
                deleteBatchEnabled);
    }

    @VisibleForTesting
    int getMaxUploadThreads() {
        return uploadThreadPool.getMaximumPoolSize();
    }

    @VisibleForTesting
    Duration getFsCloseTimeout() {
        return fsCloseTimeout;
    }

    @VisibleForTesting
    boolean isDeleteBatchEnabled() {
        return deleteBatchEnabled;
    }

    @VisibleForTesting
    S3ClientProvider getClientProvider() {
        return clientProvider;
    }

    @VisibleForTesting
    @Nullable
    NativeS3BulkCopyHelper getBulkCopyHelper() {
        return bulkCopyHelper;
    }

    @Override
    public URI getUri() {
        return uri;
    }

    @Override
    public Path getWorkingDirectory() {
        return new Path(uri);
    }

    @Override
    public Path getHomeDirectory() {
        return new Path(uri);
    }

    @Override
    public FileStatus getFileStatus(Path path) throws IOException {
        checkNotClosed();
        final String key = S3UriUtils.extractKey(path);
        final S3Client s3Client = clientProvider.getS3Client();

        if (key.isEmpty()) {
            // Bucket root: no object to Head; see getBucketRootStatus.
            return getBucketRootStatus(s3Client, path);
        }

        LOG.debug("Getting file status for s3://{}/{}", bucketName, key);

        try {
            final HeadObjectRequest request =
                    HeadObjectRequest.builder().bucket(bucketName).key(key).build();

            final HeadObjectResponse response = s3Client.headObject(request);
            final Long contentLength = response.contentLength();

            // In S3, a successful HeadObject with null/zero contentLength means
            // this is a directory marker (prefix), not an actual file
            if (contentLength == null || contentLength == 0) {
                LOG.debug(
                        "HeadObject returned null/zero content length, verifying if directory: {}",
                        key);
                return getDirectoryStatus(s3Client, key, path);
            }

            final long size = contentLength;
            final long modificationTime =
                    (response.lastModified() != null)
                            ? response.lastModified().toEpochMilli()
                            : System.currentTimeMillis();

            LOG.trace(
                    "HeadObject successful for {} - size: {}, lastModified: {}",
                    key,
                    size,
                    response.lastModified());

            return S3FileStatus.withFile(size, modificationTime, path);
        } catch (NoSuchKeyException e) {
            LOG.debug("Object not found, checking if directory: {}", key);
            return getDirectoryStatus(s3Client, key, path);
        } catch (S3Exception e) {
            LOG.error(
                    "S3 error getting file status for s3://{}/{} - StatusCode: {}, ErrorCode: {}, Message: {}",
                    bucketName,
                    key,
                    e.statusCode(),
                    S3ExceptionUtils.errorCode(e),
                    S3ExceptionUtils.errorMessage(e));
            if (e.statusCode() == 403) {
                // Note: S3 returns 403 (not 404) for non-existent objects when the
                // caller lacks s3:ListBucket permission, to prevent key enumeration.
                // This 403 is therefore ambiguous: it may indicate a genuine access
                // denial OR that the object simply does not exist.
                // See: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html
                // See:
                // https://docs.aws.amazon.com/AmazonS3/latest/userguide/troubleshoot-403-errors.html
                LOG.error(
                        "Access denied (403) for s3://{}/{}. This may indicate invalid"
                                + " credentials/bucket policy, OR the object may not exist and"
                                + " s3:ListBucket permission is not granted (S3 returns 403"
                                + " instead of 404 to prevent key enumeration).",
                        bucketName,
                        key);
            } else if (e.statusCode() == 404) {
                LOG.debug("Object not found (404) for s3://{}/{}", bucketName, key);
            }

            throw S3ExceptionUtils.toIOException(
                    String.format("Failed to get file status for s3://%s/%s", bucketName, key), e);
        }
    }

    /**
     * Returns the {@link FileStatus} of a bucket-root path (an empty object key). There is no
     * object to Head for the bucket root, so the bucket is verified via HeadBucket and reported as
     * a directory. Unlike flink-s3-fs-hadoop, which answers the root locally without a request, a
     * missing bucket surfaces here as {@link FileNotFoundException} and an access denial as {@link
     * IOException}.
     */
    private FileStatus getBucketRootStatus(S3Client s3Client, Path path) throws IOException {
        LOG.debug("Getting file status for bucket root: s3://{}", bucketName);
        try {
            s3Client.headBucket(HeadBucketRequest.builder().bucket(bucketName).build());
        } catch (S3Exception e) {
            // NoSuchBucketException is an S3Exception with status 404; some S3-compatible stores
            // report a missing bucket as a bare 404 as well.
            if (e.statusCode() == 404) {
                throw new FileNotFoundException("Bucket not found: " + path);
            }
            throw S3ExceptionUtils.toIOException(
                    String.format("Failed to get file status for bucket root %s", path), e);
        }
        return S3FileStatus.withDirectory(path);
    }

    /**
     * Checks if the given key represents a directory by listing objects with that prefix. Returns a
     * directory {@link FileStatus} if objects exist under the prefix, otherwise throws {@link
     * FileNotFoundException}.
     */
    private FileStatus getDirectoryStatus(S3Client s3Client, String key, Path path)
            throws FileNotFoundException {
        final String prefix = key.endsWith("/") ? key : key + "/";
        final ListObjectsV2Request listRequest =
                ListObjectsV2Request.builder().bucket(bucketName).prefix(prefix).maxKeys(1).build();
        final ListObjectsV2Response listResponse = s3Client.listObjectsV2(listRequest);

        if (listResponse.contents().isEmpty() && !listResponse.hasCommonPrefixes()) {
            throw new FileNotFoundException("File not found: " + path);
        }

        LOG.debug("Path is a directory: {}", key);
        return S3FileStatus.withDirectory(path);
    }

    @Override
    public BlockLocation[] getFileBlockLocations(FileStatus file, long start, long len) {
        return new BlockLocation[] {
            new S3BlockLocation(new String[] {"localhost"}, 0, file.getLen())
        };
    }

    @Override
    public FSDataInputStream open(Path path, int bufferSize) throws IOException {
        checkNotClosed();
        final String key = S3UriUtils.extractKey(path);
        final S3Client s3Client = clientProvider.getS3Client();
        return open(path, key, s3Client, bufferSize);
    }

    @Override
    public FSDataInputStream open(Path path) throws IOException {
        checkNotClosed();
        final String key = S3UriUtils.extractKey(path);
        final S3Client s3Client = clientProvider.getS3Client();
        return open(path, key, s3Client, readBufferSize);
    }

    private FSDataInputStream open(Path path, String key, S3Client s3Client, int bufferSize)
            throws IOException {
        final FileStatus status = getFileStatus(path);
        if (key.isEmpty()) {
            // The bucket root resolves to a directory status but has no object to read. Non-root
            // prefixes keep their existing behavior of opening as an empty stream.
            throw new FileNotFoundException(
                    "Cannot open " + path + " because it is the bucket root directory");
        }
        return new NativeS3InputStream(s3Client, bucketName, key, status.getLen(), bufferSize);
    }

    /**
     * Lists the contents of a directory.
     *
     * <p><b>Retry Behavior:</b> This method relies on the AWS SDK's built-in retry mechanism. If a
     * pagination request fails after SDK retries are exhausted:
     *
     * <ul>
     *   <li>The entire operation fails with an IOException
     *   <li>Partial results from previous pages are NOT returned
     *   <li>The caller should retry the entire listStatus operation
     * </ul>
     *
     * <p>This behavior is consistent with atomic semantics - either the full listing succeeds or
     * the operation fails completely.
     */
    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        checkNotClosed();
        String key = S3UriUtils.extractKey(path);
        if (!key.isEmpty() && !key.endsWith("/")) {
            key = key + "/";
        }

        final S3Client s3Client = clientProvider.getS3Client();
        final List<FileStatus> results = new ArrayList<>();
        String continuationToken = null;

        do {
            ListObjectsV2Request.Builder requestBuilder =
                    ListObjectsV2Request.builder().bucket(bucketName).prefix(key).delimiter("/");

            if (continuationToken != null) {
                requestBuilder.continuationToken(continuationToken);
            }

            final ListObjectsV2Response response = s3Client.listObjectsV2(requestBuilder.build());

            for (S3Object s3Object : response.contents()) {
                if (!s3Object.key().equals(key)) {
                    final Path objectPath =
                            new Path(uri.getScheme(), uri.getHost(), "/" + s3Object.key());
                    results.add(
                            S3FileStatus.withFile(
                                    s3Object.size(),
                                    s3Object.lastModified().toEpochMilli(),
                                    objectPath));
                }
            }

            for (software.amazon.awssdk.services.s3.model.CommonPrefix prefix :
                    response.commonPrefixes()) {
                final Path prefixPath =
                        new Path(uri.getScheme(), uri.getHost(), "/" + prefix.prefix());
                results.add(S3FileStatus.withDirectory(prefixPath));
            }

            continuationToken = response.nextContinuationToken();
        } while (continuationToken != null);

        return results.toArray(new FileStatus[0]);
    }

    @Override
    public boolean delete(Path path, boolean recursive) throws IOException {
        checkNotClosed();
        final String key = S3UriUtils.extractKey(path);
        final S3Client s3Client = clientProvider.getS3Client();

        if (key.isEmpty()) {
            // Deleting the bucket root would either wipe the whole bucket or silently no-op.
            // Match S3A's DeleteOperation: log and return false instead of deleting.
            LOG.warn("Ignoring attempt to delete the root of a filesystem: {}", path);
            return false;
        }

        try {
            final FileStatus status = getFileStatus(path);

            if (!status.isDir()) {
                final DeleteObjectRequest request =
                        DeleteObjectRequest.builder().bucket(bucketName).key(key).build();

                s3Client.deleteObject(request);
                return true;
            } else {
                if (!recursive) {
                    throw new IOException("Directory not empty and recursive = false");
                }

                new NativeS3RecursiveDelete(s3Client, bucketName, key, deleteBatchEnabled)
                        .execute();
                return true;
            }
        } catch (FileNotFoundException e) {
            return false;
        } catch (S3Exception e) {
            throw new IOException("Failed to delete: " + path, e);
        }
    }

    /**
     * Creates a directory at the specified path.
     *
     * <p><b>S3 Behavior:</b> S3 is a flat object store and doesn't have true directories. Directory
     * semantics are simulated through key prefixes. This method always returns true because:
     *
     * <ul>
     *   <li>S3 doesn't require directories to exist before creating objects with that prefix
     *   <li>Creating an empty "directory marker" object (key ending with /) is optional
     *   <li>Most S3 implementations don't create these markers for consistency with Hadoop FS
     * </ul>
     *
     * <p>If explicit directory markers are needed, consider using a custom implementation.
     *
     * @return always returns true (S3 doesn't require explicit directory creation)
     */
    @Override
    public boolean mkdirs(Path path) throws IOException {
        checkNotClosed();
        LOG.debug("mkdirs called for {} - S3 doesn't require explicit directory creation", path);
        return true;
    }

    @Override
    public FSDataOutputStream create(Path path, WriteMode overwriteMode) throws IOException {
        checkNotClosed();
        if (overwriteMode == WriteMode.NO_OVERWRITE) {
            try {
                if (exists(path)) {
                    throw new IOException("File already exists: " + path);
                }
            } catch (FileNotFoundException ignored) {
            }
        } else {
            try {
                delete(path, false);
            } catch (FileNotFoundException ignored) {
            }
        }

        final String key = S3UriUtils.extractKey(path);
        return new NativeS3OutputStream(
                clientProvider.getS3Client(),
                bucketName,
                key,
                localTmpDir,
                clientProvider.getEncryptionConfig());
    }

    /**
     * Renames a single file from {@code src} to {@code dst}.
     *
     * <p><b>Directory rename is not supported.</b>
     *
     * @throws UnsupportedOperationException if {@code src} is a directory
     */
    @Override
    public boolean rename(Path src, Path dst) throws IOException {
        checkNotClosed();
        final String srcKey = S3UriUtils.extractKey(src);
        final String dstKey = S3UriUtils.extractKey(dst);
        final S3Client s3Client = clientProvider.getS3Client();

        final FileStatus srcStatus = getFileStatus(src);
        if (srcStatus.isDir()) {
            throw new UnsupportedOperationException(
                    "NativeS3FileSystem does not support renaming directories: " + src);
        }

        try {
            final CopyObjectRequest copyRequest =
                    CopyObjectRequest.builder()
                            .sourceBucket(bucketName)
                            .sourceKey(srcKey)
                            .destinationBucket(bucketName)
                            .destinationKey(dstKey)
                            .build();
            s3Client.copyObject(copyRequest);
            final DeleteObjectRequest deleteRequest =
                    DeleteObjectRequest.builder().bucket(bucketName).key(srcKey).build();
            s3Client.deleteObject(deleteRequest);
            return true;
        } catch (S3Exception e) {
            throw new IOException("Failed to rename " + src + " to " + dst, e);
        }
    }

    @Override
    public boolean isDistributedFS() {
        return true;
    }

    @Nullable
    @Override
    public String getEntropyInjectionKey() {
        return entropyInjectionKey;
    }

    @Override
    public String generateEntropy() {
        return StringUtils.generateRandomAlphanumericString(
                ThreadLocalRandom.current(), entropyLength);
    }

    @Override
    public boolean canCopyPaths(Path source, Path destination) {
        return bulkCopyHelper != null
                && S3UriUtils.isSupportedS3Scheme(source)
                && S3UriUtils.isSupportedLocalScheme(destination);
    }

    @Override
    public void copyFiles(
            List<CopyRequest> requests,
            org.apache.flink.core.fs.ICloseableRegistry closeableRegistry)
            throws IOException {
        checkNotClosed();
        if (bulkCopyHelper == null) {
            throw new UnsupportedOperationException(
                    "Bulk copy not enabled. Set s3.bulk-copy.enabled=true");
        }
        bulkCopyHelper.copyFiles(requests, closeableRegistry);
    }

    @Override
    public RecoverableWriter createRecoverableWriter() throws IOException {
        checkNotClosed();
        if (s3AccessHelper == null) {
            throw new UnsupportedOperationException("Recoverable writer not available");
        }
        return NativeS3RecoverableWriter.writer(
                s3AccessHelper,
                uploadThreadPool,
                localTmpDir,
                s3uploadPartSize,
                maxConcurrentUploadsPerStream);
    }

    /**
     * Creates the pool for the part uploads of the recoverable writer. All streams of the file
     * system share it, so it has at most {@code maxThreads} threads, which should be fewer than the
     * requests the S3 client can have in flight. Parts beyond that wait in the queue of the pool
     * rather than in the connection pool of the client, where they would time out, and the other
     * requests of the file system, such as checkpoint writes, still get a connection. Idle threads
     * are released, so an unused file system does not hold any.
     *
     * <p>Its threads are started by the task threads that write to the streams and would inherit
     * their context class loader, which is the user code class loader of the job. The pool lives as
     * long as the file system, which outlives the job, so its threads use the class loader of the
     * file system instead. Otherwise they would keep the class loader of a finished job reachable.
     */
    @VisibleForTesting
    static ThreadPoolExecutor createUploadThreadPool(int maxThreads) {
        Preconditions.checkArgument(
                maxThreads > 0, "maxThreads must be positive, but was %s", maxThreads);
        final ThreadFactory threadFactory =
                new ExecutorThreadFactory(
                        "s3-native-part-upload",
                        (thread, error) ->
                                LOG.error(
                                        "Uncaught exception in S3 part upload thread {}",
                                        thread.getName(),
                                        error));
        final ClassLoader classLoader = NativeS3FileSystem.class.getClassLoader();
        final ThreadPoolExecutor pool =
                new ThreadPoolExecutor(
                        maxThreads,
                        maxThreads,
                        60L,
                        TimeUnit.SECONDS,
                        new LinkedBlockingQueue<>(),
                        runnable -> {
                            final Thread thread = threadFactory.newThread(runnable);
                            thread.setContextClassLoader(classLoader);
                            return thread;
                        });
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        if (!closed.compareAndSet(false, true)) {
            return CompletableFuture.completedFuture(null);
        }

        LOG.info("Starting async close of Native S3 FileSystem for bucket: {}", bucketName);
        // Part uploads use the S3 client, so they have to finish before it is closed. Uploads
        // that are still running after the timeout are interrupted. The timeout below only covers
        // closing the client, so that slow uploads cannot make the close future time out.
        CompletableFuture<Void> closeFuture =
                ExecutorUtils.nonBlockingShutdown(
                                fsCloseTimeout.toMillis(), TimeUnit.MILLISECONDS, uploadThreadPool)
                        .thenRun(
                                () ->
                                        LOG.info(
                                                "Native S3 FileSystem closed for bucket: {}",
                                                bucketName))
                        .thenCompose(
                                ignored ->
                                        clientProvider
                                                .closeAsync()
                                                .whenComplete(
                                                        (result, error) -> {
                                                            if (error != null) {
                                                                LOG.warn(
                                                                        "Error closing S3 client provider",
                                                                        error);
                                                            } else {
                                                                LOG.debug(
                                                                        "S3 client provider closed");
                                                            }
                                                        })
                                                .orTimeout(
                                                        fsCloseTimeout.toMillis(),
                                                        TimeUnit.MILLISECONDS))
                        .whenComplete(
                                (result, error) -> {
                                    if (error != null) {
                                        LOG.error(
                                                "FileSystem close did not complete cleanly within {} for bucket: {}",
                                                fsCloseTimeout,
                                                bucketName,
                                                error);
                                    }
                                });
        FutureUtils.assertNoException(closeFuture);
        return closeFuture;
    }

    /**
     * Verifies that the filesystem has not been closed.
     *
     * @throws IllegalStateException if the filesystem has been closed
     */
    private void checkNotClosed() {
        if (closed.get()) {
            throw new IllegalStateException(
                    "FileSystem has been closed for bucket: "
                            + bucketName
                            + ". Operations are no longer permitted.");
        }
    }
}
