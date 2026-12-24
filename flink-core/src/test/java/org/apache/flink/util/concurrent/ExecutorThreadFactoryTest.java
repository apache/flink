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

package org.apache.flink.util.concurrent;

import org.apache.flink.util.TemporaryClassLoaderContext;

import org.junit.jupiter.api.Test;

import java.net.URL;
import java.net.URLClassLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link ExecutorThreadFactory}. */
class ExecutorThreadFactoryTest {

    @Test
    void testThreadsGetTheGivenContextClassLoader() throws Exception {
        try (URLClassLoader givenClassLoader = new URLClassLoader(new URL[0]);
                URLClassLoader submitterClassLoader = new URLClassLoader(new URL[0])) {
            final ExecutorThreadFactory threadFactory =
                    new ExecutorThreadFactory.Builder()
                            .setPoolName("test-pool")
                            .setContextClassLoader(givenClassLoader)
                            .build();

            assertThat(contextClassLoaderOfNewThread(threadFactory, submitterClassLoader))
                    .isSameAs(givenClassLoader);
        }
    }

    @Test
    void testThreadsInheritTheContextClassLoaderByDefault() throws Exception {
        try (URLClassLoader submitterClassLoader = new URLClassLoader(new URL[0])) {
            final ExecutorThreadFactory threadFactory = new ExecutorThreadFactory("test-pool");

            assertThat(contextClassLoaderOfNewThread(threadFactory, submitterClassLoader))
                    .isSameAs(submitterClassLoader);
        }
    }

    private static ClassLoader contextClassLoaderOfNewThread(
            ExecutorThreadFactory threadFactory, ClassLoader submitterClassLoader)
            throws Exception {
        final ExecutorService executor = Executors.newFixedThreadPool(1, threadFactory);
        try {
            final CompletableFuture<ClassLoader> contextClassLoader;
            try (TemporaryClassLoaderContext ignored =
                    TemporaryClassLoaderContext.of(submitterClassLoader)) {
                contextClassLoader =
                        CompletableFuture.supplyAsync(
                                () -> Thread.currentThread().getContextClassLoader(), executor);
            }
            return contextClassLoader.get();
        } finally {
            executor.shutdownNow();
        }
    }
}
