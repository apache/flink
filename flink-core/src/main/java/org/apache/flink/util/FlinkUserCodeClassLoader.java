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

package org.apache.flink.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.IOException;
import java.net.URL;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * This class loader accepts a custom handler if an exception occurs in {@link #loadClass(String,
 * boolean)}.
 */
public abstract class FlinkUserCodeClassLoader extends MutableURLClassLoader {
    public static final Consumer<Throwable> NOOP_EXCEPTION_HANDLER = classLoadingException -> {};

    static {
        ClassLoader.registerAsParallelCapable();
    }

    private static final Logger LOG = LoggerFactory.getLogger(FlinkUserCodeClassLoader.class);

    protected final Consumer<Throwable> classLoadingExceptionHandler;

    private final Object closeHooksLock = new Object();

    /** The hooks to run on {@link #close()}, or {@code null} once this class loader is closed. */
    @GuardedBy("closeHooksLock")
    @Nullable
    private Map<String, Runnable> closeHooks = new LinkedHashMap<>();

    protected FlinkUserCodeClassLoader(URL[] urls, ClassLoader parent) {
        this(urls, parent, NOOP_EXCEPTION_HANDLER);
    }

    protected FlinkUserCodeClassLoader(
            URL[] urls, ClassLoader parent, Consumer<Throwable> classLoadingExceptionHandler) {
        super(urls, parent);
        this.classLoadingExceptionHandler = classLoadingExceptionHandler;
    }

    @Override
    public final Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        try {
            synchronized (getClassLoadingLock(name)) {
                return loadClassWithoutExceptionHandling(name, resolve);
            }
        } catch (Throwable classLoadingException) {
            classLoadingExceptionHandler.accept(classLoadingException);
            throw classLoadingException;
        }
    }

    /**
     * Same as {@link #loadClass(String, boolean)} but without exception handling.
     *
     * <p>Extending concrete class loaders should implement this instead of {@link
     * #loadClass(String, boolean)}.
     */
    protected Class<?> loadClassWithoutExceptionHandling(String name, boolean resolve)
            throws ClassNotFoundException {
        return super.loadClass(name, resolve);
    }

    /**
     * Registers a hook that runs once when this class loader is closed, unless a hook with the same
     * name is already registered. If the class loader is already closed, the hook runs at once. A
     * hook that throws is logged and does not keep the other hooks or the class loader from
     * closing.
     *
     * @param name the name of the hook
     * @param hook the hook to run when this class loader is closed
     */
    public void registerCloseHookIfAbsent(String name, Runnable hook) {
        synchronized (closeHooksLock) {
            if (closeHooks != null) {
                closeHooks.putIfAbsent(name, hook);
                return;
            }
        }
        runCloseHook(name, hook);
    }

    @Override
    public void close() throws IOException {
        final Map<String, Runnable> hooks;
        synchronized (closeHooksLock) {
            hooks = closeHooks;
            closeHooks = null;
        }
        if (hooks != null) {
            hooks.forEach(FlinkUserCodeClassLoader::runCloseHook);
        }
        super.close();
    }

    static void runCloseHook(String name, Runnable hook) {
        try {
            hook.run();
        } catch (Throwable t) {
            LOG.warn("Failed to run close hook '{}' of the user code class loader.", name, t);
        }
    }
}
