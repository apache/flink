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

package org.apache.flink.table.catalog;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.factories.CatalogStoreFactory;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/** Testing {@link CatalogStoreFactory} that counts the factories and stores that are open. */
public class TrackingCatalogStoreFactory implements CatalogStoreFactory {

    public static final String IDENTIFIER = "tracking-catalog-store";

    private static final AtomicInteger OPEN_FACTORIES = new AtomicInteger();
    private static final AtomicInteger OPEN_STORES = new AtomicInteger();

    public static void reset() {
        OPEN_FACTORIES.set(0);
        OPEN_STORES.set(0);
    }

    public static int openFactories() {
        return OPEN_FACTORIES.get();
    }

    public static int openStores() {
        return OPEN_STORES.get();
    }

    @Override
    public void open(Context context) throws CatalogException {
        OPEN_FACTORIES.incrementAndGet();
    }

    @Override
    public CatalogStore createCatalogStore() {
        return new GenericInMemoryCatalogStore() {
            @Override
            public void open() {
                super.open();
                OPEN_STORES.incrementAndGet();
            }

            @Override
            public void close() {
                super.close();
                OPEN_STORES.decrementAndGet();
            }
        };
    }

    @Override
    public void close() throws CatalogException {
        OPEN_FACTORIES.decrementAndGet();
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Collections.emptySet();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Collections.emptySet();
    }
}
