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

package org.apache.flink.management.jmx;

import java.rmi.Remote;
import java.rmi.RemoteException;
import java.rmi.registry.Registry;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Creates the {@link JmxRegistry}.
 *
 * <p>This indirection keeps {@code sun.rmi.registry.RegistryImpl}, the superclass of {@link
 * JmxRegistry}, out of the classes that are compiled with {@code --release}: javac must resolve the
 * superclass of every class a source file mentions, but not of a class that only a factory method
 * returns.
 */
final class JmxRegistryFactory {

    private JmxRegistryFactory() {}

    static Registry create(int port, String lookupName, AtomicReference<Remote> remoteServerStub)
            throws RemoteException {
        return new JmxRegistry(port, lookupName, remoteServerStub);
    }
}
