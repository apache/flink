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

import java.rmi.NotBoundException;
import java.rmi.Remote;
import java.rmi.RemoteException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A registry that only exposes a single remote object.
 *
 * <p>This class is the only one in flink-core that is compiled without {@code --release}, because
 * it extends {@code sun.rmi.registry.RegistryImpl}, see the pom of this module.
 */
@SuppressWarnings("restriction")
class JmxRegistry extends sun.rmi.registry.RegistryImpl {
    private final String lookupName;
    private final AtomicReference<Remote> remoteServerStub;

    JmxRegistry(
            final int port, final String lookupName, final AtomicReference<Remote> remoteServerStub)
            throws RemoteException {
        super(port);
        this.lookupName = lookupName;
        this.remoteServerStub = remoteServerStub;
    }

    @Override
    public Remote lookup(String s) throws NotBoundException {
        if (lookupName.equals(s)) {
            final Remote remote = remoteServerStub.get();
            if (remote != null) {
                return remote;
            }
        }
        throw new NotBoundException("Not bound.");
    }

    @Override
    public void bind(String s, Remote remote) {
        // this is called from RMIConnectorServer#start; don't throw a general AccessException
    }

    @Override
    public void unbind(String s) {
        // this is called from RMIConnectorServer#stop; don't throw a general AccessException
    }

    @Override
    public void rebind(String s, Remote remote) {
        // might as well not throw an exception here given that the others don't
    }

    @Override
    public String[] list() {
        return new String[] {lookupName};
    }
}
