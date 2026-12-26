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

package org.apache.flink.runtime.checkpoint.metadata;

import org.apache.flink.annotation.Internal;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;

import javax.annotation.Nullable;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.OptionalLong;

/** Extends V6 with the optional ID of the checkpoint that owns a subtask's state. */
@Internal
public class MetadataV7Serializer extends MetadataV6Serializer {

    public static final MetadataSerializer INSTANCE = new MetadataV7Serializer();

    public static final int VERSION = 7;

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    protected void serializeSubtaskState(
            OperatorSubtaskState subtaskState, DataOutputStream dos, SerializationContext context)
            throws IOException {
        super.serializeSubtaskState(subtaskState, dos, context);

        final OptionalLong refCheckpointId = subtaskState.getRefCheckpointId();
        dos.writeBoolean(refCheckpointId.isPresent());
        if (refCheckpointId.isPresent()) {
            dos.writeLong(refCheckpointId.getAsLong());
        }
    }

    @Override
    protected OperatorSubtaskState deserializeSubtaskState(
            DataInputStream dis, @Nullable DeserializationContext context) throws IOException {
        final OperatorSubtaskState subtaskState = super.deserializeSubtaskState(dis, context);

        return dis.readBoolean()
                ? subtaskState.toBuilder().setRefCheckpointId(dis.readLong()).build()
                : subtaskState;
    }
}
