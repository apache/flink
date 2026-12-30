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

package org.apache.flink.connector.base.source.hybrid;

import org.apache.flink.api.connector.source.SourceEvent;

/**
 * A source event sent from the HybridSourceReader to the enumerator when the reader starts with
 * restored splits. It names the lowest source index among them, so that the enumerator switches the
 * reader to that source, even when the enumerator has moved on to a later one.
 */
public class SourceReaderRestoredEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;
    private final int sourceIndex;

    public SourceReaderRestoredEvent(int sourceIndex) {
        this.sourceIndex = sourceIndex;
    }

    public int sourceIndex() {
        return sourceIndex;
    }

    @Override
    public String toString() {
        return "SourceReaderRestoredEvent{" + "sourceIndex=" + sourceIndex + '}';
    }
}
