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

package org.apache.flink.api.connector.source.util.ratelimit;

import org.apache.flink.core.testutils.CommonTestUtils;

import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SubtaskRateInfo}. */
class SubtaskRateInfoTest {

    @Test
    void testConstructorsAndEmitTimeLag() {
        final SubtaskRateInfo threeArg = new SubtaskRateInfo(2, 100.0, 80.0);
        assertThat(threeArg.getSubtaskId()).isEqualTo(2);
        assertThat(threeArg.getAllocatedRecordsPerSecond()).isEqualTo(100.0);
        assertThat(threeArg.getObservedRecordsPerSecond()).isEqualTo(80.0);
        assertThat(threeArg.getEmitTimeLagMillis()).isNaN();
        assertThat(threeArg.hasEmitTimeLag()).isFalse();

        final SubtaskRateInfo fourArg = new SubtaskRateInfo(1, 100.0, 80.0, 250.0);
        assertThat(fourArg.getEmitTimeLagMillis()).isEqualTo(250.0);
        assertThat(fourArg.hasEmitTimeLag()).isTrue();
    }

    @Test
    void testNaNMeansAbsentAndZeroIsPresent() {
        final SubtaskRateInfo absent = new SubtaskRateInfo(0, Double.NaN, Double.NaN, Double.NaN);
        assertThat(absent.hasAllocation()).isFalse();
        assertThat(absent.hasObservation()).isFalse();
        assertThat(absent.hasEmitTimeLag()).isFalse();

        final SubtaskRateInfo zero = new SubtaskRateInfo(0, 0.0, 0.0, 0.0);
        assertThat(zero.hasAllocation()).isTrue();
        assertThat(zero.hasObservation()).isTrue();
        assertThat(zero.hasEmitTimeLag()).isTrue();
    }

    @Test
    void testSerializationRoundTrip() throws IOException, ClassNotFoundException {
        final SubtaskRateInfo copy =
                CommonTestUtils.createCopySerializable(new SubtaskRateInfo(4, Double.NaN, 80.0));

        assertThat(copy.getSubtaskId()).isEqualTo(4);
        assertThat(copy.getObservedRecordsPerSecond()).isEqualTo(80.0);
        assertThat(copy.hasAllocation()).isFalse();
        assertThat(copy.hasEmitTimeLag()).isFalse();
    }
}
