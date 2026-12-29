################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
#################################################################################

import os
import subprocess
import sys
import unittest

from py4j.protocol import Py4JJavaError

from pyflink.common import Configuration, Row, Types
from pyflink.datastream import ProcessFunction
from pyflink.datastream.output_tag import OutputTag
from pyflink.java_gateway import get_gateway
from pyflink.testing import (
    PROCESS_MODE,
    THREAD_MODE,
    LatencyMarker,
    ProcessFunctionTestHarness,
    RecordAttributes,
    StreamRecord,
    Watermark,
    WatermarkEvent,
    WatermarkStatus,
)
from pyflink.testing.test_case_utils import PyFlinkTestCase


class EchoProcessFunction(ProcessFunction):
    def process_element(self, value, ctx):
        yield value


class ProcessFunctionTestHarnessTests(PyFlinkTestCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.execution_mode = os.environ.get("PYFLINK_HARNESS_TEST_EXECUTION_MODE", PROCESS_MODE)

    def test_rejects_unknown_execution_mode(self):
        with self.assertRaisesRegex(ValueError, "execution_mode must be"):
            ProcessFunctionTestHarness(EchoProcessFunction(), execution_mode="threaded")

    def test_rejects_execution_mode_in_configuration(self):
        conf = Configuration().set_string("python.execution-mode", THREAD_MODE)
        with self.assertRaisesRegex(ValueError, r"python\.execution-mode"):
            ProcessFunctionTestHarness(
                EchoProcessFunction(), execution_mode=self.execution_mode, config=conf)

    def test_close_before_setup_releases_resources(self):
        harness = ProcessFunctionTestHarness(
            EchoProcessFunction(), execution_mode=self.execution_mode)
        self.addCleanup(harness.close)
        harness.close()
        java_harness = harness.java_harness
        self.assertTrue(java_harness.getProcessingTimeService().isTerminated())
        self.assertTrue(java_harness.getEnvironment().getMemoryManager().isShutdown())
        with self.assertRaisesRegex(RuntimeError, "closed"):
            harness.open()

    def test_close_after_setup_releases_resources(self):
        harness = ProcessFunctionTestHarness(
            EchoProcessFunction(), execution_mode=self.execution_mode)
        self.addCleanup(harness.close)
        java_harness = harness.java_harness
        self.assertIsNone(java_harness.getOperator())
        harness.setup()
        harness.close()
        self.assertTrue(java_harness.getProcessingTimeService().isTerminated())
        self.assertTrue(java_harness.getEnvironment().getMemoryManager().isShutdown())

    def test_typed_records_watermarks_and_side_outputs(self):
        odd = OutputTag("odd", Types.LONG())

        class Split(ProcessFunction):
            def open(self, runtime_context):
                self.offset = 100

            def process_element(self, value, ctx):
                if value % 2:
                    yield odd, value
                else:
                    yield Row(value + self.offset, ctx.timestamp())

        row_type = Types.ROW_NAMED(["value", "timestamp"], [Types.LONG(), Types.LONG()])
        with ProcessFunctionTestHarness(
            Split(), Types.LONG(), row_type, [odd], execution_mode=self.execution_mode
        ) as harness:
            self.assertEqual(harness.extract_side_output(odd), [])
            harness.process_elements([(2, 10), (3, 11), (4, 1 << 40)])
            harness.process_watermark(1 << 40)
            harness.process_watermark_status(WatermarkStatus.IDLE)

            expected = [
                StreamRecord(Row(value=102, timestamp=10), 10),
                StreamRecord(Row(value=104, timestamp=1 << 40), 1 << 40),
            ]
            self.assertEqual(harness.extract_output_records(), expected)
            self.assertEqual(harness.extract_output_values(), [record.value for record in expected])
            self.assertEqual(harness.extract_output(),
                             expected + [Watermark(1 << 40), WatermarkStatus.IDLE])
            self.assertEqual(harness.get_current_watermark(), 1 << 40)
            # Embedded operators emit side records without timestamps.
            side_record = StreamRecord(3, None if self.execution_mode == THREAD_MODE else 11)
            self.assertEqual(harness.extract_side_output(odd), [side_record])
            self.assertEqual(harness.extract_side_output(OutputTag("unused", Types.LONG())), [])
            harness.clear_output()
            self.assertEqual(harness.extract_output(), [])
            self.assertEqual(harness.extract_side_output(odd), [side_record])
            timestamp = (1 << 40) + 1
            harness.process_element(6, timestamp)
            self.assertEqual(
                harness.extract_output_records(),
                [StreamRecord(Row(value=106, timestamp=timestamp), timestamp)],
            )

    def test_pickled_input_and_output(self):
        class WrapValue(ProcessFunction):
            def process_element(self, value, ctx):
                # Flink does not support null output records.
                yield Row(value=value)

        values = [Row(value="row"), {"value": (1, b"bytes", None)}, b"\x80\x04raw", None]
        harness = ProcessFunctionTestHarness(WrapValue(), execution_mode=self.execution_mode)
        harness.process_elements([])
        with harness as opened:
            self.assertIs(harness, opened)
            harness.process_elements([(value, timestamp) for timestamp, value in enumerate(values)])
            expected = [
                StreamRecord(Row(value=value), timestamp) for timestamp, value in enumerate(values)
            ]
            self.assertEqual(harness.extract_output_records(), expected)
        harness.close()
        with self.assertRaisesRegex(RuntimeError, "closed"):
            harness.open()

    def test_extracts_default_pickled_dict(self):
        payload = {"value": 7}
        with ProcessFunctionTestHarness(
            EchoProcessFunction(), execution_mode=self.execution_mode
        ) as harness:
            harness.process_element(payload, timestamp=7)
            self.assertEqual(harness.extract_output_records(), [StreamRecord(payload, 7)])

    def test_watermark_status_and_record_attributes_are_forwarded(self):
        with ProcessFunctionTestHarness(
            EchoProcessFunction(), execution_mode=self.execution_mode
        ) as harness:
            attributes = RecordAttributes(backlog=True)
            harness.process_watermark_status(WatermarkStatus.IDLE)
            harness.process_record_attributes(attributes)
            self.assertEqual(harness.extract_output(), [WatermarkStatus.IDLE, attributes])

    def test_extract_output_converts_internal_events(self):
        with ProcessFunctionTestHarness(
            EchoProcessFunction(), execution_mode=self.execution_mode
        ) as harness:
            jvm = get_gateway().jvm
            operator_id = jvm.org.apache.flink.runtime.jobgraph.OperatorID()
            marker = jvm.org.apache.flink.streaming.runtime.streamrecord.LatencyMarker(
                123, operator_id, 4)
            watermark_types = jvm.org.apache.flink.api.common.watermark
            watermark_event = jvm.org.apache.flink.runtime.event.WatermarkEvent
            output = harness.java_harness.getOutput()
            output.add(marker)
            output.add(watermark_event(watermark_types.LongWatermark(1 << 40, "long"), True))
            output.add(watermark_event(watermark_types.BoolWatermark(True, "bool"), False))
            self.assertEqual(
                harness.extract_output(),
                [
                    LatencyMarker(123, str(operator_id), 4),
                    WatermarkEvent("long", 1 << 40, aligned=True),
                    WatermarkEvent("bool", True, aligned=False),
                ],
            )

    def test_unkeyed_function_cannot_register_timer(self):
        class RegisterTimer(ProcessFunction):
            def process_element(self, value, ctx):
                ctx.timer_service().register_event_time_timer(1000)

        with self.assertRaisesRegex(Py4JJavaError, "only supported on a keyed stream"):
            with ProcessFunctionTestHarness(
                RegisterTimer(), input_type=Types.LONG(), execution_mode=self.execution_mode
            ) as harness:
                harness.process_element(1)

    def test_processing_time_and_timer_counts(self):
        with ProcessFunctionTestHarness(
            EchoProcessFunction(), execution_mode=self.execution_mode
        ) as harness:
            harness.set_processing_time(100)
            harness.advance_processing_time(20)
            self.assertEqual(harness.get_processing_time(), 120)
            harness.set_state_ttl_processing_time(50)
            self.assertEqual(harness.get_processing_time(), 120)
            with self.assertRaisesRegex(Py4JJavaError, "UnsupportedOperationException"):
                harness.num_event_time_timers()
            with self.assertRaisesRegex(Py4JJavaError, "UnsupportedOperationException"):
                harness.num_processing_time_timers()

    def test_end_input_completes_pending_work(self):
        conf = Configuration().set_string("python.fn-execution.bundle.size", "10")
        with ProcessFunctionTestHarness(
            EchoProcessFunction(), execution_mode=self.execution_mode, config=conf
        ) as harness:
            harness.process_element("buffered", 19)
            if self.execution_mode == PROCESS_MODE:
                self.assertEqual(harness.extract_output_values(), [])
            harness.end_input()
            self.assertEqual(harness.extract_output_records(), [StreamRecord("buffered", 19)])


class ProcessFunctionTestHarnessThreadModeTests(unittest.TestCase):

    @unittest.skipIf(sys.platform == "win32", "Thread mode requires pemja")
    def test_thread_mode_in_fresh_gateway(self):
        test_case = f"{__name__}.{ProcessFunctionTestHarnessTests.__name__}"
        env = dict(os.environ, PYFLINK_HARNESS_TEST_EXECUTION_MODE=THREAD_MODE)
        result = subprocess.run(
            [sys.executable, "-m", "unittest", test_case],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stdout)
