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
import pickle
import sys
import tempfile
from abc import ABC, abstractmethod
from contextlib import suppress
from dataclasses import dataclass
from enum import Enum
from typing import Any, Generic, List, Optional, Sequence, Tuple, TypeVar, Union

from py4j.java_gateway import JavaClass, JavaObject

from pyflink.common import Configuration, Types
from pyflink.common.typeinfo import TypeInformation
from pyflink.datastream import ProcessFunction, StreamExecutionEnvironment
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.utils import (
    create_j_data_stream_python_function_info,
    pickled_bytes_to_python_obj,
)
from pyflink.java_gateway import get_gateway
from pyflink.serializers import PickleSerializer
from pyflink.util.java_utils import get_j_env_configuration

PROCESS_MODE = "process"
THREAD_MODE = "thread"
_EXECUTION_MODE_OPTION = "python.execution-mode"

_environment = None

T = TypeVar("T")
_HarnessT = TypeVar("_HarnessT", bound="_BaseTestHarness")


@dataclass(frozen=True)
class StreamRecord(Generic[T]):
    """An emitted value and its optional event timestamp in milliseconds."""

    value: T
    timestamp: Optional[int] = None


@dataclass(frozen=True)
class Watermark:
    """An emitted watermark with its timestamp in milliseconds."""

    timestamp: int


class WatermarkStatus(Enum):
    """Whether an input or output is active or idle."""

    ACTIVE = "active"
    IDLE = "idle"


@dataclass(frozen=True)
class RecordAttributes:
    """Whether the input or output has a backlog."""

    backlog: bool


@dataclass(frozen=True)
class LatencyMarker:
    """A latency marker forwarded by the operator."""

    marked_time: int
    operator_id: str
    subtask_index: int


@dataclass(frozen=True)
class WatermarkEvent:
    """A generalized watermark with a named integer or boolean value."""

    identifier: str
    value: Union[int, bool]
    aligned: bool


OutputElement = Union[
    StreamRecord[Any], Watermark, WatermarkStatus, RecordAttributes, LatencyMarker, WatermarkEvent
]


def _get_execution_environment() -> StreamExecutionEnvironment:
    global _environment
    if _environment is None:
        _environment = StreamExecutionEnvironment.get_execution_environment()
    return _environment


class _BaseTestHarness(ABC):
    """Shared lifecycle and output extraction for Python operator test harnesses."""

    def __init__(
        self,
        output_type: Optional[TypeInformation],
        side_output_tags: Optional[Sequence[OutputTag]],
        execution_mode: str,
        config: Optional[Configuration],
    ) -> None:
        if execution_mode not in (THREAD_MODE, PROCESS_MODE):
            raise ValueError("execution_mode must be 'thread' or 'process'")
        if config is not None and config.contains_key(_EXECUTION_MODE_OPTION):
            raise ValueError("Pass python.execution-mode through the execution_mode argument")

        self._output_type = output_type if output_type is not None else Types.PICKLED_BYTE_ARRAY()
        self._side_output_tags = tuple(side_output_tags or ())
        self._execution_mode = execution_mode
        self._setup = False
        self._opened = False
        self._closed = False

    def setup(self) -> None:
        """Configure the Java harness."""
        if self._closed:
            raise RuntimeError("The harness is closed")
        if self._setup:
            return

        harness = self.java_harness
        try:
            output_config = harness.getExecutionConfig().getSerializerConfig()
            serializer = self._output_type.get_java_type_info().createSerializer(output_config)
            harness.setup(serializer)
        except BaseException:
            self._closed = True
            with suppress(Exception):
                harness.close()
            raise
        self._setup = True

    def _create_harness(self, config: Optional[Configuration]) -> None:
        gateway = get_gateway()
        jvm = gateway.jvm
        bridge = jvm.org.apache.flink.streaming.util.python.PythonOperatorTestHarnessBridge

        env = _get_execution_environment()._j_stream_execution_environment
        conf = Configuration(j_configuration=jvm.org.apache.flink.configuration.Configuration(
            get_j_env_configuration(env)))
        # Pemja locates its native extension in this interpreter's site-packages.
        conf.set_string("python.executable", sys.executable)
        conf.set_string("python.fn-execution.bundle.size", "1")
        if config is not None:
            conf.add_all(config)
        if self._execution_mode == THREAD_MODE:
            # Pemja embeds a separate interpreter that needs the test runner's import paths.
            paths = conf.get_string("python.pythonpath", "").split(os.pathsep)
            paths = [path for path in paths if path]
            paths.extend(os.path.abspath(path) for path in sys.path)
            conf.set_string("python.pythonpath", os.pathsep.join(dict.fromkeys(paths)))
        conf.set_string(_EXECUTION_MODE_OPTION, self._execution_mode)

        j_output = self._output_type.get_java_type_info()
        self._j_harness = self._create_java_harness(
            bridge, conf._j_configuration, env.getConfig().getSerializerConfig(), j_output)
        self._bridge = bridge

    @abstractmethod
    def _create_java_harness(
        self,
        bridge: JavaClass,
        j_config: JavaObject,
        j_serializer_config: JavaObject,
        j_output: JavaObject,
    ) -> JavaObject:
        """Create the Java harness for the operator."""

    def open(self: _HarnessT) -> _HarnessT:
        """Open the function and return the harness."""
        self.setup()
        if not self._opened:
            try:
                self._j_harness.open()
            except BaseException:
                with suppress(Exception):
                    self.close()
                raise
            self._opened = True
        return self

    def close(self) -> None:
        """Release the harness and the operator's resources."""
        if self._closed:
            return
        if not self._setup:
            self.setup()
        self._closed = True
        self._setup = False
        self._opened = False
        self._j_harness.close()

    def __enter__(self: _HarnessT) -> _HarnessT:
        return self.open()

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if exc_type is None:
            self.close()
        else:
            with suppress(Exception):
                self.close()

    @property
    def java_harness(self) -> JavaObject:
        """Return the underlying Java harness."""
        return self._j_harness

    def set_processing_time(self, timestamp: int) -> None:
        """Set the processing-time clock to a timestamp in milliseconds."""
        self.java_harness.setProcessingTime(timestamp)
        self._drain_mailbox()

    def advance_processing_time(self, milliseconds: int) -> None:
        """Advance the processing-time clock by the given number of milliseconds."""
        self.java_harness.advanceTime(milliseconds)
        self._drain_mailbox()

    def get_processing_time(self) -> int:
        """Return the current processing time in milliseconds."""
        return self.java_harness.getProcessingTime()

    def set_state_ttl_processing_time(self, timestamp: int) -> None:
        """Set the clock used to expire state with a configured TTL."""
        self.java_harness.setStateTtlProcessingTime(timestamp)

    def num_event_time_timers(self) -> int:
        """Return the registered event-time timer count if the operator supports timers."""
        return self.java_harness.numEventTimeTimers()

    def num_processing_time_timers(self) -> int:
        """Return the registered processing-time timer count if the operator supports timers."""
        return self.java_harness.numProcessingTimeTimers()

    def _drain_mailbox(self) -> None:
        self._bridge.drainMailbox(self._j_harness)

    def extract_output(self) -> List[OutputElement]:
        """Return collected main-output records and stream events in order."""
        output: List[OutputElement] = []
        for element in self.java_harness.getOutput().toArray():
            class_name = element.getClass().getName()
            if class_name == "org.apache.flink.streaming.runtime.streamrecord.StreamRecord":
                output.append(self._to_stream_record(element, self._output_type))
            elif class_name == "org.apache.flink.streaming.api.watermark.Watermark":
                output.append(Watermark(element.getTimestamp()))
            elif class_name == "org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus":
                output.append(WatermarkStatus.IDLE if element.isIdle() else WatermarkStatus.ACTIVE)
            elif class_name == "org.apache.flink.streaming.runtime.streamrecord.RecordAttributes":
                output.append(RecordAttributes(element.isBacklog()))
            elif class_name == "org.apache.flink.streaming.runtime.streamrecord.LatencyMarker":
                output.append(LatencyMarker(element.getMarkedTime(), str(element.getOperatorId()),
                                            element.getSubtaskIndex()))
            elif class_name == "org.apache.flink.runtime.event.WatermarkEvent":
                watermark = element.getWatermark()
                watermark_class = watermark.getClass().getName()
                if watermark_class not in (
                    "org.apache.flink.api.common.watermark.LongWatermark",
                    "org.apache.flink.api.common.watermark.BoolWatermark",
                ):
                    raise TypeError("Unsupported generalized watermark type: " + watermark_class)
                output.append(WatermarkEvent(
                    watermark.getIdentifier(), watermark.getValue(), element.isAligned()))
            else:
                raise TypeError("Unsupported Flink output element: " + class_name)
        return output

    def extract_output_records(self) -> List[StreamRecord[Any]]:
        """Return the main-output records with their timestamps."""
        return [self._to_stream_record(record, self._output_type)
                for record in self.java_harness.extractOutputStreamRecords()]

    def extract_output_values(self) -> List[Any]:
        """Return the main-output record values."""
        return [record.value for record in self.extract_output_records()]

    def clear_output(self) -> None:
        """Clear the main output."""
        self.java_harness.getOutput().clear()

    def extract_side_output(self, output_tag: OutputTag) -> List[StreamRecord[Any]]:
        """Return side-output records. The thread-mode operator emits them without timestamps."""
        records = self.java_harness.getSideOutput(output_tag.get_java_output_tag())
        if records is None:
            return []
        return [self._to_stream_record(record, output_tag.type_info)
                for record in records.toArray()]

    def _to_stream_record(self, record, type_info: TypeInformation) -> StreamRecord[Any]:
        if type_info == Types.PICKLED_BYTE_ARRAY():
            value = pickle.loads(record.getValue())
        else:
            encoded = self._bridge.getPickledRecordValue(record, type_info.get_java_type_info())
            value = pickled_bytes_to_python_obj(encoded, type_info)
        return StreamRecord(value, record.getTimestamp() if record.hasTimestamp() else None)


class _OneInputTestHarness(_BaseTestHarness):
    """Input handling for a one-input Python operator."""

    def __init__(
        self,
        input_type: Optional[TypeInformation],
        output_type: Optional[TypeInformation],
        side_output_tags: Optional[Sequence[OutputTag]],
        execution_mode: str,
        config: Optional[Configuration],
    ) -> None:
        super().__init__(output_type, side_output_tags, execution_mode, config)
        self._input_type = input_type if input_type is not None else Types.PICKLED_BYTE_ARRAY()

    def _create_java_harness(
        self,
        bridge: JavaClass,
        j_config: JavaObject,
        j_serializer_config: JavaObject,
        j_output: JavaObject,
    ) -> JavaObject:
        j_input = self._input_type.get_java_type_info()
        operator = self._create_operator(j_config, j_input, j_output)
        if self._side_output_tags:
            tags = get_gateway().jvm.java.util.ArrayList()
            for tag in self._side_output_tags:
                tags.add(tag.get_java_output_tag())
            operator.addSideOutputTags(tags)
        return bridge.oneInput(operator, j_input.createSerializer(j_serializer_config))

    @abstractmethod
    def _create_operator(
        self, j_config: JavaObject, j_input: JavaObject, j_output: JavaObject
    ) -> JavaObject:
        """Create the Python operator under test."""

    def process_element(self, value: Any, timestamp: int = 0) -> None:
        """Feed one value with its event timestamp."""
        self.process_elements([(value, timestamp)])

    def process_elements(self, elements: Sequence[Tuple[Any, int]]) -> None:
        """Feed a batch of ``(value, timestamp)`` pairs in order."""
        if not elements:
            return

        harness = self.java_harness
        gateway = get_gateway()
        timestamps = gateway.new_array(gateway.jvm.long, len(elements))
        for index, (_, timestamp) in enumerate(elements):
            timestamps[index] = timestamp

        if self._input_type == Types.PICKLED_BYTE_ARRAY():
            values = (value for value, _ in elements)
        else:
            values = (self._input_type.to_internal_type(value) for value, _ in elements)

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "elements")
            with open(path, "wb") as stream:
                PickleSerializer().serialize(values, stream)
            self._bridge.processElements(
                harness, path, self._input_type.get_java_type_info(), timestamps)

    def process_watermark(self, timestamp: int) -> None:
        """Advance the input watermark."""
        self.java_harness.processWatermark(timestamp)
        self._drain_mailbox()

    def process_watermark_status(self, status: WatermarkStatus) -> None:
        """Mark the input active or idle."""
        if not isinstance(status, WatermarkStatus):
            raise TypeError("status must be a WatermarkStatus")
        harness = self.java_harness
        statuses = get_gateway().jvm.org.apache.flink.streaming.runtime.watermarkstatus
        harness.processWatermarkStatus(getattr(statuses.WatermarkStatus, status.name))
        self._drain_mailbox()

    def process_record_attributes(self, attributes: RecordAttributes) -> None:
        """Send record attributes to the input."""
        harness = self.java_harness
        streamrecord = get_gateway().jvm.org.apache.flink.streaming.runtime.streamrecord
        harness.processRecordAttributes(streamrecord.RecordAttributes(attributes.backlog))
        self._drain_mailbox()

    def get_current_watermark(self) -> int:
        """Return the input watermark."""
        return self.java_harness.getCurrentWatermark()

    def end_input(self) -> None:
        """Signal that the input ended and flush pending work."""
        self.java_harness.endInput()
        self._drain_mailbox()


class ProcessFunctionTestHarness(_OneInputTestHarness):
    """
    Run an unkeyed :class:`~pyflink.datastream.functions.ProcessFunction` in a Java operator
    test harness. The constructor creates the Java harness. Enter the context manager
    or call :meth:`open` before sending input.

    Input and output default to pickled Python values. Register side output tags at
    construction so the operator can route yields of ``(output_tag, value)``. Timestamps
    and watermarks are in milliseconds. Use ``execution_mode=PROCESS_MODE`` to run the
    function through the Beam runner.
    """

    def __init__(
        self,
        func: ProcessFunction,
        input_type: Optional[TypeInformation] = None,
        output_type: Optional[TypeInformation] = None,
        side_output_tags: Optional[Sequence[OutputTag]] = None,
        execution_mode: str = THREAD_MODE,
        config: Optional[Configuration] = None,
    ) -> None:
        if not isinstance(func, ProcessFunction):
            raise TypeError("func must be a ProcessFunction")
        super().__init__(input_type, output_type, side_output_tags, execution_mode, config)
        self._func = func
        self._create_harness(config)

    def _create_operator(
        self, j_config: JavaObject, j_input: JavaObject, j_output: JavaObject
    ) -> JavaObject:
        from pyflink.fn_execution.flink_fn_execution_pb2 import UserDefinedDataStreamFunction

        jvm = get_gateway().jvm
        j_function = create_j_data_stream_python_function_info(
            self._func, UserDefinedDataStreamFunction.PROCESS)
        operator_class = (jvm.EmbeddedPythonProcessOperator if self._execution_mode == THREAD_MODE
                          else jvm.ExternalPythonProcessOperator)
        return operator_class(j_config, j_function, j_input, j_output)
