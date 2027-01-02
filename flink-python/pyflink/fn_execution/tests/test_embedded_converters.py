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
################################################################################
import datetime
import unittest
from types import SimpleNamespace
from unittest import mock

from pyflink.common import Row
from pyflink.fn_execution import flink_fn_execution_pb2 as proto


class EmbeddedConvertersTests(unittest.TestCase):
    def test_row_schema_converter_preserves_field_names(self):
        with mock.patch.dict("sys.modules", {"pemja": SimpleNamespace(findClass=lambda _: None)}):
            from pyflink.fn_execution.embedded.converters import from_row_schema_proto

        schema = proto.Schema(fields=[
            proto.Schema.Field(
                name="a",
                type=proto.Schema.FieldType(type_name=proto.Schema.BIGINT, nullable=True)),
            proto.Schema.Field(
                name="b",
                type=proto.Schema.FieldType(type_name=proto.Schema.BIGINT, nullable=True)),
        ])

        converter = from_row_schema_proto(schema)
        internal = converter.to_internal((0, (2, 4)))

        self.assertIsInstance(internal, Row)
        self.assertEqual((internal.a, internal.b), (2, 4))

        output_row = Row(3, 16)
        output_row.set_field_names(["a", "b"])
        self.assertEqual(converter.to_external(output_row), (0, (3, 16)))

    def test_local_zoned_timestamp_converter(self):
        with mock.patch.dict("sys.modules", {"pemja": SimpleNamespace(findClass=lambda _: None)}):
            from pyflink.fn_execution.embedded.converters import from_field_type_proto

        ltz = proto.Schema.FieldType(
            type_name=proto.Schema.LOCAL_ZONED_TIMESTAMP,
            local_zoned_timestamp_info=proto.Schema.LocalZonedTimestampInfo(precision=6))
        array = proto.Schema.FieldType(
            type_name=proto.Schema.BASIC_ARRAY, collection_element_type=ltz)
        converter = from_field_type_proto(array, "Asia/Shanghai")

        # Microseconds since the epoch, as PythonTypeUtils sends them, including a negative one.
        values = converter.to_internal((0, -1, None))
        self.assertEqual(
            (datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc),
             datetime.datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=datetime.timezone.utc),
             None),
            values)
        self.assertEqual("Asia/Shanghai", str(values[0].tzinfo))
        self.assertEqual(8, values[0].hour)

        shanghai = datetime.timezone(datetime.timedelta(hours=8))
        self.assertEqual(
            (0, 1, -1, None),
            converter.to_external((
                datetime.datetime(1970, 1, 1, 8, tzinfo=shanghai),
                # A naive datetime is taken as UTC, as in process mode.
                datetime.datetime(1970, 1, 1, 0, 0, 0, 1),
                datetime.datetime(1969, 12, 31, 23, 59, 59, 999999),
                None)))

        # Without a session time zone, the input is in the local time zone.
        value = from_field_type_proto(ltz).to_internal(0)
        self.assertEqual(datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc), value)
        self.assertIsNotNone(value.tzinfo)
