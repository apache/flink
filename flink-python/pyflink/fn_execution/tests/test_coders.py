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

"""Tests common to all coder implementations."""
import decimal
import logging
import os
import unittest
from unittest import mock

import pyarrow as pa
import pytz

from pyflink.common import Row, Types
from pyflink.fn_execution.coders import BigIntCoder, TinyIntCoder, BooleanCoder, \
    SmallIntCoder, IntCoder, FloatCoder, DoubleCoder, BinaryCoder, CharCoder, DateCoder, \
    TimeCoder, TimestampCoder, GenericArrayCoder, MapCoder, DecimalCoder, FlattenRowCoder, \
    RowCoder, LocalZonedTimestampCoder, BigDecimalCoder, TupleCoder, PrimitiveArrayCoder, \
    TimeWindowCoder, CountWindowCoder, InstantCoder, from_type_info, from_type_info_proto
from pyflink.fn_execution.flink_fn_execution_pb2 import TypeInfo
from pyflink.datastream.window import TimeWindow, CountWindow
from pyflink.testing.test_case_utils import PyFlinkTestCase


class ArrowSchemaTests(unittest.TestCase):
    def test_pandas_row_preserves_field_nullability(self):
        import pandas as pd
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema
        from pyflink.table.utils import pandas_to_arrow

        row_type = DataTypes.ROW([
            DataTypes.FIELD("total", DataTypes.BIGINT().not_null()),
            DataTypes.FIELD("label", DataTypes.STRING()),
        ]).not_null()
        schema = create_arrow_schema(["summary"], [row_type])
        values = [{"total": 6, "label": None}, {"total": 9, "label": "ok"}]
        dataframe = pd.DataFrame(values)
        for size in (0, len(values)):
            with self.subTest(size=size):
                batch = pandas_to_arrow(schema, pytz.UTC, [row_type], [dataframe.iloc[:size]])
                with pa.BufferOutputStream() as output:
                    with pa.ipc.new_stream(output, schema) as writer:
                        writer.write_batch(batch)
                    decoded = pa.ipc.open_stream(output.getvalue()).read_next_batch()
                self.assertEqual(decoded.schema, schema)
                self.assertFalse(decoded.column(0).type.field("total").nullable)
                self.assertTrue(decoded.column(0).type.field("label").nullable)
                self.assertEqual(decoded.to_pylist(),
                                 [{"summary": value} for value in values[:size]])

    def test_pandas_positional_rows_require_matching_arity(self):
        import pandas as pd
        from pyflink.common import Row
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema
        from pyflink.table.utils import pandas_to_arrow

        row_type = DataTypes.ROW([
            DataTypes.FIELD("a", DataTypes.BIGINT()),
            DataTypes.FIELD("b", DataTypes.BIGINT()),
        ])
        for data_type, wrap in (
            (row_type, lambda value: value),
            (DataTypes.MAP(DataTypes.STRING(), row_type), lambda value: {"key": value}),
        ):
            schema = create_arrow_schema(["value"], [data_type])
            for value in ((1,), (1, 2, 3), [1], [1, 2, 3], Row(1), Row(1, 2, 3)):
                with self.subTest(data_type=data_type, value=value):
                    with self.assertRaises(RuntimeError):
                        pandas_to_arrow(schema, pytz.UTC, [data_type],
                                        [pd.Series([wrap(value)], dtype=object)])

        schema = create_arrow_schema(["value"], [row_type])
        self.assertEqual(pandas_to_arrow(
            schema, pytz.UTC, [row_type], [pd.Series([{"a": 1}], dtype=object)]
        ).to_pylist(), [{"value": {"a": 1, "b": None}}])

    def test_pandas_row_ltz_and_arrow_array_ltz_schemas(self):
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        ltz = DataTypes.TIMESTAMP_LTZ(3)
        for data_type in (DataTypes.ROW([DataTypes.FIELD("t", ltz)]), DataTypes.ARRAY(ltz)):
            with self.subTest(data_type=data_type):
                self.assertEqual(create_arrow_schema(["value"], [data_type]),
                                 create_arrow_schema(["value"], [data_type], allow_nested=True))

        row = DataTypes.ROW([DataTypes.FIELD("v", DataTypes.BIGINT())])
        for data_type, error in (
            (DataTypes.ROW([DataTypes.FIELD("inner", row)]), TypeError),
            (DataTypes.ARRAY(row), ValueError),
        ):
            with self.subTest(data_type=data_type):
                with self.assertRaises(error):
                    create_arrow_schema(["value"], [data_type])
                self.assertEqual(len(create_arrow_schema(["value"], [data_type],
                                                         allow_nested=True)), 1)

    def test_pandas_collection_schema_allows_nested_rows_and_ltz(self):
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        row = DataTypes.ROW([DataTypes.FIELD("v", DataTypes.BIGINT())])
        ltz = DataTypes.TIMESTAMP_LTZ(3)
        key = DataTypes.STRING().not_null()
        lookup = DataTypes.MAP(key, ltz)
        for data_type in (
            DataTypes.ARRAY(row),
            DataTypes.ROW([DataTypes.FIELD("inner", row)]),
            DataTypes.ARRAY(DataTypes.ROW([DataTypes.FIELD("inner", row)])),
            DataTypes.ARRAY(DataTypes.ROW([DataTypes.FIELD("t", ltz)])),
            lookup,
            DataTypes.MAP(ltz.not_null(), DataTypes.STRING()),
            DataTypes.MAP(key, lookup),
            DataTypes.ROW([DataTypes.FIELD("m", lookup)]),
            DataTypes.ARRAY(DataTypes.ROW([DataTypes.FIELD("m", lookup)])),
        ):
            with self.subTest(data_type=data_type):
                self.assertEqual(create_arrow_schema(["value"], [data_type],
                                                     allow_nested_rows=True),
                                 create_arrow_schema(["value"], [data_type], allow_nested=True,
                                                     allow_nested_rows=True))

    def test_pandas_collection_schema_and_round_trip(self):
        import pandas as pd
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema
        from pyflink.table.utils import arrow_to_pandas, pandas_to_arrow

        names = ["values", "lookup", "record"]
        types = [
            DataTypes.ARRAY(DataTypes.INT().not_null()),
            DataTypes.MAP(DataTypes.STRING(), DataTypes.ARRAY(DataTypes.INT()).not_null()),
            DataTypes.ROW([DataTypes.FIELD("values", DataTypes.ARRAY(DataTypes.INT().not_null()))])]
        schema = create_arrow_schema(names, types)
        self.assertEqual(schema.field("values").type.value_field.name, "item")
        self.assertFalse(schema.field("values").type.value_field.nullable)
        if hasattr(pa.MapType, 'item_field'):
            self.assertFalse(schema.field("lookup").type.key_field.nullable)
            self.assertFalse(schema.field("lookup").type.item_field.nullable)
        self.assertTrue(schema.field("lookup").type.item_type.value_field.nullable)
        self.assertFalse(schema.field("record").type[0].type.value_field.nullable)

        # Correcting schema metadata must not add null checks to the pandas conversion path.
        columns = [pd.Series([[1, 2], [], None, [None]]),
                   pd.Series([[('a', [1])], [], None, [('b', None)]]),
                   pd.DataFrame({"values": [[3], [], None, [None]]})]
        batch = pandas_to_arrow(schema, pytz.UTC, types, columns)
        with pa.BufferOutputStream() as output:
            with pa.ipc.new_stream(output, schema) as writer:
                writer.write_batch(batch)
            decoded = pa.ipc.open_stream(output.getvalue()).read_next_batch()
        expected = [
            {"values": [1, 2], "lookup": [('a', [1])], "record": {"values": [3]}},
            {"values": [], "lookup": [], "record": {"values": []}},
            {"values": None, "lookup": None, "record": {"values": None}},
            {"values": [None], "lookup": [('b', None)], "record": {"values": [None]}}]
        expected = {name: [row[name] for row in expected] for name in names}
        self.assertEqual(decoded.to_pydict(), expected)
        restored = arrow_to_pandas(pytz.UTC, types, [decoded])
        self.assertEqual(pandas_to_arrow(schema, pytz.UTC, types, restored).to_pydict(), expected)

    def test_arrow_descriptor_preserves_pandas_default(self):
        from pyflink.fn_execution import flink_fn_execution_pb2 as proto
        from pyflink.fn_execution.coders import LengthPrefixBaseCoder
        import pandas as pd

        arrow_type = proto.CoderInfoDescriptor.ArrowType(schema=proto.Schema(fields=[
            proto.Schema.Field(name="name", type=proto.Schema.FieldType(
                type_name=proto.Schema.VARCHAR, nullable=True,
                var_char_info=proto.Schema.VarCharInfo(length=2147483647)))]))
        descriptor = proto.CoderInfoDescriptor(arrow_type=arrow_type)
        with mock.patch.dict(os.environ, {"TABLE_LOCAL_TIME_ZONE": "UTC"}):
            pandas_coder = LengthPrefixBaseCoder._to_field_coder(descriptor).get_impl()
            result = pandas_coder.decode(pandas_coder.encode([pd.Series(["a", None])]))
            self.assertIsInstance(result[0], pd.Series)
            self.assertEqual(result[0].tolist(), ["a", None])
            descriptor.arrow_type.batch_format = proto.CoderInfoDescriptor.ArrowType.ARROW
            arrow_coder = LengthPrefixBaseCoder._to_field_coder(descriptor).get_impl()
            batch = pa.record_batch([pa.array(["a", None])], names=["name"])
            self.assertEqual(arrow_coder.decode(arrow_coder.encode(batch)), batch)


class ArrowCodersTests(unittest.TestCase):
    from pyflink.fn_execution import coder_impl_slow as implementation

    def test_pandas_ltz_decode_preserves_instants(self):
        import pandas as pd
        from pandas.testing import assert_series_equal
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        epochs = [-1, 1704067200123, 1730611800123, 1730615400123, None]
        row_type = DataTypes.ROW([DataTypes.FIELD('ltz', DataTypes.TIMESTAMP_LTZ(3))])
        schema = create_arrow_schema(row_type.field_names(), row_type.field_types())
        for zone in ['UTC', 'Asia/Shanghai', 'America/New_York']:
            timezone = pytz.timezone(zone)
            for size in [0, len(epochs)]:
                with self.subTest(timezone=zone, size=size):
                    batch = pa.record_batch(
                        [pa.array(epochs[:size], type=pa.timestamp('ms'))], schema=schema)
                    with pa.BufferOutputStream() as output:
                        with pa.ipc.new_stream(output, schema) as writer:
                            writer.write_batch(batch)
                        data = output.getvalue().to_pybytes()
                    coder = self.implementation.ArrowCoderImpl(schema, row_type, timezone)
                    result = coder.decode(data)[0]
                    expected = pd.Series(pd.to_datetime(epochs[:size], unit='ms', utc=True),
                                         name='ltz') \
                        .dt.tz_convert(timezone)
                    self.assertEqual(zone, str(result.dt.tz))
                    assert_series_equal(result, expected.astype(result.dtype))

    def test_pandas_ltz_encode_preserves_epoch_values(self):
        import pandas as pd
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        epochs = [-1, 1704067200123, 1730611800123, 1730615400123, None]
        row_type = DataTypes.ROW([DataTypes.FIELD('ltz', DataTypes.TIMESTAMP_LTZ(3))])
        schema = create_arrow_schema(row_type.field_names(), row_type.field_types())
        aware = pd.Series(pd.to_datetime(epochs, unit='ms', utc=True)) \
            .dt.tz_convert('Asia/Shanghai')
        naive = pd.Series(pd.to_datetime(epochs, unit='ms'))
        for zone in ['UTC', 'Asia/Shanghai', 'America/New_York']:
            for values in [aware, naive]:
                for size in [0, len(epochs)]:
                    with self.subTest(timezone=zone, dtype=values.dtype, size=size):
                        coder = self.implementation.ArrowCoderImpl(
                            schema, row_type, pytz.timezone(zone))
                        encoded = coder.encode([values.iloc[:size]])
                        result = pa.ipc.open_stream(encoded).read_all().column(0)
                        self.assertEqual(epochs[:size], result.cast(pa.int64()).to_pylist())

    # 10413792000000 is 2300-01-01, outside the range of nanosecond timestamps.
    _nested_epochs = [0, -1, 1730611800123, 1730615400123, 10413792000000, None]

    @staticmethod
    def _nested_ltz_cases():
        import numpy as np
        import pandas as pd
        from pyflink.table import DataTypes

        ltz = DataTypes.TIMESTAMP_LTZ(3)
        row = DataTypes.ROW([DataTypes.FIELD('t', ltz)])
        lookup = DataTypes.MAP(DataTypes.STRING(), ltz)
        element = [(np.ndarray, 0)]
        map_value = [(list, 0), (tuple, 1)]
        # Each path starts at a Series element, after selecting the field of a DataFrame.
        return [
            (DataTypes.ARRAY(ltz), lambda t: [t], element, pd.NaT),
            (lookup, lambda t: [('k', t)], map_value, None),
            (DataTypes.MAP(ltz.not_null(), DataTypes.STRING()),
             lambda t: [(t, 'v')] if t is not None else None, [(list, 0), (tuple, 0)], None),
            (row, lambda t: {'t': t}, [], pd.NaT),
            (DataTypes.ARRAY(row), lambda t: [{'t': t}], element + [(dict, 't')], None),
            (DataTypes.ARRAY(lookup), lambda t: [[('k', t)]], element + map_value, None),
            (DataTypes.ROW([DataTypes.FIELD('m', lookup)]),
             lambda t: {'m': [('k', t)]}, map_value, None),
        ]

    def _nested_ltz_batch(self, data_type, wrap, zone):
        from pyflink.table.types import ArrayType, DataTypes, RowType, create_arrow_schema

        row_type = DataTypes.ROW([DataTypes.FIELD('payload', data_type)])
        nested_row = (isinstance(data_type, ArrayType) and
                      isinstance(data_type.element_type, RowType))
        schema = create_arrow_schema(['payload'], [data_type], allow_nested_rows=nested_row)
        column = pa.array([wrap(t) for t in self._nested_epochs], type=schema[0].type)
        batch = pa.record_batch([column], schema=schema)
        with pa.BufferOutputStream() as output:
            with pa.ipc.new_stream(output, schema) as writer:
                writer.write_batch(batch)
            data = output.getvalue().to_pybytes()
        coder = self.implementation.ArrowCoderImpl(schema, row_type, pytz.timezone(zone))
        return coder, data, column

    def test_pandas_nested_ltz_decode_preserves_instants(self):
        import numpy as np
        import pandas as pd
        from pyflink.table.types import RowType

        for zone in ['Asia/Shanghai', 'America/New_York']:
            for data_type, wrap, path, null in self._nested_ltz_cases():
                with self.subTest(timezone=zone, data_type=data_type):
                    coder, data, _ = self._nested_ltz_batch(data_type, wrap, zone)
                    result = coder.decode(data)[0]
                    if isinstance(data_type, RowType):
                        self.assertIsInstance(result, pd.DataFrame)
                        result = result[data_type[0].name]
                        if not path:
                            self.assertIsInstance(result.dtype, pd.DatetimeTZDtype)
                            self.assertEqual(zone, str(result.dtype.tz))
                    self.assertIsInstance(result, pd.Series)
                    self.assertEqual(len(self._nested_epochs), len(result))
                    for epoch, value in zip(self._nested_epochs, result):
                        if epoch is None and wrap(None) is None:
                            self.assertIsNone(value)  # Map keys cannot be null.
                            continue
                        for container, key in path:
                            self.assertIsInstance(value, container)
                            if container is np.ndarray:
                                self.assertEqual(value.dtype, object)
                            value = value[key]
                        if epoch is None:
                            self.assertIs(value, null)
                            continue
                        self.assertEqual(zone, str(value.tzinfo))
                        self.assertIsInstance(value, pd.Timestamp)
                        self.assertEqual(pd.Timestamp(epoch, unit='ms', tz='UTC'), value)
                        if zone == 'Asia/Shanghai' and epoch == 0:
                            self.assertEqual(8, value.hour)

    def test_pandas_nested_ltz_encode_preserves_epoch_values(self):
        import pandas as pd
        from pyflink.table.types import RowType

        for zone in ['Asia/Shanghai', 'America/New_York']:
            for data_type, wrap, _path, _null in self._nested_ltz_cases():
                with self.subTest(timezone=zone, data_type=data_type):
                    coder, data, expected = self._nested_ltz_batch(data_type, wrap, zone)
                    for source_zone in ['Asia/Tokyo', None]:
                        with self.subTest(source_zone=source_zone):
                            values = [wrap(None if t is None else
                                           pd.Timestamp(t, unit='ms', tz=source_zone))
                                      for t in self._nested_epochs]
                            if isinstance(data_type, RowType):
                                column = pd.DataFrame(values)
                            else:
                                column = pd.Series(values)
                            batch = pa.ipc.open_stream(coder.encode([column])).read_next_batch()
                            self.assertEqual(expected, batch.column(0))
                    encoded = coder.encode(coder.decode(data))
                    batch = pa.ipc.open_stream(encoded).read_next_batch()
                    self.assertEqual(expected, batch.column(0))

    def arrow_coder(self, schema, row_type):
        return self.implementation.ArrowCoderImpl(schema, row_type, pytz.UTC, "ARROW")

    @staticmethod
    def with_parent_nulls(column, nulls):
        validity = pa.array([not value for value in nulls]).buffers()[1]
        if pa.types.is_struct(column.type):
            buffers = [validity]
            children = [column.field(index) for index in range(column.type.num_fields)]
        else:
            buffers = [validity, column.buffers()[1]]
            if pa.types.is_map(column.type):
                children = [pa.StructArray.from_arrays(
                    [column.keys, column.items],
                    fields=[pa.field("key", column.type.key_type, nullable=False),
                            pa.field("value", column.type.item_type)])]
            else:
                children = [column.values]
        return pa.Array.from_buffers(column.type, len(column), buffers, children=children)

    def test_native_arrow_timezone(self):
        from pyflink.fn_execution import flink_fn_execution_pb2 as proto
        from pyflink.fn_execution.coders import LengthPrefixBaseCoder

        schema_proto = proto.Schema(fields=[
            proto.Schema.Field(name="number", type=proto.Schema.FieldType(
                type_name=proto.Schema.BIGINT, nullable=True)),
            proto.Schema.Field(name="timestamp", type=proto.Schema.FieldType(
                type_name=proto.Schema.TIMESTAMP, nullable=True,
                timestamp_info=proto.Schema.TimestampInfo(precision=3))),
            proto.Schema.Field(name="local_timestamp", type=proto.Schema.FieldType(
                type_name=proto.Schema.LOCAL_ZONED_TIMESTAMP, nullable=True,
                local_zoned_timestamp_info=proto.Schema.LocalZonedTimestampInfo(precision=3)))])
        descriptor = proto.CoderInfoDescriptor(arrow_type=proto.CoderInfoDescriptor.ArrowType(
            schema=schema_proto, batch_format=proto.CoderInfoDescriptor.ArrowType.ARROW))
        batch = pa.record_batch([pa.array([1, None]), pa.array([0, None], type=pa.timestamp('ms')),
                                 pa.array([0, None], type=pa.timestamp('ms'))],
                                names=["number", "timestamp", "local_timestamp"])
        for timezone in ("UTC", "GMT+08:00", "SystemV/PST8PDT"):
            with self.subTest(timezone=timezone):
                with mock.patch.dict(os.environ, {"TABLE_LOCAL_TIME_ZONE": timezone}), \
                        mock.patch('pyflink.fn_execution.coders.coder_impl', self.implementation):
                    coder = LengthPrefixBaseCoder._to_field_coder(descriptor).get_impl()
                    self.assertEqual(coder.decode(coder.encode(batch)), batch)

    def test_arrow_nested_nullability(self):
        from pyflink.table import DataTypes
        from pyflink.table.types import to_arrow_type

        row_type = DataTypes.ROW([
            DataTypes.FIELD("values", DataTypes.ARRAY(DataTypes.INT().not_null()))])
        schema = pa.schema([pa.field("values", to_arrow_type(row_type.field_types()[0]))])
        coder = self.arrow_coder(schema, row_type)
        batch = pa.record_batch([pa.array([[1, None]], type=pa.list_(pa.int32()))], schema=schema)
        with self.assertRaisesRegex(ValueError, "values.*not nullable"):
            coder.encode(batch)

        valid = pa.record_batch([pa.array([[1, 2], None], type=pa.list_(pa.int32()))],
                                schema=schema)
        self.assertEqual(coder.decode(coder.encode(valid)), valid)

    def test_struct_map_and_temporal_results(self):
        import datetime
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        row_type = DataTypes.ROW([
            DataTypes.FIELD("record", DataTypes.ROW([
                DataTypes.FIELD("inner", DataTypes.ROW([
                    DataTypes.FIELD("value", DataTypes.INT().not_null())]))])),
            DataTypes.FIELD("lookup", DataTypes.MAP(
                DataTypes.STRING().not_null(), DataTypes.INT().not_null())),
            DataTypes.FIELD("amount", DataTypes.DECIMAL(6, 2)),
            DataTypes.FIELD("time", DataTypes.TIMESTAMP(3))])
        schema = create_arrow_schema(row_type.field_names(), row_type.field_types(),
                                     allow_nested=True)
        coder = self.arrow_coder(schema, row_type)
        rows = [
            {"record": {"inner": {"value": 7}}, "lookup": [("a", 1)],
             "amount": decimal.Decimal("12.34"), "time": datetime.datetime(2020, 1, 2)},
            {"record": None, "lookup": None, "amount": None, "time": None},
            {"record": {"inner": None}, "lookup": [],
             "amount": decimal.Decimal("-0.50"), "time": datetime.datetime(2021, 3, 4)}]
        expected = {name: [row[name] for row in rows] for name in schema.names}
        batch = pa.record_batch([pa.array(expected[field.name], type=field.type)
                                 for field in schema], schema=schema)
        self.assertEqual(coder.decode(coder.encode(batch)).to_pydict(), expected)
        self.assertEqual(coder.decode(coder.encode(batch.slice(1))).to_pydict(),
                         {name: values[1:] for name, values in expected.items()})

        for field, value, message in (
            ("record", {"inner": {"value": None}}, "record.inner.value.*not nullable"),
            ("lookup", [("a", None)], "lookup.value.*not nullable"),
        ):
            with self.subTest(field=field):
                invalid_values = {**rows[0], field: value}
                invalid = pa.record_batch([
                    pa.array([invalid_values[child.name]], type=child.type) for child in schema],
                    schema=schema)
                with self.assertRaisesRegex(ValueError, message):
                    coder.encode(invalid)

        wrong = pa.StructArray.from_arrays([pa.array([1], type=pa.int64())], names=["value"])
        invalid = pa.record_batch([pa.StructArray.from_arrays([wrong], names=["inner"]),
                                   batch.column(1).slice(0, 1), batch.column(2).slice(0, 1),
                                   batch.column(3).slice(0, 1)], names=schema.names)
        with self.assertRaisesRegex(TypeError, "record.inner.value.*int64.*int32"):
            coder.encode(invalid)

    def test_native_arrow_round_trip(self):
        from pyflink.table import DataTypes

        row_type = DataTypes.ROW([DataTypes.FIELD("name", DataTypes.STRING())])
        schema = pa.schema([pa.field("name", pa.string())])
        coder = self.arrow_coder(schema, row_type)
        batch = pa.record_batch([pa.array(["ALICE", None, "BOB"])], schema=schema)
        self.assertEqual(coder.decode(coder.encode(batch)), batch)

        with self.assertRaisesRegex(TypeError, "name.*string"):
            coder.encode(pa.record_batch([pa.array([1, 2])], names=["name"]))

    def test_pandas_map_round_trip(self):
        import pandas as pd
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        row_type = DataTypes.ROW([
            DataTypes.FIELD("lookup", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT()))])
        schema = create_arrow_schema(row_type.field_names(), row_type.field_types())
        coder = self.implementation.ArrowCoderImpl(schema, row_type, pytz.UTC)
        values = pd.Series([[("value", 10)], [("value", 20)], None, []])
        result = coder.decode(coder.encode([values]))
        self.assertEqual(result[0].tolist(), [[("value", 10)], [("value", 20)], None, []])

    def test_pandas_table_row_results_round_trip(self):
        import datetime
        import pandas as pd
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        result_type = DataTypes.ROW([
            DataTypes.FIELD("ts", DataTypes.TIMESTAMP_LTZ(3)),
            DataTypes.FIELD("payload", DataTypes.ROW([
                DataTypes.FIELD("v", DataTypes.BIGINT()),
                DataTypes.FIELD("other", DataTypes.BIGINT())])),
            DataTypes.FIELD("other", DataTypes.ROW([DataTypes.FIELD("v", DataTypes.STRING())])),
        ])
        timezone = pytz.timezone("Asia/Shanghai")
        columns = [
            pd.Series(pd.to_datetime(["2020-01-01T00:00:00Z", None]).tz_convert(timezone)),
            pd.DataFrame({"v": pd.Series([9007199254740993, None], dtype=object),
                          "other": pd.Series([7, None], dtype=object)}),
            pd.DataFrame({"v": ["other", None]}),
        ]
        cases = [
            (columns, [
                {"result": {"ts": datetime.datetime(2020, 1, 1, 0),
                            "payload": {"v": 9007199254740993, "other": 7},
                            "other": {"v": "other"}}},
                {"result": {"ts": None, "payload": {"v": None, "other": None},
                            "other": {"v": None}}},
            ]),
            ([column.head(0) for column in columns], []),
        ]
        for result, expected in cases:
            with self.subTest(empty_batch=not expected):
                row_type = DataTypes.ROW([DataTypes.FIELD("result", result_type)])
                schema = create_arrow_schema(row_type.field_names(), row_type.field_types(),
                                             allow_nested=True)
                coder = self.implementation.ArrowCoderImpl(
                    schema, row_type, timezone, "PANDAS", True)
                restored = self.arrow_coder(schema, row_type).decode(
                    coder.encode([pd.concat(result, axis=1)])).to_pylist()
                self.assertEqual(restored, expected)

    def test_pandas_row_collections_round_trip(self):
        import numpy as np
        import pandas as pd
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        mapping = DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT())
        row_type = DataTypes.ROW([
            DataTypes.FIELD("payload", DataTypes.ROW([DataTypes.FIELD("payload", mapping)])),
            DataTypes.FIELD("legacy", DataTypes.ARRAY(DataTypes.BIGINT()))])
        schema = create_arrow_schema(row_type.field_names(), row_type.field_types())
        coder = self.implementation.ArrowCoderImpl(schema, row_type, pytz.UTC)
        columns = [pd.Series([{"payload": [("x", 1), ("y", 2)]}, {"payload": []}]),
                   pd.Series([[1, None], []])]
        encoded = coder.encode(columns)
        restored = coder.decode(encoded)
        self.assertEqual(restored[0]["payload"].tolist(), [[("x", 1), ("y", 2)], []])
        self.assertEqual(restored[1].iloc[0].dtype, np.dtype("float64"))
        self.assertEqual(restored[1].iloc[0][0], 1.0)
        self.assertTrue(np.isnan(restored[1].iloc[0][1]))
        arrow_coder = self.arrow_coder(schema, row_type)
        self.assertEqual(arrow_coder.decode(coder.encode(restored)).to_pylist(),
                         arrow_coder.decode(encoded).to_pylist())

    def test_inferred_struct_nullability(self):
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        row_type = DataTypes.ROW([DataTypes.FIELD("wrapped", DataTypes.ROW([
            DataTypes.FIELD("v", DataTypes.BIGINT().not_null())]))])
        schema = create_arrow_schema(row_type.field_names(), row_type.field_types(),
                                     allow_nested=True)
        coder = self.arrow_coder(schema, row_type)
        column = pa.StructArray.from_arrays([pa.array([0, 1, 2])], names=["v"])
        with_nulls = pa.StructArray.from_arrays([pa.array([None, 1, 2])], names=["v"])
        for values in (column, column.slice(1), column.slice(1, 0),
                       with_nulls.slice(1), with_nulls.slice(1, 0)):
            with self.subTest(offset=values.offset, length=len(values)):
                result = coder.decode(coder.encode(pa.record_batch([values], names=["wrapped"])))
                self.assertEqual(result.schema, schema)
                self.assertEqual(result.column(0).to_pylist(), values.to_pylist())
        invalid = pa.StructArray.from_arrays([pa.array([None], type=pa.int64())], names=["v"])
        with self.assertRaisesRegex(ValueError, "wrapped.v.*not nullable"):
            coder.encode(pa.record_batch([invalid], names=["wrapped"]))

    def test_sliced_container_nullability(self):
        from pyflink.table import DataTypes
        from pyflink.table.types import create_arrow_schema

        item_type = DataTypes.ROW([DataTypes.FIELD("required", DataTypes.INT().not_null())])
        items = pa.array([{"required": None}, {"required": 1}, {"required": None},
                          {"required": None}, None, {"required": None}],
                         type=pa.struct([pa.field("required", pa.int32())]))
        booleans = pa.array([None, True, None, None, False, None])
        nulls = [False, False, True, False, False, False]
        offsets = pa.array([0, 1, 2, 2, 4, 5, 6], type=pa.int32())
        for data_type, column, first, last in (
            (DataTypes.ROW([DataTypes.FIELD("value", item_type)]),
             pa.StructArray.from_arrays([items], names=["value"]),
             {"value": {"required": 1}}, {"value": None}),
            (DataTypes.ARRAY(item_type), pa.ListArray.from_arrays(offsets, items),
             [{"required": 1}], [None]),
            (DataTypes.MAP(DataTypes.STRING().not_null(), item_type),
             pa.MapArray.from_arrays(offsets, pa.array(['k'] * 6), items),
             [('k', {"required": 1})], [('k', None)]),
            (DataTypes.ARRAY(DataTypes.BOOLEAN().not_null()),
             pa.ListArray.from_arrays(offsets, booleans), [True], [False]),
            (DataTypes.MAP(DataTypes.STRING().not_null(), DataTypes.BOOLEAN().not_null()),
             pa.MapArray.from_arrays(offsets, pa.array(['k'] * 6), booleans),
             [('k', True)], [('k', False)]),
        ):
            with self.subTest(data_type=data_type):
                column = self.with_parent_nulls(column, nulls)
                row_type = DataTypes.ROW([DataTypes.FIELD("record", DataTypes.ROW([
                    DataTypes.FIELD("container", data_type)]))])
                schema = create_arrow_schema(row_type.field_names(), row_type.field_types(),
                                             allow_nested=True)
                outer = self.with_parent_nulls(
                    pa.StructArray.from_arrays([column], names=["container"]),
                    [False, False, False, True, False, False])
                batch = pa.record_batch([outer], names=["record"])
                coder = self.arrow_coder(schema, row_type)
                self.assertEqual(coder.decode(coder.encode(batch.slice(1, 4))).to_pydict(), {
                    "record": [{"container": first}, {"container": None},
                               None, {"container": last}]})
                self.assertEqual(coder.decode(coder.encode(batch.slice(0, 0))).num_rows, 0)
                with self.assertRaisesRegex(ValueError, "not nullable"):
                    coder.encode(batch.slice(0, 4))


try:
    from pyflink.fn_execution import coder_impl_fast
except ImportError:
    coder_impl_fast = None


@unittest.skipIf(coder_impl_fast is None, "Compiled coders are not installed")
class FastArrowCodersTests(ArrowCodersTests):
    implementation = coder_impl_fast


class LocalZonedTimestampCodersTests(unittest.TestCase):
    from pyflink.fn_execution import coder_impl_slow as implementation

    def test_timestamp_before_epoch(self):
        import datetime
        import struct

        for precision, micros in [(3, 999000), (6, 999456)]:
            with self.subTest(precision=precision):
                coder = self.implementation.TimestampCoderImpl(precision)
                value = datetime.datetime(1969, 12, 31, 23, 59, 59, micros)
                data = struct.pack('>q', -1)
                if precision == 6:
                    data += struct.pack('>i', 456000)
                self.assertEqual(data, coder.encode(value))
                self.assertEqual(value, coder.decode(data))

    def test_decode_preserves_instants(self):
        import datetime
        import struct

        for zone in ['UTC', 'Asia/Shanghai', 'America/New_York']:
            for precision in [3, 6]:
                for millis in [-1001, -1000, -1, 0, 1, 1704067200123, 1710052200123, 1710055800123,
                               1730611800123, 1730615400123]:
                    with self.subTest(zone=zone, precision=precision, millis=millis):
                        nanos = 456000 if precision == 6 else 0
                        data = struct.pack('>q', millis)
                        if precision == 6:
                            data += struct.pack('>i', nanos)
                        coder = self.implementation.LocalZonedTimestampCoderImpl(
                            precision, pytz.timezone(zone))
                        result = coder.decode(data)
                        expected = datetime.datetime(1970, 1, 1, tzinfo=pytz.UTC) + \
                            datetime.timedelta(milliseconds=millis, microseconds=nanos // 1000)
                        self.assertEqual(expected, result)
                        self.assertEqual(zone, str(result.tzinfo))

    def test_encode_preserves_epoch_values(self):
        import datetime
        import struct

        for zone in ['UTC', 'Asia/Shanghai', 'America/New_York']:
            for precision in [3, 6]:
                for millis in [-1001, -1000, -1, 0, 1, 1704067200123, 1730611800123, 1730615400123]:
                    nanos = 456000 if precision == 6 else 0
                    instant = datetime.datetime(1970, 1, 1, tzinfo=pytz.UTC) + \
                        datetime.timedelta(milliseconds=millis, microseconds=nanos // 1000)
                    expected = struct.pack('>q', millis)
                    if precision == 6:
                        expected += struct.pack('>i', nanos)
                    coder = self.implementation.LocalZonedTimestampCoderImpl(
                        precision, pytz.timezone(zone))
                    for value in [instant.astimezone(pytz.timezone('Asia/Shanghai')),
                                  instant.astimezone(pytz.timezone('America/New_York')),
                                  instant.replace(tzinfo=None)]:
                        with self.subTest(zone=zone, precision=precision, value=value):
                            self.assertEqual(expected, coder.encode(value))


@unittest.skipIf(coder_impl_fast is None, "Compiled coders are not installed")
class FastLocalZonedTimestampCodersTests(LocalZonedTimestampCodersTests):
    implementation = coder_impl_fast


class CodersTest(PyFlinkTestCase):

    def check_coder(self, coder, *values):
        coder_impl = coder.get_impl()
        for v in values:
            if isinstance(v, float):
                from pyflink.table.tests.test_udf import float_equal
                assert float_equal(v, coder_impl.decode(coder_impl.encode(v)), 1e-6)
            else:
                self.assertEqual(v, coder_impl.decode(coder_impl.encode(v)))

    # decide whether two floats are equal
    @staticmethod
    def float_equal(a, b, rel_tol=1e-09, abs_tol=0.0):
        return abs(a - b) <= max(rel_tol * max(abs(a), abs(b)), abs_tol)

    def test_bigint_coder(self):
        coder = BigIntCoder()
        self.check_coder(coder, 1, 100, -100, -1000)

    def test_big_integer_serializer(self):
        coder = from_type_info_proto(TypeInfo(type_name=TypeInfo.BIG_INT)).get_impl()
        # BigIntSerializer reserves the first four lengths for null, zero, one and ten.
        for value, data in [(None, '00000000'), (0, '00000001'), (1, '00000002'),
                            (10, '00000003'), (127, '000000057f'), (128, '000000060080'),
                            (-128, '0000000580'), (-129, '00000006ff7f')]:
            with self.subTest(value=value):
                self.assertEqual(bytes.fromhex(data), coder.encode(value))
                self.assertEqual(value, coder.decode(bytes.fromhex(data)))

    def test_char_serializer(self):
        coder = from_type_info_proto(TypeInfo(type_name=TypeInfo.CHAR)).get_impl()
        for value in ['\x00', 'A', '中', '\ud800', '\uffff']:
            with self.subTest(value=value):
                data = ord(value).to_bytes(2, 'big')
                self.assertEqual(data, coder.encode(value))
                self.assertEqual(value, coder.decode(data))
        for value in ['', 'ab', '🐿']:
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'CHAR'):
                coder.encode(value)

    def test_big_integer_and_char_state_compatibility(self):
        coder = from_type_info(Types.ROW([Types.BIG_INT(), Types.CHAR()])).get_impl()
        # Existing Python state uses a signed long and a length-prefixed UTF-8 string.
        data = bytes.fromhex('00 0000000000000007 00000003 e4b8ad')
        self.assertEqual(data, coder.encode(Row(7, '中')))
        self.assertEqual((7, '中'), tuple(coder.decode(data)))

    def test_tinyint_coder(self):
        coder = TinyIntCoder()
        self.check_coder(coder, 1, 10, 127, -128)

    def test_boolean_coder(self):
        coder = BooleanCoder()
        self.check_coder(coder, True, False)

    def test_smallint_coder(self):
        coder = SmallIntCoder()
        self.check_coder(coder, 32767, -32768, 0)

    def test_int_coder(self):
        coder = IntCoder()
        self.check_coder(coder, -2147483648, 2147483647)

    def test_float_coder(self):
        coder = FloatCoder()
        self.check_coder(coder, 1.02, 1.32)

    def test_double_coder(self):
        coder = DoubleCoder()
        self.check_coder(coder, -12.02, 1.98932)

    def test_binary_coder(self):
        coder = BinaryCoder()
        self.check_coder(coder, b'pyflink')

    def test_char_coder(self):
        coder = CharCoder()
        self.check_coder(coder, 'flink', '🐿')

    def test_date_coder(self):
        import datetime
        coder = DateCoder()
        self.check_coder(coder, datetime.date(2019, 9, 10))

    def test_time_coder(self):
        import datetime
        coder = TimeCoder()
        self.check_coder(coder, datetime.time(hour=11, minute=11, second=11, microsecond=123000))

    def test_timestamp_coder(self):
        import datetime
        coder = TimestampCoder(3)
        self.check_coder(coder, datetime.datetime(2019, 9, 10, 18, 30, 20, 123000))
        coder = TimestampCoder(6)
        self.check_coder(coder, datetime.datetime(2019, 9, 10, 18, 30, 20, 123456))

    def test_local_zoned_timestamp_coder(self):
        import datetime
        import pytz
        timezone = pytz.timezone("Asia/Shanghai")
        coder = LocalZonedTimestampCoder(3, timezone)
        self.check_coder(coder,
                         timezone.localize(datetime.datetime(2019, 9, 10, 18, 30, 20, 123000)))
        coder = LocalZonedTimestampCoder(6, timezone)
        self.check_coder(coder,
                         timezone.localize(datetime.datetime(2019, 9, 10, 18, 30, 20, 123456)))

    def test_instant_coder(self):
        from pyflink.common.time import Instant

        coder = InstantCoder()
        self.check_coder(coder, Instant(100, 2000), None, Instant(-9223372036854775808, 0))

    def test_array_coder(self):
        element_coder = BigIntCoder()
        coder = GenericArrayCoder(element_coder)
        self.check_coder(coder, [1, 2, 3, None])

    def test_primitive_array_coder(self):
        element_coder = CharCoder()
        coder = PrimitiveArrayCoder(element_coder)
        self.check_coder(coder, ['hi', 'hello', 'flink'])

    def test_map_coder(self):
        key_coder = CharCoder()
        value_coder = BigIntCoder()
        coder = MapCoder(key_coder, value_coder)
        self.check_coder(coder, {'flink': 1, 'pyflink': 2, 'coder': None})

    def test_decimal_coder(self):
        import decimal
        coder = DecimalCoder(38, 18)
        self.check_coder(coder, decimal.Decimal('0.00001'), decimal.Decimal('1.23E-8'))
        coder = DecimalCoder(4, 3)
        decimal.getcontext().prec = 2
        self.check_coder(coder, decimal.Decimal('1.001'))
        self.assertEqual(decimal.getcontext().prec, 2)

    def test_flatten_row_coder(self):
        field_coder = BigIntCoder()
        field_count = 10
        coder = FlattenRowCoder([field_coder for _ in range(field_count)]).get_impl()
        v = [None if i % 2 == 0 else i for i in range(field_count)]
        generator_result = coder.decode(coder.encode(v))
        result = []
        for item in generator_result:
            result.append(item)
        self.assertEqual(v, result)

    def test_row_coder(self):
        from pyflink.common import Row, RowKind
        field_coder = BigIntCoder()
        field_count = 10
        field_names = ['f{}'.format(i) for i in range(field_count)]
        coder = RowCoder([field_coder for _ in range(field_count)], field_names)
        v = Row(**{field_names[i]: None if i % 2 == 0 else i for i in range(field_count)})
        v.set_row_kind(RowKind.INSERT)
        self.check_coder(coder, v)
        v.set_row_kind(RowKind.UPDATE_BEFORE)
        self.check_coder(coder, v)
        v.set_row_kind(RowKind.UPDATE_AFTER)
        self.check_coder(coder, v)
        v.set_row_kind(RowKind.DELETE)
        self.check_coder(coder, v)

        coder = RowCoder([BigIntCoder(), CharCoder()], ['f1', 'f0'])
        v = Row(f0="flink", f1=11)
        self.check_coder(coder, v)

    def test_basic_decimal_coder(self):
        basic_dec_coder = BigDecimalCoder()
        value = decimal.Decimal(1.200)
        self.check_coder(basic_dec_coder, value)

    def test_tuple_coder(self):
        field_coders = [IntCoder(), CharCoder(), CharCoder()]
        tuple_coder = TupleCoder(field_coders=field_coders)
        data = (1, "Hello", "Hi")
        self.check_coder(tuple_coder, data)

    def test_window_coder(self):
        coder = TimeWindowCoder()
        self.check_coder(coder, TimeWindow(100, 1000))
        coder = CountWindowCoder()
        self.check_coder(coder, CountWindow(100))

    def test_coder_with_unmatched_type(self):
        from pyflink.common import Row
        coder = FlattenRowCoder([BigIntCoder()])
        with self.assertRaises(TypeError, msg='Expected list, got Row'):
            self.check_coder(coder, Row(1))


if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    unittest.main()
