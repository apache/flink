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

"""
Tests for the CSE sequential execution logic in ScalarFunctionOperation.

When Python UDFs use refIndex (full-tree CSE), the execution switches from a
lambda-based approach to a sequential model where each UDF result is stored
in a `results` list for later reference.
"""

import unittest

import cloudpickle

from pyflink.fn_execution import flink_fn_execution_pb2
from pyflink.fn_execution.table.operations import ScalarFunctionOperation
from pyflink.table.udf import DelegatingScalarFunction, _RowInputFunction


def _make_udf_payload(func):
    """Serialize a Python function into a UDF payload (cloudpickle of DelegatingScalarFunction)."""
    return cloudpickle.dumps(DelegatingScalarFunction(func))


def _build_serialized_fn(udf_protos, output_indices=None):
    """
    Build a UserDefinedFunctions protobuf message from a list of UserDefinedFunction protos.
    """
    serialized_fn = flink_fn_execution_pb2.UserDefinedFunctions()
    serialized_fn.metric_enabled = False
    for udf_proto in udf_protos:
        serialized_fn.udfs.append(udf_proto)
    if output_indices is not None:
        for index in output_indices:
            serialized_fn.output_indices.append(index)
    return serialized_fn


def _make_udf_proto(payload, inputs):
    """
    Create a UserDefinedFunction proto.

    :param payload: serialized UDF bytes
    :param inputs: list of Input protos
    """
    udf = flink_fn_execution_pb2.UserDefinedFunction()
    udf.payload = payload
    for inp in inputs:
        udf.inputs.append(inp)
    return udf


def _make_row_identity_proto(field_names, inputs):
    function = _RowInputFunction(DelegatingScalarFunction(lambda row: row), field_names)
    proto = _make_udf_proto(cloudpickle.dumps(function), inputs)
    proto.takes_row_as_input = True
    return proto


def _input_offset(offset):
    """Create an Input proto with inputOffset."""
    inp = flink_fn_execution_pb2.Input()
    inp.inputOffset = offset
    return inp


def _input_ref_index(index):
    """Create an Input proto with refIndex (CSE reference)."""
    inp = flink_fn_execution_pb2.Input()
    inp.refIndex = index
    return inp


def _input_udf(udf_proto):
    """Create an Input proto with a nested UDF (traditional chaining)."""
    inp = flink_fn_execution_pb2.Input()
    inp.udf.CopyFrom(udf_proto)
    return inp


class TestScalarFunctionCse(unittest.TestCase):
    """
    Tests for CSE sequential execution in ScalarFunctionOperation.

    Java side deduplicates Python UDF calls and encodes shared sub-expressions
    as refIndex=N. Python side detects this and generates a sequential function
    that stores intermediate results. Without refIndex, lambda codegen is used.
    """

    def test_cse_sequential_execution(self):
        """
        Verify refIndex triggers sequential codegen and produces correct results.

        Scenario: udf1(x,y), udf2(udf1(x,y)), udf3(udf1(x,y), udf2(udf1(x,y)))
        Flattened: [udf1(v[0],v[1]), udf2(results[0]), udf3(results[0],results[1])]
        """
        udf1_payload = _make_udf_payload(lambda x, y: x + y)
        udf2_payload = _make_udf_payload(lambda x: x * 3)
        udf3_payload = _make_udf_payload(lambda a, b: a + b)

        udf1_proto = _make_udf_proto(udf1_payload, [_input_offset(0), _input_offset(1)])
        udf2_proto = _make_udf_proto(udf2_payload, [_input_ref_index(0)])
        udf3_proto = _make_udf_proto(udf3_payload, [_input_ref_index(0), _input_ref_index(1)])

        serialized_fn = _build_serialized_fn([udf1_proto, udf2_proto, udf3_proto])

        op = ScalarFunctionOperation(serialized_fn)

        # Verify the function name confirms CSE codegen path
        self.assertEqual(op.func.__name__, '_sequential_execute')

        # Verify the actual generated code content from ScalarFunctionOperation
        generated_code = op._generated_code
        self.assertIn('def _sequential_execute(value):', generated_code)
        self.assertIn('results = [None] * 3', generated_code)
        # udf2/udf3 reference earlier results via results[N]
        self.assertIn('results[0]', generated_code)
        self.assertIn('results[1]', generated_code)
        # only the projected results are emitted, selected by index
        self.assertIn('return [', generated_code)

        # Verify computation results
        result = op.func([3, 4])
        # udf1(3, 4) = 7, udf2(7) = 21, udf3(7, 21) = 28
        self.assertEqual(result[0], 7)
        self.assertEqual(result[1], 21)
        self.assertEqual(result[2], 28)

    def test_no_cse_lambda_execution(self):
        """
        Verify that without refIndex, traditional lambda codegen is used,
        both for independent UDFs and for traditional nested UDF encoding.
        """
        # --- Scenario 1: Independent UDFs, no CSE ---
        udf1_payload = _make_udf_payload(lambda x: x * 2)
        udf2_payload = _make_udf_payload(lambda x: x + 10)

        udf1_proto = _make_udf_proto(udf1_payload, [_input_offset(0)])
        udf2_proto = _make_udf_proto(udf2_payload, [_input_offset(1)])

        op = ScalarFunctionOperation(_build_serialized_fn([udf1_proto, udf2_proto]))

        self.assertEqual(op.func.__name__, '<lambda>')
        self.assertTrue(op._generated_code.startswith('lambda value:'))
        self.assertNotIn('results[', op._generated_code)

        result = op.func([5, 3])
        # udf1(5) = 10, udf2(3) = 13
        self.assertEqual(result[0], 10)
        self.assertEqual(result[1], 13)

        # --- Scenario 2: Traditional nested UDF encoding, no refIndex ---
        inner_udf1_proto = _make_udf_proto(udf1_payload, [_input_offset(0)])
        outer_udf2_proto = _make_udf_proto(udf2_payload, [_input_udf(inner_udf1_proto)])

        op2 = ScalarFunctionOperation(_build_serialized_fn([outer_udf2_proto]))

        self.assertEqual(op2.func.__name__, '<lambda>')
        self.assertNotIn('results[', op2._generated_code)

        # udf2(udf1(5)) = udf2(10) = 20
        self.assertEqual(op2.func([5])[0], 20)

    def test_row_input_uses_its_own_offsets(self):
        from pyflink.common import Row, RowKind

        def row_udf(*offsets):
            proto = _make_udf_proto(_make_udf_payload(lambda row: row),
                                    [_input_offset(i) for i in offsets])
            proto.takes_row_as_input = True
            return proto

        op = ScalarFunctionOperation(_build_serialized_fn([
            row_udf(0, 1), row_udf(2, 0), row_udf(0, 1, 2)]))
        row = Row(a=11, b=22, c=33)
        row.set_row_kind(RowKind.UPDATE_AFTER)
        prefix, reordered, unchanged = op.func(row)
        self.assertEqual(tuple(prefix), (11, 22))
        self.assertEqual(tuple(reordered), (33, 11))
        self.assertEqual(reordered.c, 33)
        self.assertEqual(reordered.get_row_kind(), RowKind.UPDATE_AFTER)
        self.assertIs(unchanged, row)

    def test_map_skips_relabeling_when_input_names_match(self):
        from pyflink.common import Row

        proto = _make_row_identity_proto(["a", "b"], [_input_offset(0), _input_offset(1)])
        serialized_fn = _build_serialized_fn([proto])

        direct = ScalarFunctionOperation(serialized_fn, input_field_names=["a", "b"])
        self.assertNotIn("_set_row_field_names", direct._generated_code)
        row = Row(a=11, b=91)
        self.assertIs(direct.func(row)[0], row)

        renamed = ScalarFunctionOperation(serialized_fn, input_field_names=["b", "a"])
        self.assertEqual(renamed.func(Row(b=11, a=91))[0].a, 11)

    def test_nested_row_input_projects_flattened_sequences(self):
        def nested(offsets, one_arg_optimization=False):
            identity = _make_udf_payload(lambda x: x)
            inner = _make_udf_proto(identity, [_input_offset(i) for i in offsets])
            inner.takes_row_as_input = True
            outer = _make_udf_proto(identity, [_input_udf(inner)])
            return ScalarFunctionOperation(_build_serialized_fn([outer]),
                                           one_arg_optimization=one_arg_optimization)

        op = nested([0, 0, 1])
        self.assertEqual(op.func([11, 91])[0], [11, 11, 91])
        self.assertEqual(op.func((11, 91))[0], (11, 11, 91))

        single = nested([0], one_arg_optimization=True)
        repeated = nested([0, 0], one_arg_optimization=True)
        self.assertEqual(single.func("ab")[0], "ab")
        self.assertEqual(repeated.func("ab")[0], ("ab", "ab"))

    def test_chained_map_aliases_do_not_modify_a_shared_result(self):
        from pyflink.common import Row, RowKind

        function = _RowInputFunction(DelegatingScalarFunction(lambda row: row), None, ["a", "b"])
        source = _make_udf_proto(cloudpickle.dumps(function), [_input_offset(0)])
        left = _make_row_identity_proto(["x", "y"], [_input_ref_index(0)])
        right = _make_row_identity_proto(["b", "a"], [_input_ref_index(0)])
        nested = _make_row_identity_proto(["payload"], [_input_ref_index(0)])
        op = ScalarFunctionOperation(_build_serialized_fn([source, left, right, nested]))

        row = Row.of_kind(RowKind.UPDATE_AFTER, b=91, a=11)
        original, first, second, column = op.func([row])
        self.assertEqual(original.as_dict(), {"b": 91, "a": 11})
        self.assertEqual(first.as_dict(), {"x": 11, "y": 91})
        self.assertEqual(second.as_dict(), {"b": 11, "a": 91})
        self.assertEqual(column.as_dict(), {"b": 91, "a": 11})
        self.assertEqual(first.get_row_kind(), RowKind.UPDATE_AFTER)

    def test_cse_with_takes_row_as_input(self):
        """
        Verify that when takesRowAsInput=True but the UDF receives its input
        via refIndex (CSE), the generated code uses results[N] instead of
        overriding with `value`.
        """
        from pyflink.common import Row

        # func: reads value[0], returns Row(a, b)
        func_payload = _make_udf_payload(lambda x: Row(a=x + 1, b=x * x))
        # func2: takes Row, returns Row
        func2_payload = _make_udf_payload(lambda x: Row(a=x.a + 1, b=x.b * 2))

        func_proto = _make_udf_proto(func_payload, [_input_offset(0)])
        func_proto.takes_row_as_input = False

        # func2 references func's result via refIndex=0
        func2_proto = _make_udf_proto(func2_payload, [_input_ref_index(0)])
        func2_proto.takes_row_as_input = True

        op = ScalarFunctionOperation(_build_serialized_fn([func_proto, func2_proto]))

        self.assertEqual(op.func.__name__, '_sequential_execute')
        # func2 (results[1]) should receive results[0], NOT `value`
        line2 = [l for l in op._generated_code.split('\n') if 'results[1]' in l][0]
        self.assertIn('results[0]', line2, "func2 should receive results[0], not value")

        result = op.func([3])
        # func(3) = Row(a=4, b=9); func2(Row(4, 9)) = Row(a=5, b=18)
        self.assertEqual(result[0].a, 4)
        self.assertEqual(result[0].b, 9)
        self.assertEqual(result[1].a, 5)
        self.assertEqual(result[1].b, 18)

    def test_output_indices_reorder_results(self):
        """
        Flattening keeps post-order, so a nested sub-expression is evaluated before the call
        referencing it. When that sub-expression is itself projected, the projection order no
        longer matches the evaluation order and output_indices carries the permutation.

        Scenario: SELECT outer(inner(x)), inner(x)
        Evaluated: [inner(v[0]), outer(results[0])]  ->  output_indices = [1, 0]
        """
        inner_payload = _make_udf_payload(lambda x: x + 1)
        outer_payload = _make_udf_payload(lambda x: x * 10)

        inner_proto = _make_udf_proto(inner_payload, [_input_offset(0)])
        outer_proto = _make_udf_proto(outer_payload, [_input_ref_index(0)])

        op = ScalarFunctionOperation(
            _build_serialized_fn([inner_proto, outer_proto], output_indices=[1, 0]))

        self.assertEqual(op.func.__name__, '_sequential_execute')
        self.assertIn('return [results[1],results[0]]', op._generated_code)

        # inner(3) = 4, outer(4) = 40; projection order is [outer, inner]
        result = op.func([3])
        self.assertEqual(result[0], 40)
        self.assertEqual(result[1], 4)

    def test_output_indices_skip_intermediate_results(self):
        """
        A purely intermediate sub-expression is consumed by reference only and must not occupy an
        output column, otherwise it would shift the operator's output schema.

        Scenario: SELECT outer(inner(x))
        Evaluated: [inner(v[0]), outer(results[0])]  ->  output_indices = [1]
        """
        inner_payload = _make_udf_payload(lambda x: x + 1)
        outer_payload = _make_udf_payload(lambda x: x * 10)

        inner_proto = _make_udf_proto(inner_payload, [_input_offset(0)])
        outer_proto = _make_udf_proto(outer_payload, [_input_ref_index(0)])

        op = ScalarFunctionOperation(
            _build_serialized_fn([inner_proto, outer_proto], output_indices=[1]))

        self.assertEqual(op.func.__name__, '_sequential_execute')
        self.assertIn('return [results[1]]', op._generated_code)

        # only the outer result is emitted
        result = op.func([3])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0], 40)

    def test_output_indices_without_result_ref(self):
        """
        output_indices must be honored even when no UDF consumes another result.

        This occurs when one evaluation supplies multiple output columns, for example when equal
        top-level calls from an older compiled plan are deduplicated during translation.
        """
        func_payload = _make_udf_payload(lambda x: x + 1)
        func_proto = _make_udf_proto(func_payload, [_input_offset(0)])

        op = ScalarFunctionOperation(
            _build_serialized_fn([func_proto], output_indices=[0, 0]))

        self.assertEqual(op.func.__name__, '_sequential_execute')
        self.assertIn('return [results[0],results[0]]', op._generated_code)
        self.assertEqual(op.func([3]), [4, 4])


if __name__ == '__main__':
    unittest.main()
