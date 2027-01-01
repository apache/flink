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
import unittest

import cloudpickle
import pandas as pd

from pyflink.fn_execution import flink_fn_execution_pb2
from pyflink.fn_execution.table.operations import PandasBatchOverWindowAggregateFunctionOperation
from pyflink.table import DataTypes
from pyflink.table.udf import udaf


class CountingSeries(object):
    """Counts how many times the wrapped series is sliced."""

    def __init__(self, values):
        self._series = pd.Series(values)
        self.slice_count = 0

    def __len__(self):
        return len(self._series)

    @property
    def iloc(self):
        self.slice_count += 1
        return self._series.iloc


class PandasOverWindowTests(unittest.TestCase):

    @staticmethod
    def _create_operation(func, input_offsets_of_functions):
        aggregate = udaf(func, result_type=DataTypes.BIGINT(), func_type="pandas")
        payload = cloudpickle.dumps(aggregate._create_delegate_function())
        proto = flink_fn_execution_pb2.UserDefinedFunctions()
        # ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
        proto.windows.add(window_type=flink_fn_execution_pb2.OverWindow.ROW_SLIDING,
                          lower_boundary=-1, upper_boundary=0)
        for input_offsets in input_offsets_of_functions:
            function = proto.udfs.add(payload=payload, window_index=0, is_pandas_udf=True)
            for input_offset in input_offsets:
                function.inputs.add(inputOffset=input_offset)
        operation = PandasBatchOverWindowAggregateFunctionOperation(proto)
        operation.open()
        return operation

    def test_slices_only_the_inputs_of_each_function(self):
        operation = self._create_operation(lambda v: v.sum(), [[0], [1], [2]])

        inputs = [CountingSeries([1, 2, 3, 4]), CountingSeries([10, 20, 30, 40]),
                  CountingSeries([5, 6, 7, 8])]
        results = operation.process_element([inputs])

        self.assertEqual([[1, 3, 5, 7], [10, 30, 50, 70], [5, 11, 13, 15]],
                         [result.tolist() for result in results])
        self.assertEqual([4, 4, 4], [series.slice_count for series in inputs])

    def test_same_input_twice_is_the_same_series(self):
        def reset_index_and_add(a, b):
            a.reset_index(drop=True, inplace=True)
            return (a + b).sum()

        operation = self._create_operation(reset_index_and_add, [[0, 0]])

        results = operation.process_element([[pd.Series([1, 2, 3, 4])]])

        self.assertEqual([[2, 6, 10, 14]], [result.tolist() for result in results])


if __name__ == '__main__':
    unittest.main()
