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

import { strict as assert } from 'node:assert';

import { compareEndpoint, createSubtaskMap } from './checkpoint-subtask-utils';

assert.equal(compareEndpoint('10.0.0.2:8080', '10.0.0.10:8080'), -1);
assert.equal(compareEndpoint('[2001:db8::1]:8080', '[2001:db8:0:0:0:0:0:1]:8080'), 0);
assert.equal(compareEndpoint('', '10.0.0.1:8080'), 1);
assert.equal(compareEndpoint('10.0.0.1:8080', '10.0.0.1:8080'), 0);
assert.equal(createSubtaskMap(undefined).size, 0);
assert.equal(createSubtaskMap([{ subtask: 3 } as never]).get(3)?.subtask, 3);

console.log('checkpoint-subtask-utils regression tests passed');
