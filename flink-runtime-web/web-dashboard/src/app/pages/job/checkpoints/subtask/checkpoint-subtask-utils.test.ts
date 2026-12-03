import { strict as assert } from 'node:assert';

import { compareEndpoint, createSubtaskMap } from './checkpoint-subtask-utils';

assert.equal(compareEndpoint('10.0.0.2:8080', '10.0.0.10:8080'), -1);
assert.equal(compareEndpoint('[2001:db8::1]:8080', '[2001:db8:0:0:0:0:0:1]:8080'), 0);
assert.equal(compareEndpoint('', '10.0.0.1:8080'), 1);
assert.equal(compareEndpoint('10.0.0.1:8080', '10.0.0.1:8080'), 0);
assert.equal(createSubtaskMap(undefined).size, 0);
assert.equal(createSubtaskMap([{ subtask: 3 } as never]).get(3)?.subtask, 3);

console.log('checkpoint-subtask-utils regression tests passed');
