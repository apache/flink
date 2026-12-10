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

import type { JobVertexSubTaskData } from '@flink-runtime-web/interfaces';

function splitEndpoint(endpoint: string): [string, string] {
  const value = endpoint.trim();
  if (value.startsWith('[')) {
    const closingBracket = value.indexOf(']');
    if (closingBracket > 0) {
      return [value.slice(1, closingBracket), value.slice(closingBracket + 1).replace(/^:/, '')];
    }
  }
  const separator = value.lastIndexOf(':');
  if (separator > 0 && value.indexOf(':') === separator) {
    return [value.slice(0, separator), value.slice(separator + 1)];
  }
  return [value, ''];
}

function normalizeIpv4(host: string): string | undefined {
  const segments = host.split('.');
  if (segments.length !== 4 || segments.some(segment => !/^\d{1,3}$/.test(segment))) {
    return undefined;
  }
  const numbers = segments.map(Number);
  return numbers.every(segment => segment <= 255)
    ? numbers.map(segment => segment.toString().padStart(3, '0')).join('')
    : undefined;
}

function normalizeIpv6(host: string): string | undefined {
  const value = host.toLowerCase();
  const sections = value.split('::');
  if (sections.length > 2) {
    return undefined;
  }
  const left = sections[0] ? sections[0].split(':') : [];
  const right = sections.length === 2 && sections[1] ? sections[1].split(':') : [];
  if (left.length + right.length > 8 || [...left, ...right].some(part => !/^[0-9a-f]{1,4}$/.test(part))) {
    return undefined;
  }
  const missing = 8 - left.length - right.length;
  if (sections.length === 1 && missing !== 0) {
    return undefined;
  }
  return [...left, ...Array(missing).fill('0'), ...right].map(part => part.padStart(4, '0')).join('');
}

function normalizeHost(host: string): string {
  const value = host.toLowerCase();
  const ipv4 = normalizeIpv4(value);
  if (ipv4) {
    return `0:${ipv4}`;
  }
  const ipv6 = normalizeIpv6(value);
  if (ipv6) {
    return `1:${ipv6}`;
  }
  return `2:${value}`;
}

function normalizePort(port: string): string {
  return /^\d+$/.test(port) ? Number(port).toString().padStart(5, '0') : port.toLowerCase();
}

export function compareEndpoint(endpointA?: string, endpointB?: string): number {
  const a = endpointA?.trim() ?? '';
  const b = endpointB?.trim() ?? '';
  if (!a || !b) {
    return a === b ? 0 : a ? -1 : 1;
  }
  const [hostA, portA] = splitEndpoint(a);
  const [hostB, portB] = splitEndpoint(b);
  const keyA = `${normalizeHost(hostA)}:${normalizePort(portA)}`;
  const keyB = `${normalizeHost(hostB)}:${normalizePort(portB)}`;
  return keyA === keyB ? 0 : keyA < keyB ? -1 : 1;
}

export function createSubtaskMap(subtasks?: JobVertexSubTaskData[]): Map<number, JobVertexSubTaskData> {
  return (subtasks ?? []).reduce((map, subtask) => {
    map.set(subtask.subtask, subtask);
    return map;
  }, new Map<number, JobVertexSubTaskData>());
}
