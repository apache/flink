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

import { ChangeDetectorRef } from '@angular/core';

import type { Chart } from '@antv/g2';
import { ThemeService } from '@flink-runtime-web/services';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { JobChartComponent } from './job-chart.component';
import { JobChartService } from './job-chart.service';

// Constructed directly: ngAfterViewInit builds a real G2 chart against a canvas jsdom can't
// provide, so these specs drive refresh()/close() with the chart instance left as a fake.
const cdr = { detectChanges: vi.fn(), detach: vi.fn(), markForCheck: vi.fn() } as unknown as ChangeDetectorRef;
const themeService = { theme: 'light' } as unknown as ThemeService;

describe('JobChartComponent', () => {
  let component: JobChartComponent;

  beforeEach(() => {
    component = new JobChartComponent(cdr, new JobChartService(), themeService);
    component.title = 'cpu';
  });

  it('appends the metric value for its own title and forwards data to the chart', () => {
    const data = vi.fn();
    const render = vi.fn();
    component.chartInstance = { render } as unknown as Chart;
    component.lineMark = { data, scale: vi.fn() } as unknown as JobChartComponent['lineMark'];

    component.refresh({ timestamp: 1000, values: { cpu: 42, mem: 7 } });

    expect(component.latestValue).toBe(42);
    expect(component.data).toEqual([{ time: 1000, value: 42, type: 'cpu' }]);
    expect(data).toHaveBeenCalledWith(component.data);
    expect(render).toHaveBeenCalled();
  });

  it('anchors a constant series to the bottom of the y axis and labels only its value', () => {
    const scale = vi.fn();
    component.chartInstance = { render: vi.fn() } as unknown as Chart;
    component.lineMark = { data: vi.fn(), scale } as unknown as JobChartComponent['lineMark'];

    component.refresh({ timestamp: 1, values: { cpu: 0 } });
    component.refresh({ timestamp: 2, values: { cpu: 0 } });

    const [axis, options] = scale.mock.calls[scale.mock.calls.length - 1];
    expect(axis).toBe('y');
    expect(options.domain).toEqual([0, 1]);
    expect(options.tickMethod()).toEqual([0]);
  });

  it('lets g2 choose the y domain again once the values vary', () => {
    const scale = vi.fn();
    component.chartInstance = { render: vi.fn() } as unknown as Chart;
    component.lineMark = { data: vi.fn(), scale } as unknown as JobChartComponent['lineMark'];

    component.refresh({ timestamp: 1, values: { cpu: 3 } });
    component.refresh({ timestamp: 2, values: { cpu: 9 } });

    const [, options] = scale.mock.calls[scale.mock.calls.length - 1];
    expect(options.domain).toBeUndefined();
    expect(options.tickMethod).toBeUndefined();
  });

  it('keeps only the most recent 20 samples', () => {
    for (let i = 0; i < 25; i++) {
      component.refresh({ timestamp: i, values: { cpu: i } });
    }

    expect(component.data).toHaveLength(20);
    expect(component.data[0].time).toBe(5);
    expect(component.data[19].time).toBe(24);
  });

  it('emits its title when closed', () => {
    const closed = vi.fn();
    component.closed.subscribe(closed);

    component.close();

    expect(closed).toHaveBeenCalledWith('cpu');
  });

  it('reports the big layout only when sized big', () => {
    expect(component.isBig).toBe(false);
    component.size = 'big';
    expect(component.isBig).toBe(true);
  });
});
