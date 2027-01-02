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

import type { Theme } from '@flink-runtime-web/services';

// Canvas charts can't read the CSS theme tokens, so the theme-dependent chart chrome lives here.
// Status and series colors are deliberately not part of it: they keep their meaning in both themes.
export interface ChartPalette {
  // g2's dark variant keeps the classic categorical palette, so series colors don't change with the theme.
  g2Theme: 'classic' | 'classicDark';
  axisLine: string;
  grid: string;
  label: string;
  // The "no stats reported" hatch of the checkpoint timeline, mirrored by its legend swatch.
  noAckFill: string;
  noAckStripe: string;
}

export const CHART_PALETTES: Record<Theme, ChartPalette> = {
  light: {
    g2Theme: 'classic',
    axisLine: '#bfbfbf',
    grid: '#d9d9d9',
    label: '#262626',
    noAckFill: '#fff1f0',
    noAckStripe: '#ffa39e'
  },
  dark: {
    g2Theme: 'classicDark',
    axisLine: '#5c5f66',
    grid: '#3a3c42',
    label: 'rgba(255, 255, 255, 0.85)',
    noAckFill: '#2a1215',
    noAckStripe: '#a61d24'
  }
};
