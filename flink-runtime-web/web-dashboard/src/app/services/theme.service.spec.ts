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

import { TestBed } from '@angular/core/testing';

import { NzConfigService } from 'ng-zorro-antd/core/config';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { DARK_STYLESHEET_HREF, THEME_STORAGE_KEY, ThemeService } from './theme.service';

const darkLink = (): HTMLLinkElement | null =>
  document.querySelector<HTMLLinkElement>(`link[href="${DARK_STYLESHEET_HREF}"]`);

describe('ThemeService', () => {
  const set = vi.fn();
  let systemDark = false;
  let changeListeners: Array<() => void> = [];
  let originalMatchMedia: typeof window.matchMedia;

  const create = (): ThemeService => {
    TestBed.configureTestingModule({
      providers: [ThemeService, { provide: NzConfigService, useValue: { set } }]
    });
    return TestBed.inject(ThemeService);
  };

  beforeEach(() => {
    set.mockReset();
    systemDark = false;
    changeListeners = [];
    localStorage.clear();
    originalMatchMedia = window.matchMedia;
    window.matchMedia = ((query: string) => ({
      ...originalMatchMedia(query),
      get matches() {
        return systemDark;
      },
      addEventListener: (_: string, listener: () => void) => {
        changeListeners.push(listener);
      }
    })) as unknown as typeof window.matchMedia;
  });

  afterEach(() => {
    window.matchMedia = originalMatchMedia;
    darkLink()?.remove();
    document.documentElement.removeAttribute('data-theme');
    TestBed.resetTestingModule();
  });

  it('follows the operating system preference when nothing is stored', async () => {
    systemDark = true;
    const service = create();
    const booted = service.boot();
    // jsdom never fetches stylesheets, so signal the load that boot waits for.
    darkLink()!.dispatchEvent(new Event('load'));
    await booted;

    expect(service.theme).toBe('dark');
    expect(document.documentElement.getAttribute('data-theme')).toBe('dark');
    expect(darkLink()).not.toBeNull();
    expect(set).toHaveBeenCalledWith('codeEditor', { defaultEditorOption: { theme: 'vs-dark' } });
    expect(localStorage.getItem(THEME_STORAGE_KEY)).toBeNull();
  });

  it('starts light without the dark stylesheet on a light system', async () => {
    const service = create();
    await service.boot();

    expect(service.theme).toBe('light');
    expect(document.documentElement.getAttribute('data-theme')).toBe('light');
    expect(darkLink()).toBeNull();
    expect(set).toHaveBeenCalledWith('codeEditor', { defaultEditorOption: { theme: 'vs' } });
  });

  it('stores the chosen theme and lets it win over the system preference', () => {
    const service = create();
    service.setTheme('dark');

    expect(service.theme).toBe('dark');
    expect(localStorage.getItem(THEME_STORAGE_KEY)).toBe('dark');

    TestBed.resetTestingModule();
    expect(create().theme).toBe('dark');
  });

  it('toggles between light and dark', () => {
    const service = create();
    service.toggle();
    expect(service.theme).toBe('dark');
    expect(set).toHaveBeenLastCalledWith('codeEditor', { defaultEditorOption: { theme: 'vs-dark' } });

    service.toggle();
    expect(service.theme).toBe('light');
    expect(darkLink()).toBeNull();
  });

  it('falls back to light when the dark stylesheet fails to load', async () => {
    systemDark = true;
    const service = create();
    const booted = service.boot();
    darkLink()!.dispatchEvent(new Event('error'));
    await booted;

    expect(service.theme).toBe('light');
    expect(document.documentElement.getAttribute('data-theme')).toBe('light');
    expect(darkLink()).toBeNull();
    expect(set).toHaveBeenLastCalledWith('codeEditor', { defaultEditorOption: { theme: 'vs' } });
  });

  it('finishes booting when the system turns light before the dark stylesheet loads', async () => {
    systemDark = true;
    const service = create();
    const booted = service.boot();

    systemDark = false;
    changeListeners[0]();

    await expect(booted).resolves.toBeUndefined();
    expect(service.theme).toBe('light');
    expect(darkLink()).toBeNull();
  });

  it('updates the browser theme color', () => {
    const meta = document.createElement('meta');
    meta.name = 'theme-color';
    document.head.appendChild(meta);
    try {
      const service = create();
      service.setTheme('dark');
      expect(meta.content).toBe('#141518');

      service.setTheme('light');
      expect(meta.content).toBe('#ffffff');
    } finally {
      meta.remove();
    }
  });

  it('ignores a load failure of a stylesheet that was already removed', () => {
    const service = create();
    service.setTheme('dark');
    const stale = darkLink()!;
    service.setTheme('light');
    service.setTheme('dark');

    stale.dispatchEvent(new Event('error'));

    expect(service.theme).toBe('dark');
    expect(darkLink()).not.toBeNull();
  });

  it('attaches the dark stylesheet only once', () => {
    const service = create();
    service.setTheme('dark');
    service.setTheme('dark');

    expect(document.querySelectorAll(`link[href="${DARK_STYLESHEET_HREF}"]`)).toHaveLength(1);
  });

  it('tracks system preference changes only until the user picks a theme', () => {
    const service = create();
    const onChange = changeListeners[0];

    systemDark = true;
    onChange();
    expect(service.theme).toBe('dark');

    service.setTheme('light');
    onChange();
    expect(service.theme).toBe('light');
  });

  it('ignores an unknown stored value', () => {
    localStorage.setItem(THEME_STORAGE_KEY, 'system');
    systemDark = true;

    expect(create().theme).toBe('dark');
  });

  it('falls back to the system preference when storage is unavailable', () => {
    const getItem = vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new Error('blocked');
    });
    try {
      expect(create().theme).toBe('light');
    } finally {
      getItem.mockRestore();
    }
  });
});
