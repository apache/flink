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

import { DOCUMENT, Inject, Injectable } from '@angular/core';
import { BehaviorSubject, Observable } from 'rxjs';
import { distinctUntilChanged } from 'rxjs/operators';

import { NzConfigService } from 'ng-zorro-antd/core/config';

export type Theme = 'light' | 'dark';

export const THEME_STORAGE_KEY = 'flink-dashboard-theme';
// Emitted by the `theme-dark` non-injected styles bundle in angular.json.
export const DARK_STYLESHEET_HREF = 'theme-dark.css';
const DARK_STYLESHEET_ID = 'flink-theme-dark';
const DARK_SCHEME_QUERY = '(prefers-color-scheme: dark)';
// Browser UI color (mobile address bar), matching the page header of each theme.
const THEME_COLORS: Record<Theme, string> = { light: '#ffffff', dark: '#141518' };

/**
 * Light or dark theme. Until the user picks one, the theme follows the operating system preference;
 * once picked, the choice is stored and wins over the system preference.
 */
@Injectable({
  providedIn: 'root'
})
export class ThemeService {
  private readonly theme$: BehaviorSubject<Theme>;
  private readonly systemScheme?: MediaQueryList;
  private userChoice: Theme | null;
  private settlePendingLoad?: () => void;

  constructor(
    @Inject(DOCUMENT) private readonly document: Document,
    private readonly nzConfigService: NzConfigService
  ) {
    const view = this.document.defaultView;
    this.systemScheme = view?.matchMedia ? view.matchMedia(DARK_SCHEME_QUERY) : undefined;
    this.userChoice = this.readStoredTheme();
    this.theme$ = new BehaviorSubject<Theme>(this.userChoice ?? this.systemTheme());
    this.systemScheme?.addEventListener('change', () => {
      if (this.userChoice === null) {
        this.apply(this.systemTheme());
      }
    });
  }

  get theme(): Theme {
    return this.theme$.value;
  }

  themeChanges(): Observable<Theme> {
    return this.theme$.pipe(distinctUntilChanged());
  }

  /** Applies the initial theme, resolving once the dark stylesheet has loaded so the UI does not flash light. */
  boot(): Promise<void> {
    return this.apply(this.theme$.value);
  }

  setTheme(theme: Theme): void {
    this.userChoice = theme;
    this.writeStoredTheme(theme);
    this.apply(theme);
  }

  toggle(): void {
    this.setTheme(this.theme === 'dark' ? 'light' : 'dark');
  }

  private systemTheme(): Theme {
    return this.systemScheme?.matches ? 'dark' : 'light';
  }

  private apply(theme: Theme): Promise<void> {
    this.document.documentElement.setAttribute('data-theme', theme);
    this.document.querySelector('meta[name="theme-color"]')?.setAttribute('content', THEME_COLORS[theme]);
    this.nzConfigService.set('codeEditor', {
      defaultEditorOption: { theme: theme === 'dark' ? 'vs-dark' : 'vs' }
    });
    this.theme$.next(theme);
    return theme === 'dark' ? this.attachDarkStylesheet() : this.detachDarkStylesheet();
  }

  private attachDarkStylesheet(): Promise<void> {
    if (this.document.getElementById(DARK_STYLESHEET_ID)) {
      return Promise.resolve();
    }
    const link = this.document.createElement('link');
    link.id = DARK_STYLESHEET_ID;
    link.rel = 'stylesheet';
    link.href = DARK_STYLESHEET_HREF;
    const loaded = new Promise<void>(resolve => {
      this.settlePendingLoad = resolve;
      link.onload = () => resolve();
      link.onerror = () => {
        // Fall back to light rather than leaving light styles behind dark charts and editors. A link that was
        // already removed belongs to a theme that is no longer active, so its failure changes nothing.
        if (link.isConnected) {
          link.remove();
          this.apply('light');
        }
        resolve();
      };
    });
    this.document.head.appendChild(link);
    return loaded;
  }

  private detachDarkStylesheet(): Promise<void> {
    this.document.getElementById(DARK_STYLESHEET_ID)?.remove();
    // A link removed while loading need not fire load or error, so release whoever waits on it, e.g. boot().
    this.settlePendingLoad?.();
    this.settlePendingLoad = undefined;
    return Promise.resolve();
  }

  private readStoredTheme(): Theme | null {
    try {
      const stored = this.document.defaultView?.localStorage.getItem(THEME_STORAGE_KEY);
      if (stored === 'light' || stored === 'dark') {
        return stored;
      }
    } catch {
      // Storage can be unavailable (private mode, blocked site data); fall back to the system preference.
    }
    return null;
  }

  private writeStoredTheme(theme: Theme): void {
    try {
      this.document.defaultView?.localStorage.setItem(THEME_STORAGE_KEY, theme);
    } catch {
      // The choice then only lasts for this page load.
    }
  }
}
