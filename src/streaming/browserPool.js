// Copyright (c) 2024-2026 nich (@nichxbt). Licensed under the Apache License, Version 2.0.
/**
 * XActions Browser Pool
 * Manages a pool of Puppeteer browser instances for streaming.
 * Max 3 browsers, shared across all active streams.
 *
 * Features:
 * - Automatic pruning of disconnected / over-age browsers
 * - Acquisition timeout to prevent deadlocks
 * - Max-age recycling (30 min) to cap memory leaks
 * - Graceful page-creation failure handling
 * - Single close per browser, with a kill fallback and profile removal
 * - Health check
 *
 * @author nich (@nichxbt) - https://github.com/nirholas
 * @license Apache-2.0
 */

import { rm } from 'node:fs/promises';
import { basename } from 'node:path';
import { createBrowser, createPage, loginWithCookie } from '../scrapers/index.js';
import { isBrowserConnected } from '../utils/browserState.js';

const MAX_BROWSERS = parseInt(process.env.XACTIONS_MAX_BROWSERS || '3', 10);
const MAX_PAGES_PER_BROWSER = 5;
const MAX_BROWSER_AGE_MS = 30 * 60 * 1000; // 30 min — recycle to prevent memory leaks
const ACQUIRE_TIMEOUT_MS = 30_000; // 30s max wait
const CLOSE_TIMEOUT_MS = 15_000; // a frozen Chromium never answers close()
const KILL_TIMEOUT_MS = 5_000;

/** @type {{ browser: import('puppeteer').Browser, pages: number, createdAt: Date, id: number }[]} */
const pool = [];
let nextBrowserId = 1;
let launching = 0; // launches in flight, counted against MAX_BROWSERS

// ============================================================================
// Internal helpers
// ============================================================================

/** Resolve to true if `promise` settles within `ms`, false otherwise. */
async function settlesWithin(promise, ms) {
  let timer;
  const timeout = new Promise((resolve) => { timer = setTimeout(resolve, ms, false); });
  try {
    return await Promise.race([promise.then(() => true, () => true), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** Temporary profile Puppeteer created for this browser, or null. */
function tempProfileOf(proc) {
  const flag = '--user-data-dir=';
  const dir = proc?.spawnargs?.find((arg) => arg.startsWith(flag))?.slice(flag.length);
  return dir && basename(dir).startsWith('puppeteer_dev_') ? dir : null;
}

/**
 * Close a browser that has already left the pool, and make sure that neither
 * its processes nor its temporary profile outlive it. Never throws.
 *
 * Call it once per browser: a second close() while the first is in progress
 * drops the connection and leaves the profile (hundreds of MB) in /tmp.
 */
async function disposeBrowser({ browser, id }) {
  let proc = null;
  try { proc = browser.process?.() ?? null; } catch { /* not a local browser */ }
  const profile = tempProfileOf(proc);

  const closed = await settlesWithin((async () => browser.close())(), CLOSE_TIMEOUT_MS);

  if (proc?.pid && proc.exitCode === null && proc.signalCode === null) {
    if (!closed) console.warn(`⚠️ Browser pool: browser #${id} did not close, killing it`);
    const exited = new Promise((resolve) => proc.once('exit', resolve));
    // Puppeteer launches Chromium as a group leader: take the children too.
    try { process.kill(-proc.pid, 'SIGKILL'); } catch { proc.kill('SIGKILL'); }
    await settlesWithin(exited, KILL_TIMEOUT_MS);
  }

  if (profile) {
    try {
      await rm(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
    } catch (err) {
      console.warn(`⚠️ Browser pool: could not remove ${profile}: ${err.message}`);
    }
  }
}

/**
 * Remove disconnected and idle over-age browsers from pool.
 *
 * Entries leave the pool before the first await, so concurrent callers can
 * neither close the same browser twice nor drop a live one by a stale index.
 */
async function prunePool() {
  const now = Date.now();
  const stale = pool.filter((entry) => {
    const tooOld = now - entry.createdAt.getTime() > MAX_BROWSER_AGE_MS && entry.pages === 0;
    return tooOld || !isBrowserConnected(entry.browser);
  });
  if (stale.length === 0) return;

  for (const entry of stale) pool.splice(pool.indexOf(entry), 1);
  console.log(`🧹 Browser pool: pruned ${stale.length} stale browser(s), ${pool.length} remaining`);
  await Promise.all(stale.map(disposeBrowser));
}

// ============================================================================
// Public API
// ============================================================================

/**
 * Acquire a browser from the pool.
 * Reuses the least-loaded connected browser or spins up a new one.
 * Times out after ACQUIRE_TIMEOUT_MS.
 */
export async function acquireBrowser() {
  const deadline = Date.now() + ACQUIRE_TIMEOUT_MS;

  while (Date.now() < deadline) {
    await prunePool();

    const available = pool
      .filter((b) => isBrowserConnected(b.browser))
      .sort((a, b) => a.pages - b.pages);

    // Reuse if a browser has capacity
    if (available.length > 0 && available[0].pages < MAX_PAGES_PER_BROWSER) {
      available[0].pages++;
      return available[0].browser;
    }

    // Create new if under the cap
    if (pool.length + launching < MAX_BROWSERS) {
      launching++;
      let browser;
      try {
        browser = await createBrowser({ headless: 'new' });
      } finally {
        launching--;
      }
      const entry = { browser, pages: 1, createdAt: new Date(), id: nextBrowserId++ };
      pool.push(entry);
      console.log(`🌐 Browser pool: created browser #${entry.id} (${pool.length}/${MAX_BROWSERS})`);
      return browser;
    }

    // All at capacity — overload lightest connected browser
    if (available.length > 0) {
      available[0].pages++;
      return available[0].browser;
    }

    // Nothing available — wait and retry
    await new Promise((r) => setTimeout(r, 1000));
  }

  throw new Error(`Browser pool: timed out after ${ACQUIRE_TIMEOUT_MS / 1000}s — all browsers unavailable`);
}

/**
 * Release a browser slot back to the pool.
 */
export function releaseBrowser(browser) {
  const entry = pool.find((b) => b.browser === browser);
  if (entry) {
    entry.pages = Math.max(0, entry.pages - 1);
  }
}

/**
 * Create an authenticated page from a pooled browser.
 * Returns { browser, page } — caller must call releasePage() when done.
 */
export async function acquirePage(authToken) {
  const browser = await acquireBrowser();
  try {
    const page = await createPage(browser);
    if (authToken) {
      await loginWithCookie(page, authToken);
    }
    return { browser, page };
  } catch (err) {
    // Release the slot if page creation fails
    releaseBrowser(browser);
    throw err;
  }
}

/**
 * Release a page and its browser slot.
 */
export async function releasePage(browser, page) {
  try {
    if (page && !page.isClosed()) {
      await page.close();
    }
  } catch { /* already closed */ }
  releaseBrowser(browser);
}

/**
 * Close all browsers in the pool (for shutdown).
 */
export async function closeAll() {
  await Promise.all(pool.splice(0).map(disposeBrowser));
  console.log('🌐 Browser pool: all browsers closed');
}

/**
 * Get pool status.
 */
export function getPoolStatus() {
  return {
    browsers: pool.length,
    maxBrowsers: MAX_BROWSERS,
    maxPagesPerBrowser: MAX_PAGES_PER_BROWSER,
    totalActivePages: pool.reduce((sum, b) => sum + b.pages, 0),
    details: pool.map((b) => ({
      id: b.id,
      connected: isBrowserConnected(b.browser),
      activePages: b.pages,
      ageMs: Date.now() - b.createdAt.getTime(),
    })),
  };
}

/**
 * Health check — true if at least one browser can be acquired.
 */
export async function isHealthy() {
  try {
    await prunePool();
    const connected = pool.filter((b) => isBrowserConnected(b.browser)).length;
    return connected > 0 || pool.length < MAX_BROWSERS;
  } catch {
    return false;
  }
}
