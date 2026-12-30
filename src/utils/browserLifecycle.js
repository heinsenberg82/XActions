// Copyright (c) 2024-2026 nich (@nichxbt). Licensed under the Apache License, Version 2.0.
/**
 * Browser ownership: every Chromium that is launched is closed exactly once,
 * and neither its processes nor its temporary profile outlive it.
 *
 * A leaked browser costs hundreds of MB in /tmp plus a process tree, so code
 * that launches one should close it with disposeBrowser() in a `finally` that
 * also covers page creation and login.
 *
 * @module utils/browserLifecycle
 * @license Apache-2.0
 */

import { rm } from 'node:fs/promises';
import { basename } from 'node:path';
import { isBrowserConnected } from './browserState.js';

const CLOSE_TIMEOUT_MS = 15_000; // a frozen Chromium never answers close()
const KILL_TIMEOUT_MS = 5_000;
const SLOT_POLL_MS = 200;

/** @type {WeakMap<object, Promise<void>>} */
const disposals = new WeakMap();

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

async function dispose(browser) {
  let proc = null;
  try { proc = browser.process?.() ?? null; } catch { /* not a local browser */ }
  const profile = tempProfileOf(proc);

  const closed = await settlesWithin((async () => browser.close())(), CLOSE_TIMEOUT_MS);

  if (proc?.pid && proc.exitCode === null && proc.signalCode === null) {
    if (!closed) console.warn(`⚠️ Browser ${proc.pid} did not close, killing it`);
    const exited = new Promise((resolve) => proc.once('exit', resolve));
    // Puppeteer launches Chromium as a group leader: take the children too.
    try { process.kill(-proc.pid, 'SIGKILL'); } catch { proc.kill('SIGKILL'); }
    await settlesWithin(exited, KILL_TIMEOUT_MS);
  }

  if (profile) {
    try {
      await rm(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
    } catch (err) {
      console.warn(`⚠️ Could not remove browser profile ${profile}: ${err.message}`);
    }
  }
}

/**
 * Close a browser for good. Never throws, and accepts null.
 *
 * Concurrent and repeated calls share one close: a second close() while the
 * first is in progress drops the connection and leaves the profile behind.
 *
 * @param {object|null|undefined} browser
 * @returns {Promise<void>}
 */
export function disposeBrowser(browser) {
  if (!browser) return Promise.resolve();
  let disposal = disposals.get(browser);
  if (!disposal) {
    disposal = dispose(browser);
    disposals.set(browser, disposal);
  }
  return disposal;
}

/**
 * Wrap an async function so that overlapping calls share one execution.
 * Keeps "launch if there is none" from launching twice and losing one.
 *
 * @template T
 * @param {() => Promise<T>} fn
 * @returns {() => Promise<T>}
 */
export function singleFlight(fn) {
  let inFlight = null;
  return () => {
    inFlight ??= fn().finally(() => { inFlight = null; });
    return inFlight;
  };
}

/**
 * A fixed number of browsers, each lent to one caller at a time.
 * Slots are reserved before any await, so `size` holds under concurrency.
 *
 * @param {{ size: number, launch: () => Promise<object> }} options
 */
export function createBrowserSlots({ size, launch }) {
  /** @type {{ browser: object|null, busy: boolean }[]} */
  const slots = [];

  async function acquire() {
    for (;;) {
      let slot = slots.find((s) => !s.busy);
      if (!slot && slots.length < size) {
        slot = { browser: null, busy: false };
        slots.push(slot);
      }
      if (slot) {
        slot.busy = true;
        if (isBrowserConnected(slot.browser)) return slot;
        try {
          await disposeBrowser(slot.browser);
          slot.browser = null;
          slot.browser = await launch();
          return slot;
        } catch (err) {
          slot.busy = false;
          throw err;
        }
      }
      await new Promise((resolve) => setTimeout(resolve, SLOT_POLL_MS));
    }
  }

  function release(slot) {
    if (slot) slot.busy = false;
  }

  async function closeAll() {
    await Promise.all(slots.splice(0).map((slot) => disposeBrowser(slot.browser)));
  }

  return { acquire, release, closeAll };
}
