import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { EventEmitter } from 'node:events';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

vi.mock('../../src/scrapers/index.js', () => ({
  createBrowser: vi.fn(),
  createPage: vi.fn(async () => ({ isClosed: () => false, close: async () => {} })),
  loginWithCookie: vi.fn(),
}));

const tick = (ms = 5) => new Promise((r) => setTimeout(r, ms));
const OVER_AGE_MS = 31 * 60 * 1000;

let pool;
let createBrowser;
let launched;
let closeImpl;
let clockOffset;

/** Browser double that, like Puppeteer after a double close, leaves its profile behind. */
function fakeBrowser() {
  const profile = mkdtempSync(join(tmpdir(), 'puppeteer_dev_chrome_profile-test-'));
  const proc = Object.assign(new EventEmitter(), {
    pid: 2 ** 30 + launched.length, // no such process: the group kill falls back to proc.kill
    exitCode: null,
    signalCode: null,
    spawnargs: ['chromium', `--user-data-dir=${profile}`],
    kill: vi.fn((signal) => {
      proc.signalCode = signal;
      proc.emit('exit', null, signal);
    }),
  });
  const browser = {
    connected: true,
    profile,
    proc,
    process: () => proc,
    close: vi.fn(() => closeImpl(browser)),
  };
  launched.push(browser);
  return browser;
}

beforeEach(async () => {
  vi.resetModules();
  launched = [];
  clockOffset = 0;
  const realNow = Date.now.bind(Date);
  vi.spyOn(Date, 'now').mockImplementation(() => realNow() + clockOffset);
  vi.spyOn(console, 'log').mockImplementation(() => {});
  vi.spyOn(console, 'warn').mockImplementation(() => {});
  closeImpl = async (b) => {
    await tick();
    b.connected = false;
    b.proc.exitCode = 0;
  };
  ({ createBrowser } = await import('../../src/scrapers/index.js'));
  createBrowser.mockReset().mockImplementation(async () => {
    await tick();
    return fakeBrowser();
  });
  pool = await import('../../src/streaming/browserPool.js');
});

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  for (const b of launched) rmSync(b.profile, { recursive: true, force: true });
});

async function poll() {
  const { browser, page } = await pool.acquirePage();
  await pool.releasePage(browser, page);
}

describe('browserPool recycling', () => {
  it('closes each browser once and removes its profile when streams poll together', async () => {
    for (let round = 0; round < 4; round++) {
      await Promise.all([poll(), poll()]);
      clockOffset += OVER_AGE_MS;
    }
    await pool.closeAll();

    expect(launched.length).toBeGreaterThan(2);
    for (const b of launched) {
      expect(b.close).toHaveBeenCalledTimes(1);
      expect(existsSync(b.profile)).toBe(false);
    }
  });

  it('never drops a live browser from the pool without closing it', async () => {
    const [a, b] = await Promise.all([pool.acquirePage(), pool.acquirePage()]);
    await pool.releasePage(a.browser, a.page); // a is idle, b stays in use
    clockOffset += OVER_AGE_MS;

    await Promise.all([pool.isHealthy(), pool.isHealthy()]);

    expect(a.browser.close).toHaveBeenCalledTimes(1);
    expect(b.browser.close).not.toHaveBeenCalled();
    expect(pool.getPoolStatus()).toMatchObject({ browsers: 1, totalActivePages: 1 });
  });

  it('kills a frozen browser and still removes its profile', async () => {
    closeImpl = () => new Promise(() => {});
    await poll();
    const [frozen] = launched;

    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    const closing = pool.closeAll();
    await vi.advanceTimersByTimeAsync(15_000);
    vi.useRealTimers();
    await closing;

    expect(frozen.proc.kill).toHaveBeenCalledWith('SIGKILL');
    expect(existsSync(frozen.profile)).toBe(false);
  });

  it('removes the profile of a browser that crashed', async () => {
    await poll();
    const [crashed] = launched;
    crashed.connected = false;
    crashed.proc.signalCode = 'SIGSEGV';
    closeImpl = async () => { throw new Error('Connection closed'); };

    await pool.isHealthy();

    expect(existsSync(crashed.profile)).toBe(false);
    expect(pool.getPoolStatus().browsers).toBe(0);
  });

  it('counts launches in flight against the browser cap', async () => {
    await Promise.all(Array.from({ length: 6 }, () => pool.acquirePage()));
    expect(createBrowser).toHaveBeenCalledTimes(3);
  });

  it('frees the launch slot when a launch fails', async () => {
    createBrowser.mockRejectedValue(new Error('ENOSPC'));
    for (let i = 0; i < 4; i++) await expect(pool.acquirePage()).rejects.toThrow('ENOSPC');
  });
});
