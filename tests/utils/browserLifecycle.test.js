import { describe, it, expect, vi } from 'vitest';
import { createBrowserSlots, disposeBrowser, singleFlight } from '../../src/utils/browserLifecycle.js';

const tick = (ms = 5) => new Promise((r) => setTimeout(r, ms));

function fakeBrowser() {
  const browser = {
    connected: true,
    close: vi.fn(async () => { await tick(); browser.connected = false; }),
  };
  return browser;
}

describe('disposeBrowser', () => {
  it('closes once however many callers ask', async () => {
    const browser = fakeBrowser();
    await Promise.all([disposeBrowser(browser), disposeBrowser(browser)]);
    await disposeBrowser(browser);
    expect(browser.close).toHaveBeenCalledTimes(1);
  });

  it('accepts null and never throws', async () => {
    await disposeBrowser(null);
    await disposeBrowser({ close: async () => { throw new Error('Connection closed'); } });
    await disposeBrowser({});
  });
});

describe('singleFlight', () => {
  it('shares one execution between overlapping calls and runs again afterwards', async () => {
    const fn = vi.fn(async () => { await tick(); return {}; });
    const once = singleFlight(fn);
    const [a, b] = await Promise.all([once(), once()]);
    expect(a).toBe(b);
    expect(await once()).not.toBe(a);
    expect(fn).toHaveBeenCalledTimes(2);
  });

  it('does not remember a failure', async () => {
    const fn = vi.fn().mockRejectedValueOnce(new Error('ENOSPC')).mockResolvedValue('ok');
    const once = singleFlight(fn);
    await expect(once()).rejects.toThrow('ENOSPC');
    await expect(once()).resolves.toBe('ok');
  });
});

describe('createBrowserSlots', () => {
  function setup() {
    const launched = [];
    const launch = vi.fn(async () => {
      await tick();
      const b = fakeBrowser();
      launched.push(b);
      return b;
    });
    return { launched, launch, slots: createBrowserSlots({ size: 2, launch }) };
  }

  it('never exceeds its size, and lends each browser to one caller at a time', async () => {
    const { launched, launch, slots } = setup();
    const inUse = new Set();
    await Promise.all(Array.from({ length: 6 }, async () => {
      const slot = await slots.acquire();
      expect(inUse.has(slot.browser)).toBe(false);
      inUse.add(slot.browser);
      await tick();
      inUse.delete(slot.browser);
      slots.release(slot);
    }));
    expect(launch).toHaveBeenCalledTimes(2);
    await slots.closeAll();
    for (const b of launched) expect(b.close).toHaveBeenCalledTimes(1);
  });

  it('replaces a dead browser once when callers overlap', async () => {
    const { launched, launch, slots } = setup();
    slots.release(await slots.acquire());
    launched[0].connected = false;

    const [a, b] = await Promise.all([slots.acquire(), slots.acquire()]);
    expect(a.browser).not.toBe(b.browser);
    expect(launch).toHaveBeenCalledTimes(3);
    await slots.closeAll();
    for (const l of launched) expect(l.close).toHaveBeenCalledTimes(1);
  });

  it('frees the slot when a launch fails', async () => {
    const { launch, slots } = setup();
    launch.mockRejectedValueOnce(new Error('ENOSPC')).mockRejectedValueOnce(new Error('ENOSPC')).mockRejectedValueOnce(new Error('ENOSPC'));
    for (let i = 0; i < 3; i++) await expect(slots.acquire()).rejects.toThrow('ENOSPC');
    expect((await slots.acquire()).browser.connected).toBe(true);
  });
});
