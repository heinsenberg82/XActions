/**
 * Code that launches a browser must not lose it: not when a later step fails,
 * and not when two callers need the shared one at the same time.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';

const h = vi.hoisted(() => ({ launched: [], failPage: false, launch: null }));

vi.mock('puppeteer-extra', () => ({ default: { use: () => {}, launch: (...a) => h.launch(...a) } }));
vi.mock('puppeteer-extra-plugin-stealth', () => ({ default: () => ({}) }));

const tick = (ms = 5) => new Promise((r) => setTimeout(r, ms));

function fakePage() {
  return new Proxy({}, {
    get: (_, key) => {
      if (key === 'then') return undefined;
      if (key === 'isClosed') return () => false;
      if (key === 'goto') return async () => { throw new Error('net::ERR_FAILED'); };
      return async () => {};
    },
  });
}

h.launch = async () => {
  await tick();
  const browser = {
    connected: true,
    version: async () => { if (!browser.connected) throw new Error('closed'); return 'x'; },
    on: () => {},
    newPage: async () => {
      if (h.failPage) throw new Error('Target closed');
      return fakePage();
    },
    close: vi.fn(async () => { await tick(); browser.connected = false; }),
  };
  h.launched.push(browser);
  return browser;
};

const open = () => h.launched.filter((b) => b.connected).length;

beforeEach(() => {
  vi.resetModules();
  h.launched.length = 0;
  h.failPage = false;
  for (const m of ['log', 'warn', 'error']) vi.spyOn(console, m).mockImplementation(() => {});
});
afterEach(() => vi.restoreAllMocks());

describe('shared browsers', () => {
  it('MCP tools: overlapping calls share one browser', async () => {
    const tools = await import('../../src/mcp/local-tools.js');
    const pages = await Promise.all([tools.getPage(), tools.getPage(), tools.getPage()]);
    expect(new Set(pages).size).toBe(1);
    expect(h.launched).toHaveLength(1);
    await tools.closeBrowser();
    expect(open()).toBe(0);
  });

  it('MCP tools: a browser that cannot open a page is closed', async () => {
    const tools = await import('../../src/mcp/local-tools.js');
    h.failPage = true;
    await expect(tools.getPage()).rejects.toThrow('Target closed');
    expect(open()).toBe(0);
  });

  it('API automation: overlapping calls share one browser, also after a crash', async () => {
    const { default: automation } = await import('../../api/services/browserAutomation.js');
    await Promise.all([automation.initialize(), automation.initialize()]);
    expect(h.launched).toHaveLength(1);

    h.launched[0].connected = false;
    const [a, b] = await Promise.all([automation.initialize(), automation.initialize()]);
    expect(a).toBe(b);
    expect(h.launched).toHaveLength(2);
    await automation.close();
    expect(open()).toBe(0);
  });
});

describe('one-shot browsers', () => {
  it('scrape() closes its browser when the page or the scrape fails', async () => {
    const { scrape } = await import('../../src/scrapers/index.js');
    await expect(scrape('twitter', 'profile', { username: 'x' })).rejects.toThrow();
    h.failPage = true;
    await expect(scrape('twitter', 'profile', { username: 'x' })).rejects.toThrow('Target closed');
    expect(h.launched).toHaveLength(2);
    expect(open()).toBe(0);
  });

  it('bulkScrape closes its browser when it cannot open a page', async () => {
    const { bulkScrape } = await import('../../src/bulk/bulkOperations.js');
    h.failPage = true;
    expect(await bulkScrape(['x'])).toHaveProperty('error');
    expect(h.launched).toHaveLength(1);
    expect(open()).toBe(0);
  });
});
