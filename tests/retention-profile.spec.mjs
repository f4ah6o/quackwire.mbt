import { mkdirSync, writeFileSync } from 'node:fs';
import { expect, test } from '@playwright/test';

for (const target of ['js', 'wasm-gc']) {
  test(`capture retention profile (${target})`, async ({ page, context }) => {
    test.skip(process.env.QW_PROFILE_RETENTION !== '1', 'Opt-in browser profile');
    test.setTimeout(180_000);
    await page.goto('/runtime.js');
    const cdp = await context.newCDPSession(page);
    await page.evaluate(async selected => {
      const { createQuackWireRuntime } = await import('/runtime.js');
      window.profileRuntime = await createQuackWireRuntime(selected);
      window.profileRuntime.init(640, 232, 184, 1, 0);
    }, target);
    const report = [];
    for (const batches of [0, 128, 512, 640, 768]) {
      const count = batches - (report.at(-1)?.batches ?? 0);
      const { capture, elapsedMs } = await page.evaluate(steps => {
        const start = performance.now();
        for (let n = 0; n < steps; n += 16) window.profileRuntime.tick(16);
        const elapsedMs = performance.now() - start;
        return { capture: window.profileRuntime.snapshot().capture, elapsedMs };
      }, count);
      await cdp.send('HeapProfiler.collectGarbage');
      const heap = await cdp.send('Runtime.getHeapUsage');
      expect(capture.retained_batches).toBe(Math.min(512, batches));
      expect(capture.retained_rows).toBe(capture.retained_batches * 4);
      expect(capture.retained_ipc_bytes).toBeLessThanOrEqual(4 * 1024 * 1024);
      expect(capture.evicted_rows).toBe(Math.max(0, batches - 512) * 4);
      report.push({ batches, capture, rendererIsolateHeapBytes: heap.usedSize,
        processingMs: elapsedMs, msPerBatch: count ? elapsedMs / count : null });
    }
    mkdirSync('test-results/retention', { recursive: true });
    writeFileSync(`test-results/retention/${target}.json`, JSON.stringify({ target, report }, null, 2) + '\n');
  });
}
