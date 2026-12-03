import { test, expect } from '@playwright/test';
import { readFileSync } from 'node:fs';

async function countNonWhiteCanvasPixels(page, selector) {
  return page.evaluate(sel => {
    const canvas = document.querySelector(sel);
    const ctx = canvas.getContext('2d');
    const { data } = ctx.getImageData(0, 0, canvas.width, canvas.height);
    let colored = 0;
    for (let i = 0; i < data.length; i += 4) {
      if (data[i] < 250 || data[i + 1] < 250 || data[i + 2] < 250) {
        colored++;
      }
    }
    return colored;
  }, selector);
}

test('boots JA/EN UI, keeps wire-hex height fixed across live frames, exercises JS/Wasm-GC, QMux, SQL, and .arrow export', async ({ page }) => {
  const pageErrors = [];
  page.on('pageerror', err => pageErrors.push(err.message));

  await page.goto('/');
  await expect(page.locator('h1')).toHaveText('QuackWire Flight Recorder');
  // Default Japanese UI
  await expect(page.locator('#play-label')).toHaveText('ライブ配信');
  await expect(page.locator('#kpi-batches')).toContainText('24 バッチ');

  // Verify wire-hex height stays strictly constant across multiple steps (both STREAM_FIN and short DATAGRAM records)
  const hexBoxBefore = await page.locator('#wire-hex').boundingBox();
  for (let i = 0; i < 6; i++) {
    await page.click('#btn-step');
    const hexBoxNow = await page.locator('#wire-hex').boundingBox();
    expect(hexBoxNow.height).toBe(hexBoxBefore.height);
  }

  // Switch to English UI and verify labels update cleanly
  await page.click('#lang-en');
  await expect(page.locator('#play-label')).toHaveText('Live Stream');
  await expect(page.locator('#kpi-batches')).toContainText('30 batches');
  await expect(page.locator('#kpi-rows')).toContainText('120 rows');

  // Verify both uPlot.mbt canvases rendered crisp non-blank pixels on JS target
  expect(await countNonWhiteCanvasPixels(page, '#top-canvas')).toBeGreaterThan(1500);
  expect(await countNonWhiteCanvasPixels(page, '#bottom-canvas')).toBeGreaterThan(1200);

  // Switch live to MoonBit Wasm-GC target and verify identical pipeline execution
  await page.click('#runtime-wasm-gc');
  await expect(page.locator('#kpi-ticks')).toContainText('WASM-GC');
  await expect(page.locator('#kpi-batches')).toContainText('24 batches');
  expect(await countNonWhiteCanvasPixels(page, '#top-canvas')).toBeGreaterThan(1500);
  expect(await countNonWhiteCanvasPixels(page, '#bottom-canvas')).toBeGreaterThan(1200);

  // Simulate QMux credit exhaustion (DATA_BLOCKED) then recover via MAX_DATA grant
  await page.click('#btn-stall-demo');
  await expect(page.locator('#kpi-flow')).toContainText('BLOCKED');
  await page.click('#btn-grant-credit');
  await expect(page.locator('#kpi-flow')).toHaveText('NOMINAL');
  await expect(page.locator('#kpi-batches')).toContainText('44 batches');

  // Switch back to Japanese UI and verify translated state
  await page.click('#lang-ja');
  await expect(page.locator('#kpi-flow')).toContainText('NOMINAL (正常)');

  // Trigger RESET_STREAM_AT partial stream reset and QX_PING probe
  await page.click('#btn-reset-at');
  await expect(page.locator('#kpi-resets')).toContainText('部分リセット 1 回');
  await page.click('#btn-ping');
  await expect(page.locator('#kpi-pong-sub')).toContainText('応答 #1');

  // Inject NULL dropout so top uPlot chart shows NULL gap vs SQL span_gaps bridge
  await page.click('#btn-dropout');

  // Exercise all SQL presets (CREATE MACRO, LIMIT 5%, WITH RECURSIVE, Window LAG)
  for (const presetId of ['#preset-percent', '#preset-recursive', '#preset-window', '#preset-macro']) {
    await page.click(presetId);
    await expect(page.locator('#sql-error-box')).toBeHidden();
    const rowCount = await page.locator('#sql-tbody tr').count();
    expect(rowCount).toBeGreaterThan(0);
  }

  // Hover coordinate readout via uPlot.mbt pos_to_val / val_to_pos
  const box = await page.locator('#top-canvas').boundingBox();
  await page.mouse.move(box.x + box.width * 0.5, box.y + box.height * 0.5);
  await expect(page.locator('#hover-readout')).toContainText('時刻 ');

  // Run JS vs Wasm-GC head-to-head microbenchmark
  await page.click('#btn-benchmark');
  await expect(page.locator('#bench-parity')).toContainText('640 rows OK');
  if (process.env.CAPTURE_SCREENSHOTS_DIR) {
    await page.screenshot({
      path: `${process.env.CAPTURE_SCREENSHOTS_DIR}/quackwire_ja_ui.png`,
      fullPage: true,
    });
  }

  // Export .arrow file and verify Apache Arrow IPC V5 magic bytes ("ARROW1")
  const [download] = await Promise.all([
    page.waitForEvent('download'),
    page.click('#btn-export-arrow'),
  ]);
  const downloadPath = await download.path();
  const arrowBuf = readFileSync(downloadPath);
  expect(arrowBuf.subarray(0, 6).toString('ascii')).toBe('ARROW1');
  expect(arrowBuf.subarray(arrowBuf.length - 6).toString('ascii')).toBe('ARROW1');

  expect(pageErrors).toEqual([]);
});
