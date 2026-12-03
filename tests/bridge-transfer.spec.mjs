import { mkdirSync, writeFileSync } from 'node:fs';
import { expect, test } from '@playwright/test';

for (const target of ['js', 'wasm-gc']) {
  test(`bridge transfer preserves Arrow, UTF-8, and RGBA bytes (${target})`, async ({ page }) => {
    test.setTimeout(90_000);
    await page.goto('/runtime.js');
    const reports = await page.evaluate(async ({ target, profiled }) => {
      const { createQuackWireRuntime } = await import('/runtime.js');
      const layouts = [[480, 180, 140, 1], [960, 232, 184, 2]];
      const results = [];
      const assertEqual = (a, b, description) => {
        if (a.length !== b.length) throw new Error(`${description} size differs`);
        for (let i = 0; i < a.length; i++) {
          if (a[i] !== b[i]) throw new Error(`${description} differs at ${i}: ${a[i]} vs ${b[i]}`);
        }
      };
      for (const [width, top, bottom, dpr] of layouts) {
        const stages = {};
        const bytesSeen = [];
        let inspecting = true;
        const profile = profiled ? (stage, ms, bytes, calls) => {
          if (inspecting) return;
          const values = (stages[stage] ??= { durations: [], bytes: 0, calls: 0 });
          values.durations.push(ms);
          values.bytes += bytes;
          values.calls += calls;
        } : null;
        let reference = null;
        for (const optimized of [false, true]) {
          const topCanvas = document.createElement('canvas');
          const bottomCanvas = document.createElement('canvas');
          inspecting = true;
          bytesSeen.length = 0;
          const runtime = await createQuackWireRuntime(target, {
            optimized, profile,
            onPixels(pixels) {
              if (inspecting) bytesSeen.push(pixels.slice());
            },
          });
          runtime.init(width, top, bottom, dpr, 24);
          runtime.injectDropout(3);
          runtime.tick(3);
          const query = "SELECT '観測😀x' AS label, COUNT(*) AS n, COUNT(metric) AS valid FROM telemetry";
          const sql = runtime.runSql(query).sql;
          if (!sql.ok || sql.rows[0][0] !== '観測😀x') throw new Error(JSON.stringify(sql));
          runtime.setZoom({ min: 0.4, max: 2.4 });
          const hover = runtime.hover(width / 2);
          runtime.paintCharts(topCanvas, bottomCanvas, width, top, bottom, dpr);
          if (topCanvas.width !== width * dpr || bottomCanvas.height !== bottom * dpr) {
            throw new Error('Canvas DPR dimensions differ');
          }
          const arrow = runtime.exportArrowBytes();
          if (!bytesSeen.every(buffer => buffer.some(byte => byte > 0))) throw new Error('Empty raster');
          if (reference) {
            assertEqual(arrow, reference.arrow, 'Arrow IPC file');
            assertEqual(bytesSeen[0], reference.rgba[0], 'top RGBA');
            assertEqual(bytesSeen[1], reference.rgba[1], 'bottom RGBA');
            assertEqual(JSON.stringify([sql, hover]), reference.json, 'SQL and hover JSON');
          } else {
            reference = { arrow, rgba: [...bytesSeen], json: JSON.stringify([sql, hover]) };
          }
          if (profile) {
            for (const stage of Object.keys(stages)) delete stages[stage];
            inspecting = false;
            for (let i = 0; i < 16; i++) {
              runtime.runSql(query);
              runtime.snapshot();
              runtime.exportArrowBytes();
              runtime.paintCharts(topCanvas, bottomCanvas, width, top, bottom, dpr);
            }
            const summary = Object.fromEntries(Object.entries(stages).map(([name, sample]) => {
              const durations = sample.durations.sort((a, b) => a - b);
              const percentile = p => durations[Math.ceil(durations.length * p) - 1];
              return [name, { samples: durations.length, medianMs: percentile(0.5),
                p95Ms: percentile(0.95), bytes: sample.bytes, boundaryCalls: sample.calls }];
            }));
            results.push({ width, top, bottom, dpr, optimized, stages: summary });
          }
        }
      }
      return results;
    }, { target, profiled: process.env.QW_PROFILE_BRIDGE === '1' });

    if (process.env.QW_PROFILE_BRIDGE === '1') {
      expect(reports).toHaveLength(4);
      for (let i = 0; i < reports.length; i += 2) {
        const [before, after] = reports.slice(i, i + 2);
        expect(after.stages.arrowTransfer.bytes).toBe(before.stages.arrowTransfer.bytes);
        expect(after.stages.arrowTransfer.boundaryCalls).toBeLessThan(before.stages.arrowTransfer.boundaryCalls);
        if (target === 'js') {
          expect(after.stages.pixelTransfer.boundaryCalls).toBeLessThan(before.stages.pixelTransfer.boundaryCalls);
        }
      }
      mkdirSync('test-results/bridge', { recursive: true });
      writeFileSync(`test-results/bridge/${target}.json`, JSON.stringify({ target, reports }, null, 2) + '\n');
    }
  });
}
