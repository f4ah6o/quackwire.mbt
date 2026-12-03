import { expect, test } from '@playwright/test';
import { readFile } from 'node:fs/promises';
import { tableFromIPC } from 'apache-arrow';

async function connect(page, role, session = 'flight') {
  await page.selectOption('#tab-role', role);
  await page.fill('#tab-session-id', session);
  await page.click('#tab-connect');
}

async function open(page, target) {
  await page.goto('/');
  await expect(page.locator('#tab-status')).toHaveAttribute('data-state', 'local');
  if (target !== 'js') {
    await page.click('#runtime-wasm-gc');
    await expect(page.locator('#kpi-ticks')).toContainText('WASM-GC');
  }
}

const status = page => page.locator('#tab-status');
const rows = page => page.locator('#sql-tbody tr');

for (const from of ['js', 'wasm-gc']) {
  for (const to of ['js', 'wasm-gc']) {
    test(`two tabs exchange QMux records and Arrow values (${from} → ${to})`, async ({ context }) => {
      const client = await context.newPage();
      const server = await context.newPage();
      await open(client, from);
      await open(server, to);
      await connect(client, 'client');
      await expect(status(client)).toHaveAttribute('data-state', 'waiting');
      await connect(server, 'server');
      await expect(status(client)).toHaveAttribute('data-state', 'ready');
      await expect(status(server)).toHaveAttribute('data-state', 'ready');
      await server.fill('#sql-input', `
        SELECT ts_ms, stream_id, subsystem, ROUND(metric, 2), is_fault
        FROM telemetry WHERE channel_id = 0 ORDER BY ts_ms;
      `);
      await server.click('#btn-run-sql');
      await client.click('#btn-step');
      await client.click('#btn-dropout');
      await expect(rows(server)).toHaveCount(5);
      expect(await rows(server).evaluateAll(items =>
        items.map(row => Array.from(row.cells, cell => cell.textContent)))).toEqual([
        ['100', '2', 'propulsion', '85.95', 'false'],
        ['200', '6', 'propulsion', 'NULL', 'true'],
        ['300', '10', 'propulsion', 'NULL', 'true'],
        ['400', '14', 'propulsion', 'NULL', 'true'],
        ['500', '18', 'propulsion', '92.87', 'false'],
      ]);
      await expect(client.locator('#kpi-rows')).toContainText('0');
      await expect(server.locator('#event-log')).toContainText('STREAM_FIN');
      await expect(server.locator('#wire-hex')).not.toHaveText('(empty)');
      await expect(server.locator('#kpi-ticks')).toContainText('5');

      const [download] = await Promise.all([
        server.waitForEvent('download'),
        server.click('#btn-export-arrow'),
      ]);
      const table = tableFromIPC(await readFile(await download.path()));
      expect(table.numRows).toBe(20);
      const propulsion = Array.from(table).filter(row => row.channel_id === 0n);
      expect(propulsion.map(row => [String(row.ts_ms), row.subsystem,
        row.metric === null ? null : Number(row.metric.toFixed(2)), row.is_fault])).toEqual([
        ['100', 'propulsion', 85.95, false],
        ['200', 'propulsion', null, true],
        ['300', 'propulsion', null, true],
        ['400', 'propulsion', null, true],
        ['500', 'propulsion', 92.87, false],
      ]);

      await server.uncheck('#chk-auto-grant');
      await client.click('#btn-step-10');
      await client.click('#btn-step-10');
      await expect(server.locator('#event-log')).toContainText('DATA_BLOCKED');
      await server.click('#btn-grant-credit');
      await expect(rows(server)).toHaveCount(25);
      await client.click('#btn-ping');
      await expect(client.locator('#event-log')).toContainText('QX_PONG');
      await expect(server.locator('#kpi-wire-bytes')).toContainText('4 dgram');
      await client.click('#btn-reset-at');
      await expect(rows(server)).toHaveCount(26);
      await expect(rows(server).last()).toContainText('2600');
      await expect(server.locator('#event-log')).toContainText('RESET_STREAM_AT');
    });
  }
}

test('sessions isolate peers and require fresh reconnect after reload', async ({ context }) => {
  const client = await context.newPage();
  const server = await context.newPage();
  const stranger = await context.newPage();
  await Promise.all([open(client, 'js'), open(server, 'js'), open(stranger, 'js')]);
  await connect(stranger, 'client', 'independent');
  await connect(server, 'server');
  await connect(client, 'client');
  await expect(status(client)).toHaveAttribute('data-state', 'ready');
  await expect(status(stranger)).toHaveAttribute('data-state', 'waiting');
  await client.click('#btn-step');
  await expect(server.locator('#kpi-rows')).toContainText('4');

  await open(client, 'js');
  await expect(status(server)).toHaveAttribute('data-state', 'peerClosed');
  await connect(server, 'server');
  await connect(client, 'client');
  await expect(status(client)).toHaveAttribute('data-state', 'ready');
  await expect(server.locator('#kpi-rows')).toContainText('0');
  await client.click('#btn-step');
  await expect(server.locator('#kpi-rows')).toContainText('4');
});

test('a late consumer cannot resume an expired session', async ({ context }) => {
  const client = await context.newPage();
  const server = await context.newPage();
  await open(client, 'js');
  await open(server, 'js');
  await server.clock.install();
  await connect(server, 'server');
  await connect(client, 'client');
  await expect(status(server)).toHaveAttribute('data-state', 'ready');
  await server.clock.fastForward(31_000);
  await expect(status(server)).toHaveAttribute('data-state', 'timeout');
  await expect(status(client)).toHaveAttribute('data-state', /^(peerClosed|timeout)$/);
  await expect(client.locator('#btn-step')).toBeDisabled();
});
