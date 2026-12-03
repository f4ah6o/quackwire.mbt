import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { tableFromIPC } from 'apache-arrow';

const resultsDir = resolve(process.argv[2] ?? 'test-results/semantics');
mkdirSync(resultsDir, { recursive: true });

const sampleValues = [
  ['0', '0', 'NULL', null, 0, true],
  ['1', '0', 'NULL', 2.5, 1, false],
  ['2', '0', 'NULL', 2.5, 2, false],
  ['3', '0', 'NULL', -1.25, 3, false],
  ['4', '1', '航法', 0, 4, false],
  ['5', '1', '航法', null, 5, true],
];
const schema = [
  ['ts_ms', 'Int64', false],
  ['channel_id', 'Int64', false],
  ['subsystem', 'Utf8', false],
  ['metric', 'Float64', true],
  ['aux', 'Float64', false],
  ['is_fault', 'Bool', false],
];
const expectedFrames = [
  ['0', '4', null], ['1', '2', null], ['2', '2', 2.5],
  ['3', '1', 2.5], ['4', '1', null], ['5', '2', 0],
];

function checkWorkload({ arrow, telemetry, frames, events, vector_size: vectorSize, sizes, ...rest }) {
  const table = tableFromIPC(Buffer.from(arrow.replace(/\s/g, ''), 'hex'));
  const fields = table.schema.fields.map(field => [field.name, String(field.type), field.nullable]);
  assert.deepEqual(fields, schema);
  assert.deepEqual(table.batches.map(batch => batch.numRows), [...sizes, 2]);
  const values = Array.from(table, row => [
    String(row.ts_ms), String(row.channel_id), row.subsystem, row.metric, row.aux, row.is_fault,
  ]);
  assert.deepEqual(values, sampleValues);
  assert.deepEqual(telemetry.types, ['BIGINT', 'BIGINT', 'BIGINT', 'VARCHAR', 'DOUBLE', 'DOUBLE', 'BOOLEAN']);
  assert.deepEqual(telemetry.columns, ['ts_ms', 'stream_id', ...schema.slice(1).map(([name]) => name)]);
  assert.deepEqual(telemetry.rows, sampleValues.map(([ts, ...sample], index) =>
    [ts, index < sizes[0] ? '2' : index < sizes[0] + sizes[1] ? '6' : '10', ...sample]));
  assert.deepEqual(frames.columns, ['ts_ms', 'r', 'prev']);
  assert.deepEqual(frames.types, ['BIGINT', 'BIGINT', 'DOUBLE']);
  assert.deepEqual(frames.rows, expectedFrames);
  assert.equal(telemetry.chunk_count, Math.ceil(sampleValues.length / vectorSize));
  assert.deepEqual(events.map(event => event.kind), ['READY', 'DATA_BLOCKED', 'MAX_DATA', 'STREAM_FIN', 'STREAM_FIN',
    'RESET_STREAM_AT', 'DATAGRAM', 'QX_PONG']);
  return { ...rest, events, vectorSize, sizes, telemetry, frames, arrow: { fields, values } };
}

const targets = ['js', 'wasm-gc', 'native'];
let baseline;
for (const target of targets) {
  const stdout = execFileSync('moon', ['run', '--target', target, 'src/semantic_probe'], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  writeFileSync(resolve(resultsDir, `${target}-raw.json`), stdout);
  const cases = JSON.parse(stdout);
  assert.equal(cases.length, 2);
  const actual = cases.map(checkWorkload);
  assert.ok(actual[0].wire_records > actual[1].wire_records, 'smaller MTU must fragment more records');
  const normalized = JSON.stringify(actual, null, 2);
  writeFileSync(resolve(resultsDir, `${target}.json`), normalized + '\n');
  if (baseline) assert.deepEqual(actual, baseline, `${target} differs from JS`);
  else baseline = actual;
  console.log(`${target} PASS: exact Arrow schema, validity and values, typed SQL and ordered QMux events`);
}
const altered = structuredClone(baseline);
altered[0].telemetry.rows[0][4] = 'NULL';
assert.throws(() => assert.deepEqual(altered, baseline), { code: 'ERR_ASSERTION' });
console.log('Mutation PASS: changing an SQL NULL into the string NULL is detected');
