import test from 'node:test';
import assert from 'node:assert/strict';
import {
  AdminForthSortDirections, Filters, buildFilterContractResource, filterContractCases, filterContractRows, matchesFilter, runFilterContract,
} from 'adminforth';
import MongoConnector from '../dist/index.js';

// cases which need a capability the connector does not declare
const expectedSkipped = ['insecureRawSQL is parenthesized'];

async function connect() {
  const url = process.env.MONGO_TEST_URL;
  assert.ok(url, 'Set MONGO_TEST_URL to a MongoDB database which the tests may drop, e.g. mongodb://127.0.0.1:27017/filter_contract');
  const connector = new MongoConnector();
  await connector.setupClient(url);
  const db = connector.client.db();
  const deadline = Date.now() + 60_000;
  while (true) {
    try {
      await db.command({ ping: 1 });
      break;
    } catch (error) {
      if (Date.now() > deadline) {
        throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  }
  await db.dropDatabase();
  return connector;
}

async function idsOf(connector, resource, filter) {
  const { data, total } = await connector.getData({
    resource,
    filters: connector.validateAndNormalizeInputFilters(filter),
    limit: 100,
    offset: 0,
    sort: [{ field: 'id', direction: AdminForthSortDirections.asc }],
    getTotals: true,
  });
  assert.equal(total, data.length);
  return data.map((record) => record.id);
}

async function assertContract(connector, resource) {
  const results = await runFilterContract({ connector, resource });
  assert.deepEqual(results.filter((result) => 'ok' in result && !result.ok), []);
  assert.deepEqual(results.filter((result) => 'skipped' in result).map((result) => result.name), expectedSkipped);

  for (const { name, filter, expectedIds } of filterContractCases.filter((contractCase) => !expectedSkipped.includes(contractCase.name))) {
    const [row] = await connector.aggregate({
      resource,
      filters: connector.validateAndNormalizeInputFilters(filter),
      aggregations: { count: { operation: 'count' } },
    });
    const expected = expectedIds ?? filterContractRows.filter((record) => matchesFilter(record, filter, resource)).map((record) => record.id);
    assert.equal(row?.count ?? 0, expected.length, `aggregate count: ${name}`);
  }
}

test('mongo connector', async (t) => {
  const connector = await connect();
  t.after(() => connector.close());
  const resource = await buildFilterContractResource(connector);
  const collection = connector.client.db().collection(resource.table);

  await t.test('filter contract, NULL stored as null', async () => {
    for (const record of filterContractRows) {
      await connector.createRecord({ resource, record, adminUser: null });
    }
    await assertContract(connector, resource);
  });

  await t.test('filter contract, NULL stored as a missing field', async () => {
    await collection.deleteMany({});
    await collection.insertMany(filterContractRows.map((row) => Object.fromEntries(Object.entries(row)
      .filter(([, value]) => value !== null)
      .map(([name, value]) => [name, name === 'created_at' ? new Date(value) : value]))));
    await assertContract(connector, resource);
  });

  await t.test('a null item does not make an array NULL', async () => {
    const records = [{ id: 1, tags: ['red', null] }, { id: 2, tags: null }, { id: 3 }, { id: 4, tags: [] }];
    await collection.deleteMany({});
    await collection.insertMany(records.map((record) => ({ ...record })));
    for (const filter of [
      Filters.IN('tags', [null]), Filters.IN('tags', ['red', null]), Filters.NOT_IN('tags', [null]), Filters.NOT_IN('tags', ['red']),
      Filters.EQ('tags', null), Filters.NEQ('tags', null), Filters.IS_EMPTY('tags'), Filters.IS_NOT_EMPTY('tags'),
    ]) {
      const expected = records.filter((record) => matchesFilter(record, filter, resource)).map((record) => record.id);
      assert.deepEqual(await idsOf(connector, resource, filter), expected, JSON.stringify(filter));
    }
  });

  await t.test('in and nin on array columns take single values', async () => {
    for (const filter of [Filters.IN('tags', [['red', null]]), Filters.NOT_IN('tags', [{ $ne: null }])]) {
      await assert.rejects(idsOf(connector, resource, filter), /must be single values/, JSON.stringify(filter));
    }
  });

  await t.test('create, read, update and delete', async (t) => {
    // updateRecord publishes a show page update through the running app
    globalThis.adminforth = { connectors: {}, websocket: { publish: async () => {} } };
    t.after(() => delete globalThis.adminforth);
    await collection.deleteMany({});
    const [record] = filterContractRows;

    const { ok, createdRecord } = await connector.createRecord({ resource, record, adminUser: null });
    assert.equal(ok, true);
    assert.deepEqual(createdRecord, record);
    // record ids from URLs are strings
    assert.deepEqual(await connector.getRecordByPrimaryKey(resource, String(record.id)), record);

    assert.deepEqual(await connector.updateRecord({ resource, recordId: record.id, newValues: { name: 'Omega', qty: 6 } }), { ok: true });
    assert.deepEqual(await connector.getRecordByPrimaryKey(resource, record.id), { ...record, name: 'Omega', qty: 6 });

    assert.equal(await connector.deleteRecord({ resource, recordId: record.id }), true);
    assert.equal(await connector.getRecordByPrimaryKey(resource, record.id), null);
  });
});
