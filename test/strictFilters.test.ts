import test from 'node:test';
import assert from 'node:assert/strict';
import { AdminForthDataTypes, Filters, runFilterContract } from 'adminforth';
import MongoConnector from '../dist/index.js';

const url = process.env.MONGO_TEST_URL ?? 'mongodb://127.0.0.1:27017/test';

test('strictFilters', async (t) => {
  const connector = new MongoConnector();
  await connector.setupClient(url);
  t.after(() => connector.close());
  await connector.client.connect();
  await connector.client.db().collection('filter_contract').deleteMany({});
  assert.deepEqual(await runFilterContract(connector), []);
});

test('finds an item past 2^53 in a list of whole numbers', async (t) => {
  const connector = new MongoConnector();
  await connector.setupClient(url);
  t.after(() => connector.close());
  await connector.client.connect();
  const lists = connector.client.db().collection('long_lists');
  await lists.deleteMany({});
  const columns = [
    { name: 'id', type: AdminForthDataTypes.INTEGER, primaryKey: true },
    { name: 'ids', type: AdminForthDataTypes.JSON, isArray: { enabled: true, itemType: AdminForthDataTypes.INTEGER } },
  ];
  const resource = { resourceId: 'long_lists', table: 'long_lists', columns, dataSourceColumns: columns } as any;
  await connector.createRecord({ resource, record: { id: 1, ids: ['9007199254740993', 77] }, adminUser: null });
  await connector.createRecord({ resource, record: { id: 2, ids: ['9007199254740995'] }, adminUser: null });
  await lists.insertOne({ id: 3, ids: ['9007199254740993'] }); // saved by an older version
  for (const strictFilters of [false, true]) {
    connector.strictFilters = strictFilters;
    const find = async (filter: any) => (await connector.getData({ resource, limit: 10, offset: 0, sort: [], getTotals: false, filters: Filters.AND(filter) as any })).data.map(({ id }) => id);
    assert.deepEqual(await find(Filters.IN('ids', ['9007199254740993'])), [1, 3]);
    assert.deepEqual(await find(Filters.NOT_IN('ids', ['9007199254740993'])), [2]);
    assert.deepEqual(await find(Filters.IN('ids', [77])), [1]);
  }
});

test('LIKE on a JSON field finds no text that spans two values', async (t) => {
  const connector = new MongoConnector();
  await connector.setupClient(url);
  t.after(() => connector.close());
  await connector.client.connect();
  const metas = connector.client.db().collection('json_texts');
  await metas.deleteMany({});
  await metas.insertMany([{ id: 1, meta: ['a', 'b'] }, { id: 2, meta: ['a b'] }, { id: 3, meta: { a: 'b' } }, { id: 4, meta: { x: { y: 'a b' } } }]);
  const columns = [{ name: 'id', type: AdminForthDataTypes.INTEGER, primaryKey: true }, { name: 'meta', type: AdminForthDataTypes.JSON }];
  const resource = { resourceId: 'json_texts', table: 'json_texts', columns, dataSourceColumns: columns } as any;
  for (const strictFilters of [false, true]) {
    connector.strictFilters = strictFilters;
    const { data } = await connector.getData({ resource, limit: 10, offset: 0, sort: [], getTotals: false, filters: Filters.AND(Filters.LIKE('meta', 'a b')) as any });
    assert.deepEqual(data.map(({ id }) => id), [2, 4]);
  }
});

test('groups a DATE by its day: text in every time zone, a date object in the zone of the group', async (t) => {
  const connector = new MongoConnector();
  await connector.setupClient(url);
  t.after(() => connector.close());
  await connector.client.connect();
  const days = connector.client.db().collection('date_groups');
  await days.deleteMany({});
  await days.insertMany([{ id: 1, day: '2026-01-01' }, { id: 2, day: new Date('2026-01-01T23:30:00Z') }]);
  const columns = [{ name: 'id', type: AdminForthDataTypes.INTEGER, primaryKey: true }, { name: 'day', type: AdminForthDataTypes.DATE }];
  const resource = { resourceId: 'date_groups', table: 'date_groups', columns, dataSourceColumns: columns } as any;
  const groupBy = (timezone?: string) => connector.getAggregateWithOriginalTypes({ resource, filters: Filters.AND() as any, aggregations: { n: { operation: 'count' } } as any, groupBy: { type: 'date_trunc', field: 'day', truncation: 'day', timezone, as: 'day' } as any });
  assert.deepEqual(await groupBy(), [{ day: '2026-01-01', n: 2 }]);
  assert.deepEqual(await groupBy('Europe/Kyiv'), [{ day: '2026-01-01', n: 1 }, { day: '2026-01-02', n: 1 }]);
});
