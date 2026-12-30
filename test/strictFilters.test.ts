import test from 'node:test';
import assert from 'node:assert/strict';
import { runFilterContract } from 'adminforth';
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
