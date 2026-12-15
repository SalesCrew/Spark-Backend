// A Flex market a GL can find in the market search must also start.
// Real market search and visit routes; disposable PGlite DB with synthetic data only.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import express from 'express';
import request from 'supertest';
import { eq } from 'drizzle-orm';
import type { SQL } from 'drizzle-orm';
import { spezialfragenPeriodFixture } from './spezialfragen-period-fixture.js';
import { isolatedModule } from './isolated-module.js';
import { isRoleAllowedForEndpoint } from '../src/lib/admin-role.js';
import * as classification from '../src/market-classification.shared.js';
import * as identity from '../src/market-identity.shared.js';
import * as billa from '../src/billa-gm-market-filter.shared.js';
import * as linkService from '../src/lib/market-management-links.js';
import * as linkRouter from '../src/routes/market-management-links.js';
import * as flexSelection from '../src/lib/flex-campaign-selection.js';

type ListedMarket = { id: string; activeNowCampaigns: Array<{ campaignId: string }> };

async function setup() {
  const f = await spezialfragenPeriodFixture(new Date('2030-05-10T10:00:00Z'));
  const db = (target: any): any => new Proxy(target, { get(object, key) {
    if (key === 'execute') return async (query: SQL) => (await object.execute(query)).rows;
    if (key === 'transaction') return (action: (tx: unknown) => unknown) => object.transaction((tx: unknown) => action(db(tx)));
    const value = Reflect.get(object, key); return typeof value === 'function' ? value.bind(object) : value;
  } });
  const source = new URL('../src/routes/markets.ts', import.meta.url);
  const replacements: Record<string, unknown> = {};
  for (const match of (await readFile(source, 'utf8')).matchAll(/from\s+["']([^"']+)["']/g)) {
    if (match[1]!.startsWith('.')) replacements[match[1]!] = new Proxy({}, { get: (_t, key) => () => { throw new Error(`Forbidden operation: ${match[1]}:${String(key)}`); } });
  }
  const marketRoutes = await isolatedModule<typeof import('../src/routes/markets.js')>(source, {
    ...replacements,
    '../lib/market-management-links.js': linkService, './market-management-links.js': linkRouter,
    '../lib/db.js': { db: db(f.database) }, '../lib/schema.js': f.schema,
    '../market-classification.shared.js': classification, '../market-identity.shared.js': identity,
    '../billa-gm-market-filter.shared.js': billa, '../lib/flex-campaign-selection.js': flexSelection,
    '../lib/logger.js': { logger: { warn() {}, info() {}, error() {} }, logAction() {}, aggregateHighVolumeLoad() {}, markErrorAsLogged() {}, startActionTimer: () => 0 },
    '../middleware/auth.js': { requireAuth: (roles: string[]) => (req: express.Request, res: express.Response, next: express.NextFunction) => {
      const role = req.get('authorization') === 'Bearer synthetic-gm' ? 'gm' : null;
      if (!role) { res.sendStatus(401); return; } if (!isRoleAllowedForEndpoint(role, roles as any)) { res.sendStatus(403); return; }
      Object.assign(req, { authUser: { role, appUserId: f.ids.gm } }); next();
    } },
    '../lib/kunde-access.js': { requireKundeAdminPermission: (_q: express.Request, _s: express.Response, next: express.NextFunction) => next() },
  });
  f.app.use('/markets', marketRoutes.marketsRouter);
  f.app.use((error: Error, _q: express.Request, res: express.Response, _n: express.NextFunction) => { res.status(500).json({ error: error.message }); });

  const admin = (path: string) => request(f.app).post(path).auth('synthetic-gm-admin', { type: 'bearer' });
  const gmGet = (path: string) => request(f.app).get(path).auth('synthetic-gm', { type: 'bearer' });
  const gmPost = (path: string) => request(f.app).post(path).auth('synthetic-gm', { type: 'bearer' });

  // Synthetic markets: the fixture's Billa market, a non-Billa market and a second Billa market.
  await f.database.update(f.schema.markets).set({ marketType: 'universum', isActive: true, cokeMasterNumber: '9000000001' }).where(eq(f.schema.markets.id, f.ids.market));
  const ids = { billa: f.ids.market, adeg: randomUUID(), otherBilla: randomUUID() };
  await f.database.insert(f.schema.markets).values([
    { id: ids.adeg, name: 'ADEG Testmarkt', dbName: 'ADEG', region: 'Ost', address: 'Testweg 2', postalCode: '2000', city: 'Teststadt', marketType: 'universum', isActive: true, cokeMasterNumber: '9000000002' },
    { id: ids.otherBilla, name: 'Billa Zweitmarkt', dbName: 'Billa', region: 'Ost', address: 'Testweg 3', postalCode: '2000', city: 'Teststadt', marketType: 'universum', isActive: true, cokeMasterNumber: '9000000003' },
  ]);

  const flexCampaign = async (name: string, assignedGmUserId: string | null) => {
    const form = await admin('/admin/fragebogen/main').send({ name, status: 'inactive', moduleIds: [], spezialfragen: [
      { id: randomUUID(), type: 'yesno', text: 'Synthetic question', required: false, config: {}, chains: [], rules: [], scoring: {} },
    ] });
    assert.equal(form.status, 201, JSON.stringify(form.body));
    const campaignId = randomUUID();
    await f.database.insert(f.schema.campaigns).values({ id: campaignId, name, section: 'flex', status: 'active', scheduleType: 'always', currentFragebogenId: form.body.fragebogen.id, assignedGmUserId });
    for (const marketId of Object.values(ids)) await f.database.insert(f.schema.campaignMarketAssignments).values({ campaignId, marketId, gmUserId: f.ids.gm });
    return campaignId;
  };

  const search = async () => {
    const res = await gmGet('/markets/gm/flex-start-markets');
    assert.equal(res.status, 200, JSON.stringify(res.body));
    return res.body.markets as ListedMarket[];
  };
  const startPreview = (marketId: string, campaignId: string) => gmGet(`/gm/visit-sessions/start-payload?marketId=${marketId}&campaignIds=${campaignId}`);
  const startVisit = (marketId: string, campaignId: string) => gmPost('/gm/visit-sessions').send({ marketId, campaignIds: [campaignId], clientSessionToken: 'synthetic-' + marketId });
  const billaGl = async (personalList: string[]) => {
    await f.database.update(f.schema.users).set({ isBillaGm: true, isSupplementalGm: true }).where(eq(f.schema.users.id, f.ids.gm));
    if (personalList.length) await f.database.insert(f.schema.specialArthurFilter).values(personalList.map(matchValue => ({ gmUserId: f.ids.gm, matchValue })));
  };
  // Every market the search offers must start with each campaign it offers there.
  const assertEveryOfferedMarketStarts = async () => {
    const offered = await search();
    for (const market of offered) {
      for (const campaign of market.activeNowCampaigns) {
        const res = await startPreview(market.id, campaign.campaignId);
        assert.equal(res.status, 200, `offered market ${market.id} must start: ${JSON.stringify(res.body)}`);
      }
    }
    return new Set(offered.map(market => market.id));
  };
  return { f, ids, flexCampaign, search, startPreview, startVisit, billaGl, assertEveryOfferedMarketStarts };
}

test('regular GL: every offered Flex market starts', async () => {
  const s = await setup();
  try {
    await s.flexCampaign('Synthetic Flex', null);
    assert.deepEqual(await s.assertEveryOfferedMarketStarts(), new Set(Object.values(s.ids)));
  } finally { await s.f.pg.close(); }
});

test('Billa GL with a personal market list can start a listed non-Billa market', async () => {
  const s = await setup();
  try {
    const campaignId = await s.flexCampaign('Synthetic Flex', null);
    await s.billaGl(['9000000001', '9000000002']);
    assert.deepEqual(await s.assertEveryOfferedMarketStarts(), new Set([s.ids.billa, s.ids.adeg]), 'search shows exactly the personal list');
    const created = await s.startVisit(s.ids.adeg, campaignId);
    assert.equal(created.status, 201, JSON.stringify(created.body));
    const notListed = await s.startPreview(s.ids.otherBilla, campaignId);
    assert.notEqual(notListed.status, 200, 'a Billa market outside the personal list stays closed at start too');
  } finally { await s.f.pg.close(); }
});

test('Billa GL with a personal market list can start a campaign assigned to them at a listed non-Billa market', async () => {
  const s = await setup();
  try {
    await s.flexCampaign('Synthetic assigned Flex', s.f.ids.gm);
    await s.billaGl(['9000000002']);
    assert.deepEqual(await s.assertEveryOfferedMarketStarts(), new Set([s.ids.adeg]));
  } finally { await s.f.pg.close(); }
});

test('Billa GL without a personal market list keeps Billa markets only, in search and at start', async () => {
  const s = await setup();
  try {
    const campaignId = await s.flexCampaign('Synthetic Flex', null);
    await s.billaGl([]);
    assert.deepEqual(await s.assertEveryOfferedMarketStarts(), new Set([s.ids.billa, s.ids.otherBilla]));
    const nonBilla = await s.startPreview(s.ids.adeg, campaignId);
    assert.notEqual(nonBilla.status, 200, 'non-Billa market stays closed at start');
  } finally { await s.f.pg.close(); }
});
