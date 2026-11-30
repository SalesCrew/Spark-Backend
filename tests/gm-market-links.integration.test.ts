import { test } from "node:test";
import assert from "node:assert/strict";
import request from "supertest";
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { marketLinksFixture } from "./gm-market-links-fixture.js";

test("management links: actual migration + authenticated routes preserve all original business data", async (t) => {
  const f = await marketLinksFixture();
  t.after(() => f.pg.close());
  const base = "/admin/markets/consolidations",
    pair = [f.universe, f.cooler];
  const post = (url: string, body: object, token = "synthetic-gm-admin") =>
    request(f.app)
      .post(base + url)
      .set("Authorization", "Bearer " + token)
      .send(body);
  const get = (url = "") =>
    request(f.app)
      .get(base + url)
      .set("Authorization", "Bearer synthetic-gm-admin");
  const preview = async () => {
    const r = await post("/preview", { marketIds: pair });
    assert.equal(r.status, 200, JSON.stringify(r.body));
    return r.body;
  };
  let p = await preview();
  await t.test("real preview counts, snapshots and warnings", () => {
    assert.equal(
      p.counts.reduce((n: number, c: any) => n + c.visits, 0),
      25,
    );
    assert.equal(
      p.counts.reduce((n: number, c: any) => n + c.photos, 0),
      25,
    );
    assert.equal(
      p.counts.reduce((n: number, c: any) => n + c.drafts, 0),
      1,
    );
    assert.equal(p.planning.length, 2);
    assert.ok(p.warnings.length >= 3);
  });
  const input = () => ({
    marketIds: pair,
    fingerprint: p.fingerprint,
    operationId: randomUUID(),
    displayNameSource: "universum",
    confirmSameLocation: true,
  });
  await t.test("auth and strict payload block unsafe operations", async () => {
    const customer = await request(f.app)
      .get(base)
      .set("Authorization", "Bearer synthetic-market-kunde");
    assert.equal(customer.status, 200);
    assert.equal(customer.body.canManage, false);
    assert.equal(
      (await post("/preview", { marketIds: pair }, "synthetic-market-kunde"))
        .status,
      403,
    );
    assert.equal(
      (await post("/preview", { marketIds: pair }, "synthetic-market-sm-admin"))
        .status,
      200,
    );
    assert.equal((await request(f.app).get(base)).status, 401);
    assert.equal(
      (await post("/preview", { marketIds: pair }, "synthetic-gm")).status,
      403,
    );
    assert.equal(
      (await post("/commit", { ...input(), answers: [] })).status,
      400,
    );
    assert.equal(
      (await post("/commit", { ...input(), confirmSameLocation: false }))
        .status,
      400,
    );
    assert.equal(
      (await post("/preview", { marketIds: [f.universe, f.universe] })).status,
      400,
    );
    assert.equal(
      (await post("/preview", { marketIds: [f.universe, f.other] })).status,
      422,
    );
    assert.equal(
      (await post("/preview", { marketIds: [f.cooler, f.other] })).body.code,
      "market_link_location",
    );
  });
  await t.test(
    "stale complete record fails without creating a link",
    async () => {
      await f.database
        .update(f.schema.markets)
        .set({ infoNote: "Changed by another admin" })
        .where(eq(f.schema.markets.id, f.universe));
      const before = await f.snapshot();
      const r = await post("/commit", input());
      assert.equal(r.status, 409, JSON.stringify(r.body));
      assert.equal(r.body.code, "market_link_changed");
      assert.deepEqual(await f.snapshot(), before);
      assert.equal((await get()).body.links.length, 0);
      p = await preview();
    },
  );
  await t.test(
    "concurrent classification, location and deletion changes require a fresh preview",
    async () => {
      const [original] = await f.database
        .select()
        .from(f.schema.markets)
        .where(eq(f.schema.markets.id, f.universe));
      assert.ok(original);
      for (const change of [
        { marketType: "both" as const },
        { city: "Different city" },
        { isDeleted: true },
      ]) {
        await f.database
          .update(f.schema.markets)
          .set(change)
          .where(eq(f.schema.markets.id, f.universe));
        const before = await f.snapshot();
        const result = await post("/commit", input());
        assert.equal(result.status, 409, JSON.stringify(result.body));
        assert.equal(result.body.code, "market_link_changed");
        assert.deepEqual(await f.snapshot(), before);
        assert.equal((await get()).body.links.length, 0);
        await f.database
          .update(f.schema.markets)
          .set(original)
          .where(eq(f.schema.markets.id, f.universe));
        p = await preview();
      }
    },
  );
  let link: any;
  const committed = input();
  const before = await f.snapshot(),
    bonusBefore = await f.evaluateBonus();
  assert.ok(
    (bonusBefore[0]?.pillars[0]?.metrics[0]?.value ?? 0) > 0,
    "Bonus preservation must compare a real non-zero result",
  );
  const rawBefore = (
    await request(f.app)
      .get("/markets")
      .set("Authorization", "Bearer synthetic-gm-admin")
  ).body;
  await t.test(
    "commit writes only audit link; safe retry and unchanged original market API",
    async () => {
      const r = await post("/commit", committed);
      assert.equal(r.status, 200, JSON.stringify(r.body));
      link = r.body.link;
      assert.equal(link.universeMarketId, f.universe);
      assert.deepEqual(await f.snapshot(), before);
      assert.deepEqual(await f.evaluateBonus(), bonusBefore);
      const again = await post("/commit", committed);
      assert.equal(again.status, 200, JSON.stringify(again.body));
      assert.equal(again.body.link.id, link.id);
      assert.equal(again.body.alreadyLinked, true);
      assert.deepEqual(
        (
          await request(f.app)
            .get("/markets")
            .set("Authorization", "Bearer synthetic-gm-admin")
        ).body,
        rawBefore,
      );
      assert.equal(
        (await post("/commit", { ...committed, displayNameSource: "kuehler" }))
          .status,
        409,
      );
      assert.equal((await post("/preview", { marketIds: pair })).status, 409);
    },
  );
  await t.test(
    "paginated history retains 25 separate same-day original sessions, answers and photos",
    async () => {
      let cursor = "",
        visits: any[] = [];
      do {
        const r = await get(
          `/history?marketId=${f.universe}&linkId=${link.id}${cursor}`,
        );
        assert.equal(r.status, 200, JSON.stringify(r.body));
        visits.push(...r.body.visits);
        cursor = r.body.nextCursor
          ? "&" + new URLSearchParams(r.body.nextCursor)
          : "";
      } while (cursor);
      assert.equal(visits.length, 25);
      assert.equal(
        visits.filter((v) => v.submittedAt === null && v.occurredAt).length,
        1,
      );
      assert.equal(new Set(visits.map((v) => v.sessionId)).size, 25);
      assert.equal(new Set(visits.map((v) => v.marketId)).size, 2);
      assert.ok(
        visits.every(
          (v) =>
            v.answerCount === 1 &&
            v.photoCount === 1 &&
            v.sections[0].fragebogenName.startsWith("Historischer"),
        ),
      );
      assert.deepEqual(await f.snapshot(), before);
    },
  );
  await t.test(
    "DB protects classification, deletion, membership and audit even outside this UI",
    async () => {
      for (const q of [
        `update markets set market_type='both' where id='${f.universe}'`,
        `update markets set is_deleted=true where id='${f.cooler}'`,
        `update markets set city='Other city' where id='${f.universe}'`,
        `delete from markets where id='${f.cooler}'`,
        `update market_management_links set display_name_source='kuehler' where id='${link.id}'`,
        `delete from market_management_links where id='${link.id}'`,
      ])
        await assert.rejects(f.pg.exec(q));
      const r = await request(f.app)
        .patch(`/admin/markets/${f.universe}`)
        .set("Authorization", "Bearer synthetic-gm-admin")
        .send({
          marketType: "both",
          kuehlerStammnr: "SYNTH-OTHER",
          cokeMasterNumber: "SYNTH-OTHER",
        });
      assert.equal(r.status, 409, JSON.stringify(r.body));
      assert.deepEqual(await f.snapshot(), before);
      await f.pg.exec("set role authenticated");
      try {
        await assert.rejects(
          f.pg.exec("select * from market_management_links"),
        );
        await assert.rejects(f.pg.exec("delete from market_management_links"));
      } finally {
        await f.pg.exec("reset role");
      }
    },
  );
  await t.test(
    "original cooler ownership and resumable draft records remain unchanged",
    async () => {
      const r = await request(f.app)
        .get(`/admin/markets/${f.cooler}/kuehler-units`)
        .set("Authorization", "Bearer synthetic-gm-admin");
      assert.equal(r.status, 200, JSON.stringify(r.body));
      assert.equal(r.body.units[0].id, f.unit);
      assert.equal(r.body.units[0].marketId, f.cooler);
      const drafts = await f.database
        .select()
        .from(f.schema.visitSessions)
        .where(eq(f.schema.visitSessions.status, "draft"));
      assert.equal(drafts[0]?.marketId, f.universe);
      assert.equal(drafts[0]?.clientSessionToken, "unchanged-resumable-draft");
      assert.deepEqual(await f.snapshot(), before);
    },
  );
  await t.test(
    "revision-guarded undo restores separate view without touching data; audit retained after relink",
    async () => {
      assert.equal(
        (await post(`/${link.id}/end`, { revision: 2 })).status,
        409,
      );
      const r = await post(`/${link.id}/end`, { revision: 1 });
      assert.equal(r.status, 200, JSON.stringify(r.body));
      assert.equal((await get()).body.links.length, 0);
      for (const id of pair) {
        const history = await get(`/history?marketId=${id}`);
        assert.equal(history.status, 200, JSON.stringify(history.body));
        assert.ok(history.body.visits.length > 0);
        assert.ok(
          history.body.visits.every((visit: any) => visit.marketId === id),
        );
      }
      assert.equal(
        (await get(`/history?marketId=${f.universe}&linkId=${link.id}`)).status,
        409,
      );
      assert.deepEqual(await f.snapshot(), before);
      assert.equal(
        (await post(`/${link.id}/end`, { revision: 1 })).status,
        409,
      );
      assert.equal((await post("/commit", committed)).status, 409);
      p = await preview();
      const next = await post("/commit", input());
      assert.equal(next.status, 200, JSON.stringify(next.body));
      assert.notEqual(next.body.link.id, link.id);
      assert.deepEqual(await f.evaluateBonus(), bonusBefore);
      assert.equal(
        (await f.pg.query("select * from market_management_links")).rows.length,
        2,
      );
      assert.deepEqual(await f.snapshot(), before);
    },
  );
});
