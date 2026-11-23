import assert from "node:assert/strict";
import test from "node:test";
import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq } from "drizzle-orm";
import { createSMDurcharbeitFixture } from "../tests/SMDurcharbeit-fixture.js";
import { installCustomerAccessRoutes } from "../tests/customer-access-fixture.js";

test("customer password recovery only updates the intended auth identity and records its administrator", async t => {
  const customerId = randomUUID();
  const f = await createSMDurcharbeitFixture({ customerUsers: [{ id: customerId, token: "synthetic-customer", permissions: { gm_dashboard: ["read"], sm_dashboard: ["read"] } }] });
  const auth = await installCustomerAccessRoutes(f.app, f);
  const reset = (token = "synthetic-admin", id = customerId) => request(f.app).post(`/admin/kunden-users/${id}/password`).auth(token, { type: "bearer" });
  const password = "Synthetic-recovery-only-2026!";
  const snapshot = () => Promise.all([f.schema.users, f.schema.kundeUsers, f.schema.smQuestionAnswers, f.schema.smQuestionAnswerFiles].map(table => f.database.select().from(table as never)));
  try {
    await t.test("workers and customers cannot reset their own or other accounts", async () => {
      const before = await snapshot();
      await request(f.app).post(`/admin/kunden-users/${customerId}/password`).send({ newPassword: password }).expect(401);
      for (const token of ["synthetic-sm", "synthetic-gm", "synthetic-customer"]) await reset(token).send({ newPassword: password }).expect(403);
      assert.deepEqual(await snapshot(), before); assert.deepEqual(auth.passwordUpdates, []);
    });
    await t.test("invalid inputs and noncustomer targets do not reach the provider", async () => {
      const before = await snapshot();
      await reset().send({ newPassword: "short" }).expect(400);
      await reset().send({ newPassword: password, role: "admin" }).expect(400);
      await reset("synthetic-admin", "invalid-id").send({ newPassword: password }).expect(400);
      await reset("synthetic-admin", f.admin).send({ newPassword: password }).expect(404);
      await reset("synthetic-admin", randomUUID()).send({ newPassword: password }).expect(404);
      assert.deepEqual(await snapshot(), before); assert.deepEqual(auth.passwordUpdates, []);
    });
    await t.test("successful reset retains all profile, access, answer and photo records", async () => {
      const before = await snapshot();
      const [target] = await f.database.select().from(f.schema.users).where(eq(f.schema.users.id, customerId));
      const result = await reset().send({ newPassword: password }).expect(200);
      assert.deepEqual(result.body, { ok: true }); assert.equal(result.headers["cache-control"], "no-store");
      assert.deepEqual(auth.passwordUpdates, [{ id: target!.supabaseAuthId, password }]);
      assert.deepEqual(await snapshot(), before);
      const logs = (await f.pg.query<{ actor_user_id: string; target_user_id: string; event_type: string; details: string }>("select actor_user_id,target_user_id,event_type,details from auth_audit_logs")).rows;
      assert.equal(logs.length, 1); assert.equal(logs[0]!.actor_user_id, f.admin); assert.equal(logs[0]!.target_user_id, customerId);
      assert.equal(logs[0]!.event_type, "password_updated"); assert.ok(!JSON.stringify(logs).includes(password));
    });
    await t.test("provider failure does not create a false success or touch stored access", async () => {
      const before = await snapshot(), previous = auth.passwordUpdates.length;
      auth.failNextPasswordUpdate(); await reset().send({ newPassword: password }).expect(400);
      assert.deepEqual(await snapshot(), before); assert.equal(auth.passwordUpdates.length, previous);
      assert.equal((await f.pg.query("select * from auth_audit_logs")).rows.length, 1);
    });
    await t.test("inactive customers cannot be reset", async () => {
      await f.database.update(f.schema.users).set({ isActive: false }).where(eq(f.schema.users.id, customerId));
      const before = await snapshot(), previous = auth.passwordUpdates.length;
      await reset().send({ newPassword: password }).expect(404);
      assert.deepEqual(await snapshot(), before); assert.equal(auth.passwordUpdates.length, previous);
    });
  } finally { await f.pg.close(); }
});
