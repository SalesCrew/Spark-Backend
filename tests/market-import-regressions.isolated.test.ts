// Execute the existing pure import regression cases without importing db.ts/env.ts.
import { after } from "node:test";
import assert from "node:assert/strict";
import { marketClassificationFixture } from "./gm-market-classification-fixture.js";
import { isolatedModule } from "./isolated-module.js";
const fixture = await marketClassificationFixture();
after(() => fixture.pg.close());
for (const file of ["gm-update-import", "kuehler-update-import"]) {
  await isolatedModule(new URL(`../src/${file}.test.ts`, import.meta.url), {
    "./routes/markets.js": fixture.marketRoute,
    "node:assert/strict": new Proxy(assert, {
      get(target, key) {
        if (key === "deepEqual")
          return (actual: unknown, expected: unknown, message?: string) =>
            assert.deepEqual(
              structuredClone(actual),
              structuredClone(expected),
              message,
            );
        return Reflect.get(target, key);
      },
    }),
  });
}
