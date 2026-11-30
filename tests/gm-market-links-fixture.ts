import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { eq } from "drizzle-orm";
import {
  modelTemplate,
  evaluateModel,
  type Observation,
} from "../src/praemien-model.shared.js";
import { marketClassificationFixture } from "./gm-market-classification-fixture.js";
export async function marketLinksFixture() {
  const f = await marketClassificationFixture(),
    s = f.schema;
  // Execute the shipped migration, including FKs, RLS and triggers, on disposable PostgreSQL.
  await f.pg.exec(
    "drop table public.market_management_links; create role anon; create role authenticated; create role service_role;",
  );
  await f.pg.exec(
    await readFile(
      new URL(
        "../supabase/migrations/20261130105728_gm_market_management_links.sql",
        import.meta.url,
      ),
      "utf8",
    ),
  );
  await f.pg.exec(
    await readFile(
      new URL(
        "../supabase/migrations/20260928081414_praemien_wave_workspace.sql",
        import.meta.url,
      ),
      "utf8",
    ),
  );
  const universe = f.ids.market,
    cooler = randomUUID(),
    other = randomUUID();
  await f.database
    .update(s.markets)
    .set({
      name: "BILLA Mustergasse",
      dbName: "Billa",
      address: "Mustergasse 12",
      postalCode: "8010",
      city: "Musterstadt",
      region: "Süd",
      marketType: "universum",
      universeMarket: true,
      flexNumber: "PREV-4101",
      cokeMasterNumber: null,
      infoNote: "Wird als Universumsmarkt betreut.",
      currentGmName: "Mara Beispiel",
    })
    .where(eq(s.markets.id, universe));
  await f.database.insert(s.markets).values([
    {
      id: cooler,
      name: "BILLA Musterpartner e.U.",
      dbName: "Billa",
      address: "Mustergasse 12/1",
      postalCode: "8010",
      city: "Musterstadt",
      region: "Süd",
      marketType: "kuehler",
      universeMarket: false,
      kuehlerStammnr: "9000100477",
      cokeMasterNumber: "9000100477",
      currentGmName: "Noah Beispiel",
    },
    {
      id: other,
      name: "SPAR Stadtplatz",
      dbName: "Sparmarkt",
      address: "Stadtplatz 8",
      postalCode: "5020",
      city: "Beispielstadt",
      region: "West",
      marketType: "universum",
      universeMarket: true,
      flexNumber: "PREV-4102",
    },
    {
      id: randomUUID(),
      name: "HOFER Am Park",
      dbName: "Hofer",
      address: "Am Park 5",
      postalCode: "8010",
      city: "Musterstadt",
      region: "Süd",
      marketType: "universum",
      universeMarket: true,
      flexNumber: "PREV-4103",
    },
  ]);
  const unit = randomUUID();
  await f.database.insert(s.marketKuehlerUnits).values({
    id: unit,
    marketId: cooler,
    name: "Kühler Eingang",
    kuehlerInternalId: "PREVIEW-UNIT-1",
    kuehlerTechnicalIdentNo: "PREVIEW-TECH-1",
  });
  const campaign = randomUUID(),
    bank = randomUUID();
  await f.database.insert(s.campaigns).values({
    id: campaign,
    name: "Synthetische Kühler-Kampagne",
    section: "kuehler",
    status: "active",
  });
  await f.database.insert(s.questionBankShared).values({
    id: bank,
    questionType: "numeric",
    text: "Historische Kühleranzahl",
  });
  await f.database.insert(s.campaignMarketAssignments).values([
    { campaignId: campaign, marketId: universe, gmUserId: f.ids.gm },
    { campaignId: campaign, marketId: cooler, gmUserId: f.ids.gm },
  ]);
  for (let n = 0; n < 25; n++) {
    const visit = randomUUID(),
      section = randomUUID(),
      question = randomUUID(),
      answer = randomUUID(),
      photo = randomUUID(),
      marketId = n % 2 ? universe : cooler;
    await f.database.insert(s.visitSessions).values({
      id: visit,
      marketId,
      gmUserId: f.ids.gm,
      kuehlerUnitId: marketId === cooler ? unit : null,
      status: "submitted",
      submittedAt: n === 24 ? null : new Date("2026-11-20T12:00:00Z"),
      startedAt: new Date("2026-11-20T11:00:00Z"),
    });
    await f.database.insert(s.visitSessionSections).values({
      id: section,
      visitSessionId: visit,
      campaignId: campaign,
      section: "kuehler",
      fragebogenNameSnapshot: `Historischer Fragebogen v${(n % 3) + 1}`,
      status: "submitted",
    });
    await f.database.insert(s.visitSessionQuestions).values({
      id: question,
      visitSessionSectionId: section,
      questionId: bank,
      questionType: "numeric",
      questionTextSnapshot: `Unveränderte Frage ${n}`,
    });
    await f.database.insert(s.visitAnswers).values({
      id: answer,
      visitSessionId: visit,
      visitSessionSectionId: section,
      visitSessionQuestionId: question,
      questionId: bank,
      questionType: "numeric",
      valueNumber: String(n + 1),
      answerStatus: "answered",
      valueJson: { original: true },
    });
    await f.database.insert(s.visitQuestionComments).values({
      visitSessionQuestionId: question,
      commentText: `Originalkommentar ${n}`,
    });
    await f.database.insert(s.visitAnswerPhotos).values({
      id: photo,
      visitAnswerId: answer,
      storageBucket: "synthetic-private",
      storagePath: `original/${photo}.jpg`,
      sha256: `synthetic-checksum-${n}`,
      byteSize: 1234,
    });
    await f.database.insert(s.visitAnswerPhotoTags).values({
      visitAnswerPhotoId: photo,
      photoTagLabelSnapshot: "Original-Tag",
    });
  }
  await f.database.insert(s.visitSessions).values({
    marketId: universe,
    gmUserId: f.ids.gm,
    status: "draft",
    clientSessionToken: "unchanged-resumable-draft",
  });
  await f.database
    .insert(s.specialArthurFilter)
    .values({ gmUserId: f.ids.gm, matchValue: "9000100477" });
  const entry = randomUUID(),
    wave = randomUUID();
  await f.database.insert(s.timeTrackingEntries).values({
    id: entry,
    gmUserId: f.ids.gm,
    marketId: cooler,
    activityType: "sonderaufgabe",
    status: "submitted",
    startAt: new Date("2026-11-20T08:00:00Z"),
    endAt: new Date("2026-11-20T09:00:00Z"),
  });
  await f.database.insert(s.timeTrackingEntryEvents).values({
    entryId: entry,
    gmUserId: f.ids.gm,
    eventType: "submitted",
    payload: { original: true },
  });
  await f.database.insert(s.smMarkets).values({
    name: "Separate SM Musterfiliale",
    chain: "Billa",
    address: "Mustergasse 12",
    postalCode: "8010",
    city: "Musterstadt",
    region: "Süd",
    flexNumber: "PREV-4101",
  });
  await f.database.insert(s.praemienWaves).values({
    id: wave,
    name: "Unveränderliche historische Welle",
    year: 2026,
    quarter: 3,
    startDate: "2026-07-01",
    endDate: "2026-09-30",
    status: "archived",
  });
  await f.pg.query(
    "insert into praemien_wave_settings(wave_id,model,closed_snapshot,closed_at) values($1,$2,$3,now())",
    [
      wave,
      JSON.stringify({ originalModel: true }),
      JSON.stringify({
        originalFrozenResults: [
          { gmId: f.ids.gm, value: 97.66, marketId: cooler },
        ],
      }),
    ],
  );
  const evaluateBonus = async () => {
    const rows = (
      await f.pg.query(
        `select v.gm_user_id as "gmId",v.market_id as "marketId",a.question_id as "questionId",s.section,coalesce(v.submitted_at,v.started_at)::text as date,a.id,a.value_number::float8 as numeric,'[]'::jsonb as options,12 as frequency,m.db_name as chain from visit_answers a join visit_sessions v on v.id=a.visit_session_id join visit_session_sections s on s.id=a.visit_session_section_id join markets m on m.id=v.market_id where v.status='submitted' order by a.id`,
      )
    ).rows as Observation[];
    const model = modelTemplate("empty"),
      pillar = model.pillars[0]!;
    pillar.metrics = [
      {
        ...pillar.metrics[0]!,
        unit: "points",
        method: "answer_sum",
        sources: [
          {
            questionId: bank,
            section: "kuehler",
            scoreKey: "__value__",
            factor: true,
            weight: 1,
            minFrequency: 0,
            chains: [],
            counting: "latest",
          },
        ],
      },
    ];
    pillar.tiers = [];
    return evaluateModel(
      model,
      [{ gmId: f.ids.gm, name: "Synthetic GM", active: true }],
      [],
      rows,
    );
  };
  // Snapshot every business table, including empty domains, not a selected allowlist.
  const snapshot = async () => {
    const all: Record<string, unknown> = {};
    const names = (
      await f.pg.query<{ tablename: string }>(
        "select tablename from pg_tables where schemaname='public' and tablename<>'market_management_links' order by tablename",
      )
    ).rows;
    for (const { tablename: name } of names) {
      const rows = (
        await f.pg.query(
          `select to_jsonb(t) as row from "${name.replaceAll('"', '""')}" t order by to_jsonb(t)::text`,
        )
      ).rows;
      all[name] = rows;
    }
    return all;
  };
  return { ...f, universe, cooler, other, unit, snapshot, evaluateBonus };
}
