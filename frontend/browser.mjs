import { chromium } from "playwright";
import assert from "node:assert/strict";
import fs from "node:fs";
import { recordPageError } from "./browser-error.mjs";
const out = process.argv[2],
  url = "http://127.0.0.1:5417",
  n = "/api/v1/native-intelligence";
const browser = await chromium.launch(
  process.env.FG_CHROMIUM
    ? { executablePath: process.env.FG_CHROMIUM, args: process.env.FG_DIRECT_LOCAL_BROWSER !== "0" ? ["--no-proxy-server"] : [] }
    : { channel: "msedge", args: process.env.FG_DIRECT_LOCAL_BROWSER !== "0" ? ["--no-proxy-server"] : [] },
);
const calls = [],
  errors = [];
fs.mkdirSync(out, { recursive: true });
async function login(role) {
  const started = Date.now();
  const p = await browser.newPage({ viewport: { width: 1400, height: 960 } });
  const pageMs = Date.now() - started;
  let documentRequestIssuedAt = null;
  p.on("request", (request) => {
    if (request.isNavigationRequest() && request.url() === url + "/")
      documentRequestIssuedAt = Date.now();
  });
  if (role === "customer") await p.clock.install();
  p.setDefaultTimeout(15000);
  p.on("pageerror", (e) => recordPageError(errors, e));
  p.on("requestfinished", (r) => {
    if (r.url().includes("/api/")) calls.push(r.timing().responseEnd);
  });
  const documentResponse = await p.goto(url, { waitUntil: "domcontentloaded", timeout: 35000 });
  assert.match(documentResponse.headers()["content-security-policy"], /frame-ancestors 'none'/);
  assert.equal(documentResponse.headers()["x-content-type-options"], "nosniff");
  const navigationMs = Date.now() - started - pageMs;
  const navigationEntry = await p.evaluate(() => {
    const n = performance.getEntriesByType("navigation")[0];
    return n
      ? {
          responseStartMs: n.responseStart,
          fetchStartMs: n.fetchStart,
          requestStartMs: n.requestStart,
          domainLookupStartMs: n.domainLookupStart,
          domainLookupEndMs: n.domainLookupEnd,
          connectStartMs: n.connectStart,
          connectEndMs: n.connectEnd,
          responseEndMs: n.responseEnd,
          domInteractiveMs: n.domInteractive,
          domContentLoadedMs: n.domContentLoadedEventEnd,
        }
      : null;
  });
  await p.getByLabel("Email address").fill(role + "@demo.test");
  await p.getByLabel("Password").fill(process.env.FG_PASSWORD);
  const wait = p.waitForResponse((r) => r.url().endsWith("/login"));
  await p.getByText("Sign in", { exact: true }).click();
  const authResponse = await wait;
  assert.equal(authResponse.headers()["cache-control"], "no-store");
  const { access_token, user } = await authResponse.json();
  const authMs = Date.now() - started - pageMs - navigationMs;
  assert.equal(user.role, role);
  return [p, { authorization: "Bearer " + access_token }, { pageMs, navigationMs, authMs, navigationEntry, documentRequestIssuedAt, documentServerReceivedAt: documentResponse?.headers()["x-fg-local-document-received"], documentServerTiming: documentResponse?.headers()["server-timing"] }];
}
async function shot(p, file) {
  await p.evaluate(() => document.fonts.ready);
  await p.screenshot({ path: out + "/" + file + ".png", fullPage: true });
}
const btn = (p, name) => p.getByRole("button", { name, exact: true });
try {
  const [p, h] = await login("customer");
  await p.getByLabel("Recipient account").fill(process.env.FG_DEST);
  await p.getByLabel("Amount (INR)").fill("0.001");
  await btn(p, "Review transfer").click();
  await p.getByRole("alert").waitFor();
  await p.getByLabel("Amount (INR)").fill("249.00");
  const memo = "<b>Invoice 413</b>";
  await p.getByLabel("Memo").fill(memo);
  await btn(p, "Review transfer").click();
  await shot(p, "wallet");
  await btn(p, "Edit").click();
  await btn(p, "Review transfer").click();
  assert.equal(await p.locator("nav").getByText("Monitor").count(), 0);
  const start = Date.now();
  let lostKey = "", lostPayload = "";
  await p.route("**/api/v1/transactions", async (route) => {
    assert.equal(route.request().method(), "POST");
    lostKey = route.request().headers()["idempotency-key"];
    lostPayload = route.request().postData();
    const committed = await route.fetch();
    assert.equal(committed.status(), 201);
    await route.abort("failed");
  }, { times: 1 });
  await btn(p, "Confirm transfer").click();
  await p.getByText("Transfer outcome is not confirmed", { exact: false }).waitFor();
  assert.equal(await btn(p, "Edit").isDisabled(), true);
  const retained = await p.evaluate(() => Object.values(localStorage).join(""));
  assert.ok(!retained.includes(h.authorization.slice("Bearer ".length)));
  assert.ok(!retained.includes(process.env.FG_PASSWORD));
  await p.reload();
  await p.getByLabel("Email address").fill("customer@demo.test");
  await p.getByLabel("Password").fill(process.env.FG_PASSWORD);
  await p.getByText("Sign in", { exact: true }).click();
  await p.getByText("Transfer outcome is not confirmed", { exact: false }).waitFor();
  assert.equal(await btn(p, "Edit").isDisabled(), true);
  const sent = p.waitForResponse(
    (r) => r.request().method() === "POST" && r.url().endsWith("/transactions"),
  );
  await btn(p, "Confirm transfer").click();
  const response = await sent,
    request = response.request(),
    body = await response.json();
  const financialHttpMs = Date.now() - start;
  assert.equal(response.headers()["idempotency-replayed"], "true");
  assert.equal(request.headers()["idempotency-key"], lostKey);
  assert.equal(request.postData(), lostPayload);
  assert.equal(body.status, "posted");
  const tx = body.transaction_id;
  await p.getByText(memo, { exact: true }).waitFor();
  assert.equal(
    await p.locator("b").filter({ hasText: "Invoice 413" }).count(),
    0,
  );
  assert.equal(
    await p.evaluate(() => localStorage.length + sessionStorage.length),
    0,
  );
  await shot(p, "posted");
  const post = {
    headers: { ...h, "idempotency-key": request.headers()["idempotency-key"] },
    data: request.postDataJSON(),
  };
  const replay = await p.request.post(url + "/api/v1/transactions", post);
  assert.equal(replay.headers()["idempotency-replayed"], "true");
  assert.equal((await replay.json()).transaction_id, tx);
  assert.equal(
    (
      await p.request.post(url + "/api/v1/transactions", {
        ...post,
        data: { ...post.data, amount_minor: -1 },
      })
    ).status(),
    422,
  );
  assert.equal((await p.request.get(url + n + "/health")).status(), 401);
  assert.equal(
    (await p.request.get(url + n + "/health", { headers: h })).status(),
    403,
  );
  assert.equal(
    (
      await p.request.post(url + n + "/investigations", {
        headers: h,
        data: { transaction_id: tx },
      })
    ).status(),
    403,
  );
  const directDocumentStart = Date.now();
  const directDocumentResponse = await fetch(url);
  await directDocumentResponse.arrayBuffer();
  const directDocumentMs = Date.now() - directDocumentStart;
  const analystLoginStart = Date.now();
  const [a, headers, analystLoginDetail] = await login("analyst");
  const featureHealth = await (await a.request.get(url + "/api/v1/features/health", { headers })).json();
  assert.equal(featureHealth.redis, "not_configured");
  assert.equal(featureHealth.projection, "paused");
  assert.equal(featureHealth.status, "degraded");
  const analystLoginMs = Date.now() - analystLoginStart;
  const row = a.locator("tr").filter({ hasText: tx.slice(0, 8) });
  for (let i = 0; i < 6 && !(await row.count()); i++) {
    await a.waitForTimeout(450);
    if (!(await row.count())) await btn(a, "Refresh").click();
  }
  await row.waitFor().catch(async (e) => {
    await shot(a, "failed");
    throw e;
  });
  const visible = Date.now() - start;
  const analystRenderMs = Date.now() - analystLoginStart - analystLoginMs;
  await shot(a, "monitor");
  await row.getByRole("button").click();
  await a.getByText("Model · disabled", { exact: false }).waitFor();
  await a.getByText("First durable worker observation", { exact: false }).waitFor();
  await a.locator("summary").filter({ hasText: "Indicator evidence" }).click();
  const observationList = await (await a.request.get(url + n + "/observations?transaction_id=" + tx, { headers })).json();
  assert.ok(observationList.items.length > 0);
  const descriptive = await (await a.request.get(url + n + "/observations/" + observationList.items[0].id + "/descriptive", { headers })).json();
  assert.ok(["unknown_history_completeness", "partial_unverifiable_history", "partial_unavailable_history"].includes(descriptive.descriptive.status));
  assert.ok((await a.locator("summary").filter({ hasText: "Descriptive history" }).innerText()).includes(descriptive.descriptive.status.replaceAll("_", " ")));
  await a.locator("summary").filter({ hasText: "Descriptive history" }).click();
  await a.getByText("Median log amount").waitFor();
  await a.locator("summary").filter({ hasText: "Statistical evidence" }).click();
  await a.getByText("INR 249.00").waitFor();
  await shot(a, "observation");
  const score = Number(
    (await a.locator("h2").first().innerText()).match(/(\d) \/ 5/)[1],
  );
  await btn(a, "Open investigation").click();
  await a.getByText("Outcome unknown").waitFor();
  let accepted = false;
  a.on("dialog", (d) => (accepted ? d.accept() : d.dismiss()));
  await a.locator("select").selectOption("confirmed_legitimate");
  await btn(a, "Confirm outcome").click();
  await a.getByText("Outcome unknown").waitFor();
  accepted = true;
  for (const [i, value] of ["confirmed_legitimate", "confirmed_fraud", "withdrawn"].entries()) {
    if (i === 1) {
      const queue = await a.request.get(url + n + "/investigations", { headers });
      assert.equal(queue.headers()["cache-control"], "no-store");
      const id = (await queue.json()).items[0].id;
      const duplicate = await a.request.post(url + n + "/investigations/" + id + "/feedback", {headers, data: {status: "confirmed_legitimate"}});
      assert.equal(duplicate.status(), 409);
      assert.equal(duplicate.headers()["cache-control"], "no-store");
    }
    await a.locator("select").selectOption(value);
    await btn(a, "Confirm outcome").click();
    await a
      .getByText("Revision " + (i + 1) + " · " + value.replaceAll("_", " "), {
        exact: true,
      })
      .waitFor();
  }
  const total = Date.now() - start;
  await shot(a, "case");
  await btn(a, "Close case").click();
  await btn(a, "Reopen").waitFor();
  const cases = (
    await (await a.request.get(url + n + "/investigations", { headers })).json()
  ).items;
  const caseUrl = url + n + "/investigations/" + cases[0].id;
  const history = (await (await a.request.get(caseUrl, { headers })).json()).feedback;
  assert.deepEqual(history.map((v) => v.status), ["confirmed_legitimate", "confirmed_fraud", "withdrawn"]);
  const health = await (await a.request.get(url+n+"/health",{headers})).json();
  assert.match(health.completeness, /^provisional/);
  const path = caseUrl + "/feedback";
  assert.equal(
    (
      await p.request.post(path, { headers: h, data: { status: "withdrawn" } })
    ).status(),
    403,
  );
  assert.equal(
    (
      await a.request.post(path, {
        headers,
        data: { status: "withdrawn", provenance: "forged" },
      })
    ).status(),
    422,
  );
  assert.equal(
    (
      await a.request.get(url + n + "/observations?limit=101", { headers })
    ).status(),
    422,
  );
  assert.equal(
    (
      await a.request.get(url + n + "/observations?limit=1&offset=1", {
        headers,
      })
    ).status(),
    200,
  );
  await a.setViewportSize({ width: 390, height: 844 });
  await btn(a, "Monitor").click();
  await a.getByText("Indicator frequency").waitFor();
  await shot(a, "mobile");
  await btn(a, "Operations").click();
  await a.getByText("Quarantine history").waitFor();
  await shot(a, "operations");
  await btn(a, "Sign out").click();
  await btn(a, "Sign in").waitFor();
  assert.equal(
    (await a.request.get(url + n + "/health", { headers })).status(),
    401,
  );
  const [admin] = await login("admin");
  await admin.getByText("Indicator frequency").waitFor();
  await btn(admin, "Sessions").click();
  await btn(admin, "Inspect sessions").click();
  await admin.getByText("Active", { exact: true }).waitFor();
  await btn(admin, "Monitor").click();
  await admin.getByText("Indicator frequency").waitFor();
  await admin.route("**/api/v1/native-intelligence/health", (r) =>
    r.fulfill({ status: 401, json: { secret: "never-render" } }),
  );
  await btn(admin, "Refresh").click();
  await btn(admin, "Sign in").waitFor();
  assert.ok(
    !(await admin.locator("body").innerText()).includes("never-render"),
  );
  const probe = await browser.newPage();
  const safeErrors = [], safeOutput = [];
  const captured = new Promise((resolve) => probe.once("pageerror", (error) => {
    recordPageError(safeErrors, error, (message) => safeOutput.push(message));
    resolve();
  }));
  await probe.evaluate(() => setTimeout(() => { throw new Error("FG_SYNTHETIC_SENTINEL_67D90"); }, 0));
  await captured;
  assert.deepEqual(safeErrors, ["page_error"]);
  assert.deepEqual(safeOutput, ["Browser page error; details withheld."]);
  assert.ok(!JSON.stringify([safeErrors, safeOutput]).includes("FG_SYNTHETIC_SENTINEL_67D90"));
  await probe.close();
  assert.deepEqual(errors, []);
  await p.clock.fastForward(660000);
  await btn(p, "Sign in").waitFor();
  calls.sort((a, b) => a - b);
  const result = {
    tx,
    score,
    fixture: true,
    browser: browser.version(),
    submit_to_dashboard_ms: visible,
    financial_http_ms: financialHttpMs,
    analyst_login_ms: analystLoginMs,
    direct_document_http_ms: directDocumentMs,
    direct_local_browser: process.env.FG_DIRECT_LOCAL_BROWSER !== "0",
    analyst_login_detail_ms: analystLoginDetail,
    analyst_render_ms: analystRenderMs,
    submit_to_withdrawal_ms: total,
    api_responses: calls.length,
    api_ms: [0.5, 0.95, 0.99].map(
      (q) => calls[Math.ceil(calls.length * q) - 1],
    ),
    checks: [
      "posted", "provisional health", "document CSP and nosniff", "auth no-store",
      "escaped memo",
      "client and server amount validation",
      "idempotent replay",
      "committed response lost, reload, same-key retry and replay",
      "unresolved transfer cannot be edited",
      "pending record excludes login password and access token",
      "no storage",
      "unauthenticated 401",
      "customer 403 read and write",
      "cancelled outcome",
      "duplicate 409, no-store, correction and withdrawal through revision 3",
      "forged provenance 422",
      "query limits",
      "revoked session 401",
      "simulated expiry UI",
      "admin read",
    ],
  };
  fs.writeFileSync(out + "/browser.json", JSON.stringify(result, null, 2));
  console.log(result);
} finally {
  await browser.close();
}
