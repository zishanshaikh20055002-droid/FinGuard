import { useState as state, useEffect, useMemo } from "react";
import { createRoot } from "react-dom/client";
import {
  ShieldCheck,
  Wallet,
  ArrowLeftRight,
  Activity,
  FlaskConical,
  LogOut,
  RefreshCw,
  FolderSearch,
  Server,
  Send,
  ChevronRight,
  KeyRound,
  Clock3,
  Layers,
  ArrowUpRight,
} from "lucide-react";
import { client, intel as N } from "./api";
import { minor, money } from "./money.mjs";
import { pendingStore, submitPending } from "./pending-transfer.mjs";
import lab from "./research.json";
import "@fontsource-variable/inter";
import "./style.css";
const fixture = import.meta.env.VITE_FIXTURE === "true";
const privateResearch = import.meta.env.VITE_PRIVATE_RESEARCH;
const stamp = (x) =>
  new Date(x).toLocaleString("en-GB", {
    dateStyle: "medium",
    timeStyle: "medium",
  });
const label = (x) => x.replaceAll("_", " ");
const short = (x) => x.slice(0, 8) + "…" + x.slice(-4);
const logo = (
  <strong className="brand">
    <ShieldCheck />
    FinGuard
  </strong>
);
function App() {
  const [session, set] = state<any>(null),
    [error, err] = state("");
  if (session)
    return (
      <Workspace
        session={session}
        exit={(msg) => {
          set(null);
          err(msg);
        }}
      />
    );
  return (
    <main className="signin">
      <form
        className="card"
        onSubmit={async (e) => {
          e.preventDefault();
          const form = e.currentTarget;
          const b = form.querySelector("button")!;
          b.disabled = true;
          try {
            set(
              await client(null, () => {})(
                "/auth/login",
                Object.fromEntries(new FormData(form)),
              ),
            );
          } catch (x) {
            err(x.message);
          } finally {
            b.disabled = false;
          }
        }}
      >
        {logo}
        <h1>Welcome back</h1>
        <p>Sign in to your secure workspace.</p>
        {fixture && <mark>Local demonstration · Test records only</mark>}
        <label>
          Email address
          <input required type="email" name="email" autoComplete="username" />
        </label>
        <label>
          Password
          <input
            required
            type="password"
            name="password"
            autoComplete="current-password"
          />
        </label>
        {error && <p role="alert">{error}</p>}
        <button>
          Sign in <ArrowUpRight />
        </button>
      </form>
    </main>
  );
}
const routes = {
  Accounts: Wallet,
  Transfers: ArrowLeftRight,
  Monitor: Activity,
  Investigations: FolderSearch,
  Sessions: KeyRound,
  Operations: Server,
  Research: FlaskConical,
};
function Workspace({ session, exit }) {
  const u = session.user,
    customer = u.role === "customer";
  const nav = customer
    ? ["Accounts", "Transfers"]
    : [
        "Monitor",
        "Investigations",
        "Transfers",
        "Operations",
        ...(privateResearch ? ["Research"] : []),
        ...(u.role === "admin" ? ["Sessions"] : []),
      ];
  const [page, P] = state(nav[0]),
    [id, I] = state(""),
    [offset, O] = state(0),
    [tick, T] = state(0),
    [error, E] = state(""),
    [busy, B] = state(false),
    [data, D] = state<any>(null);
  const api = useMemo(
    () => client(session, () => exit("Session expired. Sign in again.")),
    [session],
  );
  function go(p, key = "", off = 0) {
    D(null);
    E("");
    P(p);
    I(key);
    O(off);
    T((n) => n + 1);
  }
  const refresh = () => T((n) => n + 1);
  useEffect(() => {
    const t = setTimeout(
      () => exit("Session expired. Sign in again."),
      Math.max(
        1,
        JSON.parse(
          atob(
            session.access_token
              .split(".")[1]
              .replaceAll("-", "+")
              .replaceAll("_", "/"),
          ),
        ).exp *
          1000 -
          Date.now(),
      ),
    );
    return () => clearTimeout(t);
  }, []);
  useEffect(() => {
    if (page !== "Monitor" || id || offset) return;
    const t = setInterval(() => {
      if (!document.hidden) refresh();
    }, 30000);
    return () => clearInterval(t);
  }, [page, id, offset]);
  useEffect(() => {
    let active = true;
    const list = "?limit=12&offset=" + offset;
    async function load() {
      if (page === "Research" || page === "Sessions") return {};
      if (page === "Accounts") return api("/accounts" + list);
      if (page === "Transfers")
        return api("/transactions" + (id ? "/" + id : list));
      if (page === "Operations") {
        const [h, q] = await Promise.all([
          api(N + "/health"),
          api(N + "/quarantine" + list),
        ]);
        return { h, ...q };
      }
      if (page === "Investigations")
        return api(N + "/investigations" + (id ? "/" + id : list));
      if (id) {
        const intel = await api(N + "/observations/" + id + "/descriptive");
        const ob = intel.observation;
        return { ob, intel, tx: await api("/transactions/" + ob.transaction_id) };
      }
      const [obs, h, cases] = await Promise.all([
        api(N + "/observations" + list),
        api(N + "/health"),
        api(N + "/investigations?limit=50"),
      ]);
      return { ...obs, h, cases: cases.items, time: new Date() };
    }
    load()
      .then((x) => {
        if (active) {
          D(x);
          E("");
        }
      })
      .catch((x) => {
        if (active) E(x.message);
      });
    return () => {
      active = false;
    };
  }, [page, id, offset, tick]);
  async function action(fn) {
    if (busy) return;
    B(true);
    E("");
    try {
      await fn();
    } catch (x) {
      E(x.message);
    } finally {
      B(false);
    }
  }
  const d = data;
  return (
    <div className="shell">
      <aside>
        {logo}
        <small>WORKSPACE</small>
        <nav>
          {nav.map((p) => {
            const Icon = routes[p];
            return (
              <button
                key={p}
                aria-current={page === p ? "page" : undefined}
                onClick={() => go(p)}
              >
                <Icon />
                {p}
              </button>
            );
          })}
        </nav>
        <footer>
          <b>{u.role}</b>
          <p>{u.email}</p>
          <button
            onClick={async () => {
              try {
                await api("/auth/logout", {});
              } finally {
                exit("Signed out locally.");
              }
            }}
          >
            <LogOut />
            Sign out
          </button>
        </footer>
      </aside>
      <main>
        {fixture && (
          <div className="strip">
            DEMO ENVIRONMENT　 /　 Engineering fixtures only · Outcomes are
            illustrative
          </div>
        )}
        <header>
          <div>
            <small>
              {customer
                ? "PERSONAL BANKING"
                : page === "Research"
                  ? "SYNTHETIC DOMAIN"
                  : "FINANCIAL INTELLIGENCE"}
            </small>
            <h1>
              {id ? (
                <>
                  <button className="link" onClick={() => go(page)}>
                    {page}
                  </button>{" "}
                  / {short(id)}
                </>
              ) : page === "Monitor" ? (
                "Activity monitor"
              ) : (
                page
              )}
            </h1>
          </div>
          <button className="outline" onClick={refresh}>
            <RefreshCw />
            Refresh
          </button>
        </header>
        {error && <p role="alert">{error}</p>}
        {!d && !error && <p role="status">Loading workspace…</p>}
        {d && (
          <>
            {page === "Accounts" && (
              <Accounts key={offset} {...{ api, d, go, action, busy }} userId={u.user_id} />
            )}
            {page === "Transfers" &&
              (id ? (
                <Transaction t={d} />
              ) : (
                <Rows
                  titles={["Transaction", "Amount", "Status"]}
                  rows={d.items.map((t) => [
                    t.transaction_id,
                    money(t.amount_minor, t.currency),
                    t.status,
                  ])}
                  open={(k) => go(page, k)}
                />
              ))}
            {page === "Monitor" &&
              (id ? (
                <>
                  <Evidence ob={d.ob} intel={d.intel} />
                  <Transaction t={d.tx} />
                  <button
                    disabled={busy}
                    onClick={() =>
                      action(async () =>
                        go(
                          "Investigations",
                          (
                            await api(N + "/investigations", {
                              transaction_id: d.ob.transaction_id,
                              observation_id: id,
                            })
                          ).id,
                        ),
                      )
                    }
                  >
                    Open investigation
                  </button>
                </>
              ) : (
                <Monitor d={d} go={go} />
              ))}
            {page === "Operations" && (
              <>
                <Health h={d.h} />
                <h2>Quarantine history</h2>
                <Rows
                  titles={["Event", "Reason", "Seen"]}
                  rows={d.items.map((q) => [
                    q.event_id,
                    label(q.reason),
                    stamp(q.seen_at),
                  ])}
                />
              </>
            )}
            {page === "Investigations" &&
              (id ? (
                <Case key={id} {...{ api, d, refresh, action, busy, go }} />
              ) : (
                <Rows
                  titles={["Case", "Transaction", "Status", "Updated"]}
                  rows={d.items.map((c) => [
                    c.id,
                    short(c.transaction_id),
                    c.status,
                    stamp(c.updated_at),
                  ])}
                  open={(k) => go(page, k)}
                />
              ))}
            {privateResearch && page === "Research" && <Research />}
            {page === "Sessions" && u.role === "admin" && (
              <Sessions api={api} user={u} action={action} />
            )}
            {d.items && (offset > 0 || d.items.length === 12) && (
              <div className="pager">
                <button
                  className="outline"
                  disabled={!offset}
                  onClick={() => go(page, "", offset - 12)}
                >
                  Previous
                </button>
                Page {offset / 12 + 1}
                <button
                  className="outline"
                  disabled={d.items.length < 12}
                  onClick={() => go(page, "", offset + 12)}
                >
                  Next
                </button>
              </div>
            )}
          </>
        )}
      </main>
    </div>
  );
}
function Rows({ titles, rows, open = undefined }: any) {
  return (
    <section className="card table">
      {rows.length ? (
        <table>
          <thead>
            <tr>
              {titles.map((t) => (
                <th key={t}>{t}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={i}>
                {r.map((v, j) => (
                  <td key={j}>
                    {!j && open ? (
                      <button className="link" onClick={() => open(v)}>
                        {short(v)} <ChevronRight />
                      </button>
                    ) : (
                      v
                    )}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      ) : (
        <p>No records on this page.</p>
      )}
    </section>
  );
}
function Transaction({ t }) {
  return (
    <section className="card">
      <mark>
        {t.status}
        {t.reversed ? " · reversed" : ""}
      </mark>
      <h2>{money(t.amount_minor, t.currency)}</h2>
      <code>{t.transaction_id}</code>
      <p>From {t.source_account_id}</p>
      <p>To {t.destination_account_id}</p>
      <p>{t.memo}</p>
      {t.history.map((s) => (
        <div className="row" key={s.sequence}>
          {label(s.to_status)}
          <span>{s.created_at ? stamp(s.created_at) : "Time unavailable"}</span>
        </div>
      ))}
    </section>
  );
}
function Accounts({ api, d, go, action, busy, userId }) {
  const [src, S] = state(""),
    [draft, F] = state<any>(null),
    [locked, L] = state(false),
    [storageError, storageFail] = state("");
  useEffect(() => {
    function restore() {
      try {
        const pending = pendingStore(window.localStorage, userId).read();
        if (pending) { F(pending); L(true); }
        else L(false);
      } catch { storageFail("Pending transfer recovery is unavailable. Do not submit a new transfer."); L(true); }
    }
    restore();
    window.addEventListener("storage", restore);
    return () => window.removeEventListener("storage", restore);
  }, [userId]);
  const w = d.items.find((x) => x.account_id === src) || d.items[0];
  if (!w && !draft) return <p>No wallets on this page.</p>;
  return (
    <div className="grid">
      <div>
        {d.items.map((a) => (
          <section key={a.account_id} className="card wallet">
            <Wallet />
            <p>
              {a.currency} wallet · {a.status}
            </p>
            <h1>{money(a.balance_minor, a.currency)}</h1>
            <code>{a.account_id}</code>
          </section>
        ))}
        <button className="outline" onClick={() => go("Transfers")}>
          View history <ChevronRight />
        </button>
      </div>
      <form
        className="card"
        onSubmit={(e) => {
          e.preventDefault();
          const fields = Object.fromEntries(new FormData(e.currentTarget));
          action(async () => {
            if (draft) {
              try {
                const r = await submitPending({ locks: navigator.locks, storage: window.localStorage, userId, draft, api });
                F(null); L(false);
                go("Transfers", r.transaction_id);
              } catch (error) {
                try { L(pendingStore(window.localStorage, userId).read() !== null); }
                catch { L(true); storageFail("Pending transfer recovery is unavailable. Do not submit a new transfer."); }
                throw error;
              }
              return;
            }
            if (locked || storageError || pendingStore(window.localStorage, userId).read())
              throw Error("Resolve the existing pending transfer first.");
            if (
              w.account_id ===
              String(fields.destination_account_id).toLowerCase()
            )
              throw Error("Choose a different recipient.");
            F({
              version: 1,
              key: crypto.randomUUID(),
              body: {
                source_account_id: w.account_id,
                destination_account_id: fields.destination_account_id,
                currency: w.currency,
                amount_minor: minor(String(fields.amount)).toString(),
                memo: String(fields.memo).trim() || null,
              },
            });
          });
        }}
      >
        <h2>
          <Send /> New transfer
        </h2>
        <p>Pending transfer details are stored in this browser until the outcome is confirmed.</p>
        {storageError && <p role="alert">{storageError}</p>}
        {locked && draft && <p role="alert">Transfer outcome is not confirmed. Retry this same transfer; do not create a replacement.</p>}
        <fieldset disabled={!!draft || busy}>
          <label>
            From
            <select value={w?.account_id || ""} onChange={(e) => S(e.target.value)}>
              {d.items.map((a) => (
                <option key={a.account_id} value={a.account_id}>
                  {short(a.account_id)} · {money(a.balance_minor, a.currency)}
                </option>
              ))}
            </select>
          </label>
          <label>
            Recipient account
            <input
              name="destination_account_id"
              required
              pattern="[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}"
              placeholder="Account UUID"
            />
          </label>
          <label>
            Amount ({w?.currency || draft?.body.currency})
            <input
              required
              name="amount"
              inputMode="decimal"
              placeholder="0.00"
            />
          </label>
          <label>
            Memo (optional)
            <input maxLength={255} name="memo" />
          </label>
        </fieldset>
        {draft && (
          <>
            <p>
              Send {money(draft.body.amount_minor, draft.body.currency)} to{" "}
              {draft.body.destination_account_id}?
            </p>
            <button
              type="button"
              className="outline"
              disabled={busy || locked}
              onClick={() => {
                try { if (!pendingStore(window.localStorage, userId).read()) F(null); else L(true); }
                catch { L(true); storageFail("Pending transfer recovery is unavailable. Do not submit a new transfer."); }
              }}
            >
              Edit
            </button>{" "}
          </>
        )}
        <button disabled={busy}>
          {draft ? "Confirm transfer" : "Review transfer"}
        </button>
      </form>
    </div>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
function Sessions({ api, user, action }) {
  const [key, K] = state(user.user_id),
    [rows, R] = state<any[]>([]);
  return (
    <>
      <form
        className="card"
        onSubmit={(e) => {
          e.preventDefault();
          R([]);
          action(async () =>
            R(
              (
                await api(
                  "/admin/users/" + encodeURIComponent(key) + "/sessions",
                )
              ).items,
            ),
          );
        }}
      >
        <label>
          User UUID
          <input
            required
            value={key}
            onChange={(e) => {
              K(e.target.value);
              R([]);
            }}
            pattern="[a-fA-F0-9-]{36}"
          />
        </label>
        <button>Inspect sessions</button>
        <p>Up to 100 recent sessions. Session identifiers are hidden.</p>
      </form>
      <Rows
        titles={["Started", "Expires", "Status"]}
        rows={rows.map((r) => [
          stamp(r.created_at),
          stamp(r.expires_at),
          r.revoked
            ? "Revoked"
            : Date.parse(r.expires_at) < Date.now()
              ? "Expired"
              : "Active",
        ])}
      />
    </>
  );
}
const reasons = {
  large_relative_amount: "Amount above the supported source baseline",
  rapid_repetition: "Repeated outgoing transfers in the previous hour",
  velocity_spike: "Hourly activity exceeds the longer-term rate threshold",
  new_counterparty: "No prior pair in 30 days with sufficient source history",
  high_incoming_24h: "Prior incoming volume reached the daily threshold",
};
function Health({ h }) {
  return (
    <section className="card">
      <h2>Worker state</h2>
      <mark>
        {!h.last_state_update
          ? "Missing state"
          : h.recovery_status === "operator_required" ? "Operator intervention required" : h.replay_required
            ? "Replay required"
            : "State available"}
      </mark>
      <p>
        Last state update ·{" "}
        {h.last_state_update ? stamp(h.last_state_update) : "Unknown"}
      </p>
      <p>
        Latest arrival lag ·{" "}
        {h.latest_event_lag_seconds == null
          ? "—"
          : Number(h.latest_event_lag_seconds).toFixed(3)}{" "}
        s · State revision {h.state_revision}
      </p>
      <p>
        {h.quarantined_events} quarantined · {label(h.completeness)}
      </p>
      <p>Last reported activity cannot establish current worker liveness.</p>
    </section>
  );
}
function Monitor({ d, go }) {
  const rows = d.items,
    active = d.cases.filter((c) => c.status === "active").length;
  return (
    <>
      <div className="row intro">
        <span>
          Page snapshot · {rows.length} observations · Updated{" "}
          {d.time.toLocaleTimeString()}
        </span>
        <button className="link" onClick={() => go("Operations")}>
          <Server />
          {d.h.recovery_status === "operator_required" ? "Operator intervention required" : d.h.replay_required
            ? "Replay required"
            : d.h.last_state_update
              ? "Worker details"
              : "Missing state"}
        </button>
      </div>
      <div className="stats">
        {[
          [
            Layers,
            "With indicators",
            rows.filter((o) => o.heuristic_score > 0).length,
            "of " + rows.length + " observations",
          ],
          [
            FolderSearch,
            "Active cases",
            active,
            d.cases.length - active + " closed · latest " + d.cases.length,
          ],
          [
            Clock3,
            "Last arrival lag",
            d.h.latest_event_lag_seconds == null
              ? "—"
              : Number(d.h.latest_event_lag_seconds).toFixed(2),
            "seconds",
          ],
          [
            Server,
            "Quarantined",
            d.h.quarantined_events,
            "State revision " + d.h.state_revision,
          ],
        ].map(([Icon, t, v, n]: any) => (
          <section key={t} className="card">
            <Icon />
            <p>{t}</p>
            <strong>{v}</strong>
            <p>{n}</p>
          </section>
        ))}
      </div>
      <div className="grid">
        <section className="card">
          <h2>Heuristic score distribution</h2>
          <p>Active indicators per observation · No fraud probability</p>
          <div className="bars">
            {[0, 1, 2, 3, 4, 5].map((n) => {
              const count = rows.filter((o) => o.heuristic_score === n).length;
              return (
                <div key={n}>
                  {count}
                  <i
                    style={{ height: (110 * count) / (rows.length || 1) + 2 }}
                  />
                  {n}
                </div>
              );
            })}
          </div>
        </section>
        <section className="card">
          <h2>Indicator frequency</h2>
          {Object.keys(reasons).map((k) => {
            const n = rows.filter((o) => o.indicators[k]).length;
            return (
              <div key={k} className="freq">
                {label(k)}
                <meter min={0} max={rows.length || 1} value={n} />
                <b>{n}</b>
              </div>
            );
          })}
        </section>
      </div>
      <h2>Recent observations</h2>
      <Rows
        titles={[
          "Observation",
          "Transaction",
          "Processed",
          "Indicators",
          "Coverage",
        ]}
        rows={rows.map((o) => [
          o.id,
          short(o.transaction_id),
          stamp(o.processed_at),
          <b>{o.heuristic_score} / 5</b>,
          <mark>
            {o.retrospective ? "Retrospective" : "Provisional · No watermark"}
          </mark>,
        ])}
        open={(k) => go("Monitor", k)}
      />
    </>
  );
}
function Evidence({ ob: o, intel = null }: { ob: any; intel?: any }) {
  return (
    <section className="card">
      <mark>
        {o.completeness} · Revision {o.revision}
      </mark>
      <h2>
        {o.retrospective
          ? "Retrospective correction · Hindsight only"
          : "Original observation"}{" "}
        · {o.heuristic_score} / 5 indicators
      </h2>
      <code>{o.transaction_id}</code>
      <p>
        Occurred {stamp(o.occurred_at)} · Observed {stamp(o.processed_at)} ·
        Available {stamp(o.available_at)} · {label(o.state_freshness)}
      </p>
      {o.reasons.length ? (
        o.reasons.map((k) => (
          <p key={k}>
            <b>{label(k)}</b> — {reasons[k]}
          </p>
        ))
      ) : (
        <p>No thresholds reached.</p>
      )}
      <p>
        30-day support · {o.features.source_out_count_30d} outgoing /{" "}
        {o.features.destination_in_count_30d} incoming
      </p>
      {intel && <>
      <p>
        Model · {label(intel.model.status)} · {label(intel.model.semantics)}
      </p>
      <p>
        First durable worker observation · {intel.provenance.first_durable_worker_observed_at ? stamp(intel.provenance.first_durable_worker_observed_at) : "Unknown"}
        {" · "}Broker first arrival · Unknown
      </p>
      <details>
        <summary>Indicator evidence and thresholds</summary>
        {intel.explanations.map((x) => (
          <div className="row" key={x.indicator}>
            <span>{label(x.indicator)} · {x.triggered ? "Triggered" : "Not triggered"}<br />
              {x.description} · {x.completeness}</span>
            <b>{x.historical_value == null ? "Unavailable" : String(x.historical_value)} / {x.threshold} · support {x.historical_support_30d}</b>
          </div>
        ))}
      </details>
      <details>
        <summary>Descriptive history · {label(intel.descriptive.status)}</summary>
        {intel.descriptive.statistics ? (
          <>
            <div className="row">Source support, 30 days <b>{intel.descriptive.statistics.support_30d}</b></div>
            <div className="row">Reference support, 30 days <b>{intel.descriptive.statistics.reference_support_30d}</b></div>
            <div className="row">Median log amount <b>{intel.descriptive.statistics.log_median ?? "Unavailable"}</b></div>
            <div className="row">MAD log amount <b>{intel.descriptive.statistics.log_mad ?? "Unavailable"}</b></div>
            <div className="row">Empirical upper-tail rank <b>{intel.descriptive.statistics.empirical_tail_rank ?? "Unavailable"}</b></div>
            <small>Descriptive only · No calibrated fraud probability · {intel.descriptive.processing_time_provenance}</small>
          </>
        ) : <p>Historical context unavailable.</p>}
      </details>
      </>}
      <details>
        <summary>
          Statistical evidence · {Object.keys(o.features).length} features
        </summary>
        {Object.entries(o.features).map(([k, v]) => (
          <div className="row" key={k}>
            {label(k)}
            <b>{v == null ? "Unavailable" : String(v)}</b>
          </div>
        ))}
      </details>
      <p>
        {o.feature_contract_version} · {o.indicator_contract_version}
      </p>
    </section>
  );
}
function Case({ api, d, refresh, action, busy, go }) {
  const [decision, set] = state(""),
    [reviewer, R] = state("");
  const url = N + "/investigations/" + d.id;
  const [older, showOlder] = state<typeof d | null>(null);
  const page = older?.id === d.id && older.revision === d.revision ? older : d;
  function update(body) {
    action(async () => {
      await api(url, body, undefined, "PATCH");
      refresh();
    });
  }
  return (
    <>
      <section className="card">
        <mark>{d.status}</mark>
        <h2>Review history</h2>
        <button
          className="link"
          onClick={() => go("Transfers", d.transaction_id)}
        >
          Transaction {short(d.transaction_id)} <ChevronRight />
        </button>
        {page.older_feedback_before && <button disabled={busy} onClick={() => action(async () => {
          showOlder(await api(url + "?before_revision=" + page.older_feedback_before));
        })}>Earlier revisions</button>}
        {page !== d && <button onClick={() => showOlder(null)}>Latest revisions</button>}
        {page.feedback.length ? (
          page.feedback.map((f) => (
            <div key={f.id} className="row">
              <b>
                Revision {f.revision} · {label(f.status)}
              </b>
              Available {stamp(f.available_at)} · {short(f.recorded_by)}
            </div>
          ))
        ) : (
          <p>Outcome unknown</p>
        )}
        {page === d && d.status === "active" && (
          <>
            <label>
              Record or correct outcome
              <select value={decision} onChange={(e) => set(e.target.value)}>
                <option value="">Select finding…</option>
                <option value="confirmed_legitimate">
                  Confirmed legitimate
                </option>
                <option value="confirmed_fraud">Confirmed fraud</option>
                <option value="withdrawn">Withdraw finding</option>
              </select>
            </label>
            {decision && (
              <button
                disabled={busy}
                onClick={() => {
                  if (
                    confirm(
                      "Record “" +
                        label(decision) +
                        "” for transaction " +
                        d.transaction_id +
                        "? This will append a permanent revision.",
                    )
                  )
                    action(async () => {
                      await api(url + "/feedback", { status: decision });
                      set("");
                      refresh();
                    });
                }}
              >
                Confirm outcome
              </button>
            )}
          </>
        )}
        <label>
          Assigned reviewer · {d.assigned_to}
          <input
            placeholder="Active analyst or administrator UUID"
            value={reviewer}
            onChange={(e) => R(e.target.value)}
          />
        </label>
        <button
          className="outline"
          disabled={!reviewer || busy}
          onClick={() => update({ assigned_to: reviewer })}
        >
          Assign
        </button>{" "}
        <button
          className="outline"
          disabled={busy}
          onClick={() =>
            update({ status: d.status === "active" ? "closed" : "active" })
          }
        >
          {d.status === "active" ? "Close case" : "Reopen"}
        </button>
      </section>
      {d.observation && <Evidence ob={d.observation} />}
    </>
  );
}
function Research() {
  const pct = (x) => (100 * Number(x)).toFixed(2) + "%";
  return (
    <>
      <mark>Handbook simulator only · Separate from FinGuard transfers</mark>
      <h2>Average precision · Seven-day feedback</h2>
      <p>
        04H · Histogram boosting. A is the reference, D0 uses observable
        history, D7 uses delayed confirmations and B4 adds outcome regression.
      </p>
      <Rows
        titles={["Model", "Development", "Temporal holdout"]}
        rows={lab.comparison.map(([a, b, c]) => [
          a,
          pct(b),
          <>
            <meter value={Number(c)} /> {pct(c)}
          </>,
        ])}
      />
      <h2>Five independent populations</h2>
      <p>
        04I · Fixed seven days · Daily budget of ten alerts. Precision and
        recall depend on the population and review budget.
      </p>
      <Rows
        titles={["Seed", "Arm", "AP", "Precision", "Recall"]}
        rows={lab.replicas.map(([s, a, ...v]) => [s, a, ...v.map(pct)])}
      />
      <h2>Feedback delay sensitivity</h2>
      <Rows
        titles={["04F-R1 delay", "Refit AP", "Frozen transfer AP"]}
        rows={lab.delay.map(([s, a, b]) => [s, pct(a), pct(b)])}
      />
      <section className="card">
        <h2>Online parity · 04J</h2>
        <p>
          {lab.exact.toLocaleString()} exact D0/D7 feature rows · Zero histogram
          prediction failures across {lab.eligible.toLocaleString()} eligible
          rows per arm.
        </p>
        <p>
          Local three-model scoring · p50 {lab.latency.p50_ms.toFixed(3)} ms ·
          p99 {lab.latency.p99_ms.toFixed(3)} ms
        </p>
        <p>
          Simulator roles and feedback delays differ from real accounts and
          reviews. These results cannot establish transfer fraud accuracy.
        </p>
      </section>
    </>
  );
}
