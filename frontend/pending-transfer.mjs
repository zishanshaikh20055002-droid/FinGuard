// One unresolved intention per user and browser profile. Storage contains no credentials.
const PREFIX = "finguard.pending-transfer.v1.";
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function pendingStore(storage, userId) {
  if (!UUID.test(userId)) throw Error("Pending transfer identity is unavailable.");
  const slot = PREFIX + userId;
  function read() {
    const raw = storage.getItem(slot);
    if (raw === null) return null;
    if (raw.length > 2048) throw Error("Pending transfer record needs operator review.");
    let value;
    try {
      value = JSON.parse(raw);
      const body = value.body;
      if (
        Object.keys(value).sort().join() !== "body,key,version" ||
        value.version !== 1 || !UUID.test(value.key) ||
        Object.keys(body).sort().join() !== "amount_minor,currency,destination_account_id,memo,source_account_id" ||
        !UUID.test(body.source_account_id) || !UUID.test(body.destination_account_id) ||
        !["USD", "EUR", "GBP", "INR"].includes(body.currency) ||
        !/^[1-9][0-9]{0,18}$/.test(body.amount_minor) ||
        BigInt(body.amount_minor) > 9223372036854775807n ||
        !(body.memo === null || (typeof body.memo === "string" && body.memo.length <= 255))
      ) throw Error();
    } catch {
      throw Error("Pending transfer record needs operator review.");
    }
    return value;
  }
  return {
    read,
    save(draft) {
      const current = read();
      if (current && JSON.stringify(current) !== JSON.stringify(draft))
        throw Error("Resolve the existing pending transfer first.");
      const encoded = JSON.stringify(draft);
      if (encoded.length > 2048) throw Error("Pending transfer record is too large.");
      storage.setItem(slot, encoded);
      if (storage.getItem(slot) !== encoded) throw Error("Pending transfer could not be saved.");
    },
    clear(draft) {
      if (JSON.stringify(read()) !== JSON.stringify(draft))
        throw Error("Pending transfer record changed; resolve it before continuing.");
      storage.removeItem(slot);
      if (storage.getItem(slot) !== null) throw Error("Pending transfer could not be cleared.");
    },
  };
}

// Cross-tab exclusion prevents two same-profile tabs creating different pending keys.
export async function submitPending({ locks, storage, userId, draft, api }) {
  if (!locks?.request) throw Error("Safe transfer recovery is unavailable in this browser.");
  return locks.request(PREFIX + userId, { ifAvailable: true }, async (lock) => {
    if (!lock) throw Error("A transfer is already being submitted in this browser.");
    const store = pendingStore(storage, userId);
    const previouslyPending = store.read() !== null;
    store.save(draft); // Must succeed before the financial request leaves the browser.
    const body = { ...draft.body, amount_minor: BigInt(draft.body.amount_minor) };
    let result;
    try {
      result = await api("/transactions", body, draft.key);
    } catch (error) {
      // Only known pre-posting/rollback errors can resolve a first attempt.
      const firstAttemptRejected = !previouslyPending && (
        [401, 403, 422].includes(error?.status) ||
        ([400, 404, 409].includes(error?.status) && [
          "account_not_found", "currency_mismatch", "inactive_account",
          "ineligible_account", "same_account", "invalid_idempotency_key"
        ].includes(error?.code))
      );
      if (
        firstAttemptRejected ||
        (error?.status === 409 && error?.code === "insufficient_funds" &&
          typeof error.transactionId === "string" && UUID.test(error.transactionId))
      ) store.clear(draft);
      throw error;
    }
    if (!result || typeof result.transaction_id !== "string" ||
        !UUID.test(result.transaction_id) || !["posted", "blocked", "challenged"].includes(result.status))
      throw Error("Transfer outcome is not confirmed. Retry the same transfer.");
    // The authoritative result is known even if local cleanup fails. A retained
    // record may be replayed later with the same key; it must never imply failure.
    try { store.clear(draft); } catch { /* preserve the confirmed result */ }
    return result;
  });
}
