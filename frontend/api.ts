import JSONbig from "json-bigint";
const codec = JSONbig({
  storeAsString: true,
  protoAction: "error",
  constructorAction: "error",
});
export const intel = "/native-intelligence";
export class ApiError extends Error {
  status: number;
  code: string | undefined;
  transactionId: string | undefined;
  constructor(message: string, status: number, code?: string, transactionId?: string) {
    super(message);
    this.status = status;
    this.code = code;
    this.transactionId = transactionId;
  }
}
export function client(session: any, expire: () => void) {
  return async (
    path: string,
    body?: object,
    key?: string,
    method = body ? "POST" : "GET",
  ) => {
    const headers: Record<string, string> = {};
    if (session) headers.Authorization = "Bearer " + session.access_token;
    if (key) headers["Idempotency-Key"] = key;
    if (path === "/auth/logout") headers["X-CSRF-Token"] = session.csrf_token;
    if (body) headers["Content-Type"] = "application/json";
    let r;
    try {
      r = await fetch("/api/v1" + path, {
        headers,
        cache: "no-store",
        method,
        signal: AbortSignal.timeout(15000),
        body: body ? codec.stringify(body) : undefined,
      });
    } catch {
      throw Error(
        "Connection interrupted. Check the latest records before retrying.",
      );
    }
    if (r.status === 401 && session) expire();
    let value;
    try {
      value = codec.parse(await r.text());
    } catch {
      throw Error("Unexpected response. Check service availability.");
    }
    if (!r.ok) {
      const msg: Record<string, string> = {
        insufficient_funds: "Transfer failed. Insufficient funds.",
        account_not_found: "Wallet not found.",
        currency_mismatch: "Both wallets must use the same currency.",
        investigation_exists:
          "An investigation already exists. Open it from the queue.",
        no_outcome_to_withdraw: "No active finding to withdraw.",
      };
      throw new ApiError(
        msg[value?.error?.code] ||
          (
            {
              401: "Sign-in required. Check your credentials.",
              403: "Access denied.",
              422: "Check the fields and try again.",
              409: "Conflict. Refresh and review the record.",
              404: "Record unavailable.",
            } as any
          )[r.status] ||
          "Service unavailable. Refresh to retry.",
        r.status,
        value?.error?.code,
        value?.transaction_id,
      );
    }
    return value;
  };
}
