export function minor(s) {
  if (!/^\d{1,17}(\.\d{1,2})?$/.test(s))
    throw Error("Use a positive amount with up to two decimals.");
  const [whole, cents = ""] = s.split(".");
  const x = BigInt(whole) * 100n + BigInt(cents.padEnd(2, "0"));
  if (x <= 0n || x > 9223372036854775807n)
    throw Error("Amount outside supported range.");
  return x;
}
export function money(x, c) {
  const v = BigInt(x),
    a = v < 0n ? -v : v;
  return (
    c +
    " " +
    (v < 0n ? "-" : "") +
    (a / 100n).toLocaleString("en-US") +
    "." +
    String(a % 100n).padStart(2, "0")
  );
}
