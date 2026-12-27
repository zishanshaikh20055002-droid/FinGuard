// Browser errors may contain tokens or financial payloads; retain only a fixed signal.
export function recordPageError(errors, _error, sink = console.error) {
  errors.push("page_error");
  sink("Browser page error; details withheld.");
}
