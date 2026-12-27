import test from "node:test";
import assert from "node:assert/strict";
import { recordPageError } from "./browser-error.mjs";

test("browser errors never expose untrusted name, message, or stack", () => {
  const evidence = [], log = [];
  const error = {name: "SECRET_TOKEN", message: "financial payload", stack: "private research"};
  recordPageError(evidence, error, (text) => log.push(text));
  assert.deepEqual(evidence, ["page_error"]);
  assert.deepEqual(log, ["Browser page error; details withheld."]);
  assert.doesNotMatch(JSON.stringify({evidence, log}), /SECRET_TOKEN|financial payload|private research/);
});
