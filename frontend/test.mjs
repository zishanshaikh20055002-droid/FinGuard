import test from "node:test";
import assert from "node:assert/strict";
import { minor, money } from "./money.mjs";
import { client } from "./api.ts";
import { pendingStore, submitPending } from "./pending-transfer.mjs";
test("preserve exact balance alongside a decimal observation", async (t) => {
  t.mock.method(globalThis,"fetch",async()=>new Response('{"balance_minor":9223372036854775807,"ratio":12.345678912345678}'))
  const response=await client(null,()=>{})("/example")
  assert.equal(Number(response.ratio),12.345678912345678)
  assert.equal(money(response.balance_minor,"INR"),"INR 92,233,720,368,547,758.07")
})
test("integer minor units and currencies", () => {
  for (const c of ["USD", "INR", "GBP", "EUR"])
    assert.equal(money(minor("1200.1"), c), c + " 1,200.10");
  assert.equal(
    money(minor("92233720368547758.07"), "USD"),
    "USD 92,233,720,368,547,758.07",
  );
});
test("invalid transfer amounts", () => {
  for (const s of ["1e5", "0", "-1", "0.001", "NaN", "92233720368547758.08"])
    assert.throws(() => minor(s));
});

const user = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const draft = () => ({version:1,key:"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",body:{source_account_id:"cccccccc-cccc-4ccc-8ccc-cccccccccccc",destination_account_id:"dddddddd-dddd-4ddd-8ddd-dddddddddddd",currency:"INR",amount_minor:"12345",memo:null}});
function memoryStorage() {
  const values = new Map();
  return {getItem:k=>values.get(k) ?? null,setItem:(k,v)=>values.set(k,v),removeItem:k=>values.delete(k)};
}
function testLocks() {
  let busy = false;
  return {request:async (_name,_options,fn)=>{
    if (busy) return fn(null);
    busy = true;
    try { return await fn({}); } finally { busy = false; }
  }};
}

test("lost acknowledgement preserves identity and same-key replay", async () => {
  const storage=memoryStorage(), locks=testLocks(), original=draft(), seen=[];
  let committed=0;
  const api=async (_path,body,key)=>{
    seen.push([body.amount_minor.toString(),key]);
    if (!committed++) throw Error("response lost after commit");
    return {transaction_id:"ffffffff-ffff-4fff-8fff-ffffffffffff",status:"posted"};
  };
  await assert.rejects(submitPending({locks,storage,userId:user,draft:original,api}));
  assert.deepEqual(pendingStore(storage,user).read(),original);
  const changed=draft(); changed.key="eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee";
  await assert.rejects(submitPending({locks,storage,userId:user,draft:changed,api}), /Resolve/);
  assert.equal((await submitPending({locks,storage,userId:user,draft:original,api})).transaction_id,"ffffffff-ffff-4fff-8fff-ffffffffffff");
  assert.deepEqual(seen,[["12345",original.key],["12345",original.key]]);
  assert.equal(pendingStore(storage,user).read(),null);
});

test("network, server and fingerprint errors keep recovery record; first validation rejection clears", async () => {
  for (const failure of [Error("offline"),Object.assign(Error("server"),{status:503}),Object.assign(Error("conflict"),{status:409,code:"idempotency_conflict"})]) {
    const storage=memoryStorage(), locks=testLocks(), original=draft();
    await assert.rejects(submitPending({locks,storage,userId:user,draft:original,api:async()=>{throw failure}}));
    assert.deepEqual(pendingStore(storage,user).read(),original);
  }
  const storage=memoryStorage(), locks=testLocks(), original=draft();
  await assert.rejects(submitPending({locks,storage,userId:user,draft:original,api:async()=>{throw Object.assign(Error("invalid"),{status:422})}}));
  assert.equal(pendingStore(storage,user).read(),null);
  pendingStore(storage,user).save(original);
  await assert.rejects(submitPending({locks,storage,userId:user,draft:original,api:async()=>{throw Object.assign(Error("invalid"),{status:422})}}));
  assert.deepEqual(pendingStore(storage,user).read(),original);
});

test("concurrent submission is fenced and pending survives reload", async () => {
  const storage=memoryStorage(), locks=testLocks(), original=draft();
  let done, calls=0;
  const api=async()=>{calls++; return new Promise(resolve=>{done=resolve})};
  const first=submitPending({locks,storage,userId:user,draft:original,api});
  await assert.rejects(submitPending({locks,storage,userId:user,draft:original,api}), /already/);
  assert.deepEqual(pendingStore(storage,user).read(),original);
  assert.equal(calls,1);
  done({transaction_id:"ffffffff-ffff-4fff-8fff-ffffffffffff",status:"posted"}); await first;
  assert.equal(pendingStore(storage,user).read(),null);
});

test("invalid storage and missing cross-tab locks fail closed before posting", async () => {
  const storage=memoryStorage(), original=draft(); let calls=0;
  await assert.rejects(submitPending({locks:null,storage,userId:user,draft:original,api:async()=>{calls++}}));
  storage.setItem("finguard.pending-transfer.v1."+user,"invalid");
  await assert.rejects(submitPending({locks:testLocks(),storage,userId:user,draft:original,api:async()=>{calls++}}));
  assert.equal(calls,0);
});

test("stored insufficient-funds result is terminal even after an ambiguous attempt", async () => {
  const storage=memoryStorage(), locks=testLocks(), original=draft();
  pendingStore(storage,user).save(original);
  const rejected=Object.assign(Error("insufficient"),{status:409,code:"insufficient_funds",transactionId:"ffffffff-ffff-4fff-8fff-ffffffffffff"});
  await assert.rejects(submitPending({locks,storage,userId:user,draft:original,api:async()=>{throw rejected}}));
  assert.equal(pendingStore(storage,user).read(),null);
});

test("request not received and malformed success both retain the same identity", async () => {
  const storage=memoryStorage(), locks=testLocks(), original=draft(), seen=[];
  const post=async (_path,body,key)=>{seen.push([body.amount_minor.toString(),key]);
    if (seen.length===1) throw Error("offline before send");
    if (seen.length===2) return {transaction_id:"invalid",status:"posted"};
    return {transaction_id:"ffffffff-ffff-4fff-8fff-ffffffffffff",status:"posted"};
  };
  await assert.rejects(submitPending({locks,storage,userId:user,draft:original,api:post}));
  await assert.rejects(submitPending({locks,storage,userId:user,draft:original,api:post}));
  assert.deepEqual(pendingStore(storage,user).read(),original);
  await submitPending({locks,storage,userId:user,draft:original,api:post});
  assert.deepEqual(seen,Array(3).fill(["12345",original.key]));
});

test("pending payload contains only allowlisted financial intent and no credentials", () => {
  const storage=memoryStorage(), original=draft();
  pendingStore(storage,user).save(original);
  const raw=storage.getItem("finguard.pending-transfer.v1."+user);
  for (const forbidden of ["access_token","refresh_token","password","csrf_token"])
    assert.equal(raw.includes(forbidden),false);
});

test("confirmed submission permits a distinct next intention", async () => {
  const storage=memoryStorage(), locks=testLocks(), original=draft(), next=draft();
  next.key="eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee";
  const seen=[];
  const api=async (_path,_body,key)=>{seen.push(key); return {transaction_id:"ffffffff-ffff-4fff-8fff-ffffffffffff",status:"posted"}};
  await submitPending({locks,storage,userId:user,draft:original,api});
  await submitPending({locks,storage,userId:user,draft:next,api});
  assert.deepEqual(seen,[original.key,next.key]);
  assert.equal(pendingStore(storage,user).read(),null);
});

test("a confirmed server result is retained when browser cleanup fails", async () => {
  const storage=memoryStorage(), locks=testLocks(), original=draft();
  storage.removeItem=()=>{throw Error("storage unavailable")};
  const result=await submitPending({locks,storage,userId:user,draft:original,api:async()=>({transaction_id:"ffffffff-ffff-4fff-8fff-ffffffffffff",status:"posted"})});
  assert.equal(result.status,"posted");
  assert.deepEqual(pendingStore(storage,user).read(),original);
});
