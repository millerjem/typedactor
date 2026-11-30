import test from 'node:test';
import assert from 'node:assert/strict';
import { ActorSystem, ActorStoppedError, MailboxFullError, AskTimeoutError, AskAbortedError } from '../dist/ActorModel.js';
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
function deferred() { let resolve; const promise = new Promise(r => resolve = r); return { promise, resolve }; }
function system(t, name = 'test') { const value = new ActorSystem(name); t.after(() => value.shutdown({ drain: false })); return value; }
function counter() { let count = 0; return { receive(message) { if (message.type === 'add') count += message.value; if (message.type === 'get') message.replyTo.reply(count); } }; }

test('asynchronous handlers remain FIFO and never overlap', async t => {
  const actors = system(t), values = []; let active = 0, maximum = 0;
  const ref = actors.spawn(() => ({ async receive(value) { active++; maximum = Math.max(maximum, active); await delay(value === 1 ? 8 : 1); values.push(value); active--; } }));
  ref.tell(1); ref.tell(2); ref.tell(3); await ref.whenIdle(); assert.deepEqual(values, [1, 2, 3]); assert.equal(maximum, 1);
});
test('a blocked actor does not block another actor', async t => {
  const gate = deferred(), actors = system(t); t.after(() => gate.resolve());
  const slow = actors.spawn(() => ({ receive: () => gate.promise })); slow.tell('wait');
  const fast = actors.spawn(counter); fast.tell({ type: 'add', value: 7 }); assert.equal(await fast.ask(replyTo => ({ type: 'get', replyTo })), 7); gate.resolve(); await slow.whenIdle();
});
test('factories isolate state between actors', async t => {
  const actors = system(t), a = actors.spawn(counter), b = actors.spawn(counter);
  a.tell({ type: 'add', value: 9 }); assert.equal(await a.ask(replyTo => ({ type: 'get', replyTo })), 9); assert.equal(await b.ask(replyTo => ({ type: 'get', replyTo })), 0);
});
test('first reply wins, including a reply delivered synchronously by the builder', async t => {
  const actors = system(t); let attempts;
  const ref = actors.spawn(() => ({ receive({ replyTo }) { attempts = [replyTo.reply(1), replyTo.reply(2), replyTo.fail(new Error('late'))]; } }));
  assert.equal(await ref.ask(replyTo => ({ replyTo })), 1); await ref.whenIdle(); assert.deepEqual(attempts, [true, false, false]);
  assert.equal(await ref.ask(replyTo => { replyTo.reply(3); return { replyTo }; }), 3);
});
test('timeouts reject requests and late replies are ignored', async t => {
  const actors = system(t); let reply;
  const ref = actors.spawn(() => ({ receive(message) { reply = message.replyTo; } }));
  await assert.rejects(ref.ask(replyTo => ({ replyTo }), { timeoutMs: 12 }), AskTimeoutError); assert.equal(reply.reply('late'), false);
});
test('an aborted queued request is skipped', async t => {
  const actors = system(t), gate = deferred(), entered = deferred(), seen = []; t.after(() => gate.resolve());
  const ref = actors.spawn(() => ({ async receive(message) { if (message.type === 'block') { entered.resolve(); await gate.promise; } else { seen.push(message); message.replyTo.reply('ran'); } } }));
  ref.tell({ type: 'block' }); await entered.promise; const controller = new AbortController();
  const request = ref.ask(replyTo => ({ type: 'work', replyTo }), { signal: controller.signal }); controller.abort(); await assert.rejects(request, AskAbortedError);
  gate.resolve(); await ref.whenIdle(); assert.deepEqual(seen, []);
});
test('pre-aborted asks do not invoke their message builder', async t => {
  const actors = system(t), ref = actors.spawn(counter), controller = new AbortController(); let built = false; controller.abort();
  await assert.rejects(ref.ask(() => { built = true; return { type: 'add', value: 1 }; }, { signal: controller.signal }), AskAbortedError); assert.equal(built, false);
});
test('builder failures and explicit failed replies reject without stopping the actor', async t => {
  const actors = system(t), failure = new Error('request failed');
  const ref = actors.spawn(() => ({ receive({ replyTo }) { replyTo.fail(failure); } }));
  await assert.rejects(ref.ask(() => { throw failure; }), failure); await assert.rejects(ref.ask(replyTo => ({ replyTo })), failure); await ref.whenIdle(); assert.equal(ref.status, 'running');
});
test('bounded mailboxes reject overflow and report dead letters', async t => {
  const actors = system(t), events = []; actors.subscribe(e => events.push(e)); const ref = actors.spawn(counter, { mailboxCapacity: 1 });
  assert.equal(ref.tell({ type: 'add', value: 1 }), true); assert.equal(ref.tell({ type: 'add', value: 2 }), false);
  await assert.rejects(ref.ask(replyTo => ({ type: 'get', replyTo })), MailboxFullError); await ref.whenIdle();
  assert.equal(events.filter(e => e.type === 'dead-letter' && e.reason === 'mailbox-full').length, 2);
});
test('graceful stop drains accepted messages and rejects new sends', async t => {
  const actors = system(t), seen = [], stopped = [];
  const ref = actors.spawn(() => ({ receive: m => { seen.push(m); }, onStop: reason => { stopped.push(reason); } })); ref.tell(1); ref.tell(2); const done = ref.stop();
  assert.equal(ref.tell(3), false); await done; assert.deepEqual(seen, [1, 2]); assert.deepEqual(stopped, ['requested']); assert.equal(ref.status, 'stopped'); await assert.rejects(ref.ask(() => 4), ActorStoppedError);
});
test('immediate stop aborts a cooperative handler and discards queued work', async t => {
  const actors = system(t), entered = deferred(), seen = [];
  const ref = actors.spawn(ctx => ({ async receive(m) { if (m === 'wait') { entered.resolve(); await new Promise(resolve => ctx.signal.addEventListener('abort', resolve, { once: true })); } else seen.push(m); } }));
  ref.tell('wait'); await entered.promise; ref.tell('discard'); await ref.stop({ drain: false }); assert.deepEqual(seen, []); assert.equal(ref.status, 'stopped');
});
test('default supervision stops after failure and rejects waiting asks', async t => {
  const actors = system(t), failure = new Error('boom'), ref = actors.spawn(() => ({ receive() { throw failure; } }));
  const first = ref.ask(replyTo => ({ replyTo })); const second = ref.ask(replyTo => ({ replyTo }));
  const results = await Promise.allSettled([first, second]); assert.equal(results[0].reason, failure); assert.ok(results[1].reason instanceof ActorStoppedError); await ref.stop(); assert.equal(ref.status, 'stopped');
});
test('resume supervision preserves state and never replays a failed message', async t => {
  const actors = system(t); let calls = 0;
  const ref = actors.spawn(() => { let count = 0; return { receive(m) { calls++; if (m.type === 'fail') { count++; throw new Error('expected'); } m.replyTo.reply(count); } }; }, { supervision: { strategy: 'resume' } });
  ref.tell({ type: 'fail' }); assert.equal(await ref.ask(replyTo => ({ type: 'get', replyTo })), 1); assert.equal(calls, 2);
});
test('restart supervision recreates state while keeping the same reference', async t => {
  const actors = system(t), hooks = []; let generations = 0;
  const ref = actors.spawn(() => { generations++; let value = 0; return { receive(m) { if (m.type === 'add') value += m.value; else if (m.type === 'fail') throw new Error('restart'); else m.replyTo.reply(value); }, onStop: reason => { hooks.push(reason); } }; }, { supervision: { strategy: 'restart', maxRestarts: 2 } });
  const id = ref.id; ref.tell({ type: 'add', value: 5 }); ref.tell({ type: 'fail' }); assert.equal(await ref.ask(replyTo => ({ type: 'get', replyTo })), 0);
  assert.equal(ref.id, id); assert.equal(generations, 2); assert.deepEqual(hooks, ['restart']); assert.equal(actors.inspect()[0].restarts, 1);
});
test('restart budgets bound repeated initialization failures', async t => {
  const actors = system(t); let attempts = 0;
  const ref = actors.spawn(() => { attempts++; return { receive() {}, onStart() { throw new Error('cannot start'); } }; }, { supervision: { strategy: 'restart', maxRestarts: 2, backoffMs: 1 } });
  await ref.whenIdle(); assert.equal(attempts, 3); assert.equal(ref.status, 'stopped'); assert.deepEqual(actors.inspect(), []);
});
test('stop interrupts restart backoff', async t => {
  const actors = system(t), restarting = deferred(); actors.subscribe(e => { if (e.type === 'failed') restarting.resolve(); });
  const ref = actors.spawn(() => ({ receive() { throw new Error('fail'); } }), { supervision: { strategy: 'restart', backoffMs: 30_000 } });
  ref.tell('fail'); await restarting.promise; await ref.stop({ drain: false }); assert.equal(ref.status, 'stopped');
});
test('parent stop terminates its children', async t => {
  const actors = system(t); let child; const reasons = [];
  const parent = actors.spawn(ctx => ({ onStart() { child = ctx.spawn(() => ({ receive() {}, onStop(reason) { reasons.push(reason); } })); }, receive() {} }));
  await parent.whenIdle(); await child.whenIdle(); assert.equal(actors.inspect().find(a => a.id === child.id).parentId, parent.id);
  await parent.stop(); assert.equal(child.status, 'stopped'); assert.deepEqual(reasons, ['requested']); assert.deepEqual(actors.inspect(), []);
});
test('become changes subsequent behavior without reentering the current handler', async t => {
  const actors = system(t), seen = [];
  const ref = actors.spawn(ctx => ({ receive(m) { seen.push(`first:${m}`); ctx.become(next => { seen.push(`second:${next}`); }); ctx.self.tell('self'); } }));
  ref.tell('start'); await ref.whenIdle(); assert.deepEqual(seen, ['first:start', 'second:self']);
});
test('managed timers can be cancelled and do not survive actor termination', async t => {
  const actors = system(t), seen = []; let cancel;
  const ref = actors.spawn(ctx => ({ onStart() { cancel = ctx.scheduleOnce(20, 'cancelled'); ctx.scheduleOnce(30, 'after-stop'); }, receive: m => { seen.push(m); } }));
  await ref.whenIdle(); cancel(); await ref.stop(); await delay(40); assert.deepEqual(seen, []);
});
test('managed timers deliver through the mailbox', async t => {
  const actors = system(t), delivered = deferred();
  const ref = actors.spawn(ctx => ({ onStart() { ctx.scheduleOnce(1, 'tick'); }, receive(m) { delivered.resolve(m); } }));
  assert.equal(await delivered.promise, 'tick'); await ref.whenIdle(); assert.equal(actors.inspect()[0].handled, 1);
});
test('whenIdle waits for asynchronous initialization', async t => {
  const actors = system(t), gate = deferred(); t.after(() => gate.resolve()); let idle = false;
  const ref = actors.spawn(() => ({ receive() {}, onStart: () => gate.promise })); const done = ref.whenIdle().then(() => { idle = true; });
  await Promise.resolve(); assert.equal(idle, false); gate.resolve(); await done; assert.equal(idle, true);
});
test('a finite throughput yields to timers instead of starving the event loop', async t => {
  const actors = system(t); let handled = 0;
  const ref = actors.spawn(() => ({ receive() { handled++; } }), { throughput: 4 }); for (let i = 0; i < 40; i++) ref.tell(i);
  const atTimer = await new Promise(resolve => setTimeout(() => resolve(handled), 0)); assert.ok(atTimer < 40); await ref.whenIdle(); assert.equal(handled, 40);
});
test('observer failures are isolated and subscriptions can be removed', async t => {
  const actors = system(t), events = []; actors.subscribe(() => { throw new Error('observer'); }); const unsubscribe = actors.subscribe(e => events.push(e));
  const ref = actors.spawn(counter); ref.tell({ type: 'add', value: 1 }); await ref.whenIdle(); assert.ok(events.some(e => e.type === 'started')); unsubscribe(); const count = events.length; await ref.stop(); assert.equal(events.length, count);
});
test('invalid options, duplicate names, and post-shutdown spawning fail explicitly', async t => {
  const actors = system(t); assert.throws(() => actors.spawn(counter, { mailboxCapacity: 0 }), RangeError); assert.throws(() => actors.spawn(counter, { name: '../bad' }));
  const first = actors.spawn(counter, { name: 'counter' }); assert.throws(() => actors.spawn(counter, { name: 'counter' })); await first.stop(); const second = actors.spawn(counter, { name: 'counter' }); assert.notEqual(second.id, first.id);
  await actors.shutdown(); assert.throws(() => actors.spawn(counter), /shutting down/);
});
test('invalid ask deadlines reject without enqueuing work', async t => {
  const actors = system(t), ref = actors.spawn(counter); await assert.rejects(ref.ask(() => ({ type: 'add', value: 1 }), { timeoutMs: 0 }), RangeError); await ref.whenIdle(); assert.equal(actors.inspect()[0].handled, 0);
});
test('stopping rejects outstanding replies and onStop errors cannot prevent shutdown', async t => {
  const actors = system(t); let reply;
  const ref = actors.spawn(() => ({ receive(m) { reply = m.replyTo; }, onStop() { throw new Error('cleanup'); } }));
  const pending = ref.ask(replyTo => ({ replyTo })); const rejected = assert.rejects(pending, ActorStoppedError); await ref.whenIdle(); await ref.stop(); await rejected; assert.equal(reply.reply('late'), false); assert.equal(ref.status, 'stopped');
});
