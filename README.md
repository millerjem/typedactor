# typedactor

A small TypeScript actor runtime built around typed messages, isolated state held in factory closures, and one sequential mailbox per actor. The implementation lives in [`src/ActorModel.ts`](src/ActorModel.ts) and has no runtime dependencies.

## Quick start

```ts
import { ActorSystem, type ReplyTo } from '@millerjem/typedactor';

type CounterMessage =
  | { type: 'add'; value: number }
  | { type: 'get'; replyTo: ReplyTo<number> };

const system = new ActorSystem('example');
const counter = system.spawn<CounterMessage>(() => {
  let count = 0;
  return {
    receive(message) {
      if (message.type === 'add') count += message.value;
      if (message.type === 'get') message.replyTo.reply(count);
    },
  };
}, { name: 'counter', mailboxCapacity: 100 });

counter.tell({ type: 'add', value: 20 });
counter.tell({ type: 'add', value: 22 });
const value = await counter.ask<number>(replyTo => ({ type: 'get', replyTo }));
console.log(value); // 42
await system.shutdown();
```

For a GitHub dependency, use `npm install github:millerjem/typedactor` with access to this repository. The `prepare` script builds the package. You can also copy `src/ActorModel.ts` into a TypeScript project directly. The build targets ES2022 and ESM; Node.js 22 or later is supported.

## Actor semantics

Each `spawn` calls an actor factory to create fresh state. All messages for that actor enter a FIFO mailbox. The runtime awaits each handler before starting its next message, including asynchronous handlers. Different actors can make concurrent progress while awaiting I/O. A configurable throughput budget yields to the event loop so busy mailboxes do not starve timers.

This is an in-process actor system. It does not provide worker-thread CPU parallelism, process isolation, remote transports, persistence, or durable delivery. Messages are passed by reference; do not mutate a payload after sending it. Keep mutable state inside the factory instead of sharing closure state between factories.

Accepted messages are attempted at most once. A failed message is never automatically retried, including after restart. Accepted messages may be discarded by cancellation, immediate stop, or terminal actor failure. `tell` reports enqueue acceptance, not processing success or delivery durability.

## Request/reply

Use `ask<R>` with an explicit response type and a `ReplyTo<R>` channel in your message protocol. The first `reply` or `fail` settles the request; later attempts return `false`. Unanswered requests time out after 5 seconds by default.

```ts
const controller = new AbortController();
const result = counter.ask<number>(
  replyTo => ({ type: 'get', replyTo }),
  { timeoutMs: 1_000, signal: controller.signal },
);
controller.abort();
await result.catch(error => console.log(error.name)); // AskAbortedError
```

A cancelled or timed-out request that is still queued is skipped. Cancellation cannot undo an already running handler or its side effects. Stopping an actor rejects unanswered requests instead of leaving them pending. Exceptions from the request builder and handler reject that request.

## Supervision

```ts
const worker = system.spawn<CounterMessage>(() => {
  let count = 0;
  return {
    receive(message) {
      if (message.type === 'add') count += message.value;
      if (message.type === 'get') message.replyTo.reply(count);
    },
  };
}, {
  name: 'worker',
  supervision: {
    strategy: 'restart',
    maxRestarts: 3,
    withinMs: 60_000,
    backoffMs: 100,
  },
});
```

| Strategy | After a handler fails |
| --- | --- |
| `stop` (default) | Stop the actor and reject pending requests. |
| `resume` | Keep state and handle the next message. Changes made before the failure remain. |
| `restart` | Stop children, call cleanup, run a fresh factory, and continue queued messages with the same `ActorRef`. |

Restart limits use a rolling time window. Exceeding the budget stops the actor. Initialization failures can restart when configured; `resume` cannot recover an actor that never initialized. Parent-child lifecycle is supported, while each child's supervision strategy is configured on that child.

## Lifecycle and child actors

```ts
const parent = system.spawn<string>(context => ({
  onStart() {
    context.spawn<string>(() => ({ receive: message => console.log(message) }), {
      name: 'child',
    });
  },
  receive(message) {
    if (message === 'stop') context.stop();
  },
  onStop(reason) {
    console.log('Stopped:', reason);
  },
}));
```

`onStart` completes before the first message. `onStop` runs on stop and restart. Children stop when their parent stops or restarts. Cleanup errors are reported as events without preventing termination.

`ref.stop()` rejects new messages and drains accepted messages by default. `ref.stop({ drain: false })` discards queued work after the current handler settles. `context.signal` is aborted when stopping or restarting; long-running handlers must cooperate with that signal. JavaScript cannot forcibly interrupt a handler that ignores cancellation.

Use `context.stop()` inside an actor. Do not await that actor's own `ref.stop()` or `ref.whenIdle()` from its handler: the handler would be waiting for itself. Likewise, do not await a system-wide shutdown from inside one of its own actors.

## Behavior changes and scheduling

`context.become(nextReceive)` replaces the receive function for subsequent messages. The current message completes first.

`context.scheduleOnce(delayMs, message)` delivers a future message through the same mailbox and returns a cancellation function. Managed timers are cancelled when the actor stops or restarts. Ordinary timers or background work you create yourself remain your responsibility.

## Backpressure and observability

Set `mailboxCapacity` to bound waiting messages; the currently running handler is excluded. `tell` returns `false` when full. `ask` rejects with `MailboxFullError`. The default capacity is unlimited, so choose a capacity for workloads that need bounded memory.

```ts
const unsubscribe = system.subscribe(event => console.log(event.type, event.actorId));
console.table(system.inspect());
unsubscribe();
```

Events cover spawning, initialization, failure, restart, termination, and dead letters. Observer exceptions are isolated from actors. Dead-letter events contain the original payload, so treat subscribers as trusted code. Snapshots list active actors with mailbox depth, hierarchy, handled-message counts, failures, and restarts.

`ref.whenIdle()` waits for initialization and mailbox processing to finish. It does not wait for future scheduled messages, external callbacks, or unanswered replies from handlers that have already returned. `system.shutdown()` stops all actors, rejects new spawning, and resolves after cleanup.

## Development

```sh
npm ci
npm test
npm run example
npm pack --dry-run
```

Tests cover FIFO and asynchronous sequencing, actor independence, request settlement, aborts and timeouts, mailbox overflow, shutdown, supervision, child lifecycles, timers, event-loop fairness, and TypeScript protocol errors. The repository has not selected a distribution license.
