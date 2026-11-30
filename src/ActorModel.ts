/** Dependency-free, in-process actors. Each actor handles one message at a time. */
export type Awaitable<T> = T | PromiseLike<T>;
export type ActorStatus = 'starting' | 'running' | 'restarting' | 'stopping' | 'stopped';
export type StopReason = 'requested' | 'failure' | 'restart' | 'shutdown';
export type SupervisionStrategy = 'stop' | 'resume' | 'restart';
export interface ReplyTo<R> {
  /** First reply wins; returns false after an earlier reply, cancellation, or timeout. */
  readonly reply: (value: R) => boolean;
  readonly fail: (error: unknown) => boolean;
}
export interface AskOptions { timeoutMs?: number; signal?: AbortSignal }
export interface StopOptions { /** Drain queued messages. Default: true. */ drain?: boolean }
export interface ActorRef<M> {
  readonly id: string;
  readonly status: ActorStatus;
  /** False means stopped/stopping, or a full mailbox. */
  readonly tell: (message: M) => boolean;
  readonly ask: <R>(build: (replyTo: ReplyTo<R>) => M, options?: AskOptions) => Promise<R>;
  readonly stop: (options?: StopOptions) => Promise<void>;
  /** Wait for initialization and queued handlers; not a global synchronization barrier. */
  readonly whenIdle: () => Promise<void>;
}
export type Receive<M> = (message: M, context: ActorContext<M>) => Awaitable<void>;
export interface ActorBehavior<M> {
  receive: Receive<M>;
  onStart?: (context: ActorContext<M>) => Awaitable<void>;
  onStop?: (reason: StopReason, context: ActorContext<M>) => Awaitable<void>;
}
export type ActorFactory<M> = (context: ActorContext<M>) => ActorBehavior<M>;
export interface ActorContext<M> {
  readonly self: ActorRef<M>;
  readonly system: ActorSystem;
  /** Aborted on stop/restart. Handlers must cooperate; they cannot be forcibly interrupted. */
  readonly signal: AbortSignal;
  readonly spawn: <N>(factory: ActorFactory<N>, options?: SpawnOptions) => ActorRef<N>;
  readonly become: (receive: Receive<M>) => void;
  /** Request stop without waiting for this actor's own completion. */
  readonly stop: () => void;
  readonly scheduleOnce: (delayMs: number, message: M) => () => void;
}
export interface SupervisionOptions {
  strategy?: SupervisionStrategy;
  /** Maximum restarts in the rolling window; default 3 in 60 seconds. */
  maxRestarts?: number;
  withinMs?: number;
  backoffMs?: number;
}
export interface SpawnOptions {
  /** Unique among currently active actors in the system. */
  name?: string;
  /** Waiting messages, excluding the current handler. Default: unlimited. */
  mailboxCapacity?: number;
  /** Yield to the event loop after this many messages. Default: 64. */
  throughput?: number;
  supervision?: SupervisionOptions;
}
export interface ActorSnapshot {
  id: string; name: string; status: ActorStatus; parentId: string | null;
  mailboxSize: number; children: number; handled: number; failures: number; restarts: number;
}
export type ActorEvent =
  | { type: 'spawned' | 'started' | 'restarted' | 'stopped'; actorId: string; timestamp: number }
  | { type: 'failed'; actorId: string; timestamp: number; error: unknown }
  | { type: 'dead-letter'; actorId: string; timestamp: number; message: unknown; reason: 'mailbox-full' | 'stopped' | 'discarded' };
export class ActorStoppedError extends Error { constructor(id: string) { super(`Actor is stopping or stopped: ${id}`); this.name = 'ActorStoppedError'; } }
export class MailboxFullError extends Error { constructor(id: string) { super(`Actor mailbox is full: ${id}`); this.name = 'MailboxFullError'; } }
export class AskTimeoutError extends Error { constructor(id: string, ms: number) { super(`Actor ${id} did not reply within ${ms}ms`); this.name = 'AskTimeoutError'; } }
export class AskAbortedError extends Error { constructor() { super('Actor request was aborted'); this.name = 'AskAbortedError'; } }
interface ManagedActor {
  readonly id: string; readonly name: string; readonly children: Set<ManagedActor>;
  stop(options?: StopOptions, reason?: StopReason): Promise<void>;
  snapshot(): ActorSnapshot;
}
interface Envelope<M> { message: M; cancelled: () => boolean; reject?: (error: unknown) => void }
interface Configuration {
  name: string; mailboxCapacity: number; throughput: number;
  strategy: SupervisionStrategy; maxRestarts: number; withinMs: number; backoffMs: number;
}
function integer(value: number, name: string, zero = false): number {
  if (!Number.isSafeInteger(value) || value < (zero ? 0 : 1) || value > 2_147_483_647) throw new RangeError(`${name} must be ${zero ? 'a nonnegative' : 'a positive'} integer no greater than 2147483647`);
  return value;
}
function configure(options: SpawnOptions, sequence: number): Configuration {
  const name = options.name ?? `actor-${sequence}`;
  if (!/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$/.test(name)) throw new Error('Actor names must be 1–64 letters, numbers, dots, underscores, or hyphens.');
  const supervision = options.supervision ?? {}, strategy = supervision.strategy ?? 'stop';
  if (!['stop', 'resume', 'restart'].includes(strategy)) throw new Error('Unknown supervision strategy.');
  const capacity = options.mailboxCapacity ?? Infinity;
  if (capacity !== Infinity) integer(capacity, 'mailboxCapacity');
  return { name, mailboxCapacity: capacity, throughput: integer(options.throughput ?? 64, 'throughput'), strategy,
    maxRestarts: integer(supervision.maxRestarts ?? 3, 'maxRestarts', true), withinMs: integer(supervision.withinMs ?? 60_000, 'withinMs'), backoffMs: integer(supervision.backoffMs ?? 0, 'backoffMs', true) };
}
function wait(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || ms === 0) return Promise.resolve();
  return new Promise(resolve => {
    const finish = () => { clearTimeout(timer); signal.removeEventListener('abort', finish); resolve(); };
    const timer = setTimeout(finish, ms); signal.addEventListener('abort', finish, { once: true });
  });
}
export class ActorSystem {
  readonly name: string;
  #sequence = 0;
  #actors = new Map<string, ManagedActor>();
  #names = new Set<string>();
  #listeners = new Set<(event: ActorEvent) => void>();
  #shuttingDown = false;
  #shutdown: Promise<void> | undefined;
  constructor(name = 'actors') {
    if (!/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$/.test(name)) throw new Error('Invalid actor system name.');
    this.name = name;
  }
  spawn<M>(factory: ActorFactory<M>, options: SpawnOptions = {}): ActorRef<M> { return this.#spawnChild(factory, options); }
  #spawnChild<M>(factory: ActorFactory<M>, options: SpawnOptions, parent?: ManagedActor): ActorRef<M> {
    if (this.#shuttingDown) throw new Error('Actor system is shutting down.');
    if (typeof factory !== 'function') throw new TypeError('Provide an actor factory function.');
    const config = configure(options, ++this.#sequence);
    if (this.#names.has(config.name)) throw new Error(`Actor name already in use: ${config.name}`);
    const id = `${this.name}/${config.name}#${this.#sequence}`;
    const actor: ActorCell<M> = new ActorCell<M>(this, id, config, factory, parent, { spawn: <N>(childFactory: ActorFactory<N>, childOptions: SpawnOptions) => this.#spawnChild(childFactory, childOptions, actor), emit: event => this.#emit(event), remove: () => { this.#actors.delete(id); this.#names.delete(config.name); } });
    this.#actors.set(id, actor); this.#names.add(config.name); parent?.children.add(actor);
    this.#emit({ type: 'spawned', actorId: id, timestamp: Date.now() }); actor.start(); return actor.ref;
  }
  inspect(): ReadonlyArray<ActorSnapshot> { return [...this.#actors.values()].map(actor => actor.snapshot()); }
  subscribe(listener: (event: ActorEvent) => void): () => void { this.#listeners.add(listener); return () => { this.#listeners.delete(listener); }; }
  /** @internal Observer errors cannot change delivery or actor lifecycle. */
  #emit(event: ActorEvent): void { for (const listener of this.#listeners) { try { listener(event); } catch { /* Isolate observers. */ } } }
  shutdown(options: StopOptions = {}): Promise<void> {
    this.#shuttingDown = true;
    this.#shutdown ??= Promise.all([...this.#actors.values()].map(actor => actor.stop(options, 'shutdown'))).then(() => undefined);
    return this.#shutdown;
  }
}
interface CellServices { spawn: <N>(factory: ActorFactory<N>, options: SpawnOptions) => ActorRef<N>; emit: (event: ActorEvent) => void; remove: () => void }
class ActorCell<M> implements ManagedActor {
  readonly children = new Set<ManagedActor>();
  readonly ref: ActorRef<M>;
  readonly name: string;
  #status: ActorStatus = 'starting';
  #queue: Envelope<M>[] = [];
  #head = 0;
  #working = false;
  #started = false;
  #closing = false;
  #drain = true;
  #reason: StopReason = 'requested';
  #actor: ActorBehavior<M> | undefined;
  #receive: Receive<M> | undefined;
  #context: ActorContext<M> | undefined;
  #lifetime = new AbortController();
  #incarnation = new AbortController();
  #timers = new Set<ReturnType<typeof setTimeout>>();
  #pending = new Set<(error: unknown) => void>();
  #idle = new Set<() => void>();
  #stopped: Promise<void>;
  #resolveStopped!: () => void;
  #finalizing = false;
  #handled = 0;
  #failures = 0;
  #restarts = 0;
  #restartTimes: number[] = [];
  constructor(readonly system: ActorSystem, readonly id: string, readonly config: Configuration, readonly factory: ActorFactory<M>, readonly parent: ManagedActor | undefined, readonly services: CellServices) {
    this.name = config.name; this.#stopped = new Promise(resolve => { this.#resolveStopped = resolve; });
    const cell = this;
    this.ref = Object.freeze({ id, get status() { return cell.#status; }, tell: (message: M) => this.tell(message),
      ask: <R>(build: (replyTo: ReplyTo<R>) => M, options?: AskOptions) => this.ask(build, options),
      stop: (options?: StopOptions) => this.stop(options), whenIdle: () => this.whenIdle() });
  }
  get size(): number { return this.#queue.length - this.#head; }
  snapshot(): ActorSnapshot { return { id: this.id, name: this.name, status: this.#status, parentId: this.parent?.id ?? null, mailboxSize: this.size, children: this.children.size, handled: this.#handled, failures: this.#failures, restarts: this.#restarts }; }
  start(): void { this.kick(); }
  private emit(type: 'started' | 'restarted' | 'stopped'): void { this.services.emit({ type, actorId: this.id, timestamp: Date.now() }); }
  private dead(message: M, reason: 'mailbox-full' | 'stopped' | 'discarded'): void { this.services.emit({ type: 'dead-letter', actorId: this.id, timestamp: Date.now(), message, reason }); }
  private enqueue(envelope: Envelope<M>): boolean {
    if (this.#closing || this.#status === 'stopped') { this.dead(envelope.message, 'stopped'); envelope.reject?.(new ActorStoppedError(this.id)); return false; }
    if (this.size >= this.config.mailboxCapacity) { this.dead(envelope.message, 'mailbox-full'); envelope.reject?.(new MailboxFullError(this.id)); return false; }
    this.#queue.push(envelope); this.kick(); return true;
  }
  private tell(message: M): boolean { return this.enqueue({ message, cancelled: () => false }); }
  private ask<R>(build: (replyTo: ReplyTo<R>) => M, options: AskOptions = {}): Promise<R> {
    return new Promise((resolve, reject) => {
      if (this.#closing || this.#status === 'stopped') { reject(new ActorStoppedError(this.id)); return; }
      const timeoutMs = integer(options.timeoutMs ?? 5_000, 'timeoutMs');
      if (options.signal?.aborted) { reject(new AskAbortedError()); return; }
      let settled = false, timer: ReturnType<typeof setTimeout> | undefined;
      const finish = (success: boolean, value: unknown): boolean => {
        if (settled) return false; settled = true; if (timer !== undefined) clearTimeout(timer);
        options.signal?.removeEventListener('abort', abort); this.#pending.delete(fail);
        if (success) resolve(value as R); else reject(value); return true;
      };
      const fail = (error: unknown) => { finish(false, error); };
      const abort = () => { finish(false, new AskAbortedError()); };
      const replyTo: ReplyTo<R> = Object.freeze({ reply: (value: R) => finish(true, value), fail: (error: unknown) => finish(false, error) });
      this.#pending.add(fail); options.signal?.addEventListener('abort', abort, { once: true });
      timer = setTimeout(() => finish(false, new AskTimeoutError(this.id, timeoutMs)), timeoutMs);
      try { const message = build(replyTo); if (!settled) this.enqueue({ message, cancelled: () => settled, reject: fail }); }
      catch (error) { finish(false, error); }
    });
  }
  private makeContext(): ActorContext<M> {
    const incarnation = this.#incarnation;
    const active = () => { if (this.#closing || incarnation.signal.aborted || incarnation !== this.#incarnation) throw new ActorStoppedError(this.id); };
    return Object.freeze({ self: this.ref, system: this.system, signal: incarnation.signal,
      spawn: <N>(factory: ActorFactory<N>, options: SpawnOptions = {}) => { active(); return this.services.spawn(factory, options); },
      become: (receive: Receive<M>) => { active(); if (typeof receive !== 'function') throw new TypeError('A receive function is required.'); this.#receive = receive; },
      stop: () => { void this.stop(); },
      scheduleOnce: (delayMs: number, message: M) => {
        active(); integer(delayMs, 'delayMs', true);
        const timer = setTimeout(() => { this.#timers.delete(timer); if (!incarnation.signal.aborted) this.tell(message); }, delayMs);
        this.#timers.add(timer); return () => { clearTimeout(timer); this.#timers.delete(timer); };
      } });
  }
  private kick(): void { if (this.#working || this.#status === 'stopped') return; this.#working = true; queueMicrotask(() => { void this.process(); }); }
  private clearTimers(): void { for (const timer of this.#timers) clearTimeout(timer); this.#timers.clear(); }
  private async cleanup(reason: StopReason): Promise<void> {
    this.#incarnation.abort(); this.clearTimers();
    await Promise.all([...this.children].map(child => child.stop({ drain: false }, reason)));
    try { if (this.#actor && this.#context) await this.#actor.onStop?.(reason, this.#context); }
    catch (error) { this.failureEvent(error); }
    this.#actor = undefined; this.#receive = undefined; this.#context = undefined;
  }
  private failureEvent(error: unknown): void { this.#failures++; this.services.emit({ type: 'failed', actorId: this.id, timestamp: Date.now(), error }); }
  private async supervise(error: unknown, startup: boolean): Promise<boolean> {
    this.failureEvent(error); if (this.#closing) return false;
    if (this.config.strategy === 'resume' && !startup) return true;
    const now = Date.now(); this.#restartTimes = this.#restartTimes.filter(time => now - time < this.config.withinMs);
    if (this.config.strategy !== 'restart' || this.#restartTimes.length >= this.config.maxRestarts) { void this.stop({ drain: false }, 'failure'); return false; }
    this.#restartTimes.push(now); this.#restarts++; this.#status = 'restarting';
    await this.cleanup('restart'); await wait(this.config.backoffMs, this.#lifetime.signal);
    if (this.#closing) return false;
    this.#incarnation = new AbortController(); this.#started = false; this.emit('restarted'); return true;
  }
  private next(): Envelope<M> | undefined {
    const envelope = this.#queue[this.#head++];
    if (this.#head > 1024 && this.#head * 2 > this.#queue.length) { this.#queue = this.#queue.slice(this.#head); this.#head = 0; }
    return envelope;
  }
  private async process(): Promise<void> {
    let processed = 0;
    try {
      while (this.#status !== 'stopped') {
        if (this.#closing && (!this.#drain || !this.size)) break;
        if (!this.#started) {
          try {
            this.#context = this.makeContext(); this.#actor = this.factory(this.#context);
            if (!this.#actor || typeof this.#actor.receive !== 'function') throw new TypeError('Actor factories must return an object with receive().');
            this.#receive = this.#actor.receive.bind(this.#actor); await this.#actor.onStart?.(this.#context);
            this.#started = true; if (!this.#closing) this.#status = 'running'; this.emit('started');
          } catch (error) { if (await this.supervise(error, true)) continue; break; }
        }
        if (this.#closing && !this.#drain) break;
        if (!this.size) break;
        const envelope = this.next(); if (!envelope || envelope.cancelled()) continue;
        try { await this.#receive!(envelope.message, this.#context!); this.#handled++; }
        catch (error) { envelope.reject?.(error); if (!await this.supervise(error, false)) break; }
        if (++processed >= this.config.throughput && this.size) { processed = 0; await wait(1, this.#lifetime.signal); }
      }
    } catch (error) { this.failureEvent(error); void this.stop({ drain: false }, 'failure'); }
    finally { this.#working = false; if (this.#closing) await this.finalize(); else if (this.size) this.kick(); else this.resolveIdle(); }
  }
  private resolveIdle(): void { for (const resolve of this.#idle) resolve(); this.#idle.clear(); }
  private whenIdle(): Promise<void> {
    if (this.#status === 'stopped' || (this.#started && !this.#working && !this.size)) return Promise.resolve();
    return new Promise(resolve => { this.#idle.add(resolve); });
  }
  stop(options: StopOptions = {}, reason: StopReason = 'requested'): Promise<void> {
    if (this.#closing || this.#status === 'stopped') return this.#stopped;
    this.#closing = true; this.#drain = options.drain ?? true; this.#reason = reason; this.#status = 'stopping';
    this.#lifetime.abort(); this.#incarnation.abort(); this.clearTimers(); this.kick(); return this.#stopped;
  }
  private async finalize(): Promise<void> {
    if (this.#finalizing) return; this.#finalizing = true;
    while (this.size) { const envelope = this.next(); if (envelope) { const cancelled = envelope.cancelled(); envelope.reject?.(new ActorStoppedError(this.id)); if (!cancelled) this.dead(envelope.message, 'discarded'); } }
    await this.cleanup(this.#reason);
    for (const reject of [...this.#pending]) reject(new ActorStoppedError(this.id));
    this.#status = 'stopped'; this.parent?.children.delete(this); this.services.remove(); this.emit('stopped'); this.resolveIdle(); this.#resolveStopped();
  }
}
