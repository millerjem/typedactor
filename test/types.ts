import { ActorSystem, type ActorRef, type ReplyTo } from '../src/ActorModel.js';
type Counter = { type: 'add'; value: number } | { type: 'get'; replyTo: ReplyTo<number> };
const system = new ActorSystem('typed');
const actor = system.spawn<Counter>(() => ({ receive(message) { if (message.type === 'get') message.replyTo.reply(42); } }));
actor.tell({ type: 'add', value: 2 });
const result: Promise<number> = actor.ask<number>(replyTo => ({ type: 'get', replyTo }));
void result;
// @ts-expect-error Unknown message variant.
actor.tell({ type: 'delete' });
// @ts-expect-error Payload must be numeric.
actor.tell({ type: 'add', value: 'wrong' });
// @ts-expect-error Reply channel must match the response type.
actor.ask<string>(replyTo => ({ type: 'get', replyTo }));
// @ts-expect-error Supervision strategy must be one of the supported choices.
system.spawn<Counter>(() => ({ receive() {} }), { supervision: { strategy: 'retry-forever' } });
// @ts-expect-error tell must not become bivariant and accept wider message types.
const wider: ActorRef<Counter | { type: 'delete' }> = actor;
void wider;
