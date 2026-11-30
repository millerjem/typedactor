import { ActorSystem } from '../dist/ActorModel.js';
const system = new ActorSystem('example');
const counter = system.spawn(() => {
  let count = 0;
  return { receive(message) {
    if (message.type === 'add') count += message.value;
    if (message.type === 'get') message.replyTo.reply(count);
  } };
}, { name: 'counter' });
counter.tell({ type: 'add', value: 20 });
counter.tell({ type: 'add', value: 22 });
console.log('Counter:', await counter.ask(replyTo => ({ type: 'get', replyTo })));
await system.shutdown();
