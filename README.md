# @lickle/wire

Small building blocks for talking between pages, workers, sockets and processes. Zero dependencies.

[![Build Status](https://img.shields.io/github/actions/workflow/status/Pingid/lickle-wire/test.yml?branch=main&style=flat&colorA=000000&colorB=000000)](https://github.com/Pingid/lickle-wire/actions?query=workflow:Test)
[![Build Size](https://img.shields.io/bundlephobia/minzip/@lickle/wire?label=bundle%20size&style=flat&colorA=000000&colorB=000000)](https://bundlephobia.com/result?p=@lickle/wire)
[![Version](https://img.shields.io/npm/v/@lickle/wire?style=flat&colorA=000000&colorB=000000)](https://www.npmjs.com/package/@lickle/wire)
[![Downloads](https://img.shields.io/npm/dt/@lickle/wire.svg?style=flat&colorA=000000&colorB=000000)](https://www.npmjs.com/package/@lickle/wire)

```bash
npm install @lickle/wire
```

## Quick start

```ts
// page.ts
import { Adapters, Topics } from '@lickle/wire'

type Channels = { tick: number; chat: string }

const wire = new Topics.Wire<Channels>({ name: 'app', retain: ['tick'] })
wire.add(Adapters.fromPostMessage(new Worker('./worker.js')))

wire.topic('tick').send(1)
wire.topic('chat').listen((text, meta) => console.log(meta.from, text))
```

```ts
// worker.ts
const wire = new Topics.Wire<Channels>({ name: 'app' })
wire.add(Adapters.fromPostMessage(self as unknown as Adapters.PostTarget))

wire.topic('tick').listen((n, meta) => console.log(n, meta.retained)) // 1 true: replayed
wire.topic('chat').send('hi')
```

## Pieces

| Piece                     | Is                                                           |
| ------------------------- | ------------------------------------------------------------ |
| [`Node`](#node)           | one end of a duplex channel                                  |
| [`Hub`](#hub)             | a set of nodes (peers) and a chain of plugin hooks           |
| [`Interest`](#interest)   | plugin: who wants what                                       |
| [`Directory`](#directory) | plugin: which peer a sender is behind                        |
| [`Topics`](#topics)       | protocol: named channels. A `Hub` + `Interest` + `Directory` |
| [`Records`](#records)     | protocol: `(collection, id)` keys with wildcards             |
| [`Adapters`](#adapters)   | nodes for postMessage, sockets, reconnecting, heartbeats     |

Everything is exported from `@lickle/wire`.

## Node

```ts
interface Node<T> {
  send(msg: T): boolean // never throws; false if dropped
  listen(fn: (msg: T) => void): Unsub
  closed(fn: () => void): Unsub // terminal; fires at once if already closed
  close(): void
}
```

```ts
import { pair, mapNode, tagged } from '@lickle/wire'

const [a, b] = pair<string>() // two cross-wired nodes, delivered on a microtask
b.listen(console.log)
a.send('hi')

const json = mapNode<string, object>(a, JSON.stringify, JSON.parse) // decode → null drops
const chat = tagged<{ text: string }>(a, 'chat') // shares a transport; foreign tags are dropped
```

## Hub

Peers plus plugins. Admission is a plugin closing the peer.

```ts
import { Hub, plugin, participant } from '@lickle/wire'

type Frame = { t: 'say'; text: string }

const gate = plugin<Frame>(() => ({
  open: (peer) => void (peer.meta['local'] === true || peer.meta['token'] === 'ok' || peer.close()),
}))

const log = plugin<Frame>(() => ({
  data: (peer, msg, next) => (console.log(msg), next(msg)), // skip next to consume
}))

const hub = new Hub<Frame>([gate, log], { onError: console.error })

const off = hub.add(node, { token: 'ok' }) // off() removes and closes it
const here = participant(hub) // your own end: a node into the hub, meta { local: true }
hub.peers
hub.close()
```

| Hook                    | Runs when                                 |
| ----------------------- | ----------------------------------------- |
| `open(peer)`            | a peer is admitted                        |
| `close(peer)`           | a peer is dropped                         |
| `data(peer, msg, next)` | a message arrives, in plugin order        |
| `send(peer, msg, next)` | a message leaves, in reverse plugin order |

## Interest

Tracks who wants which key, and tells each peer what the others want.

```ts
import { Interest, Hub, plugin } from '@lickle/wire'

type Frame = { t: 'want'; c: string; on: boolean } | { t: 'pub'; c: string; d: unknown }

const wants = new Interest<Frame, string>({
  read: (msg) => (msg.t === 'want' ? { key: msg.c, on: msg.on } : null),
  write: ({ key, on }) => ({ t: 'want', c: key, on }),
})

const routes = plugin<Frame>(() => ({
  data: (peer, msg, next) => {
    if (msg.t !== 'pub') return next(msg)
    for (const to of wants.match(msg.c, peer)) to.send(msg)
  },
}))

new Hub<Frame>([wants, routes])
```

| Member               | Does                                        |
| -------------------- | ------------------------------------------- |
| `match(key, from?)`  | peers wanting `key`                         |
| `wanted(except?)`    | every key someone wants                     |
| `of(peer)`           | every key one peer wants                    |
| `set(peer, key, on)` | declare on a peer's behalf                  |
| `announce(peer)`     | resend the table to a peer                  |
| `onWant(fn)`         | a peer newly wants a key: replay state here |
| `onChange(fn)`       | the table moved                             |
| `options.expand`     | keys a published key reaches: wildcards     |
| `options.hash`       | key identity for non-string keys            |

## Directory

Stamps messages with a sender id and remembers which peer each sender is behind.

```ts
import { Directory } from '@lickle/wire'

type Frame = { t: 'pub'; d: unknown; from?: string; to?: string }

const who = new Directory<Frame>({
  from: (msg) => msg.from ?? null, // null → unstamped, gets stamped
  stamp: (msg, id) => ({ ...msg, from: id }),
})

who.peer(id)?.send(msg) // the peer a sender id was last heard through
who.id(peer) // this hub's id for a peer
who.onChange(() => {}) // the route table moved
```

List it before any plugin that reads the stamp.

## Topics

Named channels, typed. `Wire` is a `Hub`, `Interest` and `Directory` in about 20 lines.

```ts
import { Topics } from '@lickle/wire'

const wire = new Topics.Wire<{ tick: number; chat: string }>({
  name: 'app', // frames are tagged, so protocols can share a transport
  retain: ['tick'], // replay the last value to new listeners
})

wire.add(node, { name: 'worker' }) // any Node; off() removes it
wire.peers

const chat = wire.topic('chat')
const off = chat.listen((text, meta) => {
  // meta: { channel, from, retained }
  if (meta.from) chat.send('got it', meta.from) // reply to one sender
})
chat.send('everyone') // reaches every other end listening, never this one

wire.close()
```

The first listener on a channel declares interest; the last one drops it. Different `name`s can share one node: `wire.add(node)` and `store.add(node)` never see each other's frames.

## Records

Same machinery keyed by `(collection, id)`. `'*'` watches a whole collection.

```ts
import { Records } from '@lickle/wire'

const store = new Records.Store({ name: 'store' })
store.add(node)

store.watch('users', '42', (patch) => apply(patch))
store.watch('users', '*', (patch, at) => console.log(at.collection, at.id, patch))
store.patch('users', '42', { name: 'ada' })
store.watched() // keys anyone on this hub watches
```

## Adapters

```ts
import { Adapters } from '@lickle/wire'
```

### postMessage

A `Worker`, `MessagePort`, `BroadcastChannel` or a worker's `self`. Terminates a worker it was given when the node closes.

```ts
wire.add(Adapters.fromPostMessage(new Worker('./worker.js')))
```

### Reconnect

A node that outlives its transport. An attempt counts once the far end says something, which `Wire` and `Store` do on connect.

```ts
const node = new Adapters.ReconnectNode(() => Adapters.fromPostMessage(new Worker('./worker.js')), {
  backoff: { base: 250, max: 30_000 },
  jitter: 0.2,
  timeout: 10_000, // abandon an attempt that stays silent
  buffer: 64, // sends held while down
})

wire.add(node)
node.state // 'connecting' | 'open' | 'retrying' | 'closed'
node.retryNow()
```

### Keepalive

For transports that cannot tell you the other side is gone, like a `MessagePort`. Beats are your own messages, so the protocol never sees them.

```ts
const beating = Adapters.keepalive<unknown>(node, {
  beat: (kind) => ({ beat: kind }),
  read: (msg) => (msg as { beat?: 'ping' | 'pong' } | null)?.beat ?? null,
  interval: 5_000,
  timeout: 2_000,
})
```

### Sockets

Server side for `ws`, Bun, Deno or anything with open, message and close callbacks. JSON text frames by default.

```ts
const sockets = new Adapters.Sockets<WebSocket, unknown>({ meta: (ws) => ({ name: ws.url }) })
const stop = sockets.source(wire) // anything with `add`: a Hub, Wire or Store

wss.on('connection', (ws) => {
  sockets.open(ws)
  ws.on('message', (data) => sockets.message(ws, data))
  ws.on('close', () => sockets.close(ws))
  ws.on('error', (err) => sockets.error(ws, err))
})
```

### Sources

A source feeds peers into a hub until stopped, then closes everything it offered.

```ts
const tabs = Adapters.source<unknown>((host) => {
  const on = (e: Event) => host.offer(Adapters.fromPostMessage((e as MessageEvent).ports[0]!))
  self.addEventListener('connect', on) // SharedWorker
  return () => self.removeEventListener('connect', on)
})

const stop = tabs(wire)
Adapters.adders(wireA, wireB) // one adder that feeds several
```

### Your own transport

`TransportNode` does the bookkeeping: holds inbound until someone listens, fires `closed` once, goes inert after.

```ts
import { TransportNode } from '@lickle/wire'

const socket = (url: string) =>
  new TransportNode<unknown>((host) => {
    const ws = new WebSocket(url)
    ws.onmessage = (e) => {
      try {
        host.deliver(JSON.parse(String(e.data)))
      } catch (err) {
        host.fail(err) // a bad frame, not a dead socket
      }
    }
    ws.onclose = () => host.shut()
    return {
      send: (msg) => ws.readyState === WebSocket.OPEN && (ws.send(JSON.stringify(msg)), true),
      release: () => ws.close(),
    }
  })

wire.add(new Adapters.ReconnectNode(() => socket('wss://example.com')))
```

## Testing

`pair()` behaves like a real transport: microtask delivery, closing one end closes both. `FakeClock` drives backoff and heartbeats.

```ts
import { Adapters, pair, Topics } from '@lickle/wire'

const [x, y] = pair<unknown>()
const a = new Topics.Wire<{ n: number }>({ name: 't' })
const b = new Topics.Wire<{ n: number }>({ name: 't' })
a.add(x)
b.add(y)

b.topic('n').listen(console.log)
a.topic('n').send(1)

const clock = new Adapters.FakeClock()
const node = new Adapters.ReconnectNode(() => pair<unknown>()[0], {
  clock,
  timeout: 100,
  backoff: { base: 100 },
  onError: () => {},
})

clock.advance(100) // nothing was heard: attempt abandoned
node.state // 'retrying'
clock.advance(100) // backoff over: tries again
```

## License

MIT © [Dan Beaven](https://github.com/Pingid)
