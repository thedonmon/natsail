import { afterEach, describe, expect, it } from 'vitest'

import { headers, type NatsConnection } from '@nats-io/nats-core'
import {
  createNatsRuntime,
  natsCodecs,
  NatsRequestManyReuseError,
  NatsRuntimeRequestAbortedError,
  requestMany,
  type NatsailTelemetryEvent,
} from '@natsail/core'

import { connectToTestNats, uniqueSubject } from './helpers.js'

interface ScatterReply {
  readonly id: number
  readonly last?: boolean
}

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((done, fail) => {
    resolve = done
    reject = fail
  })
  return { promise, resolve, reject }
}

// nats.js exposes no public view of its request mux, and a released entry has no observable
// effect besides this map shrinking, so the leak checks read it directly.
function muxReqCount(connection: NatsConnection): number {
  return (
    connection as unknown as { protocol: { muxSubscriptions: { reqs: Map<string, unknown> } } }
  ).protocol.muxSubscriptions.reqs.size
}

describe('Core NATS request and requestMany', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
  })

  async function setupRuntimeAndPeer(): Promise<{
    connection: NatsConnection
    peer: NatsConnection
    runtime: ReturnType<typeof createNatsRuntime>
    connectCount: () => number
  }> {
    const connection = await connectToTestNats()
    const peer = await connectToTestNats()
    let connects = 0
    const runtime = createNatsRuntime({
      connect: async () => {
        connects += 1
        return connection
      },
      shutdownTimeoutMs: 5_000,
    })
    closeAfterTest.push(
      () => runtime.close(),
      () => peer.close()
    )
    return { connection, peer, runtime, connectCount: () => connects }
  }

  describe('runtime.request', () => {
    it('reuses the shared connection and passes payload, headers, and timeout', async () => {
      const { peer, runtime, connectCount } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request.roundtrip')
      let seenHeader = ''

      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (err) return
          seenHeader = message.headers?.get('x-trace') ?? ''
          const input = natsCodecs.json<{ ping: number }>().decode(message.data)
          const replyHeaders = headers()
          replyHeaders.set('x-reply', 'yes')
          message.respond(natsCodecs.json<{ pong: number }>().encode({ pong: input.ping + 1 }), {
            headers: replyHeaders,
          })
        },
      })
      await peer.flush()

      const requestHeaders = headers()
      requestHeaders.set('x-trace', 'abc-123')

      const first = await runtime.request({
        subject,
        data: natsCodecs.json<{ ping: number }>().encode({ ping: 41 }),
        headers: requestHeaders,
        timeoutMs: 2_000,
        codec: natsCodecs.json<{ pong: number }>(),
      })
      expect(first).toEqual({ pong: 42 })
      expect(seenHeader).toBe('abc-123')

      const second = await runtime.request({
        subject,
        data: natsCodecs.json<{ ping: number }>().encode({ ping: 1 }),
        decode: (msg) => ({
          body: natsCodecs.json<{ pong: number }>().decode(msg.data),
          replyHeader: msg.headers?.get('x-reply'),
        }),
      })
      expect(second).toEqual({ body: { pong: 2 }, replyHeader: 'yes' })
      expect(connectCount()).toBe(1)

      sub.unsubscribe()
    })

    it('fails immediately with RequestError/NoRespondersError when there are no responders', async () => {
      const { runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request.no-responders')

      const failure = await runtime
        .request({
          subject,
          timeoutMs: 2_000,
          codec: natsCodecs.text,
        })
        .catch((error: unknown) => error)

      expect(failure).toBeInstanceOf(Error)
      expect((failure as Error).name).toBe('RequestError')
      expect((failure as Error & { cause?: Error }).cause?.name).toBe('NoResponders')
    })

    it('times out when a responder stays silent past timeoutMs', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request.timeout')
      const sub = peer.subscribe(subject, {
        callback: () => {
          // Intentionally ignore to exercise timeout.
        },
      })
      await peer.flush()

      const failure = await runtime
        .request({
          subject,
          timeoutMs: 80,
          codec: natsCodecs.text,
        })
        .catch((error: unknown) => error)

      expect(failure).toBeInstanceOf(Error)
      expect((failure as Error).name).toBe('TimeoutError')
      sub.unsubscribe()
    })

    it('stops waiting when an in-flight request is aborted', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request.abort')
      const received = deferred()
      const sub = peer.subscribe(subject, {
        callback: () => received.resolve(),
      })
      await peer.flush()

      const controller = new AbortController()
      const pending = runtime
        .request({
          subject,
          timeoutMs: 5_000,
          signal: controller.signal,
          codec: natsCodecs.text,
        })
        .catch((error: unknown) => error)

      await received.promise
      controller.abort()

      const failure = await pending
      expect(failure).toBeInstanceOf(NatsRuntimeRequestAbortedError)
      expect((failure as NatsRuntimeRequestAbortedError).code).toBe('request-aborted')
      sub.unsubscribe()
    })

    it('stops every in-flight request when the runtime closes', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request.close')
      const received = deferred()
      const sub = peer.subscribe(subject, {
        callback: () => received.resolve(),
      })
      await peer.flush()

      const pending = runtime
        .request({
          subject,
          timeoutMs: 5_000,
          codec: natsCodecs.text,
        })
        .catch((error: unknown) => error)

      await received.promise
      await runtime.close()

      const failure = await pending
      expect(failure).toBeInstanceOf(NatsRuntimeRequestAbortedError)
      expect((failure as NatsRuntimeRequestAbortedError).code).toBe('request-aborted')
      sub.unsubscribe()
    })
  })

  describe('requestMany', () => {
    it('gathers decoded responses from multiple responders with payload and headers', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.multi')
      const codec = natsCodecs.json<ScatterReply>()
      const reqHeaders = headers()
      reqHeaders.set('x-scatter', 'true')

      const subs = [1, 2, 3].map((id) =>
        peer.subscribe(subject, {
          callback: (err, message) => {
            if (err) return
            const query = natsCodecs.text.decode(message.data)
            if (query === 'go' && message.headers?.get('x-scatter') === 'true') {
              message.respond(codec.encode({ id }))
            }
          },
        })
      )
      await peer.flush()

      const results: ScatterReply[] = []
      for await (const item of requestMany(runtime, {
        subject,
        data: natsCodecs.text.encode('go'),
        headers: reqHeaders,
        maxResponses: 3,
        timeoutMs: 2_000,
        codec,
      })) {
        results.push(item)
      }

      expect(results.map((r) => r.id).sort((a, b) => a - b)).toEqual([1, 2, 3])
      expect(runtime.inspect().activeResources).toBe(0)
      for (const sub of subs) sub.unsubscribe()
    })

    it('stops promptly when until matches without waiting for timeoutMs', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.until')
      const codec = natsCodecs.json<ScatterReply>()

      // One responder replies immediately with last: true; a second stays silent.
      const fastSub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (!err) message.respond(codec.encode({ id: 1, last: true }))
        },
      })
      const silentSub = peer.subscribe(subject, {
        callback: () => {
          // Never replies so only `until` ends the scatter before timeoutMs.
        },
      })
      await peer.flush()

      const started = performance.now()
      const results: ScatterReply[] = []
      for await (const r of requestMany(runtime, {
        subject,
        codec,
        maxResponses: 500,
        timeoutMs: 3_000,
        until: (r) => Boolean(r.last),
      })) {
        results.push(r)
      }
      const elapsed = performance.now() - started

      expect(results).toEqual([{ id: 1, last: true }])
      expect(elapsed).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      fastSub.unsubscribe()
      silentSub.unsubscribe()
    })

    it('caps gathered responses at maxResponses and stops immediately', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.max')
      const codec = natsCodecs.json<ScatterReply>()

      const subs = [1, 2, 3, 4, 5].map((id) =>
        peer.subscribe(subject, {
          callback: (err, message) => {
            if (!err) message.respond(codec.encode({ id }))
          },
        })
      )
      await peer.flush()

      const started = performance.now()
      const results: ScatterReply[] = []
      for await (const r of requestMany(runtime, {
        subject,
        codec,
        maxResponses: 2,
        timeoutMs: 3_000,
      })) {
        results.push(r)
      }
      const elapsed = performance.now() - started

      expect(results).toHaveLength(2)
      expect(elapsed).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      for (const sub of subs) sub.unsubscribe()
    })

    it('propagates NoRespondersError when there are no responders', async () => {
      const { runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.no-responders')

      const failure = await (async () => {
        for await (const _ of requestMany(runtime, {
          subject,
          codec: natsCodecs.text,
          maxResponses: 5,
          timeoutMs: 2_000,
        })) {
          // Unreachable
        }
      })().catch((error: unknown) => error)

      expect(failure).toBeInstanceOf(Error)
      expect((failure as Error).name).toBe('NoResponders')
      expect(runtime.inspect().activeResources).toBe(0)
    })

    it('ends cleanly without error after timeoutMs on a slow scatter', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.timeout')

      const fastSub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (!err) message.respond('fast')
        },
      })
      const slowSub = peer.subscribe(subject, {
        callback: () => {
          // Intentionally never replies.
        },
      })
      await peer.flush()

      // The timeout is wide enough that a slow runner still sees the fast reply first.
      const started = performance.now()
      const results: string[] = []
      for await (const item of requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 5,
        timeoutMs: 1_000,
      })) {
        results.push(item)
      }

      expect(results).toEqual(['fast'])
      expect(performance.now() - started).toBeGreaterThanOrEqual(900)
      expect(runtime.inspect().activeResources).toBe(0)
      fastSub.unsubscribe()
      slowSub.unsubscribe()
    })

    it('ends early after idle gap between responses when stallMs is set', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.stall')

      const fastSub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (!err) message.respond('first')
        },
      })
      const silentSub = peer.subscribe(subject, {
        callback: () => {
          // Silent responder prevents NoResponders while letting stallMs trigger.
        },
      })
      await peer.flush()

      const started = performance.now()
      const results: string[] = []
      for await (const item of requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 10,
        timeoutMs: 3_000,
        // The stall timer arms only after the first response, so it cannot end the scatter
        // before 'first' arrives; 200ms keeps the early end well below timeoutMs.
        stallMs: 200,
      })) {
        results.push(item)
      }
      const elapsed = performance.now() - started

      expect(results).toEqual(['first'])
      expect(elapsed).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      fastSub.unsubscribe()
      silentSub.unsubscribe()
    })

    it('stops mid-stream with NatsRuntimeRequestAbortedError when signal aborts', async () => {
      const { connection, peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.abort')
      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (!err) message.respond('one')
        },
      })
      const silentSub = peer.subscribe(subject, {
        callback: () => {
          // Silent responder keeps rawIterator.next() suspended until abort fires.
        },
      })
      await peer.flush()

      const controller = new AbortController()
      const received: string[] = []
      const started = performance.now()

      const failure = await (async () => {
        for await (const item of requestMany(runtime, {
          subject,
          codec: natsCodecs.text,
          maxResponses: 5,
          timeoutMs: 5_000,
          signal: controller.signal,
        })) {
          received.push(item)
          expect(runtime.inspect().activeResources).toBe(1)
          setTimeout(() => controller.abort(), 30)
        }
      })().catch((error: unknown) => error)
      const elapsed = performance.now() - started

      expect(received).toEqual(['one'])
      expect(failure).toBeInstanceOf(NatsRuntimeRequestAbortedError)
      expect((failure as NatsRuntimeRequestAbortedError).code).toBe('request-aborted')
      expect(elapsed).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      expect(muxReqCount(connection)).toBe(0)
      sub.unsubscribe()
      silentSub.unsubscribe()
    })

    it('stops mid-stream with NatsRuntimeRequestAbortedError on runtime.close() and resolves cleanly', async () => {
      const { connection, peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.close')
      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (!err) message.respond('one')
        },
      })
      const silentSub = peer.subscribe(subject, {
        callback: () => {
          // Silent responder keeps rawIterator.next() suspended until runtime.close() fires.
        },
      })
      await peer.flush()

      const received: string[] = []
      let closePromise: Promise<void> | undefined
      const started = performance.now()

      const failure = await (async () => {
        for await (const item of requestMany(runtime, {
          subject,
          codec: natsCodecs.text,
          maxResponses: 5,
          timeoutMs: 5_000,
        })) {
          received.push(item)
          expect(runtime.inspect().activeResources).toBe(1)
          setTimeout(() => {
            closePromise = runtime.close()
          }, 30)
        }
      })().catch((error: unknown) => error)
      const elapsed = performance.now() - started

      expect(received).toEqual(['one'])
      expect(failure).toBeInstanceOf(NatsRuntimeRequestAbortedError)
      expect((failure as NatsRuntimeRequestAbortedError).code).toBe('request-aborted')
      expect(elapsed).toBeLessThan(1_000)
      await expect(closePromise).resolves.toBeUndefined()
      expect(runtime.inspect().activeResources).toBe(0)
      expect(muxReqCount(connection)).toBe(0)
      sub.unsubscribe()
      silentSub.unsubscribe()
    })

    it('fails with codec error without hanging when a response cannot be decoded', async () => {
      const { connection, peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.decode-error')

      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (!err) message.respond('{not-json')
        },
      })
      await peer.flush()

      const started = performance.now()
      const failure = await (async () => {
        for await (const _ of requestMany(runtime, {
          subject,
          codec: natsCodecs.json<ScatterReply>(),
          maxResponses: 5,
          timeoutMs: 3_000,
        })) {
          // Unreachable
        }
      })().catch((error: unknown) => error)
      const elapsed = performance.now() - started

      expect(failure).toBeInstanceOf(SyntaxError)
      expect(elapsed).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      expect(muxReqCount(connection)).toBe(0)
      sub.unsubscribe()
    })

    it('immediately releases activeResources and mux subscription on early break', async () => {
      const { connection, peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.break')

      const subs = [1, 2, 3].map((id) =>
        peer.subscribe(subject, {
          callback: (err, message) => {
            if (!err) message.respond(`r${id}`)
          },
        })
      )
      await peer.flush()

      const received: string[] = []
      for await (const item of requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 10,
        timeoutMs: 3_000,
      })) {
        received.push(item)
        expect(runtime.inspect().activeResources).toBe(1)
        break
      }

      expect(received).toHaveLength(1)
      expect(runtime.inspect().activeResources).toBe(0)
      expect(muxReqCount(connection)).toBe(0)

      // Follow-up request works immediately on the same shared connection.
      const followUp = await runtime.request({
        subject,
        timeoutMs: 2_000,
        codec: natsCodecs.text,
      })
      expect(['r1', 'r2', 'r3']).toContain(followUp)
      for (const sub of subs) sub.unsubscribe()
    })

    it('emits response count, resource lifecycle, and duration telemetry without leaking subjects', async () => {
      const connection = await connectToTestNats()
      const peer = await connectToTestNats()
      const telemetryEvents: NatsailTelemetryEvent[] = []
      let clockNow = 100
      const runtime = createNatsRuntime({
        connect: async () => connection,
        telemetry: { record: (event) => telemetryEvents.push(event) },
        telemetryClock: { now: () => (clockNow += 5) },
      })
      closeAfterTest.push(
        () => runtime.close(),
        () => peer.close()
      )

      const subject = uniqueSubject('secret.scatter.subject')
      const subs = [1, 2].map((id) =>
        peer.subscribe(subject, {
          callback: (err, message) => {
            if (!err) message.respond(`ok-${id}`)
          },
        })
      )
      await peer.flush()

      const collected: string[] = []
      for await (const value of requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 2,
        timeoutMs: 2_000,
      })) {
        collected.push(value)
      }
      expect(collected).toHaveLength(2)

      // Also verify failure telemetry when aborted mid-stream.
      const controller = new AbortController()
      await expect(
        (async () => {
          for await (const _ of requestMany(runtime, {
            subject,
            codec: natsCodecs.text,
            maxResponses: 5,
            timeoutMs: 2_000,
            signal: controller.signal,
          })) {
            controller.abort()
          }
        })()
      ).rejects.toBeInstanceOf(NatsRuntimeRequestAbortedError)

      // Exact sequences, so a double emission from finish() or the resource lifecycle fails.
      const success = { operation: 'request-many', outcome: 'success', source: 'core' }
      const failure = { operation: 'request-many', outcome: 'failure', source: 'core' }
      const named = (name: string) => telemetryEvents.filter((event) => event.name === name)
      const valueOf = (event: NatsailTelemetryEvent) => ('value' in event ? event.value : undefined)
      expect(
        named('natsail.core.request.responses').map((event) => ({
          type: event.type,
          value: valueOf(event),
          attributes: event.attributes,
        }))
      ).toEqual([
        { type: 'counter', value: 2, attributes: success },
        { type: 'counter', value: 1, attributes: failure },
      ])
      expect(
        named('natsail.core.request.duration').map(({ type, attributes }) => ({ type, attributes }))
      ).toEqual([
        { type: 'duration', attributes: success },
        { type: 'duration', attributes: failure },
      ])
      expect(
        named('natsail.runtime.resource.operations').map((event) => [
          valueOf(event),
          event.attributes?.action,
        ])
      ).toEqual([
        [1, 'allocated'],
        [1, 'released'],
        [1, 'allocated'],
        [1, 'released'],
      ])
      expect(named('natsail.runtime.resources.active').map(valueOf)).toEqual([
        1, 0, 1, 0,
      ])
      expect(JSON.stringify(telemetryEvents)).not.toContain('secret.scatter.subject')
      for (const sub of subs) sub.unsubscribe()
    })

    it('rejects iterating requestMany after runtime.close()', async () => {
      const { runtime } = await setupRuntimeAndPeer()
      await runtime.close()

      const iterable = requestMany(runtime, {
        subject: uniqueSubject('core.request-many.closed'),
        codec: natsCodecs.text,
        maxResponses: 1,
      })
      await expect(
        (async () => {
          for await (const _ of iterable) {
            // Unreachable
          }
        })()
      ).rejects.toThrow('The NATS runtime is closed')
    })

    it('yields responses up to and including the first one until matches', async () => {
      const { connection, peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.until-later')
      // One responder replies four times in order, so arrival order is deterministic.
      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (err) return
          for (const value of ['a', 'b', 'c', 'd']) message.respond(value)
        },
      })
      await peer.flush()

      const seen: string[] = []
      const results: string[] = []
      const started = performance.now()
      for await (const item of requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 10,
        timeoutMs: 3_000,
        until: (value) => {
          seen.push(value)
          return value === 'c'
        },
      })) {
        results.push(item)
      }

      expect(results).toEqual(['a', 'b', 'c'])
      expect(seen).toEqual(['a', 'b', 'c'])
      expect(performance.now() - started).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      expect(muxReqCount(connection)).toBe(0)
      sub.unsubscribe()
    })

    it('fails with the error thrown by until and releases the request', async () => {
      const { connection, peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.until-throws')
      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (err) return
          message.respond('a')
          message.respond('b')
        },
      })
      await peer.flush()

      const failure = new Error('until failed')
      const received: string[] = []
      const started = performance.now()
      await expect(
        (async () => {
          for await (const item of requestMany(runtime, {
            subject,
            codec: natsCodecs.text,
            maxResponses: 10,
            timeoutMs: 3_000,
            until: (value) => {
              if (value === 'b') throw failure
              return false
            },
          })) {
            received.push(item)
          }
        })()
      ).rejects.toBe(failure)

      expect(received).toEqual(['a'])
      expect(performance.now() - started).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      expect(muxReqCount(connection)).toBe(0)
      sub.unsubscribe()
    })

    it('lets runtime.close() drain promptly when a manually driven iterator is abandoned', async () => {
      const connection = await connectToTestNats()
      const peer = await connectToTestNats()
      const runtime = createNatsRuntime({
        connect: async () => connection,
        shutdownTimeoutMs: 2_000,
      })
      closeAfterTest.push(
        () => runtime.close(),
        () => peer.close()
      )
      const events: string[] = []
      void (async () => {
        for await (const event of runtime.events) {
          if (event.type === 'diagnostic') events.push(event.code)
        }
      })()

      const subject = uniqueSubject('core.request-many.abandoned')
      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (err) return
          message.respond('a')
          message.respond('b')
        },
      })
      await peer.flush()

      // Take one value and keep only that value: no further next() and no return().
      const iterator = requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 5,
        timeoutMs: 5_000,
      })[Symbol.asyncIterator]()
      await expect(iterator.next()).resolves.toEqual({ done: false, value: 'a' })
      expect(runtime.inspect().activeResources).toBe(1)
      expect(muxReqCount(connection)).toBe(1)

      const started = performance.now()
      await expect(runtime.close()).resolves.toBeUndefined()
      expect(performance.now() - started).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      expect(connection.isClosed()).toBe(true)
      await expect.poll(() => events).toContain('disposal-completed')
      expect(events).not.toContain('disposal-timed-out')

      // The abandoned iterator reports the shutdown if it is ever resumed.
      await expect(iterator.next()).rejects.toBeInstanceOf(NatsRuntimeRequestAbortedError)
      sub.unsubscribe()
    })

    it('releases the request when return() is called while next() is waiting', async () => {
      const { connection, peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.return-pending')
      const received = deferred()
      const sub = peer.subscribe(subject, {
        callback: () => received.resolve(),
      })
      await peer.flush()

      const iterator = requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 5,
        timeoutMs: 5_000,
      })[Symbol.asyncIterator]()
      const pending = iterator.next()
      await received.promise

      const started = performance.now()
      await expect(iterator.return!()).resolves.toEqual({ done: true, value: undefined })
      await expect(pending).resolves.toEqual({ done: true, value: undefined })
      expect(performance.now() - started).toBeLessThan(1_000)
      expect(runtime.inspect().activeResources).toBe(0)
      expect(muxReqCount(connection)).toBe(0)
      sub.unsubscribe()
    })

    it('sends no request when return() runs while the connection is still opening', async () => {
      const connection = await connectToTestNats()
      const peer = await connectToTestNats()
      const connectGate = deferred()
      const connectStarted = deferred()
      const runtime = createNatsRuntime({
        connect: async () => {
          connectStarted.resolve()
          await connectGate.promise
          return connection
        },
      })
      closeAfterTest.push(
        () => runtime.close(),
        () => peer.close()
      )

      const subject = uniqueSubject('core.request-many.return-connecting')
      let requests = 0
      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (err) return
          requests += 1
          message.respond('late')
        },
      })
      await peer.flush()

      const iterator = requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 5,
        timeoutMs: 2_000,
      })[Symbol.asyncIterator]()
      const pending = iterator.next()
      await connectStarted.promise
      await expect(iterator.return!()).resolves.toEqual({ done: true, value: undefined })

      connectGate.resolve()
      await expect(pending).resolves.toEqual({ done: true, value: undefined })
      // Round-trip both connections so a request sent after return() would have arrived.
      await connection.flush()
      await peer.flush()
      expect(requests).toBe(0)
      expect(runtime.inspect().activeResources).toBe(0)
      sub.unsubscribe()
    })

    it('delivers no value and skips until when return() runs during an async decode', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.return-decoding')
      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (!err) message.respond('a')
        },
      })
      await peer.flush()

      const decodeStarted = deferred()
      const decodeGate = deferred()
      const untilCalls: string[] = []
      const iterator = requestMany(runtime, {
        subject,
        maxResponses: 5,
        timeoutMs: 2_000,
        decode: async (message) => {
          decodeStarted.resolve()
          await decodeGate.promise
          return natsCodecs.text.decode(message.data)
        },
        until: (value) => {
          untilCalls.push(value)
          return false
        },
      })[Symbol.asyncIterator]()
      const pending = iterator.next()
      await decodeStarted.promise
      await expect(iterator.return!()).resolves.toEqual({ done: true, value: undefined })

      decodeGate.resolve()
      await expect(pending).resolves.toEqual({ done: true, value: undefined })
      expect(untilCalls).toEqual([])
      expect(runtime.inspect().activeResources).toBe(0)
      sub.unsubscribe()
    })

    it.each(['abort', 'return'] as const)(
      'delivers no value when a synchronous decode calls %s re-entrantly',
      async (kind) => {
        const { connection, peer, runtime } = await setupRuntimeAndPeer()
        const subject = uniqueSubject(`core.request-many.reentrant-${kind}`)
        const sub = peer.subscribe(subject, {
          callback: (err, message) => {
            if (!err) message.respond('a')
          },
        })
        await peer.flush()

        const controller = new AbortController()
        const untilCalls: string[] = []
        let iterator!: AsyncIterator<string>
        iterator = requestMany(runtime, {
          subject,
          maxResponses: 5,
          timeoutMs: 2_000,
          signal: controller.signal,
          decode: (message) => {
            if (kind === 'abort') controller.abort()
            else void iterator.return!()
            return natsCodecs.text.decode(message.data)
          },
          until: (value) => {
            untilCalls.push(value)
            return false
          },
        })[Symbol.asyncIterator]()

        const result = iterator.next()
        if (kind === 'abort') {
          await expect(result).rejects.toBeInstanceOf(NatsRuntimeRequestAbortedError)
        } else {
          await expect(result).resolves.toEqual({ done: true, value: undefined })
        }
        expect(untilCalls).toEqual([])
        expect(runtime.inspect().activeResources).toBe(0)
        expect(muxReqCount(connection)).toBe(0)
        sub.unsubscribe()
      }
    )

    it('rejects a second iteration of the same iterable without sending another request', async () => {
      const { peer, runtime } = await setupRuntimeAndPeer()
      const subject = uniqueSubject('core.request-many.reuse')
      let requests = 0
      const sub = peer.subscribe(subject, {
        callback: (err, message) => {
          if (err) return
          requests += 1
          message.respond('a')
        },
      })
      await peer.flush()

      const iterable = requestMany(runtime, {
        subject,
        codec: natsCodecs.text,
        maxResponses: 1,
        timeoutMs: 2_000,
      })
      const first: string[] = []
      for await (const item of iterable) first.push(item)
      expect(first).toEqual(['a'])

      const second = (async () => {
        for await (const _ of iterable) {
          // Unreachable
        }
      })()
      await expect(second).rejects.toBeInstanceOf(NatsRequestManyReuseError)
      await expect(second).rejects.toMatchObject({ code: 'request-many-reused' })
      await peer.flush()
      expect(requests).toBe(1)
      expect(runtime.inspect().activeResources).toBe(0)
      sub.unsubscribe()
    })
  })
})
