import { afterEach, describe, expect, it } from 'vitest'

import { headers, type NatsConnection } from '@nats-io/nats-core'
import {
  createNatsRuntime,
  natsCodecs,
  NatsRuntimeRequestAbortedError,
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

  describe('runtime.requestMany', () => {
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
      for await (const item of runtime.requestMany({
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
      for await (const r of runtime.requestMany({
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
      for await (const r of runtime.requestMany({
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
        for await (const _ of runtime.requestMany({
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

      const results: string[] = []
      for await (const item of runtime.requestMany({
        subject,
        codec: natsCodecs.text,
        maxResponses: 5,
        timeoutMs: 120,
      })) {
        results.push(item)
      }

      expect(results).toEqual(['fast'])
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
      for await (const item of runtime.requestMany({
        subject,
        codec: natsCodecs.text,
        maxResponses: 10,
        timeoutMs: 3_000,
        stallMs: 80,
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
        for await (const item of runtime.requestMany({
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
        for await (const item of runtime.requestMany({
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
        for await (const _ of runtime.requestMany({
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
      for await (const item of runtime.requestMany({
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
      for await (const value of runtime.requestMany({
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
          for await (const _ of runtime.requestMany({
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

      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'counter',
          name: 'natsail.core.request.responses',
          value: 2,
          attributes: { operation: 'request-many', outcome: 'success', source: 'core' },
        })
      )
      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'counter',
          name: 'natsail.core.request.responses',
          value: 1,
          attributes: { operation: 'request-many', outcome: 'failure', source: 'core' },
        })
      )
      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'duration',
          name: 'natsail.core.request.duration',
          attributes: { operation: 'request-many', outcome: 'success', source: 'core' },
        })
      )
      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'duration',
          name: 'natsail.core.request.duration',
          attributes: { operation: 'request-many', outcome: 'failure', source: 'core' },
        })
      )
      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'counter',
          name: 'natsail.runtime.resource.operations',
          value: 1,
          attributes: { action: 'allocated', resource: 'managed', source: 'runtime' },
        })
      )
      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'counter',
          name: 'natsail.runtime.resource.operations',
          value: 1,
          attributes: { action: 'released', resource: 'managed', source: 'runtime' },
        })
      )
      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'gauge',
          name: 'natsail.runtime.resources.active',
          value: 1,
        })
      )
      expect(telemetryEvents).toContainEqual(
        expect.objectContaining({
          type: 'gauge',
          name: 'natsail.runtime.resources.active',
          value: 0,
        })
      )
      expect(JSON.stringify(telemetryEvents)).not.toContain('secret.scatter.subject')
      for (const sub of subs) sub.unsubscribe()
    })

    it('rejects calling requestMany after runtime.close()', async () => {
      const { runtime } = await setupRuntimeAndPeer()
      await runtime.close()

      expect(() =>
        runtime.requestMany({
          subject: uniqueSubject('core.request-many.closed'),
          codec: natsCodecs.text,
          maxResponses: 1,
        })
      ).toThrow('The NATS runtime is closed')
    })
  })
})
