import { jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import { afterEach, describe, expect, it } from 'vitest'

import { createMemoryCheckpointStore } from '@natsail/checkpoints'
import { createNatsRuntime, natsCodecs, type NatsailTelemetryEvent } from '@natsail/core'
import { consumeJetStream } from '@natsail/jetstream'

import { connectToTestNats, uniqueSubject } from './helpers.js'

function remainingGauges(events: readonly NatsailTelemetryEvent[]): number[] {
  return events.flatMap((event) =>
    event.type === 'gauge' && event.name === 'natsail.jetstream.replay.remaining'
      ? [event.value]
      : []
  )
}

describe('JetStream telemetry against NATS', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
  })

  async function replayFixture(prefix: string, messages: number) {
    const adminConnection = await connectToTestNats()
    const runtimeConnection = await connectToTestNats()
    const manager = await jetstreamManager(adminConnection)
    const client = jetstream(adminConnection)
    const stream = `TELEMETRY_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
    const subject = uniqueSubject(prefix)
    await manager.streams.add({ name: stream, subjects: [subject], storage: StorageType.Memory })
    const events: NatsailTelemetryEvent[] = []
    const runtime = createNatsRuntime({
      connect: async () => runtimeConnection,
      telemetry: { record: (event) => events.push(event) },
    })
    closeAfterTest.push(async () => {
      await runtime.close()
      await manager.streams.delete(stream)
      await adminConnection.drain()
    })
    for (let offset = 0; offset < messages; offset += 100) {
      await Promise.all(
        Array.from({ length: Math.min(100, messages - offset) }, (_, index) =>
          client.publish(subject, `value-${offset + index + 1}`)
        )
      )
    }
    return { client, runtime, stream, subject, events }
  }

  it('reports a 1,000-message replay with sampled remaining gauges and per-delivery measurements', async () => {
    const { client, runtime, stream, subject, events } = await replayFixture('telemetry', 1_000)
    let handled = 0
    const lease = consumeJetStream(
      runtime,
      {
        stream,
        filter: subject,
        start: 'all',
        resume: { key: crypto.randomUUID(), store: createMemoryCheckpointStore() },
        codec: natsCodecs.text,
      },
      () => {
        handled += 1
      }
    )

    await expect(lease.caughtUp).resolves.toMatchObject({ delivered: 1_000 })
    await client.publish(subject, 'live')
    await expect.poll(() => handled).toBe(1_001)
    await lease.close()

    expect(remainingGauges(events)).toEqual([
      1_000, 900, 800, 700, 600, 500, 400, 300, 200, 100, 0,
    ])
    const counted = (name: string, attributes: Record<string, unknown>) =>
      events.filter(
        (event) =>
          event.name === name &&
          Object.entries(attributes).every(([key, value]) => event.attributes?.[key] === value)
      ).length
    expect(counted('natsail.jetstream.deliveries', { delivery: 'initial' })).toBe(1_000)
    expect(counted('natsail.jetstream.deliveries', { delivery: 'live' })).toBe(1)
    expect(
      counted('natsail.jetstream.handler.duration', {
        operation: 'ordered-handler',
        outcome: 'success',
      })
    ).toBe(1_001)
    expect(counted('natsail.jetstream.replay.duration', { outcome: 'success' })).toBe(1)
    expect(
      counted('natsail.checkpoint.operation.duration', { operation: 'load', outcome: 'success' })
    ).toBe(1)
    expect(
      counted('natsail.checkpoint.operation.duration', { operation: 'save', outcome: 'success' })
    ).toBeGreaterThan(0)
    expect(JSON.stringify(events)).not.toContain(stream)
    expect(JSON.stringify(events)).not.toContain(subject)
  }, 20_000)

  it('reports the remaining replay work when a lease closes between gauge samples', async () => {
    const { runtime, stream, subject, events } = await replayFixture('telemetry-close', 250)
    let handled = 0
    const lease = consumeJetStream(
      runtime,
      { stream, filter: subject, start: 'all', maxBufferedMessages: 1, codec: natsCodecs.text },
      () => {
        handled += 1
        if (handled === 150) void lease.close()
      }
    )

    await lease.closed
    await expect(lease.caughtUp).rejects.toThrow()
    const remaining = lease.inspect().remaining
    // 150 handled leaves 100; one buffered message may still land while the consumer closes.
    expect(remaining).toBeGreaterThan(50)
    expect(remaining).toBeLessThanOrEqual(100)
    expect(remainingGauges(events)).toEqual([250, 150, remaining])
    expect(events).toContainEqual(
      expect.objectContaining({
        name: 'natsail.jetstream.replay.duration',
        attributes: { outcome: 'failure', source: 'jetstream' },
      })
    )
  }, 20_000)
})
