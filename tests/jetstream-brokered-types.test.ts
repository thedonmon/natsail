import { describe, expect, it } from 'vitest'

import { natsCodecs, type NatsRuntime } from '@natsail/core'
import {
  createBrokeredJetStreamSessionSource,
  defineReducingJetStreamSession,
  type BrokeredJetStreamTransport,
} from '@natsail/jetstream'

describe('brokered JetStream side value types', () => {
  it('rejects a side handler narrower than what the transport sends', () => {
    // Compiled by typecheck:tests, never run: each expected error is the assertion.
    const typeChecks = (runtime: NatsRuntime, wide: BrokeredJetStreamTransport<string | number>) => {
      defineReducingJetStreamSession(
        runtime,
        'wide',
        // @ts-expect-error the transport also sends numbers, which reduceSide cannot read
        { transport: wide, codec: natsCodecs.text },
        {
          scope: 'lengths',
          initial: () => 0,
          reduce: (state) => state,
          reduceSide: (state: number, side: string) => state + side.length,
        }
      )
      createBrokeredJetStreamSessionSource(runtime, {
        // @ts-expect-error the transport also sends numbers, which side cannot read
        transport: wide,
        codec: natsCodecs.text,
        side: (side: string) => void side.length,
      })
      defineReducingJetStreamSession(
        runtime,
        'ordered',
        { stream: 'EVENTS', filter: 'events.>', start: 'all', codec: natsCodecs.text },
        {
          scope: 'count',
          initial: () => 0,
          reduce: (state) => state + 1,
          // @ts-expect-error an ordered consumer has no side values
          reduceSide: (state: number) => state,
        }
      )
    }
    expect(typeChecks).toBeTypeOf('function')
  })
})
