import { describe, expect, it } from 'vitest'

import { parseJetStreamAckSubject } from '../packages/jetstream/src/brokered-session.js'

describe('brokered JetStream ack subject metadata', () => {
  it.each([
    [
      'the 9-token form',
      '$JS.ACK.ORDERS.view-1.1.42.7.1700000000000000000.3',
      { domain: '', accountHash: '' },
    ],
    [
      'the form with domain, account hash, and random token',
      '$JS.ACK.hub.ACCHASH.ORDERS.view-1.1.42.7.1700000000000000000.3.k9x2',
      { domain: 'hub', accountHash: 'ACCHASH' },
    ],
    [
      'the form with no domain',
      '$JS.ACK._.ACCHASH.ORDERS.view-1.1.42.7.1700000000000000000.3',
      { domain: '', accountHash: 'ACCHASH' },
    ],
  ])('parses %s', (_name, subject, location) => {
    expect(parseJetStreamAckSubject(subject)).toEqual({
      ...location,
      stream: 'ORDERS',
      consumer: 'view-1',
      deliveryCount: 1,
      streamSequence: 42,
      deliverySequence: 7,
      timestampNanos: 1700000000000000000,
      pending: 3,
    })
  })

  it.each([
    ['a Core inbox', '_INBOX.abc.def'],
    ['too few tokens', '$JS.ACK.ORDERS.view-1.1.42.7.3'],
    ['a flow control subject', '$JS.FC.ORDERS.view-1.abc'],
    ['a non-numeric sequence', '$JS.ACK.ORDERS.view-1.1.x.7.1700000000000000000.3'],
    ['too many tokens', '$JS.ACK.hub.ACCHASH.ORDERS.view-1.1.42.7.1700000000000000000.3.k9x2.extra'],
    ['an empty stream', '$JS.ACK..view-1.1.42.7.1700000000000000000.3'],
    ['an empty consumer', '$JS.ACK.ORDERS..1.42.7.1700000000000000000.3'],
    ['a timestamp too large for a number', `$JS.ACK.ORDERS.view-1.1.42.7.${'9'.repeat(400)}.3`],
  ])('rejects %s', (_name, subject) => {
    expect(parseJetStreamAckSubject(subject)).toBeUndefined()
  })
})
