import { afterEach, describe, expect, it } from 'vitest'

import {
  createNatsRuntime,
  defineSubject,
  natsCodecs,
  NatsSubjectTemplateError,
  wildcard,
  type NatsSubjectTemplateErrorCode,
} from '@natsail/core'

import { connectToTestNats, uniqueSubject } from './helpers.js'

interface RoomMessage {
  readonly sender: string
  readonly text: string
}

function expectTemplateError(fn: () => unknown, code: NatsSubjectTemplateErrorCode): void {
  let caught: unknown
  try {
    fn()
  } catch (error) {
    caught = error
  }
  expect(caught).toBeInstanceOf(NatsSubjectTemplateError)
  expect((caught as NatsSubjectTemplateError).code).toBe(code)
}

describe('Core NATS subject templates', () => {
  const closeAfterTest: Array<() => Promise<void>> = []

  afterEach(async () => {
    await Promise.allSettled(closeAfterTest.splice(0).map((close) => close()))
  })

  it('round-trips typed JSON messages, publish options, queue groups, and abort signals through NATS', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({ connect: async () => connection })
    closeAfterTest.push(() => runtime.close())

    const prefix = uniqueSubject('core.subject-templates')
    const room = defineSubject(`${prefix}.rooms.{roomId}.messages`, natsCodecs.json<RoomMessage>())
    const ping = defineSubject(`${prefix}.ping`, natsCodecs.text)
    const replySubject = uniqueSubject('core.subject-templates.reply')

    expect(room.subject({ roomId: 'general' })).toBe(`${prefix}.rooms.general.messages`)
    expect(ping.subject({})).toBe(`${prefix}.ping`)

    const noOptionsTuple = room.publish({ roomId: 'general' }, { sender: 'ada', text: 'hello' })
    expect(noOptionsTuple).toHaveLength(2)

    const withOptionsTuple = room.publish(
      { roomId: 'general' },
      { sender: 'ada', text: 'with-reply' },
      { reply: replySubject }
    )
    expect(withOptionsTuple).toHaveLength(3)

    const receivedWorkerA: Array<{ value: RoomMessage; reply: string | undefined }> = []
    const receivedWorkerB: Array<{ value: RoomMessage; reply: string | undefined }> = []
    const controller = new AbortController()

    const workerA = runtime.subscribe(
      room.subscribe({ roomId: 'general' }, { queue: 'room-workers', signal: controller.signal }),
      async (value, message) => {
        receivedWorkerA.push({ value, reply: message.reply })
      }
    )
    const workerB = runtime.subscribe(
      room.subscribe({ roomId: 'general' }, { queue: 'room-workers' }),
      async (value, message) => {
        receivedWorkerB.push({ value, reply: message.reply })
      }
    )
    const pings: string[] = []
    const pingLease = runtime.subscribe(ping.subscribe({}), async (value) => {
      pings.push(value)
    })

    await Promise.all([workerA.ready, workerB.ready, pingLease.ready])
    await connection.flush()

    await runtime.publish(...noOptionsTuple)
    await runtime.publish(...withOptionsTuple)
    await runtime.publish(...ping.publish({}, 'ok'))
    await connection.flush()

    await expect
      .poll(() => [...receivedWorkerA, ...receivedWorkerB])
      .toHaveLength(2)

    const combined = [...receivedWorkerA, ...receivedWorkerB]
    expect(combined).toEqual(
      expect.arrayContaining([
        { value: { sender: 'ada', text: 'hello' }, reply: '' },
        { value: { sender: 'ada', text: 'with-reply' }, reply: replySubject },
      ])
    )
    await expect.poll(() => pings).toEqual(['ok'])

    controller.abort(new Error('stop worker A'))
    await expect(workerA.closed).resolves.toBeUndefined()

    await runtime.publish(...room.publish({ roomId: 'general' }, { sender: 'ada', text: 'after-abort' }))
    await connection.flush()

    await expect.poll(() => receivedWorkerB.map((entry) => entry.value.text)).toContain('after-abort')
    expect(receivedWorkerA.length + receivedWorkerB.length).toBe(3)
    await Promise.all([workerB.close(), pingLease.close()])
  })

  it('receives multi-room traffic using wildcard(*), wildcard(>), and literal wildcard templates', async () => {
    const connection = await connectToTestNats()
    const runtime = createNatsRuntime({ connect: async () => connection })
    closeAfterTest.push(() => runtime.close())

    const prefix = uniqueSubject('core.subject-wildcards')
    const tenantRoom = defineSubject(
      `${prefix}.chat.{tenantId}.rooms.{roomId}`,
      natsCodecs.json<RoomMessage>()
    )
    const regionScoped = defineSubject(
      `${prefix}.events.{tenantId}.{region}`,
      natsCodecs.json<RoomMessage>()
    )
    const multiSegmentTail = defineSubject(
      `${prefix}.events.{tenantId}.{region}.detail`,
      natsCodecs.json<RoomMessage>()
    )
    const literalRegionSub = defineSubject(
      `${prefix}.events.*.{region}`,
      natsCodecs.json<RoomMessage>()
    )

    const lobbyAcrossTenants: Array<{ subject: string; value: RoomMessage }> = []
    const subtreeForAcme: Array<{ subject: string; value: RoomMessage }> = []
    const literalRegionMessages: Array<{ subject: string; value: RoomMessage }> = []

    const starSub = runtime.subscribe(
      tenantRoom.subscribe({ tenantId: wildcard('*'), roomId: 'lobby' }),
      async (value, message) => {
        lobbyAcrossTenants.push({ subject: message.subject, value })
      }
    )
    const gtSub = runtime.subscribe(
      regionScoped.subscribe({ tenantId: 'acme', region: wildcard('>') }),
      async (value, message) => {
        subtreeForAcme.push({ subject: message.subject, value })
      }
    )
    const literalSub = runtime.subscribe(
      literalRegionSub.subscribe({ region: 'us-west' }),
      async (value, message) => {
        literalRegionMessages.push({ subject: message.subject, value })
      }
    )

    await Promise.all([starSub.ready, gtSub.ready, literalSub.ready])
    await connection.flush()

    await runtime.publish(
      ...tenantRoom.publish({ tenantId: 'acme', roomId: 'lobby' }, { sender: 'u1', text: 'acme-lobby' })
    )
    await runtime.publish(
      ...tenantRoom.publish({ tenantId: 'beta', roomId: 'lobby' }, { sender: 'u2', text: 'beta-lobby' })
    )
    await runtime.publish(
      ...tenantRoom.publish({ tenantId: 'acme', roomId: 'private' }, { sender: 'u3', text: 'ignored-room' })
    )
    await runtime.publish(
      ...regionScoped.publish({ tenantId: 'acme', region: 'us-west' }, { sender: 'u4', text: 'acme-west' })
    )
    await runtime.publish(
      ...regionScoped.publish({ tenantId: 'beta', region: 'us-west' }, { sender: 'u5', text: 'beta-west' })
    )
    await runtime.publish(
      ...multiSegmentTail.publish(
        { tenantId: 'acme', region: 'eu-east' },
        { sender: 'u6', text: 'acme-eu-detail' }
      )
    )
    await connection.flush()

    await expect.poll(() => lobbyAcrossTenants).toHaveLength(2)
    expect(lobbyAcrossTenants.map((entry) => entry.value.text)).toEqual(
      expect.arrayContaining(['acme-lobby', 'beta-lobby'])
    )

    await expect.poll(() => subtreeForAcme).toHaveLength(2)
    expect(subtreeForAcme.map((entry) => entry.value.text)).toEqual(
      expect.arrayContaining(['acme-west', 'acme-eu-detail'])
    )

    await expect.poll(() => literalRegionMessages).toHaveLength(2)
    expect(literalRegionMessages.map((entry) => entry.value.text)).toEqual(
      expect.arrayContaining(['acme-west', 'beta-west'])
    )

    await Promise.all([starSub.close(), gtSub.close(), literalSub.close()])
  })

  it('rejects token injection attempts and invalid values on publish, subscribe, and subject', () => {
    const room = defineSubject('chat.room.{roomId}', natsCodecs.text)
    const invalidTokens = [
      'a.b',
      '*',
      '>',
      '',
      ' ',
      '\t',
      '\r\n',
      '\u0000',
      '\u001f',
      '\u007f',
      '\u0085',
      '\u00a0',
      '\u2028',
      '\u200b',
      123 as unknown as string,
    ]

    for (const badToken of invalidTokens) {
      expectTemplateError(() => room.subject({ roomId: badToken }), 'invalid-token')
      expectTemplateError(() => room.publish({ roomId: badToken }, 'hi'), 'invalid-token')
      expectTemplateError(() => room.subscribe({ roomId: badToken }), 'invalid-token')
    }
  })

  it('rejects wildcard publishing, invalid wildcard placement, and invalid wildcard arguments', () => {
    const concrete = defineSubject('chat.{tenantId}.{roomId}', natsCodecs.text)
    const literalStar = defineSubject('chat.*.{roomId}', natsCodecs.text)
    const literalTail = defineSubject('chat.{tenantId}.>', natsCodecs.text)

    expectTemplateError(() => literalStar.subject({ roomId: 'lobby' } as never), 'wildcard-publish')
    expectTemplateError(
      () => literalStar.publish({ roomId: 'lobby' } as never, 'hi'),
      'wildcard-publish'
    )
    expectTemplateError(() => literalTail.subject({ tenantId: 'acme' } as never), 'wildcard-publish')
    expectTemplateError(
      () => literalTail.publish({ tenantId: 'acme' } as never, 'hi'),
      'wildcard-publish'
    )

    expectTemplateError(
      () => concrete.subject({ tenantId: 'acme', roomId: wildcard('*') as unknown as string }),
      'wildcard-publish'
    )
    expectTemplateError(
      () => concrete.publish({ tenantId: 'acme', roomId: wildcard('>') as unknown as string }, 'hi'),
      'wildcard-publish'
    )

    expectTemplateError(
      () => concrete.subscribe({ tenantId: wildcard('>') as unknown as string, roomId: 'lobby' }),
      'invalid-wildcard'
    )
    expectTemplateError(
      () => literalTail.subscribe({ tenantId: wildcard('>') as unknown as string }),
      'invalid-wildcard'
    )
    expectTemplateError(() => wildcard('a' as '*'), 'invalid-wildcard')
    expectTemplateError(() => wildcard(null as unknown as '*'), 'invalid-wildcard')
  })

  it('rejects missing parameters and malformed templates', () => {
    const multi = defineSubject('chat.{tenantId}.{roomId}', natsCodecs.text)
    const protoParam = defineSubject('chat.{toString}', natsCodecs.text)

    expectTemplateError(() => multi.subject({ tenantId: 'acme' } as never), 'missing-parameter')
    expectTemplateError(
      () => multi.publish({ tenantId: 'acme', roomId: undefined as unknown as string }, 'hi'),
      'missing-parameter'
    )
    expectTemplateError(() => multi.subscribe(undefined as never), 'missing-parameter')
    expectTemplateError(() => protoParam.subject({} as never), 'missing-parameter')

    const invalidTemplates: unknown[] = [
      '',
      null,
      'chat.room 1',
      'chat\troom',
      'chat\u0000room',
      'chat\u0085room',
      'chat\u00a0room',
      'chat\u200broom',
      'chat\u2028room',
      '.chat',
      'chat.',
      'chat..room',
      'a.>.b',
      'foo-{id}',
      '{id}x',
      '{a}*',
      'a*',
      'a>b',
      '{}',
      '{123}',
      '{a-b}',
      'a.{b',
      'a.b}',
    ]

    for (const badTemplate of invalidTemplates) {
      expectTemplateError(() => defineSubject(badTemplate as never, natsCodecs.text), 'invalid-template')
    }

    expectTemplateError(
      () => defineSubject('chat.{id}.{id}' as never, natsCodecs.text),
      'duplicate-parameter'
    )
    expect(() => defineSubject('chat.{id}', null as never)).toThrow(TypeError)
  })

  it('enforces compile-time parameter and wildcard inference', () => {
    const multi = defineSubject('chat.{tenantId}.room.{roomId}', natsCodecs.json<RoomMessage>())
    const zero = defineSubject('chat.lobby', natsCodecs.text)
    const literalStar = defineSubject('chat.*.{roomId}', natsCodecs.text)
    const literalTail = defineSubject('chat.{tenantId}.>', natsCodecs.text)
    const literalOnly = defineSubject('chat.*', natsCodecs.text)

    // Valid calls
    const _concrete: string = multi.subject({ tenantId: 'acme', roomId: 'general' })
    const _pub: [string, Uint8Array, ...unknown[]] = multi.publish(
      { tenantId: 'acme', roomId: 'general' },
      { sender: 'ada', text: 'hi' }
    )
    const _subStar = multi.subscribe({ tenantId: wildcard('*'), roomId: wildcard('*') })
    const _subTail = multi.subscribe({ tenantId: 'acme', roomId: wildcard('>') })
    const _zeroPub = zero.publish({}, 'ok')
    const _literalSub = literalStar.subscribe({ roomId: 'lobby' })
    const _literalOnlySub = literalOnly.subscribe({})
    const prefix: string = 'tenant'
    const _prefixed: string = defineSubject(`${prefix}.room.{roomId}`, natsCodecs.text).subject({
      roomId: 'general',
    })
    // Long templates must not hit TypeScript's recursion limit (TS2589).
    const deep = defineSubject(
      'a.b.c.d.e.f.g.h.i.j.k.l.m.n.o.p.q.r.s.t.u.v.w.x.y.z.a.b.c.d.e.f.g.h.i.j.k.l.m.n.o.p.q.r.s.t.u.v.w.x.y.z.{id}',
      natsCodecs.text
    )
    const _deep: string = deep.subject({ id: 'x' })
    void [_concrete, _pub, _subStar, _subTail, _zeroPub, _literalSub, _literalOnlySub, _prefixed]
    void _deep

    const typeChecks = () => {
      // @ts-expect-error missing roomId
      multi.publish({ tenantId: 'acme' }, { sender: 'ada', text: 'hi' })

      // @ts-expect-error unknown parameter
      multi.subject({ tenantId: 'acme', roomId: 'general', extra: 'no' })

      // @ts-expect-error wildcard disallowed on publish
      multi.publish({ tenantId: 'acme', roomId: wildcard('*') }, { sender: 'ada', text: 'hi' })

      // @ts-expect-error '>' disallowed on non-final parameter
      multi.subscribe({ tenantId: wildcard('>'), roomId: 'general' })

      // @ts-expect-error unexpected parameter on zero-param template
      zero.subject({ roomId: 'general' })

      const runtimeTemplate: string = 'chat.{roomId}'
      // @ts-expect-error a plain string template cannot infer its parameters
      defineSubject(runtimeTemplate, natsCodecs.text)

      // @ts-expect-error duplicate parameter names
      defineSubject('chat.{roomId}.{roomId}', natsCodecs.text)

      // @ts-expect-error parameter must be a whole token
      defineSubject('chat.{roomId}x', natsCodecs.text)

      // @ts-expect-error parameter must be a whole token
      defineSubject('chat.room-{roomId}', natsCodecs.text)

      // @ts-expect-error empty parameter name
      defineSubject('chat.{}', natsCodecs.text)

      // @ts-expect-error a literal '*' template has no concrete subject
      literalStar.publish({ roomId: 'lobby' }, 'hi')

      // @ts-expect-error a literal '>' template has no concrete subject
      literalTail.subject({ tenantId: 'acme' })

      // @ts-expect-error a literal '*' template has no concrete subject, even with no parameters
      literalOnly.subject({})

      // @ts-expect-error an interpolated segment must not hide a literal wildcard
      defineSubject(`${prefix}.*.{roomId}`, natsCodecs.text).publish({ roomId: 'lobby' }, 'hi')

      // @ts-expect-error an interpolated segment must not hide a partial-token parameter
      defineSubject(`${prefix}.{roomId}x`, natsCodecs.text)

      const wildcardUnion = 'chat.lobby.msg' as 'chat.*.msg' | 'chat.lobby.msg'
      // @ts-expect-error one member of a union template has a literal wildcard
      defineSubject(wildcardUnion, natsCodecs.text).publish({}, 'hi')

      const partialUnion = 'chat.{id}' as 'chat.{id}' | 'chat.{id}x'
      // @ts-expect-error one member of a union template has a partial-token parameter
      defineSubject(partialUnion, natsCodecs.text)

      const duplicateUnion = 'chat.{id}' as 'chat.{id}' | 'chat.{id}.{id}'
      // @ts-expect-error one member of a union template repeats a parameter
      defineSubject(duplicateUnion, natsCodecs.text)
    }
    void typeChecks
  })
})
