import { describe, expect, it, vi } from 'vitest'

import {
  createNatsRuntime,
  natsCodecs,
  NatsRuntimeRequestAbortedError,
  requestMany,
} from '@natsail/core'

describe('runtime request pre-connect validation', () => {
  it('does not connect when request or requestMany is already aborted', async () => {
    const connect = vi.fn()
    const runtime = createNatsRuntime({ connect })
    const controller = new AbortController()
    controller.abort()

    await expect(
      runtime.request({
        subject: 'operations.cancelled',
        signal: controller.signal,
        decode: () => 'unreachable',
      })
    ).rejects.toMatchObject({
      name: 'NatsRuntimeRequestAbortedError',
      code: 'request-aborted',
    })

    const iterable = requestMany(runtime, {
      subject: 'operations.cancelled',
      maxResponses: 5,
      signal: controller.signal,
      decode: () => 'unreachable',
    })
    await expect(
      (async () => {
        for await (const _ of iterable) {
          // Unreachable
        }
      })()
    ).rejects.toBeInstanceOf(NatsRuntimeRequestAbortedError)

    expect(connect).not.toHaveBeenCalled()
    await runtime.close()
  })

  it('rejects invalid request options before connecting', async () => {
    const connect = vi.fn()
    const runtime = createNatsRuntime({ connect })

    await expect(runtime.request({ subject: '', decode: () => undefined })).rejects.toThrow(
      'subject'
    )
    await expect(
      runtime.request({ subject: 'operations.check', timeoutMs: 0, decode: () => undefined })
    ).rejects.toThrow('timeoutMs')

    expect(connect).not.toHaveBeenCalled()
    await runtime.close()
  })

  it.each([
    {
      label: 'empty subject',
      options: { subject: '', maxResponses: 2, codec: natsCodecs.text },
      errorType: TypeError,
      message: 'subject',
    },
    {
      label: 'maxResponses = 0',
      options: { subject: 'ops.scatter', maxResponses: 0, codec: natsCodecs.text },
      errorType: RangeError,
      message: 'maxResponses',
    },
    {
      label: 'maxResponses = -1',
      options: { subject: 'ops.scatter', maxResponses: -1, codec: natsCodecs.text },
      errorType: RangeError,
      message: 'maxResponses',
    },
    {
      label: 'maxResponses = 1.5',
      options: { subject: 'ops.scatter', maxResponses: 1.5, codec: natsCodecs.text },
      errorType: RangeError,
      message: 'maxResponses',
    },
    {
      label: 'timeoutMs = 0',
      options: { subject: 'ops.scatter', maxResponses: 2, timeoutMs: 0, codec: natsCodecs.text },
      errorType: RangeError,
      message: 'timeoutMs',
    },
    {
      label: 'stallMs <= 0',
      options: {
        subject: 'ops.scatter',
        maxResponses: 2,
        timeoutMs: 500,
        stallMs: 0,
        codec: natsCodecs.text,
      },
      errorType: RangeError,
      message: 'stallMs',
    },
    {
      label: 'stallMs >= timeoutMs',
      options: {
        subject: 'ops.scatter',
        maxResponses: 2,
        timeoutMs: 500,
        stallMs: 500,
        codec: natsCodecs.text,
      },
      errorType: RangeError,
      message: 'stallMs',
    },
    {
      label: 'stallMs >= default timeoutMs',
      options: {
        subject: 'ops.scatter',
        maxResponses: 2,
        stallMs: 5_000,
        codec: natsCodecs.text,
      },
      errorType: RangeError,
      message: 'stallMs',
    },
    {
      label: 'non-function until',
      options: {
        subject: 'ops.scatter',
        maxResponses: 2,
        until: 'not-a-fn',
        codec: natsCodecs.text,
      },
      errorType: TypeError,
      message: 'until',
    },
  ])(
    'synchronously rejects invalid requestMany options ($label) before connecting',
    async ({ options, errorType, message }) => {
      const connect = vi.fn()
      const runtime = createNatsRuntime({ connect })

      expect(() => requestMany(runtime, options as never)).toThrow(errorType)
      expect(() => requestMany(runtime, options as never)).toThrow(message)
      expect(connect).not.toHaveBeenCalled()
      await runtime.close()
    }
  )

  it('requires exactly one codec or raw-message decoder before connecting', async () => {
    const connect = vi.fn()
    const runtime = createNatsRuntime({ connect })

    await expect(runtime.request({ subject: 'operations.missing' } as never)).rejects.toThrow(
      'exactly one codec or decode function'
    )
    await expect(
      runtime.request({
        subject: 'operations.ambiguous',
        codec: natsCodecs.text,
        decode: () => 'ambiguous',
      } as never)
    ).rejects.toThrow('exactly one codec or decode function')

    expect(() => requestMany(runtime, { subject: 'ops.missing', maxResponses: 2 } as never)).toThrow(
      'exactly one codec or decode function'
    )
    expect(() =>
      requestMany(runtime, {
        subject: 'ops.ambiguous',
        maxResponses: 2,
        codec: natsCodecs.text,
        decode: () => 'ambiguous',
      } as never)
    ).toThrow('exactly one codec or decode function')

    expect(() =>
      runtime.subscribe({ subject: 'events.missing' } as never, async () => undefined)
    ).toThrow('exactly one codec or decode function')
    expect(() =>
      runtime.subscribe(
        {
          subject: 'events.ambiguous',
          codec: natsCodecs.text,
          decode: () => 'ambiguous',
        } as never,
        async () => undefined
      )
    ).toThrow('exactly one codec or decode function')
    expect(connect).not.toHaveBeenCalled()
    await runtime.close()
  })
})
