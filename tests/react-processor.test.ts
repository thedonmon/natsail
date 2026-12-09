/** @vitest-environment jsdom */

import { act, createElement, Profiler } from 'react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import type {
  JetStreamProcessingDelivery,
  JetStreamProcessorInspection,
  JetStreamProcessorLease,
} from '@natsail/jetstream'
import { useNatsJetStreamProcessor } from '@natsail/react'

import { renderInProvider } from './fixtures/fakes'

const mocks = vi.hoisted(() => ({
  processJetStream: vi.fn(),
}))

vi.mock('@natsail/jetstream', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@natsail/jetstream')>()),
  processJetStream: mocks.processJetStream,
}))

describe('React explicit-ack processor adapter', () => {
  beforeEach(() => mocks.processJetStream.mockReset())

  it('stays closed while options are disabled and starts when options become available', async () => {
    const close = vi.fn(async () => undefined)
    mocks.processJetStream.mockReturnValue(processorLease(close))

    function ProcessorProbe({ enabled }: { enabled: boolean }) {
      const snapshot = useNatsJetStreamProcessor(
        'optional-processor',
        enabled
          ? {
              stream: 'EVENTS',
              consumer: { mode: 'owned', name: 'optional_processor' },
              filter: 'events.>',
              start: 'all',
              decode: () => 'decoded',
            }
          : null,
        async () => undefined
      )
      return createElement('output', null, snapshot.phase)
    }

    const view = await renderInProvider(createElement(ProcessorProbe, { enabled: false }))
    expect(mocks.processJetStream).not.toHaveBeenCalled()
    expect(view.container.textContent).toBe('closed')

    await view.render(createElement(ProcessorProbe, { enabled: true }))
    expect(mocks.processJetStream).toHaveBeenCalledOnce()
    expect(view.container.textContent).toBe('live')

    await view.unmount()
    expect(close).toHaveBeenCalledOnce()
    await view.sessions.close()
  })

  it('owns one processor lease and closes it after unmount', async () => {
    let deliver!: (delivery: JetStreamProcessingDelivery<string>) => Promise<void>
    let closeLease!: () => void
    const closed = new Promise<void>((resolve) => {
      closeLease = resolve
    })
    const close = vi.fn(async () => closeLease())
    mocks.processJetStream.mockImplementation(
      (_runtime, _options, handler): JetStreamProcessorLease => {
        deliver = handler
        return processorLease(close, closed)
      }
    )
    const received: string[] = []

    function ProcessorProbe() {
      const snapshot = useNatsJetStreamProcessor(
        'react-processor',
        {
          stream: 'EVENTS',
          consumer: { mode: 'owned', name: 'react_processor' },
          filter: 'events.>',
          start: 'all',
          decode: () => 'decoded',
        },
        async (delivery) => {
          received.push(delivery.value)
        }
      )
      return createElement('output', null, snapshot.phase)
    }

    const view = await renderInProvider(createElement(ProcessorProbe))

    expect(mocks.processJetStream).toHaveBeenCalledOnce()
    expect(view.container.textContent).toBe('live')
    await act(async () => {
      await deliver({
        value: 'processed',
        subject: 'events.processed',
        cursor: { stream: 'EVENTS', sequence: 1 },
        redelivered: false,
        deliveryAttempt: 1,
      })
    })
    expect(received).toEqual(['processed'])

    await view.unmount()
    expect(close).toHaveBeenCalledOnce()
    await view.sessions.close()
  })

  it('waits for the previous lease to close before replacing its key', async () => {
    let finishFirstClose!: () => void
    const firstClose = new Promise<void>((resolve) => {
      finishFirstClose = resolve
    })
    const closeFirst = vi.fn(() => firstClose)
    const closeSecond = vi.fn(async () => undefined)
    mocks.processJetStream
      .mockReturnValueOnce(processorLease(closeFirst))
      .mockReturnValueOnce(processorLease(closeSecond))

    function ProcessorProbe({ processorKey }: { processorKey: string }) {
      const snapshot = useNatsJetStreamProcessor(
        processorKey,
        {
          stream: 'EVENTS',
          consumer: { mode: 'owned', name: 'replaceable_processor' },
          filter: 'events.>',
          start: 'all',
          decode: () => 'decoded',
        },
        async () => undefined
      )
      return createElement('output', null, snapshot.phase)
    }

    const view = await renderInProvider(createElement(ProcessorProbe, { processorKey: 'first' }))
    expect(mocks.processJetStream).toHaveBeenCalledOnce()

    await view.render(createElement(ProcessorProbe, { processorKey: 'second' }))
    expect(closeFirst).toHaveBeenCalledOnce()
    expect(mocks.processJetStream).toHaveBeenCalledOnce()
    expect(view.container.textContent).toBe('connecting')

    await act(async () => {
      finishFirstClose()
      await firstClose
      await Promise.resolve()
    })
    expect(mocks.processJetStream).toHaveBeenCalledTimes(2)
    expect(view.container.textContent).toBe('live')

    await view.unmount()
    expect(closeSecond).toHaveBeenCalledOnce()
    await view.sessions.close()
  })

  it('reports processor recovery without remounting the hook', async () => {
    let inspection = processorInspection()
    const listeners = new Set<() => void>()
    const close = vi.fn(async () => undefined)
    mocks.processJetStream.mockReturnValue({
      ready: Promise.resolve(),
      closed: new Promise(() => undefined),
      close,
      inspect: () => inspection,
      subscribe: (listener: () => void) => {
        listeners.add(listener)
        return () => listeners.delete(listener)
      },
    })

    function ProcessorProbe() {
      const snapshot = useNatsJetStreamProcessor(
        'recovering-processor',
        {
          stream: 'EVENTS',
          consumer: { mode: 'owned', name: 'recovering_processor' },
          filter: 'events.>',
          start: 'all',
          recovery: {},
          decode: () => 'decoded',
        },
        async () => undefined
      )
      return createElement('output', null, `${snapshot.phase}:${snapshot.restarts}`)
    }

    const view = await renderInProvider(createElement(ProcessorProbe))
    expect(view.container.textContent).toBe('live:0')

    await act(async () => {
      inspection = processorInspection({
        phase: 'reconnecting',
        restarts: 1,
        error: new Error('connection lost'),
      })
      for (const listener of listeners) listener()
    })
    expect(view.container.textContent).toBe('reconnecting:1')

    await view.unmount()
    expect(close).toHaveBeenCalledOnce()
    await view.sessions.close()
  })

  it('commits when phase, restarts or error change, not on every delivery notification', async () => {
    let inspection = processorInspection()
    const listeners = new Set<() => void>()
    mocks.processJetStream.mockReturnValue({
      ready: Promise.resolve(),
      closed: new Promise(() => undefined),
      close: async () => undefined,
      inspect: () => inspection,
      subscribe: (listener: () => void) => {
        listeners.add(listener)
        return () => listeners.delete(listener)
      },
    })
    const notify = (patch: Partial<JetStreamProcessorInspection>) =>
      act(async () => {
        inspection = processorInspection({ ...inspection, ...patch })
        for (const listener of listeners) listener()
      })
    let commits = 0

    function ProcessorProbe() {
      const snapshot = useNatsJetStreamProcessor(
        'quiet-processor',
        {
          stream: 'EVENTS',
          consumer: { mode: 'owned', name: 'quiet_processor' },
          filter: 'events.>',
          start: 'all',
          decode: () => 'decoded',
        },
        async () => undefined
      )
      const error = snapshot.error instanceof Error ? `:${snapshot.error.message}` : ''
      return createElement('output', null, `${snapshot.phase}:${snapshot.restarts}${error}`)
    }

    const view = await renderInProvider(
      createElement(Profiler, { id: 'processor', onRender: () => (commits += 1) }, createElement(ProcessorProbe))
    )
    expect(view.container.textContent).toBe('live:0')
    const commitsBeforeDeliveries = commits

    // The processor notifies once on delivery and once on acknowledgement.
    for (let sequence = 1; sequence <= 1_000; sequence += 1) {
      await notify({ pendingAcknowledgements: 1, delivered: { consumer: sequence, stream: sequence } })
      await notify({ pendingAcknowledgements: 0, acknowledged: { consumer: sequence, stream: sequence } })
    }
    expect(commits - commitsBeforeDeliveries).toBe(0)

    await notify({ phase: 'error', error: new Error('handler failed') })
    expect(view.container.textContent).toBe('error:0:handler failed')
    expect(commits - commitsBeforeDeliveries).toBe(1)

    await notify({ restarts: 1 })
    expect(view.container.textContent).toBe('error:1:handler failed')

    await notify({ error: new Error('handler failed again') })
    expect(view.container.textContent).toBe('error:1:handler failed again')
    expect(commits - commitsBeforeDeliveries).toBe(3)

    await view.unmount()
    await view.sessions.close()
  })
})

function processorLease(
  close: () => Promise<void>,
  closed: Promise<void> = new Promise(() => undefined)
): JetStreamProcessorLease {
  return {
    ready: Promise.resolve(),
    closed,
    close,
    inspect: () => processorInspection(),
    subscribe: () => () => undefined,
  }
}

function processorInspection(
  patch: Partial<JetStreamProcessorInspection> = {}
): JetStreamProcessorInspection {
  return {
    phase: 'live',
    restarts: 0,
    stream: 'EVENTS',
    consumer: { name: 'processor', mode: 'owned', owned: true },
    pendingAcknowledgements: 0,
    pendingMessages: 0,
    delivered: { consumer: 0, stream: 0 },
    acknowledged: { consumer: 0, stream: 0 },
    redeliveries: 0,
    paused: false,
    desired: {
      durableName: 'processor',
      deliveryKind: 'pull',
      ackPolicy: 'explicit',
      deliverPolicy: 'all',
      replayPolicy: 'instant',
      filters: ['events.>'],
    },
    ...patch,
  }
}
