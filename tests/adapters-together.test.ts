/** @vitest-environment jsdom */

import { Effect, Fiber, Stream } from 'effect'
import { act, createElement } from 'react'
import { describe, expect, it, vi } from 'vitest'

import { makeNatsail } from '@natsail/effect'
import { useNatsSession } from '@natsail/react'
import { observeNatsSessionValues } from '@natsail/rxjs'
import { createCoreSessionSource, createSessionRegistry, defineSession } from '@natsail/session'

import { renderInProvider, runtimeStub, subscribeStub } from './fixtures/fakes'

describe('Effect, React, and RxJS adapter composition', () => {
  it('shares one validated source across a Stream, hook, and Observable', async () => {
    const { subscribe, deliver, close } = subscribeStub<string>()
    const runtime = runtimeStub({ subscribe })
    const registry = createSessionRegistry()
    const rxValues: string[] = []
    const options = { subject: 'events.shared', decode: () => 'decoded' }
    const definition = defineSession({
      key: 'conversation:shared-adapters',
      contract: 'subject=events.shared;decoder=test',
      source: createCoreSessionSource(runtime, options),
    })
    const rxSubscription = observeNatsSessionValues(registry, definition).subscribe((value) =>
      rxValues.push(value)
    )
    const effectFiber = Effect.runFork(
      makeNatsail({ runtime, sessions: registry })
        .sessionValues(definition)
        .pipe(Stream.take(1), Stream.runCollect)
    )

    function Probe() {
      const snapshot = useNatsSession(definition)
      return createElement('output', null, snapshot.value ?? '')
    }

    const view = await renderInProvider(createElement(Probe), { runtime, sessions: registry })
    await vi.waitFor(() => expect(registry.inspect().sessions[0]?.references).toBe(3))
    expect(subscribe).toHaveBeenCalledOnce()

    await act(async () => deliver('hello'))
    expect(view.container.textContent).toBe('hello')
    expect(rxValues).toEqual(['hello'])
    expect(await Effect.runPromise(Fiber.join(effectFiber))).toEqual(['hello'])

    rxSubscription.unsubscribe()
    expect(close).not.toHaveBeenCalled()

    await view.unmount()
    await Promise.resolve()
    expect(close).toHaveBeenCalledOnce()
  })
})
