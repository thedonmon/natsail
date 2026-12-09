/** @vitest-environment jsdom */

import { createElement, Profiler } from 'react'
import { expect, it } from 'vitest'

import { createNatsRuntime, natsCodecs } from '@natsail/core'
import { useNatsSession } from '@natsail/react'
import { createCoreSessionSource } from '@natsail/session'

import { renderInProvider } from '../fixtures/fakes'
import { connectToTestNats, uniqueSubject } from './helpers.js'

it('renders a 1,000-message Core burst through useNatsSession in far fewer commits', async () => {
  const runtime = createNatsRuntime({ connect: connectToTestNats })
  const peer = await connectToTestNats()
  const subject = uniqueSubject('react.burst')
  const source = createCoreSessionSource(runtime, { subject, codec: natsCodecs.text })
  let commits = 0

  function BurstProbe() {
    const snapshot = useNatsSession('burst', source)
    return createElement('output', null, `${snapshot.phase}:${snapshot.value ?? ''}`)
  }

  const view = await renderInProvider(
    createElement(Profiler, { id: 'burst', onRender: () => (commits += 1) }, createElement(BurstProbe)),
    { runtime }
  )
  try {
    // Let React schedule real frames and commits, as in a browser.
    Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: false })
    await expect.poll(() => view.container.textContent).toBe('live:')
    const commitsBeforeBurst = commits

    for (let index = 1; index <= 1_000; index += 1) peer.publish(subject, String(index))
    await peer.flush()

    await expect.poll(() => view.container.textContent).toBe('live:1000')
    expect(commits - commitsBeforeBurst).toBeLessThan(50)
  } finally {
    Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true })
    await view.unmount()
    await view.sessions.close()
    await runtime.close()
    await peer.close()
  }
})
