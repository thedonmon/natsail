/** @vitest-environment jsdom */

import { act, createElement, Fragment } from 'react'
import { expect, it } from 'vitest'

import {
  useNatsJetStreamReducer,
  useNatsJetStreamReducerSelector,
  useNatsJetStreamReplayProgress,
} from '@natsail/react'
import { defineSession, type SessionSource } from '@natsail/session'
import type { JetStreamStateSnapshot } from '@natsail/jetstream'

import { renderInProvider } from './fixtures/fakes'

type Snapshot = JetStreamStateSnapshot<readonly number[]>

/** Every start opens a fresh ready lease; deliveries go to the newest one. */
function snapshots(key: string) {
  let accept!: (value: Snapshot) => Promise<void>
  const source: SessionSource<Snapshot> = (next) => {
    accept = next
    return {
      ready: Promise.resolve(),
      closed: new Promise<void>(() => undefined),
      close: async () => undefined,
    }
  }
  return {
    definition: defineSession({ key, contract: 'replay-progress:v1', source }),
    deliver: (value: Snapshot) => act(async () => void (await accept(value))),
  }
}

const replaying = (data: readonly number[], delivered = 0, remaining?: number): Snapshot => ({
  phase: 'replaying',
  data,
  restarts: 0,
  replay: { delivered, ...(remaining === undefined ? {} : { remaining }) },
})
const live = (data: readonly number[]): Snapshot => ({
  phase: 'live',
  data,
  restarts: 0,
  replay: { delivered: data.length, remaining: 0 },
})

interface ViewProps {
  definition: ReturnType<typeof snapshots>['definition']
  renders: { state: number; selected: number }
  paused: boolean
}

function State({ definition, renders, paused }: ViewProps) {
  renders.state += 1
  const data = useNatsJetStreamReducer(definition, { notifications: 'immediate', paused }).value
    ?.data
  return createElement('output', null, `state:${data?.join(',') ?? ''}|`)
}

function Selected({ definition, renders, paused }: ViewProps) {
  renders.selected += 1
  const snapshot = useNatsJetStreamReducerSelector(definition, (s) => s, Object.is, {
    notifications: 'immediate',
    paused,
  })
  return createElement('output', null, `selected:${snapshot.value?.phase ?? ''}|`)
}

function Progress({ definition, paused }: ViewProps) {
  const progress = useNatsJetStreamReplayProgress(definition, { notifications: 'immediate', paused })
  const text = progress ? `${progress.delivered}/${progress.delivered + progress.remaining}` : '-'
  return createElement('output', null, `progress:${text}`)
}

function Views(props: Omit<ViewProps, 'paused'> & { paused?: boolean }) {
  const view = { ...props, paused: props.paused ?? false }
  return createElement(
    Fragment,
    null,
    createElement(State, view),
    createElement(Selected, view),
    createElement(Progress, view)
  )
}

it('renders replay progress without re-rendering the hooks that read state', async () => {
  const chat = snapshots('chat:progress')
  const renders = { state: 0, selected: 0 }
  const view = await renderInProvider(createElement(Views, { definition: chat.definition, renders }))
  const empty: readonly number[] = []
  await chat.deliver(replaying(empty))
  expect(view.container.textContent).toBe('state:|selected:replaying|progress:-')
  const before = { ...renders }

  await chat.deliver(replaying(empty, 10, 30))
  expect(view.container.textContent).toBe('state:|selected:replaying|progress:10/40')
  await chat.deliver(replaying(empty, 25, 15))
  expect(view.container.textContent).toBe('state:|selected:replaying|progress:25/40')
  // Even a selector that takes the whole snapshot is not handed a progress-only change.
  expect(renders).toEqual(before)

  await chat.deliver(live([1, 2]))
  expect(view.container.textContent).toBe('state:1,2|selected:live|progress:-')
  await view.unmount()
})

it('shows a reacquired session’s progress over the state it keeps on screen', async () => {
  const chat = snapshots('chat:held-progress')
  const renders = { state: 0, selected: 0 }
  const panel = (paused: boolean) =>
    createElement(Views, { definition: chat.definition, renders, paused })
  const view = await renderInProvider(panel(false))
  await chat.deliver(live([1]))

  await view.render(panel(true))
  await view.render(panel(false))
  const empty: readonly number[] = []
  await chat.deliver(replaying(empty))
  expect(view.container.textContent).toBe('state:1|selected:live|progress:-')
  await chat.deliver(replaying(empty, 3, 7))
  expect(view.container.textContent).toBe('state:1|selected:live|progress:3/10')

  await chat.deliver(live([1, 2]))
  expect(view.container.textContent).toBe('state:1,2|selected:live|progress:-')
  await view.unmount()
})
