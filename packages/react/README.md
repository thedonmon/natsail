# @natsail/react

`@natsail/react` provides a NATSail provider, runtime status hooks, session selectors, Core hooks, JetStream hooks, and serial reducer hooks.

```sh
pnpm add react @natsail/core @natsail/session @natsail/jetstream @natsail/react
```

`NatsProvider` owns neither the runtime nor the session registry. The application closes both objects. `NatsManagedProvider` is the ownership-safe alternative: it creates both after commit, reuses the resource during React Strict Mode effect replay, and closes it after final unmount. `fallback` renders until the resource exists, and `onCloseError` receives a failed close.

Default managed cleanup uses `closeNatsResources({ runtime, sessions })` from `@natsail/session` to start registry and runtime shutdown together so a pending session cannot postpone the runtime's deadline. Identity changes permit temporary overlap: the replacement starts without waiting for the previous resource to drain. A custom resource `close()` overrides this behavior and remains responsible for both lifetimes; it can delegate to the same helper. See the [lifecycle upgrade notes](https://github.com/thedonmon/natsail/blob/main/docs/UPGRADING-LIFECYCLE.md).

```tsx
<NatsManagedProvider
  identity={accountId}
  create={() => ({
    runtime: createNatsRuntime(runtimeOptions),
    sessions: createSessionRegistry({ idleCloseMs: 250 }),
  })}
>
  <App />
</NatsManagedProvider>
```

Session hooks render on the next animation frame by default. `useNatsSession()`, `useNatsSessionSelector()`, the Core hooks and `useNatsJetStreamSubscription()` take a last `{ notifications }` argument: `'animation-frame'` (the default), `'microtask'` or `'immediate'`. A frame always renders the latest snapshot. Session error, close and restart, and the first value after the session goes live, render right away. Pass `'immediate'` when every message must commit on its own.

```tsx
const snapshot = useNatsCoreSubscription('orders', { subject: 'orders.>', codec }, { notifications: 'immediate' })
```

`useNatsJetStreamSubscription()` opens one registry-shared, checkpointed JetStream source. To select from a source, call `useNatsSessionSelector(key, createJetStreamSessionSource(runtime, options), selector)`.

`useNatsJetStreamReducer()` accepts a validated reducing definition and returns its atomic replay/live snapshot. `useNatsJetStreamReducerSelector()` can schedule React notifications immediately, in a microtask, or on the next animation frame (the default for both reducer hooks, set with `notifications`). The underlying session still reduces every delivery serially; only rendering is coalesced.

Both reducer hooks also accept the shared `batchPolicy` and an optional `NatsailScheduler`. Count, byte, and time bounds affect React notification delivery only, and the counts start again after every render flush. Session error, close, and restart, replay and recovery phase changes, and the first live state render right away; later live states are coalesced.

## Replay progress

A long replay shows nothing until it catches up. To show how far it has got, set `replayProgressMs` on the reducing definition and read progress with `useNatsJetStreamReplayProgress()`:

```ts
const definition = defineReducingJetStreamSession(runtime, 'chat:42', { ...options, replayProgressMs: 150 }, reducer)

function ReplayBar() {
  const progress = useNatsJetStreamReplayProgress(definition)
  if (!progress) return null
  return <progress value={progress.delivered} max={progress.delivered + progress.remaining} />
}
```

The hook returns `{ delivered, remaining }` while the session builds state, including a rebuild and a resume, and `undefined` otherwise. It re-renders at most once per `replayProgressMs`. Progress never re-renders `useNatsJetStreamReducer()` or `useNatsJetStreamReducerSelector()`: they keep their last result until the state, phase, or cursor changes. A paused or hidden panel that is reacquired keeps its last state on screen, and the progress hook shows the new session's progress over it. Progress moves once per replayed batch, so animate the bar if you want it smooth.

If `sizeOf` returns a negative or non-finite number, or a live state is larger than `maxBytes`, only that hook fails: it returns an `error` snapshot with the `TypeError` or `NatsailBatchItemTooLargeError` until its key changes or it remounts. The shared session and other hooks keep running.

## Pausing hidden pages

An app with many chats can stop paying for sessions nobody is looking at. There are two ways to release a session, and a hook can use both:

- `pauseWhenHidden` releases sessions when the whole browser tab is hidden, because the user switched tabs or minimized the window.
- `paused` releases one hook's session while your app says so, for example a chat panel that is mounted but not selected, or a conversation in a sidebar list.

Pass `pauseWhenHidden: { afterMs }` to `NatsProvider` or `NatsManagedProvider` to set a default for every session hook below it. Each session hook also takes `pauseWhenHidden` in its options argument, as `{ afterMs }` or as `false` to keep that hook's session while the page is hidden. It is off unless you set it.

```tsx
<NatsProvider runtime={runtime} sessions={sessions} pauseWhenHidden={{ afterMs: 30_000 }}>
  <Conversations />
</NatsProvider>

// This hook keeps its session while the page is hidden.
const presence = useNatsCoreSubscription('presence', presenceOptions, { pauseWhenHidden: false })
```

After `document.visibilityState` has been `hidden` for `afterMs`, the hook releases its session handle and keeps returning its last snapshot. When the page is visible again, the hook acquires the session again. It keeps returning the last snapshot until the reacquired session has a value, or a reducer session has caught up, or the session fails. If the page is visible again before `afterMs` ends, nothing is released.

The hook only gives up its own reference. The registry still decides when the physical source closes: it stays open while another hook holds the key, and it closes `idleCloseMs` after the last reference is released.

What the page receives when it comes back depends on the source:

- A JetStream session with a `resume` checkpoint store, such as `createIndexedDbCheckpointStore()`, continues after its saved cursor. It receives only the messages it missed, with no gap and no repeat.
- A reducing JetStream session rebuilds its state from its configured start. Nothing is lost or applied twice, but the whole retained history is replayed.
- A session from a registry created with `retain`, whose source is resumable, such as one built with `createResumableReducingSessionSource()`, shows its kept value from the hook's first render, even in a newly mounted component, and resumes after its checkpoint. Nothing is replayed from the start and the panel never shows an empty state. See [keeping closed sessions](https://github.com/thedonmon/natsail/blob/main/packages/session/README.md#keeping-closed-sessions-to-resume). Pass a definition with a contract; a bare key is never kept.
- A Core subscription, or any other source without a checkpoint, misses every message published while it was released. That is fine for presence, typing indicators and other live state. Do not use it for chat history or anything else where a missed message matters.

Through `@natsail/browser-broker`, a hidden tab detaches its leases the same way. With a registry that has `retain` and a resumable source, a returning tab continues after the cursor it kept; see [leaving and returning](https://github.com/thedonmon/natsail/blob/main/packages/browser-broker/README.md#leaving-and-returning).

For chats inside one page, pass `paused` in the hook's options. While it is true the hook releases its session handle and keeps returning its last snapshot, exactly as above. When it turns false, the hook acquires the session again:

```tsx
// `definition` comes from defineWindowedJetStreamSession() or another reducing definition.
function ChatPanel({ definition, selected }: { definition: ChatDefinition; selected: boolean }) {
  const chat = useNatsJetStreamReducer(definition, { paused: !selected })
  // ...
}
```

The same rules apply to what the panel receives when it resumes. A windowed JetStream session from `defineWindowedJetStreamSession()` with `start: 'tail'` comes back with only the last messages of the chat, so selecting a chat again stays cheap however long its history is.

If the session fails while this hook has released it, because another hook kept the session open, the hook shows the error when the page is visible again and it acquires the session.

`useNatsConnection()` follows the runtime-owned connection for advanced nats.js operations without adding an application connection effect.

`useNatsJetStreamProcessor()` owns one explicit-ack processor lease. Pass `null` options to disable it without conditionally calling a hook; change the key when its consumer configuration changes. A replacement waits for the previous lease to close, so an owned consumer cannot be recreated while its prior lease is still deleting it. When processor recovery is enabled, the hook reports `reconnecting` and the restart count without requiring a React remount. It renders only when the phase, restart count or error changes, not on every delivery and acknowledgement.

See the [NATSail README](https://github.com/thedonmon/natsail#shared-session-adapters) for React examples.

## License

Apache-2.0
