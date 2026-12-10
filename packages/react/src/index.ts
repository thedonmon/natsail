import {
  createContext,
  createElement,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from 'react'

import type {
  CoreSubscriptionOptions,
  NatsailBatchPolicy,
  NatsailScheduler,
  NatsConnection,
  NatsRuntime,
  NatsRuntimeStatusEvent,
} from '@natsail/core'
import {
  classifyStateNotification,
  createNatsailBatchWindow,
  defineNatsailBatchPolicy,
  natsailDefaultScheduler,
} from '@natsail/core'
import {
  createJetStreamSessionSource,
  processJetStream,
  type JetStreamDelivery,
  type JetStreamProcessorHandler,
  type JetStreamProcessorLease,
  type JetStreamProcessorOptions,
  type JetStreamProcessorPhase,
  type JetStreamSessionSourceOptions,
  type JetStreamStateSnapshot,
} from '@natsail/jetstream'
import {
  closeNatsResources,
  createCoreSessionSource,
  createReducingSessionSource,
} from '@natsail/session'
import type {
  SessionReducer,
  SessionDefinition,
  SessionHandle,
  SessionRegistry,
  SessionSnapshot,
  SessionSource,
} from '@natsail/session'

const CONNECTING_SNAPSHOT: SessionSnapshot<never> = Object.freeze({
  phase: 'connecting',
  revision: 0,
  valueRevision: 0,
})

const IDLE_RUNTIME_STATUS: NatsRuntimeStatusEvent = Object.freeze({
  type: 'status',
  state: 'idle',
  at: 0,
})

interface NatsContextValue {
  runtime: NatsRuntime
  sessions: SessionRegistry
  pauseWhenHidden: PauseWhenHidden | undefined
}

/** Releases a session handle after the page has been hidden for `afterMs`. */
export interface PauseWhenHidden {
  readonly afterMs: number
}

export interface NatsProviderProps {
  children?: ReactNode
  runtime: NatsRuntime
  sessions: SessionRegistry
  /** Default for every session hook below this provider. Off when omitted. */
  pauseWhenHidden?: PauseWhenHidden | undefined
}

export interface NatsManagedResource {
  readonly runtime: NatsRuntime
  readonly sessions: SessionRegistry
  /** Overrides coordinated registry/runtime shutdown; custom cleanup owns both lifetimes. */
  close?(): Promise<void>
}

export interface NatsManagedProviderProps {
  children?: ReactNode
  /** Replaces the resource on change. The replacement may connect while its predecessor drains. */
  identity: string
  create(): NatsManagedResource
  fallback?: ReactNode
  onCloseError?(error: unknown): void
  /** Default for every session hook below this provider. Off when omitted. */
  pauseWhenHidden?: PauseWhenHidden | undefined
}

export type SessionNotificationMode = 'immediate' | 'microtask' | 'animation-frame'

export interface NatsSessionOptions {
  /** React notification scheduling; defaults to `'animation-frame'`. Phase changes render at once. */
  notifications?: SessionNotificationMode
  /**
   * Releases this hook's session handle once the page has been hidden for `afterMs` and acquires
   * it again when the page is visible. The hook keeps returning its last snapshot until the
   * reacquired session has a value or fails. Defaults to the provider's `pauseWhenHidden`;
   * `false` keeps the handle while hidden.
   */
  pauseWhenHidden?: PauseWhenHidden | false
  /**
   * Releases this hook's session handle while true, for example a chat panel that is mounted but
   * not selected, and acquires it again when false. The hook keeps returning its last snapshot
   * the same way as `pauseWhenHidden`.
   */
  paused?: boolean
}

export interface NatsJetStreamReducerOptions<State = unknown> extends NatsSessionOptions {
  /** React notification scheduling. Every delivery is still reduced serially. */
  notifications?: SessionNotificationMode
  /** Optional shared count/byte/time bounds for cumulative live notifications. */
  batchPolicy?: NatsailBatchPolicy<JetStreamStateSnapshot<State>>
  /** Host scheduler for deterministic time-bounded notifications. */
  scheduler?: NatsailScheduler
}

type ActiveSession<T> = {
  registry: SessionRegistry
  key: string
  handle: SessionHandle<T>
}

interface ResolvedSession<T> {
  registry: SessionRegistry
  key: string
  contract?: string
  source: SessionSource<T>
  /** The definition's `retain`, passed on to every acquire. */
  retain?: false
  /** The provider default, when the hook runs inside a provider. */
  pauseWhenHidden: PauseWhenHidden | undefined
}

interface SelectionFailure<T> {
  handle: SessionHandle<T>
  snapshot: SessionSnapshot<T>
}

interface SelectionCache<T, Selected> {
  snapshot: SessionSnapshot<T>
  selector: (snapshot: SessionSnapshot<T>) => Selected
  value: Selected
}

const NatsContext = createContext<NatsContextValue | null>(null)

/**
 * Supplies one runtime and session registry to a React tree.
 *
 * The provider owns neither object. The application remains responsible for
 * closing them after the tree no longer needs NATS.
 */
export function NatsProvider({ children, runtime, sessions, pauseWhenHidden }: NatsProviderProps) {
  const afterMs = pauseWhenHidden?.afterMs
  const value = useMemo(
    () => ({
      runtime,
      sessions,
      pauseWhenHidden: afterMs === undefined ? undefined : { afterMs: validPauseDelay(afterMs) },
    }),
    [runtime, sessions, afterMs]
  )
  return createElement(NatsContext.Provider, { value }, children)
}

/**
 * Creates and disposes one provider resource after commit. Development Strict
 * Mode effect replay reuses the same resource instead of closing it mid-remount.
 */
export function NatsManagedProvider(props: NatsManagedProviderProps) {
  return createElement(ManagedProviderInstance, { ...props, key: props.identity })
}

function ManagedProviderInstance({
  children,
  create,
  fallback = null,
  onCloseError,
  pauseWhenHidden,
}: NatsManagedProviderProps) {
  const createRef = useRef(create)
  const closeErrorRef = useRef(onCloseError)
  const resourceRef = useRef<NatsManagedResource | null>(null)
  const effectRun = useRef(0)
  const [resource, setResource] = useState<NatsManagedResource | null>(null)
  createRef.current = create
  closeErrorRef.current = onCloseError

  useEffect(() => {
    const run = ++effectRun.current
    const active = resourceRef.current ?? createRef.current()
    resourceRef.current = active
    setResource(active)

    return () => {
      queueMicrotask(() => {
        if (effectRun.current !== run || resourceRef.current !== active) return
        const close = active.close ? () => active.close!() : () => closeNatsResources(active)
        void Promise.resolve()
          .then(close)
          .catch((error) => closeErrorRef.current?.(error))
      })
    }
  }, [])

  if (!resource) return fallback
  return createElement(NatsProvider, {
    runtime: resource.runtime,
    sessions: resource.sessions,
    pauseWhenHidden,
    children,
  })
}

/** Returns the runtime supplied by the nearest NatsProvider. */
export function useNatsRuntime(): NatsRuntime {
  return useRequiredContext().runtime
}

export interface NatsConnectionSnapshot {
  connection: NatsConnection | null
  status: NatsRuntimeStatusEvent
  error?: unknown
}

/** Resolves and follows the runtime-owned connection for advanced nats.js operations. */
export function useNatsConnection(runtime?: NatsRuntime): NatsConnectionSnapshot {
  const context = useContext(NatsContext)
  const activeRuntime = runtime ?? context?.runtime
  if (!activeRuntime) {
    throw new Error('useNatsConnection requires a runtime or a NatsProvider')
  }
  const status = useNatsRuntimeStatus(activeRuntime)
  const [active, setActive] = useState<{
    runtime: NatsRuntime
    connection: NatsConnection | null
    error?: unknown
  } | null>(null)

  useEffect(() => {
    let cancelled = false
    if (status.state === 'closed') {
      setActive({ runtime: activeRuntime, connection: null })
      return () => {
        cancelled = true
      }
    }

    void activeRuntime.connection().then(
      (connection) => {
        if (!cancelled) setActive({ runtime: activeRuntime, connection })
      },
      (error) => {
        if (!cancelled) setActive({ runtime: activeRuntime, connection: null, error })
      }
    )

    return () => {
      cancelled = true
    }
  }, [activeRuntime, status.at, status.state])

  return {
    connection: active?.runtime === activeRuntime ? active.connection : null,
    status,
    ...(active?.runtime === activeRuntime && active.error !== undefined
      ? { error: active.error }
      : {}),
  }
}

/** Returns the session registry supplied by the nearest NatsProvider. */
export function useNatsSessionRegistry(): SessionRegistry {
  return useRequiredContext().sessions
}

/**
 * Reports the latest runtime connection state.
 *
 * Pass a runtime directly or omit it inside a NatsProvider.
 */
export function useNatsRuntimeStatus(runtime?: NatsRuntime): NatsRuntimeStatusEvent {
  const context = useContext(NatsContext)
  const activeRuntime = runtime ?? context?.runtime
  if (!activeRuntime) {
    throw new Error('useNatsRuntimeStatus requires a runtime or a NatsProvider')
  }

  const [active, setActive] = useState<{
    runtime: NatsRuntime
    status: NatsRuntimeStatusEvent
  } | null>(null)

  useEffect(() => {
    const iterator = activeRuntime.events[Symbol.asyncIterator]()
    let cancelled = false

    void (async () => {
      try {
        while (!cancelled) {
          const next = await iterator.next()
          if (next.done) return
          if (next.value.type === 'status') {
            setActive({ runtime: activeRuntime, status: next.value })
          }
        }
      } finally {
        await iterator.return?.()
      }
    })()

    return () => {
      cancelled = true
      void iterator.return?.()
    }
  }, [activeRuntime])

  return active && active.runtime === activeRuntime ? active.status : IDLE_RUNTIME_STATUS
}

export function useNatsSession<T>(
  definition: SessionDefinition<T>,
  options?: NatsSessionOptions
): SessionSnapshot<T>
export function useNatsSession<T>(
  registry: SessionRegistry,
  definition: SessionDefinition<T>,
  options?: NatsSessionOptions
): SessionSnapshot<T>
export function useNatsSession<T>(
  key: string,
  source: SessionSource<T>,
  options?: NatsSessionOptions
): SessionSnapshot<T>
export function useNatsSession<T>(
  registry: SessionRegistry,
  key: string,
  source: SessionSource<T>,
  options?: NatsSessionOptions
): SessionSnapshot<T>
/**
 * Acquires a keyed session after commit and exposes its immutable snapshot.
 *
 * The key identifies the source configuration. Change the key when the source
 * subject, decoder, credentials, or delivery policy changes.
 */
export function useNatsSession<T>(
  registryDefinitionOrKey: SessionRegistry | SessionDefinition<T> | string,
  definitionKeyOrSource?: SessionDefinition<T> | string | SessionSource<T> | NatsSessionOptions,
  sourceOrOptions?: SessionSource<T> | NatsSessionOptions,
  maybeOptions?: NatsSessionOptions
): SessionSnapshot<T> {
  const resolved = useResolvedSession(
    registryDefinitionOrKey,
    definitionKeyOrSource as SessionDefinition<T> | string | SessionSource<T>,
    sourceOrOptions as SessionSource<T>
  )
  const options = (
    isSessionDefinition(registryDefinitionOrKey)
      ? definitionKeyOrSource
      : typeof registryDefinitionOrKey !== 'string' && typeof definitionKeyOrSource === 'string'
        ? maybeOptions
        : sourceOrOptions
  ) as NatsSessionOptions | undefined
  return useSessionSelection(resolved, selectSnapshot, Object.is, {
    notifications: options?.notifications,
    pauseWhenHidden: options?.pauseWhenHidden,
    paused: options?.paused,
  })
}

/** Opens a shared Core NATS subscription through the nearest NatsProvider. */
export function useNatsCoreSubscription<T>(
  key: string,
  options: CoreSubscriptionOptions<T>,
  sessionOptions?: NatsSessionOptions
): SessionSnapshot<T> {
  const { runtime } = useRequiredContext()
  return useNatsSession(key, createCoreSessionSource(runtime, options), sessionOptions)
}

/** Opens one registry-shared checkpointed JetStream session through the nearest provider. */
export function useNatsJetStreamSubscription<T>(
  key: string,
  options: JetStreamSessionSourceOptions<T>,
  sessionOptions?: NatsSessionOptions
): SessionSnapshot<JetStreamDelivery<T>> {
  const { runtime } = useRequiredContext()
  return useNatsSession(key, createJetStreamSessionSource(runtime, options), sessionOptions)
}

/**
 * Renders one validated atomic replay/live reduced JetStream session. A snapshot that changes
 * only replay progress does not re-render it; read progress with `useNatsJetStreamReplayProgress`.
 */
export function useNatsJetStreamReducer<State>(
  definition: SessionDefinition<JetStreamStateSnapshot<State>>,
  options: NatsJetStreamReducerOptions<State> = {}
): SessionSnapshot<JetStreamStateSnapshot<State>> {
  const resolved = useResolvedSession(definition)
  const batchPolicy = useMemo(
    () => (options.batchPolicy ? defineNatsailBatchPolicy(options.batchPolicy) : undefined),
    [options.batchPolicy]
  )
  return useSessionSelection(resolved, selectSnapshot, Object.is, {
    notifications: options.notifications,
    pauseWhenHidden: options.pauseWhenHidden,
    paused: options.paused,
    batchPolicy,
    batchScheduler: options.scheduler,
    statePhase: true,
    ignoreProgress: true,
  })
}

/**
 * Selects one projection while preserving atomic replay and coalesced live renders. A snapshot
 * that changes only replay progress does not reach the selector.
 */
export function useNatsJetStreamReducerSelector<State, Selected>(
  definition: SessionDefinition<JetStreamStateSnapshot<State>>,
  selector: (snapshot: SessionSnapshot<JetStreamStateSnapshot<State>>) => Selected,
  isEqual: (previous: Selected, next: Selected) => boolean = Object.is,
  options: NatsJetStreamReducerOptions<State> = {}
): Selected {
  const resolved = useResolvedSession(definition)
  const batchPolicy = useMemo(
    () => (options.batchPolicy ? defineNatsailBatchPolicy(options.batchPolicy) : undefined),
    [options.batchPolicy]
  )
  return useSessionSelection(resolved, selector, isEqual, {
    notifications: options.notifications,
    pauseWhenHidden: options.pauseWhenHidden,
    paused: options.paused,
    batchPolicy,
    batchScheduler: options.scheduler,
    statePhase: true,
    ignoreProgress: true,
  })
}

/** How far a reducing session has got while it builds state. */
export interface NatsJetStreamReplayProgress {
  /** Deliveries folded into the state being built. */
  readonly delivered: number
  /** Deliveries the current consumer still holds from when it opened. */
  readonly remaining: number
}

/**
 * Returns replay progress while a reducing session defined with `replayProgressMs` builds state,
 * including a rebuild and a resume, and `undefined` otherwise. It re-renders only when progress
 * changes, at most once per `replayProgressMs`; the hooks that read the state do not re-render
 * for it.
 */
export function useNatsJetStreamReplayProgress<State>(
  definition: SessionDefinition<JetStreamStateSnapshot<State>>,
  options: NatsSessionOptions = {}
): NatsJetStreamReplayProgress | undefined {
  const resolved = useResolvedSession(definition)
  return useSessionSelection(resolved, selectReplayProgress, sameReplayProgress, {
    notifications: options.notifications,
    pauseWhenHidden: options.pauseWhenHidden,
    paused: options.paused,
    statePhase: true,
  })
}

export interface NatsJetStreamProcessorSnapshot {
  phase: JetStreamProcessorPhase
  /** Number of package-owned processor restarts. */
  restarts: number
  error?: unknown
}

/**
 * Owns one explicit-ack processor lease for the lifetime of `key`.
 * Change the key whenever the consumer configuration changes.
 */
export function useNatsJetStreamProcessor<T>(
  key: string,
  options: JetStreamProcessorOptions<T> | null,
  handler: JetStreamProcessorHandler<T>
): NatsJetStreamProcessorSnapshot {
  const { runtime } = useRequiredContext()
  const optionsRef = useRef(options)
  const handlerRef = useRef(handler)
  const closingRef = useRef<Promise<void>>(Promise.resolve())
  optionsRef.current = options
  handlerRef.current = handler
  const [active, setActive] = useState<{
    key: string
    snapshot: NatsJetStreamProcessorSnapshot
  } | null>(null)

  useEffect(() => {
    let cancelled = false
    let lease: JetStreamProcessorLease | undefined
    let unsubscribe: () => void = () => undefined

    if (optionsRef.current === null) {
      setActive({ key, snapshot: { phase: 'closed', restarts: 0 } })
      return () => {
        cancelled = true
      }
    }

    let published: NatsJetStreamProcessorSnapshot = { phase: 'connecting', restarts: 0 }
    // The lease notifies on every delivery and acknowledgement; render only what this hook returns.
    const publish = (snapshot: NatsJetStreamProcessorSnapshot) => {
      if (
        cancelled ||
        (snapshot.phase === published.phase &&
          snapshot.restarts === published.restarts &&
          Object.is(snapshot.error, published.error))
      ) {
        return
      }
      published = snapshot
      setActive({ key, snapshot })
    }
    setActive({ key, snapshot: published })

    const previousClose = closingRef.current
    const start = async () => {
      await previousClose
      if (cancelled || optionsRef.current === null) return

      try {
        lease = processJetStream(runtime, optionsRef.current, (delivery, context) =>
          handlerRef.current(delivery, context)
        )
      } catch (error) {
        publish({ phase: 'error', restarts: 0, error })
        return
      }

      const activeLease = lease
      const updateSnapshot = () => {
        if (cancelled) return
        const inspection = activeLease.inspect()
        publish({
          phase: inspection.phase,
          restarts: inspection.restarts,
          ...(inspection.error === undefined ? {} : { error: inspection.error }),
        })
      }
      const fail = (error: unknown) =>
        publish({ phase: 'error', restarts: activeLease.inspect().restarts, error })
      unsubscribe = activeLease.subscribe(updateSnapshot)
      updateSnapshot()

      void activeLease.ready.then(updateSnapshot, fail)
      void activeLease.closed.then(updateSnapshot, fail)
    }

    void start()

    return () => {
      cancelled = true
      unsubscribe()
      if (lease) closingRef.current = lease.close().catch(() => undefined)
    }
  }, [key, options !== null, runtime])

  if (options === null) return { phase: 'closed', restarts: 0 }
  return active?.key === key ? active.snapshot : { phase: 'connecting', restarts: 0 }
}

/**
 * Folds every Core NATS delivery into one shared session snapshot.
 *
 * Use this when React must render a collection or other accumulated state.
 * The reducer runs serially at the session boundary, so render coalescing does
 * not skip intermediate deliveries.
 */
export function useNatsCoreSubscriptionReducer<Value, State>(
  key: string,
  options: CoreSubscriptionOptions<Value>,
  initialState: () => State,
  reducer: SessionReducer<Value, State>,
  sessionOptions?: NatsSessionOptions
): SessionSnapshot<State> {
  const { runtime } = useRequiredContext()
  return useNatsSession(
    key,
    createReducingSessionSource(createCoreSessionSource(runtime, options), initialState, reducer),
    sessionOptions
  )
}

/** Selects state from a shared provider-backed Core NATS subscription. */
export function useNatsCoreSubscriptionSelector<T, Selected>(
  key: string,
  options: CoreSubscriptionOptions<T>,
  selector: (snapshot: SessionSnapshot<T>) => Selected,
  isEqual?: (previous: Selected, next: Selected) => boolean,
  sessionOptions?: NatsSessionOptions
): Selected {
  const { runtime } = useRequiredContext()
  return useNatsSessionSelector(
    key,
    createCoreSessionSource(runtime, options),
    selector,
    isEqual,
    sessionOptions
  )
}

export function useNatsSessionSelector<T, Selected>(
  key: string,
  source: SessionSource<T>,
  selector: (snapshot: SessionSnapshot<T>) => Selected,
  isEqual?: (previous: Selected, next: Selected) => boolean,
  options?: NatsSessionOptions
): Selected
export function useNatsSessionSelector<T, Selected>(
  registry: SessionRegistry,
  key: string,
  source: SessionSource<T>,
  selector: (snapshot: SessionSnapshot<T>) => Selected,
  isEqual?: (previous: Selected, next: Selected) => boolean,
  options?: NatsSessionOptions
): Selected
/** Selects session state and re-renders only when the selected value changes. */
export function useNatsSessionSelector<T, Selected>(
  registryOrKey: SessionRegistry | string,
  keyOrSource: string | SessionSource<T>,
  sourceOrSelector: SessionSource<T> | ((snapshot: SessionSnapshot<T>) => Selected),
  selectorOrIsEqual?:
    | ((snapshot: SessionSnapshot<T>) => Selected)
    | ((previous: Selected, next: Selected) => boolean),
  isEqualOrOptions?: ((previous: Selected, next: Selected) => boolean) | NatsSessionOptions,
  maybeOptions?: NatsSessionOptions
): Selected {
  const providerCall = typeof registryOrKey === 'string'
  const resolved = useResolvedSession(
    registryOrKey,
    keyOrSource,
    providerCall ? undefined : (sourceOrSelector as SessionSource<T>)
  )
  const selector = (providerCall ? sourceOrSelector : selectorOrIsEqual) as (
    snapshot: SessionSnapshot<T>
  ) => Selected
  const isEqual = (providerCall ? selectorOrIsEqual : isEqualOrOptions) as
    | ((previous: Selected, next: Selected) => boolean)
    | undefined
  const options = (providerCall ? isEqualOrOptions : maybeOptions) as NatsSessionOptions | undefined

  return useSessionSelection(resolved, selector, isEqual, {
    notifications: options?.notifications,
    pauseWhenHidden: options?.pauseWhenHidden,
    paused: options?.paused,
  })
}

function useRequiredContext(): NatsContextValue {
  const context = useContext(NatsContext)
  if (!context) {
    throw new Error('This hook requires a NatsProvider')
  }
  return context
}

function useResolvedSession<T>(
  registryDefinitionOrKey: SessionRegistry | SessionDefinition<T> | string,
  definitionKeyOrSource?: SessionDefinition<T> | string | SessionSource<T>,
  source?: SessionSource<T>
): ResolvedSession<T> {
  const context = useContext(NatsContext)

  if (isSessionDefinition(registryDefinitionOrKey)) {
    if (!context) {
      throw new Error('useNatsSession requires a SessionRegistry or a NatsProvider')
    }
    return {
      registry: context.sessions,
      key: registryDefinitionOrKey.key,
      contract: registryDefinitionOrKey.contract,
      source: registryDefinitionOrKey.source,
      ...(registryDefinitionOrKey.retain === false ? { retain: false as const } : {}),
      pauseWhenHidden: context.pauseWhenHidden,
    }
  }

  if (typeof registryDefinitionOrKey === 'string') {
    if (!context) {
      throw new Error('useNatsSession requires a SessionRegistry or a NatsProvider')
    }
    return {
      registry: context.sessions,
      key: registryDefinitionOrKey,
      source: definitionKeyOrSource as SessionSource<T>,
      pauseWhenHidden: context.pauseWhenHidden,
    }
  }

  if (isSessionDefinition(definitionKeyOrSource)) {
    return {
      registry: registryDefinitionOrKey,
      key: definitionKeyOrSource.key,
      contract: definitionKeyOrSource.contract,
      source: definitionKeyOrSource.source,
      ...(definitionKeyOrSource.retain === false ? { retain: false as const } : {}),
      pauseWhenHidden: context?.pauseWhenHidden,
    }
  }

  return {
    registry: registryDefinitionOrKey,
    key: definitionKeyOrSource as string,
    source: source!,
    pauseWhenHidden: context?.pauseWhenHidden,
  }
}

function isSessionDefinition<T>(value: unknown): value is SessionDefinition<T> {
  return (
    typeof value === 'object' &&
    value !== null &&
    'key' in value &&
    'contract' in value &&
    'source' in value
  )
}

interface SelectionNotifications<T> {
  notifications?: SessionNotificationMode | undefined
  /** Overrides the provider default; `undefined` inherits it. */
  pauseWhenHidden?: PauseWhenHidden | false | undefined
  paused?: boolean | undefined
  batchPolicy?: NatsailBatchPolicy<T> | undefined
  batchScheduler?: NatsailScheduler | undefined
  /** The session value is a JetStream state snapshot whose own phase is a notification boundary. */
  statePhase?: boolean
  /** Keeps the last selection over a JetStream state snapshot that changes only replay progress. */
  ignoreProgress?: boolean
}

function useSessionSelection<T, Selected>(
  { registry, key, contract, source, retain, pauseWhenHidden: providerPause }: ResolvedSession<T>,
  selector: (snapshot: SessionSnapshot<T>) => Selected,
  isEqual: (previous: Selected, next: Selected) => boolean = Object.is,
  {
    notifications = 'animation-frame',
    pauseWhenHidden = providerPause,
    paused: pausedByCaller = false,
    batchPolicy,
    batchScheduler,
    statePhase = false,
    ignoreProgress = false,
  }: SelectionNotifications<T> = {}
): Selected {
  const hidden = useHiddenFor(
    pauseWhenHidden ? validPauseDelay(pauseWhenHidden.afterMs) : undefined
  )
  const paused = pausedByCaller || hidden
  const handle = useSessionHandle(registry, key, contract, source, retain, paused)
  const selectorRef = useRef(selector)
  const isEqualRef = useRef(isEqual)
  const cacheRef = useRef<SelectionCache<T, Selected> | undefined>(undefined)
  const failureRef = useRef<SelectionFailure<T> | undefined>(undefined)
  const shownRef = useRef<ShownSnapshot<T> | undefined>(undefined)
  const heldRef = useRef<HeldProgress<T> | undefined>(undefined)
  selectorRef.current = selector
  isEqualRef.current = isEqual

  const getSnapshot = useCallback(() => {
    const shown = shownRef.current
    const sameSession = shown?.registry === registry && shown.key === key
    // A paused hook, and one waiting to acquire again, keeps the last snapshot it returned.
    if (!handle) {
      if (sameSession) return shown.snapshot
      // Before the hook holds a handle, show what the registry would resume, such as a kept value.
      return registry.peek<T>(key, contract) ?? (CONNECTING_SNAPSHOT as SessionSnapshot<T>)
    }
    const failure = failureRef.current
    const snapshot = failure?.handle === handle ? failure.snapshot : handle.getSnapshot()
    // A reacquired session that is still connecting or replaying would erase the value on screen.
    if (
      sameSession &&
      shown.handle !== handle &&
      showsValue(shown.snapshot, statePhase) &&
      !showsValue(snapshot, statePhase) &&
      !isTerminal(snapshot)
    ) {
      // The held state stays on screen, but the new session's replay progress shows through.
      if (!statePhase || !hasProgress(snapshot)) return shown.snapshot
      const held = heldRef.current
      if (held?.shown === shown.snapshot && held.from === snapshot) return held.snapshot
      const snapshotWithProgress = {
        ...shown.snapshot,
        value: {
          ...(shown.snapshot.value as JetStreamStateSnapshot<unknown>),
          replay: (snapshot.value as JetStreamStateSnapshot<unknown>).replay,
        } as T,
      }
      heldRef.current = { shown: shown.snapshot, from: snapshot, snapshot: snapshotWithProgress }
      return snapshotWithProgress
    }
    shownRef.current = { registry, key, handle, snapshot }
    return snapshot
  }, [contract, handle, key, registry, statePhase])
  const getSelection = useCallback(() => {
    const snapshot = getSnapshot()
    const activeSelector = selectorRef.current
    const cached = cacheRef.current
    if (cached?.snapshot === snapshot && cached.selector === activeSelector) {
      return cached.value
    }
    if (
      ignoreProgress &&
      cached?.selector === activeSelector &&
      sameExceptProgress(
        cached.snapshot as SessionSnapshot<JetStreamStateSnapshot<unknown>>,
        snapshot as SessionSnapshot<JetStreamStateSnapshot<unknown>>
      )
    ) {
      cacheRef.current = { snapshot, selector: activeSelector, value: cached.value }
      return cached.value
    }

    const selected = activeSelector(snapshot)
    if (cached && isEqualRef.current(cached.value, selected)) {
      cacheRef.current = { snapshot, selector: activeSelector, value: cached.value }
      return cached.value
    }

    cacheRef.current = { snapshot, selector: activeSelector, value: selected }
    return selected
  }, [getSnapshot, ignoreProgress])
  const subscribe = useCallback(
    (listener: () => void) => {
      // A failed hook keeps its error snapshot until the handle changes or it remounts.
      if (!handle || failureRef.current?.handle === handle) return () => undefined

      let cancelled = false
      let failed = false
      let unsubscribe: () => void = () => undefined
      let cancelScheduled: (() => void) | undefined
      const window = batchPolicy ? createNatsailBatchWindow(batchPolicy) : undefined
      let previousPhase = notificationPhase(getSnapshot(), statePhase)
      const cancelPending = () => {
        cancelScheduled?.()
        cancelScheduled = undefined
      }
      // A render reads the latest snapshot, so every flush shows all counted values.
      const flush = () => {
        cancelPending()
        window?.clear()
        if (!cancelled) listener()
      }
      // This hook's own policy failure is rendered as its error; the shared session is untouched.
      const fail = (error: unknown) => {
        failed = true
        cancelPending()
        unsubscribe()
        failureRef.current = {
          handle,
          snapshot: { ...handle.getSnapshot(), phase: 'error', error },
        }
        if (!cancelled) listener()
      }
      const schedule = () => {
        if (cancelScheduled) return
        let active = true
        let ran = false
        const run = () => {
          if (!active) return
          ran = true
          cancelScheduled = undefined
          flush()
        }
        let cancel: () => void = () => undefined
        if (batchPolicy?.maxWaitMs !== undefined) {
          const task = (batchScheduler ?? natsailDefaultScheduler).schedule(
            run,
            batchPolicy.maxWaitMs
          )
          cancel = () => task.cancel()
        } else if (notifications === 'microtask') {
          queueMicrotask(run)
        } else if (typeof requestAnimationFrame === 'function') {
          const frame = requestAnimationFrame(run)
          cancel = () => cancelAnimationFrame(frame)
        } else {
          const timer = setTimeout(run, 16)
          cancel = () => clearTimeout(timer)
        }
        // A synchronous scheduler or animation frame already flushed; leave nothing pending.
        if (ran) return
        cancelScheduled = () => {
          active = false
          cancel()
        }
      }
      const notify = (notification: 'immediate' | 'coalesce', snapshot: SessionSnapshot<T>) => {
        if (notifications === 'immediate' || notification === 'immediate') {
          flush()
          return
        }
        if (window && snapshot.value !== undefined) {
          let admission: 'append' | 'flush-then-append'
          try {
            admission = window.admit(snapshot.value)
          } catch (error) {
            fail(error)
            return
          }
          if (admission === 'flush-then-append' || window.full()) {
            flush()
            return
          }
        }
        schedule()
      }
      unsubscribe = handle.subscribe(() => {
        if (failed) return
        const snapshot = getSnapshot()
        // Follow every phase change, even one the selection ignores.
        const phase = notificationPhase(snapshot, statePhase)
        const notification = classifyStateNotification(previousPhase, phase)
        previousPhase = phase
        // Compare with the last selection React read, which follows selector changes between renders.
        const previous = cacheRef.current
        const next = getSelection()
        if (!previous || !isEqualRef.current(previous.value, next)) notify(notification, snapshot)
      })

      return () => {
        cancelled = true
        cancelPending()
        unsubscribe()
      }
    },
    [batchPolicy, batchScheduler, getSelection, getSnapshot, handle, notifications, statePhase]
  )

  return useSyncExternalStore(subscribe, getSelection, getSelection)
}

interface HeldProgress<T> {
  shown: SessionSnapshot<T>
  from: SessionSnapshot<T>
  snapshot: SessionSnapshot<T>
}

function hasProgress(snapshot: SessionSnapshot<unknown>): boolean {
  return (
    (snapshot.value as JetStreamStateSnapshot<unknown> | undefined)?.replay.remaining !== undefined
  )
}

function selectReplayProgress<State>(
  snapshot: SessionSnapshot<JetStreamStateSnapshot<State>>
): NatsJetStreamReplayProgress | undefined {
  const replay = snapshot.value?.replay
  if (isTerminal(snapshot) || replay?.remaining === undefined || replay.remaining === 0) {
    return undefined
  }
  return { delivered: replay.delivered, remaining: replay.remaining }
}

function sameReplayProgress(
  previous: NatsJetStreamReplayProgress | undefined,
  next: NatsJetStreamReplayProgress | undefined
): boolean {
  return (
    previous === next ||
    (previous?.delivered === next?.delivered && previous?.remaining === next?.remaining)
  )
}

/** True when `next` changes only replay progress, which the state hooks do not render. */
function sameExceptProgress<State>(
  previous: SessionSnapshot<JetStreamStateSnapshot<State>>,
  next: SessionSnapshot<JetStreamStateSnapshot<State>>
): boolean {
  if (previous === next) return true
  const before = previous.value
  const after = next.value
  return (
    before !== undefined &&
    after !== undefined &&
    previous.phase === next.phase &&
    previous.error === next.error &&
    before.phase === after.phase &&
    before.data === after.data &&
    before.cursor === after.cursor &&
    before.restarts === after.restarts
  )
}

interface ShownSnapshot<T> {
  registry: SessionRegistry
  key: string
  handle: SessionHandle<T>
  snapshot: SessionSnapshot<T>
}

function isTerminal(snapshot: SessionSnapshot<unknown>): boolean {
  return snapshot.phase === 'error' || snapshot.phase === 'closed'
}

/** A healthy snapshot with a delivered value; a reducer's `replaying` initial state is not one. */
function showsValue(snapshot: SessionSnapshot<unknown>, statePhase: boolean): boolean {
  if (isTerminal(snapshot) || snapshot.valueRevision === 0) return false
  return !statePhase || (snapshot.value as { phase?: unknown } | undefined)?.phase !== 'replaying'
}

function validPauseDelay(afterMs: number): number {
  if (!Number.isFinite(afterMs) || afterMs < 0) {
    throw new RangeError('NATSail pauseWhenHidden afterMs must be a finite non-negative number')
  }
  return afterMs
}

/** True once the page has stayed hidden for `afterMs`; false again as soon as it is visible. */
function useHiddenFor(afterMs: number | undefined): boolean {
  // With no delay, a hook mounted on a hidden page starts released instead of acquiring once.
  const [hidden, setHidden] = useState(
    () => afterMs === 0 && typeof document !== 'undefined' && document.visibilityState === 'hidden'
  )

  useEffect(() => {
    if (afterMs === undefined || typeof document === 'undefined') {
      setHidden(false)
      return
    }
    let timer: ReturnType<typeof setTimeout> | undefined
    const update = () => {
      clearTimeout(timer)
      timer = undefined
      if (document.visibilityState === 'hidden') {
        timer = setTimeout(() => setHidden(true), afterMs)
      } else {
        setHidden(false)
      }
    }
    update()
    document.addEventListener('visibilitychange', update)
    return () => {
      document.removeEventListener('visibilitychange', update)
      clearTimeout(timer)
    }
  }, [afterMs])

  return hidden
}

/**
 * Session phase changes notify at once; inside a live session a JetStream state phase decides,
 * and the first value after an empty live session is immediate too.
 */
function notificationPhase(snapshot: SessionSnapshot<unknown>, statePhase: boolean): string {
  if (snapshot.phase !== 'live') return snapshot.phase
  const value = snapshot.value
  if (value === undefined) return 'empty'
  if (!statePhase || typeof value !== 'object' || value === null || !('phase' in value)) {
    return 'live'
  }
  const phase = (value as { phase?: unknown }).phase
  return typeof phase === 'string' ? phase : 'live'
}

function useSessionHandle<T>(
  registry: SessionRegistry,
  key: string,
  contract: string | undefined,
  source: SessionSource<T>,
  retain: false | undefined,
  paused: boolean
): SessionHandle<T> | null {
  const sourceRef = useRef(source)
  sourceRef.current = source
  const [active, setActive] = useState<ActiveSession<T> | null>(null)

  useEffect(() => {
    if (paused) {
      setActive(null)
      return
    }
    const handle = contract
      ? registry.acquire({
          key,
          contract,
          source: sourceRef.current,
          ...(retain === false ? { retain } : {}),
        })
      : registry.acquire(key, sourceRef.current)
    setActive({ registry, key, handle })

    return () => {
      void handle.release().catch(() => undefined)
    }
  }, [contract, key, paused, registry, retain])

  return !paused && active?.registry === registry && active.key === key ? active.handle : null
}

function selectSnapshot<T>(snapshot: SessionSnapshot<T>): SessionSnapshot<T> {
  return snapshot
}
