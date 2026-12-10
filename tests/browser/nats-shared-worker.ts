/// <reference lib="webworker" />

import { wsconnect } from '@nats-io/nats-core'

import {
  BrowserBrokerResumeRequiredError,
  createBrowserBrokerWorker,
  type BrowserBrokerCursor,
  type BrowserBrokerDelivery,
} from '@natsail/browser-broker'
import { createNatsRuntime, natsCodecs, type NatsRuntime } from '@natsail/core'
import {
  createJetStreamSessionSource,
  JetStreamCatchUpCancelledError,
  JetStreamResumeError,
} from '@natsail/jetstream'
import {
  createCoreSessionSource,
  createSessionRegistry,
  type SessionSource,
} from '@natsail/session'

declare const __NATS_WS_URL__: string

const sessions = createSessionRegistry()
let runtime: NatsRuntime | undefined

const sourceSubjects = new Map([['acceptance-events', 'tests.browser-broker.acceptance.events']])
const publishSubjects = new Map([
  ['publish-acceptance-event', 'tests.browser-broker.acceptance.events'],
])
const requestSubjects = new Map([['echo', 'tests.browser-broker.acceptance.echo']])

const mappedSubject = (mapping: ReadonlyMap<string, string>, logicalName: string): string => {
  const subject = mapping.get(logicalName)
  if (!subject) throw new Error(`Browser broker operation ${logicalName} is not allowed`)
  return subject
}

/**
 * `jetstream:<STREAM>` reads `tests.browser-broker.<STREAM>` from a stream the spec created, from
 * its first message or after `resumeAfter`. A cursor the stream no longer holds fails the source
 * with `BrowserBrokerResumeRequiredError`.
 */
const jetStreamSource = (
  stream: string,
  resumeAfter: BrowserBrokerCursor | undefined
): SessionSource<BrowserBrokerDelivery> => {
  if (!/^BROKER_[A-Z0-9_]+$/.test(stream)) throw new Error(`Stream ${stream} is not allowed`)
  let checkpoint =
    resumeAfter?.epoch === undefined
      ? undefined
      : { stream: resumeAfter.stream, epoch: resumeAfter.epoch, sequence: resumeAfter.sequence }
  const source = createJetStreamSessionSource(runtimeForWorker(), {
    stream,
    filter: `tests.browser-broker.${stream}`,
    start: 'all',
    codec: natsCodecs.bytes,
    resume: {
      key: 'tab',
      store: {
        load: async () => checkpoint,
        save: async (_key, next) => {
          checkpoint = next
        },
        clear: async () => {
          checkpoint = undefined
        },
      },
    },
  })
  const resumeRequired = (error: unknown): never => {
    throw error instanceof JetStreamResumeError && error.code === 'retention-gap'
      ? new BrowserBrokerResumeRequiredError(resumeAfter)
      : error
  }
  return (accept) => {
    const lease = source(({ value, cursor }) =>
      accept({
        data: value,
        cursor: {
          stream: cursor.stream,
          sequence: cursor.sequence,
          ...(cursor.epoch === undefined ? {} : { epoch: cursor.epoch }),
        },
      })
    )
    return {
      // Ready once the stream's backlog is delivered, so a tab goes live only after its catch-up.
      ready: lease.caughtUp.then(
        () => undefined,
        (error: unknown) => {
          if (!(error instanceof JetStreamCatchUpCancelledError)) resumeRequired(error)
        }
      ),
      closed: lease.closed.catch(resumeRequired),
      close: () => lease.close(),
    }
  }
}

const runtimeForWorker = (): NatsRuntime => {
  runtime ??= createNatsRuntime({
    connect: async () => {
      const connection = await wsconnect({ servers: __NATS_WS_URL__, timeout: 2_000 })
      broker.reportConnection('opened')
      void connection.closed().finally(() => broker.reportConnection('closed'))
      void (async () => {
        for await (const status of connection.status()) {
          if (status.type === 'reconnect') broker.reportConnection('reconnected')
        }
      })()
      return connection
    },
  })
  return runtime
}

const broker = createBrowserBrokerWorker({
  sessions,
  createSource: ({ descriptor, resumeAfter }) => {
    if (descriptor.key.startsWith('jetstream:')) {
      return jetStreamSource(descriptor.key.slice('jetstream:'.length), resumeAfter)
    }
    const source = createCoreSessionSource(runtimeForWorker(), {
      subject: mappedSubject(sourceSubjects, descriptor.key),
      codec: natsCodecs.text,
    })
    const encoder = new TextEncoder()
    return (accept) => source(async (value) => accept({ data: encoder.encode(value) }))
  },
  publish: async ({ operation, data }) => {
    const activeRuntime = runtimeForWorker()
    await activeRuntime.publish(mappedSubject(publishSubjects, operation), data)
    await (await activeRuntime.connection()).flush()
  },
  request: async ({ operation, data }) => {
    if (operation === 'terminate-test-worker') {
      setTimeout(() => workerScope.close(), 50)
      return new Uint8Array(0)
    }
    const activeRuntime = runtimeForWorker()
    const connection = await activeRuntime.connection()
    const subject = mappedSubject(requestSubjects, operation)
    const responder = connection.subscribe(subject, {
      max: 1,
      callback: (_error, message) => {
        message.respond(message.data)
      },
    })
    try {
      await connection.flush()
      return await activeRuntime.request({ subject, data, codec: natsCodecs.bytes })
    } finally {
      responder.unsubscribe()
    }
  },
  closeIdleResources: async () => {
    const activeRuntime = runtime
    runtime = undefined
    await activeRuntime?.close()
  },
  idleTeardownMs: 50,
  // Small enough that a spec can publish past the log, and replay takes several batches.
  maxRetainedItems: 8,
  maxBatchItems: 2,
  clientTimeoutMs: 3_000,
  sweepIntervalMs: 250,
})

const workerScope = self as unknown as SharedWorkerGlobalScope
workerScope.onconnect = (event) => broker.connect(event.ports[0]!)
