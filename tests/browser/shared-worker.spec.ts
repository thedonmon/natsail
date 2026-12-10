import { jetstream, jetstreamManager, StorageType } from '@nats-io/jetstream'
import { connect } from '@nats-io/transport-node'
import { expect, test, type BrowserContext, type Page } from '@playwright/test'

test('releases a crashed tab while the surviving tab keeps receiving', async ({ context }) => {
  const first = await context.newPage()
  const second = await context.newPage()
  for (const page of [first, second]) {
    await page.goto('/shared-worker.html')
    await expect(page.locator('html')).toHaveAttribute('data-natsail-browser-broker-ready', 'true')
    await page.evaluate(() => window.natsailBrowserBroker.subscribe('acceptance-events'))
  }
  await first.close()
  await expect
    .poll(
      () =>
        // WebKit relaunches the worker when the hosting tab closes, failing requests in flight.
        second.evaluate(() => window.natsailBrowserBroker.stats().catch(() => undefined)),
      { timeout: 10_000 }
    )
    .toMatchObject({ tabCount: 1, subscriptionCount: 1, physicalSourceCount: 1 })
  await second.evaluate(() =>
    window.natsailBrowserBroker.publish('publish-acceptance-event', 'still-live')
  )
  await expect(
    second.evaluate(() => window.natsailBrowserBroker.nextMessage('acceptance-events'))
  ).resolves.toBe('still-live')
  await second.evaluate(() => window.natsailBrowserBroker.close())
})

test('reattaches a live source after the worker realm is terminated', async ({ page }) => {
  await page.goto('/shared-worker.html')
  await expect(page.locator('html')).toHaveAttribute('data-natsail-browser-broker-ready', 'true')
  await page.evaluate(() => window.natsailBrowserBroker.subscribe('acceptance-events'))
  await page.evaluate(() => window.natsailBrowserBroker.request('terminate-test-worker', ''))
  await expect
    .poll(
      () =>
        page.evaluate(() =>
          window.natsailBrowserBroker.stats().then(
            () => true,
            () => false
          )
        ),
      { timeout: 8_000 }
    )
    .toBe(false)
  await page.evaluate(() => window.natsailBrowserBroker.reconnect())
  await expect(page.evaluate(() => window.natsailBrowserBroker.stats())).resolves.toMatchObject({
    physicalSourceCount: 1,
    subscriptionCount: 1,
  })
  await page.evaluate(() =>
    window.natsailBrowserBroker.publish('publish-acceptance-event', 'replacement-live')
  )
  await expect(
    page.evaluate(() => window.natsailBrowserBroker.nextMessage('acceptance-events'))
  ).resolves.toBe('replacement-live')
  await page.evaluate(() => window.natsailBrowserBroker.close())
})

test('shares one physical SessionSource across two tabs', async ({ context }) => {
  const first = await context.newPage()
  const second = await context.newPage()
  const source = 'acceptance-events'

  await Promise.all([first.goto('/shared-worker.html'), second.goto('/shared-worker.html')])
  await Promise.all(
    [first, second].map((page) =>
      expect(page.locator('html')).toHaveAttribute('data-natsail-browser-broker-ready', 'true')
    )
  )
  await Promise.all(
    [first, second].map((page) =>
      page.evaluate((sourceKey) => window.natsailBrowserBroker.subscribe(sourceKey), source)
    )
  )

  const firstDelivery = first.evaluate(
    (sourceKey) => window.natsailBrowserBroker.nextMessage(sourceKey),
    source
  )
  const secondDelivery = second.evaluate(
    (sourceKey) => window.natsailBrowserBroker.nextMessage(sourceKey),
    source
  )
  await first.evaluate(
    ({ operation, value }) => window.natsailBrowserBroker.publish(operation, value),
    { operation: 'publish-acceptance-event', value: 'one-physical-source' }
  )

  await expect(Promise.all([firstDelivery, secondDelivery])).resolves.toEqual([
    'one-physical-source',
    'one-physical-source',
  ])
  await expect(
    first.evaluate(
      ({ operation, value }) => window.natsailBrowserBroker.request(operation, value),
      { operation: 'echo', value: 'brokered-request' }
    )
  ).resolves.toBe('brokered-request')
  await expect(first.evaluate(() => window.natsailBrowserBroker.stats())).resolves.toMatchObject({
    tabCount: 2,
    activeConnectionCount: 1,
    physicalSourceCount: 1,
    subscriptionCount: 2,
  })

  await Promise.all(
    [first, second].map((page) => page.evaluate(() => window.natsailBrowserBroker.close()))
  )
})

test('detaches a hidden tab while another keeps the source, then tears down after the last hides', async ({
  context,
}) => {
  const first = await context.newPage()
  const second = await context.newPage()
  for (const page of [first, second]) {
    await page.goto('/paused-session.html')
    await expect(page.locator('html')).toHaveAttribute('data-natsail-paused-session-ready', 'true')
    await expect(page.locator('output')).toHaveText('live:')
  }
  const stats = () => second.evaluate(() => window.natsailPausedSession.stats())
  await expect.poll(stats).toMatchObject({ subscriptionCount: 2, physicalSourceCount: 1 })

  const sessionPhase = (page: Page) =>
    page.evaluate(() => window.natsailPausedSession.sessionPhase())

  await first.evaluate(() => window.natsailPausedSession.setHidden(true))
  await expect.poll(() => sessionPhase(first)).toBe('released')
  await expect.poll(stats).toMatchObject({ subscriptionCount: 1, physicalSourceCount: 1 })
  await second.evaluate(() => window.natsailPausedSession.publish('first-hidden'))
  await expect(second.locator('output')).toHaveText('live:first-hidden')
  await expect(first.locator('output')).toHaveText('live:')

  await second.evaluate(() => window.natsailPausedSession.setHidden(true))
  await expect.poll(stats).toMatchObject({
    subscriptionCount: 0,
    physicalSourceCount: 0,
    activeConnectionCount: 0,
  })

  await first.evaluate(() => window.natsailPausedSession.setHidden(false))
  await expect.poll(() => sessionPhase(first)).toBe('live')
  await expect(stats()).resolves.toMatchObject({ subscriptionCount: 1, physicalSourceCount: 1 })
  await first.evaluate(() => window.natsailPausedSession.publish('first-back'))
  await expect(first.locator('output')).toHaveText('live:first-back')
  await expect(second.locator('output')).toHaveText('live:first-hidden')
})

const sessionPhase = (page: Page) => page.evaluate(() => window.natsailPausedSession.sessionPhase())
const stats = (page: Page) => page.evaluate(() => window.natsailPausedSession.stats())
const starts = (page: Page) => page.evaluate(() => window.natsailPausedSession.starts())
const published = (page: Page) => page.evaluate(() => window.natsailPausedSession.published())
const setHidden = (page: Page, hidden: boolean) =>
  page.evaluate((next) => window.natsailPausedSession.setHidden(next), hidden)
const setMounted = (page: Page, mounted: boolean) =>
  page.evaluate((next) => window.natsailPausedSession.setMounted(next), mounted)
const chat = (page: Page) => page.locator('output')

/** A memory stream the test worker reads as `jetstream:<name>`. */
async function brokerStream() {
  const connection = await connect({ servers: process.env.NATS_URL ?? 'nats://127.0.0.1:4223' })
  const manager = await jetstreamManager(connection)
  const name = `BROKER_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
  const subject = `tests.browser-broker.${name}`
  await manager.streams.add({ name, subjects: [subject], storage: StorageType.Memory })
  const client = jetstream(connection)
  return {
    name,
    publish: async (...values: string[]) => {
      for (const value of values) await client.publish(subject, value)
    },
    purge: () => manager.streams.purge(name),
    close: async () => {
      await manager.streams.delete(name).catch(() => undefined)
      await connection.close()
    },
  }
}

const messages = (from: number, to: number) =>
  Array.from({ length: to - from + 1 }, (_, index) => `m${from + index}`)

test.describe('a chat tab on a JetStream source', () => {
  let stream: Awaited<ReturnType<typeof brokerStream>>
  test.beforeEach(async () => {
    stream = await brokerStream()
  })
  test.afterEach(() => stream.close())

  /** Opens a tab whose chat session pauses 100 ms after the tab is hidden. */
  async function openChat(context: BrowserContext, shows = 'live:live:') {
    const page = await context.newPage()
    await page.goto(`/paused-session.html?stream=${stream.name}`)
    await expect(page.locator('html')).toHaveAttribute('data-natsail-paused-session-ready', 'true')
    await expect(chat(page)).toHaveText(shows)
    return page
  }

  test('resumes a hidden tab after its kept cursor from the shared log', async ({ context }) => {
    const first = await openChat(context)
    const second = await openChat(context)
    await stream.publish('m1')
    await expect(chat(first)).toHaveText('live:live:m1')

    await setHidden(first, true)
    await expect.poll(() => sessionPhase(first)).toBe('released')
    await stream.publish(...messages(2, 6))
    await expect(chat(second)).toHaveText(`live:live:${messages(1, 6)}`)
    const before = (await published(first)).length

    await setHidden(first, false)
    await expect(chat(first)).toHaveText(`live:live:${messages(1, 6)}`)
    expect(await starts(first)).toEqual(['start', 1])
    await expect(stats(first)).resolves.toMatchObject({
      physicalSourceCount: 1,
      subscriptionCount: 2,
    })
    // The kept value stays replaying until the replayed batches are applied.
    expect((await published(first)).slice(before)).toEqual([
      { phase: 'replaying', data: ['m1'] },
      { phase: 'live', data: messages(1, 6) },
    ])
  })

  test('resumes an unmounted tab from a private source when the log moved past its cursor', async ({
    context,
  }) => {
    const first = await openChat(context)
    const second = await openChat(context)
    await stream.publish('m1')
    await expect(chat(first)).toHaveText('live:live:m1')

    await setMounted(first, false)
    await expect.poll(() => sessionPhase(first)).toBe('released')
    // The test worker keeps 8 deliveries, so m1 leaves the shared log.
    await stream.publish(...messages(2, 11))
    await expect(chat(second)).toHaveText(`live:live:${messages(1, 11)}`)
    const before = (await published(first)).length

    await setMounted(first, true)
    await expect(chat(first)).toHaveText(`live:live:${messages(1, 11)}`)
    expect(await starts(first)).toEqual(['start', 1])
    await expect(stats(first)).resolves.toMatchObject({
      physicalSourceCount: 2,
      subscriptionCount: 2,
    })
    expect((await published(first)).slice(before)).toEqual([
      { phase: 'replaying', data: ['m1'] },
      { phase: 'live', data: messages(1, 11) },
    ])

    // The private source belongs to that lease alone and closes with it.
    await setMounted(first, false)
    await expect.poll(() => stats(second)).toMatchObject({
      physicalSourceCount: 1,
      subscriptionCount: 1,
    })
    await stream.publish('m12')
    await expect(chat(second)).toHaveText(`live:live:${messages(1, 12)}`)
  })

  test('starts a new tab from a private source when the shared log was truncated', async ({
    context,
  }) => {
    const first = await openChat(context)
    await stream.publish(...messages(1, 10))
    await expect(chat(first)).toHaveText(`live:live:${messages(1, 10)}`)

    const second = await openChat(context, `live:live:${messages(1, 10)}`)
    expect(await starts(second)).toEqual(['start'])
    await expect(stats(second)).resolves.toMatchObject({
      physicalSourceCount: 2,
      subscriptionCount: 2,
    })
  })

  test('rebuilds once from the start when the stream lost the kept cursor', async ({
    context,
  }) => {
    const tab = await openChat(context)
    await stream.publish('m1')
    await expect(chat(tab)).toHaveText('live:live:m1')

    await setHidden(tab, true)
    await expect.poll(() => stats(tab)).toMatchObject({ physicalSourceCount: 0 })
    await stream.publish('m2')
    await stream.purge()
    const before = (await published(tab)).length

    await setHidden(tab, false)
    await expect(chat(tab)).toHaveText('live:live:')
    expect(await starts(tab)).toEqual(['start', 1, 'start'])
    expect((await published(tab)).slice(before)).toEqual([
      { phase: 'replaying', data: ['m1'] },
      { phase: 'replaying', data: [] },
      { phase: 'live', data: [] },
    ])
    await stream.publish('m3')
    await expect(chat(tab)).toHaveText('live:live:m3')
  })
})
