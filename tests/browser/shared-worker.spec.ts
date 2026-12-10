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

const sessionPhase = (page: Page) => page.evaluate(() => window.natsailPausedSession.sessionPhase())
const delivered = (page: Page) => page.evaluate(() => window.natsailPausedSession.delivered())
const setHidden = (page: Page, hidden: boolean) =>
  page.evaluate((next) => window.natsailPausedSession.setHidden(next), hidden)
const stats = (page: Page) => page.evaluate(() => window.natsailPausedSession.stats())
const reduced = (page: Page) => page.evaluate(() => window.natsailPausedSession.reduced())
const renderedPhases = (page: Page) =>
  page.evaluate(() => window.natsailPausedSession.renderedPhases())

/** Opens a tab whose session hook pauses 100 ms after the tab is hidden. */
async function openPausingTab(
  context: BrowserContext,
  source = 'acceptance-events',
  { reducer = false } = {}
) {
  const page = await context.newPage()
  await page.goto(
    `/paused-session.html?source=${encodeURIComponent(source)}${reducer ? '&reducer=1' : ''}`
  )
  await expect(page.locator('html')).toHaveAttribute('data-natsail-paused-session-ready', 'true')
  await expect.poll(() => sessionPhase(page)).toBe('live')
  return page
}

async function hide(page: Page) {
  await setHidden(page, true)
  await expect.poll(() => sessionPhase(page)).toBe('released')
}

/** A memory stream the worker reads as `jetstream:<name>`. */
async function brokerStream() {
  const connection = await connect({ servers: process.env.NATS_URL ?? 'nats://127.0.0.1:4223' })
  const manager = await jetstreamManager(connection)
  const name = `BROKER_${crypto.randomUUID().replaceAll('-', '_').toUpperCase()}`
  const subject = `tests.browser-broker.${name}`
  await manager.streams.add({ name, subjects: [subject], storage: StorageType.Memory })
  const client = jetstream(connection)
  return {
    source: `jetstream:${name}`,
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

test('detaches a hidden tab while another keeps the source, then tears down after the last hides', async ({
  context,
}) => {
  const first = await openPausingTab(context)
  const second = await openPausingTab(context)
  await expect.poll(() => stats(second)).toMatchObject({
    subscriptionCount: 2,
    physicalSourceCount: 1,
  })

  await hide(first)
  await expect.poll(() => stats(second)).toMatchObject({
    subscriptionCount: 1,
    physicalSourceCount: 1,
  })
  await second.evaluate(() => window.natsailPausedSession.publish('first-hidden'))
  await expect(second.locator('output')).toHaveText('live:first-hidden')
  await expect(first.locator('output')).toHaveText('live:')

  await hide(second)
  await expect.poll(() => stats(second)).toMatchObject({
    subscriptionCount: 0,
    physicalSourceCount: 0,
    activeConnectionCount: 0,
  })

  await setHidden(first, false)
  await expect.poll(() => sessionPhase(first)).toBe('live')
  await expect(stats(first)).resolves.toMatchObject({ subscriptionCount: 1, physicalSourceCount: 1 })
  await first.evaluate(() => window.natsailPausedSession.publish('first-back'))
  await expect(first.locator('output')).toHaveText('live:first-back')
  // A Core source has no cursor, so the returning tab missed what was published while it was hidden.
  expect(await delivered(first)).toEqual(['first-back'])
  await expect(second.locator('output')).toHaveText('live:first-hidden')
})

test.describe('a hidden tab on a JetStream source', () => {
  let stream: Awaited<ReturnType<typeof brokerStream>>
  test.beforeEach(async () => {
    stream = await brokerStream()
  })
  test.afterEach(() => stream.close())

  test('replays what it missed from the worker while another tab keeps the source', async ({
    context,
  }) => {
    const first = await openPausingTab(context, stream.source)
    const second = await openPausingTab(context, stream.source)
    await stream.publish('m1')
    await expect(first.locator('output')).toHaveText('live:m1')

    await hide(first)
    await stream.publish('m2', 'm3')
    await expect(second.locator('output')).toHaveText('live:m3')
    await expect.poll(() => stats(second)).toMatchObject({ physicalSourceCount: 1 })

    await setHidden(first, false)
    await expect(first.locator('output')).toHaveText('live:m3')
    expect(await delivered(first)).toEqual(['m1', 'm2', 'm3'])
    expect(await delivered(second)).toEqual(['m1', 'm2', 'm3'])
  })

  test('resumes after its cursor when the source was torn down while it was hidden', async ({
    context,
  }) => {
    const tab = await openPausingTab(context, stream.source)
    await stream.publish('m1')
    await expect(tab.locator('output')).toHaveText('live:m1')

    await hide(tab)
    await expect.poll(() => stats(tab)).toMatchObject({ physicalSourceCount: 0 })
    await stream.publish('m2', 'm3')

    await setHidden(tab, false)
    await expect(tab.locator('output')).toHaveText('live:m3')
    expect(await delivered(tab)).toEqual(['m1', 'm2', 'm3'])
  })

  test('requires a resume when its cursor was purged, then starts fresh on the next return', async ({
    context,
  }) => {
    const tab = await openPausingTab(context, stream.source)
    await stream.publish('m1')
    await expect(tab.locator('output')).toHaveText('live:m1')

    await hide(tab)
    await expect.poll(() => stats(tab)).toMatchObject({ physicalSourceCount: 0 })
    await stream.publish('m2')
    await stream.purge()

    await setHidden(tab, false)
    await expect(tab.locator('output')).toHaveText('error:resume-required')

    // The failed cursor is dropped, so the next lease attaches without one instead of failing again.
    await hide(tab)
    await setHidden(tab, false)
    await expect.poll(() => sessionPhase(tab)).toBe('live')
    await stream.publish('m3')
    await expect(tab.locator('output')).toHaveText('live:m3')
    expect(await delivered(tab)).toEqual(['m1', 'm3'])
  })

  test('requires a resume when the worker no longer retains its cursor', async ({ context }) => {
    const first = await openPausingTab(context, stream.source)
    const second = await openPausingTab(context, stream.source)
    await stream.publish('m1')
    await expect(first.locator('output')).toHaveText('live:m1')

    await hide(first)
    // The test worker retains 8 deliveries.
    await stream.publish(...Array.from({ length: 10 }, (_, index) => `m${index + 2}`))
    await expect(second.locator('output')).toHaveText('live:m11')

    await setHidden(first, false)
    await expect(first.locator('output')).toHaveText('error:resume-required')
    expect(await delivered(first)).toEqual(['m1'])
  })

  test('brings back a hidden reducer tab with the same state as the tab that kept the source', async ({
    context,
  }) => {
    const reducer = { reducer: true }
    const first = await openPausingTab(context, stream.source, reducer)
    const second = await openPausingTab(context, stream.source, reducer)
    await stream.publish('m1')
    await expect(first.locator('output')).toHaveText('live:m1')

    await hide(first)
    await stream.publish('m2', 'm3')
    await expect(second.locator('output')).toHaveText('live:m1,m2,m3')

    await setHidden(first, false)
    await expect(first.locator('output')).toHaveText('live:m1,m2,m3')
    expect(await reduced(first)).toEqual(await reduced(second))
  })

  test('rebuilds a hidden reducer tab from the retained stream when its cursor was purged', async ({
    context,
  }) => {
    const reducer = { reducer: true }
    const tab = await openPausingTab(context, stream.source, reducer)
    await stream.publish('m1', 'm2')
    await expect(tab.locator('output')).toHaveText('live:m1,m2')

    await hide(tab)
    await expect.poll(() => stats(tab)).toMatchObject({ physicalSourceCount: 0 })
    await stream.publish('m3')
    await stream.purge()
    await stream.publish('m4')

    await setHidden(tab, false)
    await expect(tab.locator('output')).toHaveText('live:m4')
    const fresh = await openPausingTab(context, stream.source, reducer)
    await expect(fresh.locator('output')).toHaveText('live:m4')
    expect(await reduced(tab)).toEqual(await reduced(fresh))
    // The rebuild shows its replay before the rebuilt state goes live.
    expect(await renderedPhases(tab)).toEqual(['none', 'replaying', 'live', 'replaying', 'live'])
  })
})
