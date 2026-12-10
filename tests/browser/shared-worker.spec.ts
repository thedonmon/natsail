import { expect, test, type Page } from '@playwright/test'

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
