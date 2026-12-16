import { QueryClient } from '@tanstack/react-query'
import { expect, it, vi } from 'vitest'
import { getJson } from '../../api/client'
import { configureMarketCache, prefetchMarket } from './marketQueries'

vi.mock('../../api/client', () => ({ getJson: vi.fn(async () => ({ items: [] })) }))

it('shares pending and fresh lookups across repeated market visits', async () => {
  const client = new QueryClient()
  configureMarketCache(client)
  await Promise.all([prefetchMarket(client), prefetchMarket(client)])
  await prefetchMarket(client)
  expect(vi.mocked(getJson).mock.calls.map(([path]) => path)).toEqual([
    '/api/v1/trends/series', '/api/v1/weather/points',
  ])
  await client.invalidateQueries({ queryKey: ['google-trends-series'] })
  await prefetchMarket(client)
  expect(getJson).toHaveBeenCalledTimes(3)
  client.clear()
})
