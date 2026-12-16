import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'
import { OsmPreview } from './OsmPreview'

afterEach(() => vi.unstubAllGlobals())

it('uses the selected catalog ID and filters without inventing missing fields or markers', async () => {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } })
  const requests: URL[] = []
  vi.stubGlobal('fetch', async (input: string) => {
    const url = new URL(input, 'http://localhost')
    requests.push(url)
    if (url.pathname.startsWith('/maps/')) return Response.json({
      projection: { x0: 100, y1: 24, scale: 35 }, features: [], viewBox: '0 0 600 642',
    })
    if (url.pathname.endsWith('/destinations')) return Response.json({ items: [
      { destination_id: 900, name: 'Điểm thử', region_id: 'x', region_name: 'X', boundary_status: 'approved' },
    ] })
    if (url.pathname.endsWith('/summary')) return Response.json({
      total: 32, categories: { attraction: 1, accommodation: 0, food_and_drink: 31 }, subcategories: [],
    })
    if (url.pathname.endsWith('/boundary')) return new Response(null, { status: 404 })
    const missing = {
      osm_type: 'node', osm_id: 1, name: null, name_vi: null, name_en: null,
      latitude: null, longitude: null, address: null, category: 'attraction', subcategory: null,
    }
    if (url.searchParams.has('category')) return Response.json([missing])
    return Response.json([missing, ...Array.from({ length: 31 }, (_, i) => ({
      ...missing, osm_id: i + 2, name: `Quán ${i}`, address: 'Hà Nội', category: 'food_and_drink',
      latitude: 21, longitude: 105 + i / 100,
    }))])
  })
  const { container } = render(<QueryClientProvider client={client}><MemoryRouter><OsmPreview /></MemoryRouter></QueryClientProvider>)
  await screen.findByText('Chưa có tên')
  await screen.findByText('Chưa có địa chỉ')
  await screen.findByLabelText('Bản đồ địa điểm OpenStreetMap')
  expect(container.querySelectorAll('[data-card]')).toHaveLength(30)
  expect(container.querySelectorAll('circle[data-osm]')).toHaveLength(31)
  fireEvent.click(container.querySelector('[data-osm="node/32"]')!)
  expect(screen.getByText('Trang 2/2')).toBeTruthy()
  expect(container.querySelector('[data-card="node/32"] button')?.getAttribute('aria-pressed')).toBe('true')
  fireEvent.click(screen.getByText('Trước'))
  expect(container.querySelectorAll('circle[data-osm]')).toHaveLength(31)
  expect(requests.filter(r => r.pathname.endsWith('/places'))).toHaveLength(1)
  fireEvent.click(screen.getByText('Tham quan', { selector: 'button' }))
  await waitFor(() => expect(requests.some(r => r.searchParams.get('category') === 'attraction'
    && r.pathname === '/api/osm/destinations/900/places')).toBe(true))
  await screen.findByText('1 địa điểm')
  expect(container.querySelectorAll('circle[data-osm]')).toHaveLength(0)
})
