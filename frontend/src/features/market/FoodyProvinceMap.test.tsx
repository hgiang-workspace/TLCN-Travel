import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { getJson } from '../../api/client'
import { FoodyProvinceMap } from './FoodyProvinceMap'

vi.mock('../../api/client', () => ({ getJson: vi.fn() }))
afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.clearAllMocks() })

it('shows price, zooms to a province and only plots screened coordinates', async () => {
  vi.mocked(getJson).mockResolvedValue({ boundary_sha256: 'test', items: [{
    province_id: 'vn63:ho-chi-minh', province_name: 'Hồ Chí Minh', region_id: 'south', region_name: 'Nam',
    place_count: 2, rated_place_count: 1, rating_sum: 8, rating_mean: 8,
    priced_place_count: 2, price_min_sum: 200000, price_max_sum: 400000,
    price_min_mean: 100000, price_max_mean: 200000, price_midpoint_mean: 150000, mapped_place_count: 1,
  }], places: [
    { observation_sk: 'a', province_id: 'vn63:ho-chi-minh', name: 'Điểm đúng', latitude: 10, longitude: 106, price_valid: true, price_min_source: 100000, price_max_source: 200000, rating_valid: false, rating_source: null, location_status: 'inside_source_province_boundary' },
    { observation_sk: 'b', province_id: 'vn63:ho-chi-minh', name: 'Điểm lệch', latitude: 50, longitude: 50, price_valid: false, price_min_source: null, price_max_source: null, rating_valid: false, rating_source: null, location_status: 'outside_or_boundary_uncertain' },
  ] })
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => ({
    boundary_sha256: 'test', viewBox: '0 0 600 750', projection: { x0: 100, y1: 25, scale: 40 },
    features: [{ province_id: 'vn63:ho-chi-minh', province_name: 'Hồ Chí Minh', path: 'M0,0 L100,0 L100,100 Z', bounds: [0, 0, 100, 100] }],
  }) }))
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const { container } = render(<QueryClientProvider client={client}><FoodyProvinceMap /></QueryClientProvider>)
  await screen.findByText('Ẩm thực theo địa phương')
  expect((screen.getByLabelText('Chỉ số') as HTMLSelectElement).value).toBe('price')
  expect(container.textContent).toContain('100.000 đ – 200.000 đ')
  expect(container.querySelectorAll('circle')).toHaveLength(0)
  expect(screen.getByText('So sánh các tỉnh thành')).toBeTruthy()
  const table = within(screen.getByRole('table'))
  expect(table.getByText('100.000 đ')).toBeTruthy()
  expect(table.getByText('200.000 đ')).toBeTruthy()
  const low = table.getByRole('button', { name: 'Giá thấp TB' })
  fireEvent.click(low)
  expect(low.closest('th')?.getAttribute('aria-sort')).toBe('ascending')
  fireEvent.click(low)
  expect(low.closest('th')?.getAttribute('aria-sort')).toBe('descending')
  fireEvent.click(table.getByRole('button', { name: 'Hồ Chí Minh' }))
  expect(within(screen.getByRole('table')).getByText('Giá cao')).toBeTruthy()
  expect(screen.queryByText('150.000 đ')).toBeNull()
  expect((screen.getByLabelText('Tỉnh') as HTMLSelectElement).value).toBe('vn63:ho-chi-minh')
  expect(screen.queryByText(/Danh sách cơ sở tại/)).toBeNull()
  expect(screen.queryByText('Thông tin dữ liệu')).toBeNull()
  fireEvent.change(screen.getByLabelText('Chỉ số'), { target: { value: 'rating' } })
  expect(screen.getByText('Chưa có dữ liệu để so sánh.')).toBeTruthy()
  expect(container.querySelector('svg')?.getAttribute('viewBox')).toBe('-8 -8 116 116')
  expect(container.querySelectorAll('circle')).toHaveLength(1)
  const initialRadius = Number(container.querySelector('circle')?.getAttribute('r'))
  fireEvent.click(screen.getByRole('button', { name: 'Phóng to bản đồ' }))
  const enlarged = container.querySelector('svg')!.getAttribute('viewBox')!.split(' ').map(Number)
  expect(enlarged[2]).toBeCloseTo(116 * 0.65)
  expect(Number(container.querySelector('circle')?.getAttribute('r'))).toBeLessThan(initialRadius)
  fireEvent.click(screen.getByRole('button', { name: 'Vừa khung' }))
  expect(container.querySelector('svg')?.getAttribute('viewBox')).toBe('-8 -8 116 116')
  fireEvent.click(screen.getByRole('button', { name: 'Thu nhỏ bản đồ' }))
  expect(Number(container.querySelector('svg')!.getAttribute('viewBox')!.split(' ')[2])).toBeGreaterThan(116)
  fireEvent.click(screen.getByRole('button', { name: 'Điểm đúng' }))
  expect(screen.getByRole('heading', { name: 'Điểm đúng' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Xem toàn quốc' }))
  expect(container.querySelector('svg')?.getAttribute('viewBox')).toBe('0 0 600 750')
})
