import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { getJson } from '../../api/client'
import { TransportComparison } from './TransportComparison'

vi.mock('../../api/client', () => ({ getJson: vi.fn() }))
vi.mock('./OperatorBars', () => ({ OperatorBars: ({ groups, metric }: { groups: { name: string }[]; metric: string }) => <div data-testid={`chart-${metric}`}>{groups.map(g => g.name).join('|')}</div> }))
afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.clearAllMocks() })

it('keeps dated fares separate, finds Sa Đéc by province and does not invent durations', async () => {
  const listing = (destination: string, operator: string, mode = 'bus') => ({
    destination, operator, mode, province: 'Đồng Tháp', origin: 'Hồ Chí Minh', url: 'https://vexere.com/' + operator,
  })
  const items = [listing('Sa Đéc', 'A'), listing('Sa Đéc', 'B'), listing('Đồng Tháp', 'C'), listing('Đồng Tháp', 'D', 'train')]
  const fares = items.map((item, i) => ({ ...item, price_vnd: [110000, 200000, 400000, 300000][i] }))
  vi.stubGlobal('fetch', vi.fn(async (url: string) => ({ ok: true, json: async () => {
    if (url.includes('fares')) throw new Error('Unexpected local price request')
    if (url.includes('media')) return { provinces: { 'Đồng Tháp': 'Đồng Tháp' } }
    return { items: url.includes('bus') ? items.slice(0, 3) : items.slice(3) }
  } })))
  vi.mocked(getJson).mockResolvedValue({ reference_fares: fares.map(r => ({
    requested_destination: r.destination, operator_name: r.operator, transport_type: r.mode,
    price_vnd: r.price_vnd, source_url: r.url, collected_at_utc: '2026-12-15T08:09:38Z',
  })), items: [
    { requested_destination: 'Đồng Tháp', operator_name: 'Bus', transport_type: 'bus', price_vnd: 100000, duration_min: 120, departure_date: '2026-11-28' },
    { requested_destination: 'Đồng Tháp', operator_name: 'Bus', transport_type: 'bus', price_vnd: 250000, duration_min: 120, departure_date: '2026-11-27' },
  ] })
  render(<QueryClientProvider client={new QueryClient()}><TransportComparison /></QueryClientProvider>)
  await screen.findByRole('button', { name: /Tàu hỏa · tham khảo/ })
  expect(screen.queryByRole('table')).toBeNull()
  expect(screen.getByText('100.000 đ')).toBeTruthy()
  expect(screen.queryByText(/Khởi hành ngày|mức giá ghi nhận|Tọa độ đại diện/)).toBeNull()
  fireEvent.change(screen.getByLabelText('Ngày khởi hành'), { target: { value: '2026-11-27' } })
  expect(screen.getByText('250.000 đ')).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: /Tàu hỏa · tham khảo/ }))
  expect(screen.getByText('300.000 đ', { selector: 'strong' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: /Điểm đến từ TP.HCM/ }))
  fireEvent.change(screen.getByLabelText('Tìm điểm đến'), { target: { value: 'dong thap' } })
  fireEvent.click(screen.getByRole('button', { name: 'Sa Đéc' }))
  expect(screen.getByText('155.000 đ')).toBeTruthy()
  expect(screen.getByTestId('chart-price').textContent).toBe('A|B')
  expect(screen.getByText('≈ 117 km')).toBeTruthy()
  expect(screen.queryByText(/Giá tham khảo kiểm tra ngày|mức giá ghi nhận/)).toBeNull()
  expect(screen.queryByTestId('chart-time')).toBeNull()
})

it('replaces tree with a searchable destination picker and available transport icons', async () => {
  vi.stubGlobal('fetch', vi.fn(async () => ({ ok: false })))
  vi.mocked(getJson).mockResolvedValue({ items: [
    ...Array.from({ length: 5 }, (_, i) => ({ offer_sk: `bus-${i}`, requested_destination: 'Đà Nẵng', operator_name: `Bus ${i}`, transport_type: 'bus', departure_date: '2026-11-24', price_vnd: 100000 + i, duration_min: 100 })),
    { offer_sk: 'flight', requested_destination: 'Đà Nẵng', operator_name: 'Airline', transport_type: 'flight', departure_date: '2026-11-24', price_vnd: 500000, duration_min: 60 },
    { offer_sk: 'hue', requested_destination: 'Huế', operator_name: 'Hue Bus', transport_type: 'bus', departure_date: '2026-11-24', price_vnd: 200000, duration_min: 200 },
  ] })
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><TransportComparison /></QueryClientProvider>)
  await screen.findByText('Từ TP.HCM, đi đâu và đi với hãng nào?')
  expect(screen.queryByText('Từ TP.HCM có thể đi đến đâu?')).toBeNull()
  expect(screen.getByTestId('chart-price').textContent).toBe(screen.getByTestId('chart-time').textContent)
  expect(screen.queryByText(/Cùng thứ tự ở hai biểu đồ/)).toBeNull()
  expect(screen.getByTestId('chart-price').textContent?.split('|')).toHaveLength(6)
  expect(screen.queryByRole('button', { name: 'Hãng tiếp' })).toBeNull()
  fireEvent.click(screen.getByRole('button', { name: /Điểm đến từ TP.HCM/ }))
  const menu = screen.getByRole('dialog', { name: 'Chọn điểm đến và phương tiện' })
  expect(within(menu).getByRole('button', { name: 'Máy bay đến Đà Nẵng' })).toBeTruthy()
  expect(within(menu).queryByRole('button', { name: 'Máy bay đến Huế' })).toBeNull()
  expect(within(menu).queryByRole('button', { name: 'Tàu hỏa đến Đà Nẵng' })).toBeNull()
  fireEvent.click(within(menu).getByRole('button', { name: 'Máy bay đến Đà Nẵng' }))
  expect(screen.queryByRole('dialog')).toBeNull()
  expect(screen.getByTestId('chart-price').textContent).toBe('Airline')
  fireEvent.click(screen.getByRole('button', { name: 'Tất cả phương tiện' }))
  expect(screen.queryByText(/Cùng thứ tự ở hai biểu đồ/)).toBeNull()
  expect(screen.getByTestId('chart-price').textContent?.split('|')).toHaveLength(6)
  expect(screen.getByTestId('chart-price').textContent).toBe(screen.getByTestId('chart-time').textContent)
  fireEvent.click(screen.getByRole('button', { name: /Điểm đến từ TP.HCM/ }))
  fireEvent.change(screen.getByRole('textbox', { name: 'Tìm điểm đến' }), { target: { value: 'Huế' } })
  expect(screen.queryByRole('button', { name: 'Máy bay đến Đà Nẵng' })).toBeNull()
  fireEvent.click(within(screen.getByRole('dialog')).getByRole('button', { name: 'Huế' }))
  expect(screen.getByTestId('chart-price').textContent).toBe('Hue Bus')
})
