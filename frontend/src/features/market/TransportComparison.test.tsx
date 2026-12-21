import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { getJson } from '../../api/client'
import { TransportComparison } from './TransportComparison'

vi.mock('../../api/client', () => ({ getJson: vi.fn() }))
vi.mock('./OperatorBars', () => ({ OperatorBars: ({ groups, metric }: { groups: { name: string }[]; metric: string }) => <div data-testid={`chart-${metric}`}>{groups.map(g => g.name).join('|')}</div> }))
afterEach(() => { cleanup(); vi.clearAllMocks() })

it('replaces tree with a searchable destination picker and available transport icons', async () => {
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
