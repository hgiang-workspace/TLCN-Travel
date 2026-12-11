import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'
import { ExplorerPage } from './ExplorerPage'

afterEach(() => { cleanup(); vi.unstubAllGlobals() })
const asset = { viewBox: '0 0 600 642', features: [
  { province_id: 'vn63:lam-dong', province_name: 'Lâm Đồng', path: 'M0 0H20V20Z', bounds: [0, 0, 20, 20] },
  { province_id: 'vn63:khanh-hoa', province_name: 'Khánh Hòa', path: 'M20 20H40V40Z', bounds: [20, 20, 40, 40] },
] }
it('selects geography from the map, switches domains and pauses motion', async () => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => asset }))
  const { container } = render(<MemoryRouter><ExplorerPage /></MemoryRouter>)
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Khánh Hòa' }))
  const panel = screen.getByRole('complementary', { name: 'Khám phá địa phương' })
  expect(within(panel).getByRole('heading', { name: 'Khánh Hòa' })).toBeTruthy()
  expect(screen.getByText('Theo những con sóng')).toBeTruthy()
  fireEvent.click(screen.getByRole('tab', { name: 'Lưu trú' }))
  expect(screen.getByRole('tabpanel').textContent).toContain('chưa được kết nối')
  fireEvent.click(screen.getByRole('button', { name: 'Tắt chuyển động' }))
  expect(container.querySelector('.motion-paused')).toBeTruthy()
  fireEvent.change(screen.getByRole('textbox', { name: 'Tìm tỉnh thành' }), { target: { value: 'Lâm' } })
  fireEvent.click(screen.getByRole('button', { name: 'Lâm Đồng' }))
  expect(within(panel).getByRole('heading', { name: 'Lâm Đồng' })).toBeTruthy()
})
it('offers retry when the boundary asset is unavailable', async () => {
  vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
  render(<MemoryRouter><ExplorerPage /></MemoryRouter>)
  expect(await screen.findByRole('alert')).toBeTruthy()
  expect(screen.getByRole('button', { name: 'Thử lại' })).toBeTruthy()
})
