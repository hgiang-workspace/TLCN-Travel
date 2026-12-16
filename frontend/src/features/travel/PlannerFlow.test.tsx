import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import App from '../../App'
import { mockPlaces, mockTrips } from '../../mocks/travel'
import { getTravelSnapshot, toggleSaved, travelStorageKey } from '../../state/travelStore'
import { overlaps } from '../../services/itineraryEngine'

vi.mock('../market/MarketPage', () => ({ MarketPage: () => <h1>Phân tích du lịch</h1> }))
const map = { viewBox: '0 0 600 642', features: [
  { province_id: 'vn63:da-nang', province_name: 'Đà Nẵng', path: 'M0 0H20V20Z', bounds: [0, 0, 20, 20] },
  { province_id: 'vn63:lam-dong', province_name: 'Lâm Đồng', path: 'M30 30H50V50Z', bounds: [30, 30, 50, 50] },
] }
beforeEach(() => {
  localStorage.clear(); vi.stubEnv('VITE_USE_MOCK_DATA', 'true')
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => map }))
})
afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.unstubAllEnvs() })
function show(route = '/explore') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } })
  return render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[route]}><App /></MemoryRouter></QueryClientProvider>)
}
function openSaved() { fireEvent.click(within(screen.getByRole('navigation', { name: 'Điều hướng chính' })).getByRole('link', { name: 'Địa điểm đã lưu' })) }
function openTrips() { fireEvent.click(within(screen.getByRole('navigation', { name: 'Điều hướng chính' })).getByRole('link', { name: 'Lịch trình của tôi' })) }
async function submitTrip(modal: HTMLElement) {
  const button = within(modal).getByRole('button', { name: 'Tạo lịch trình' })
  await waitFor(() => expect(button.hasAttribute('disabled')).toBe(false))
  fireEvent.click(button)
}

it('completes province → save → multi-select → suggest → edit → unsave → refresh', async () => {
  const view = show()
  fireEvent.click(screen.getByRole('link', { name: /Xem tất cả địa điểm/ }))
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Đà Nẵng' }))
  fireEvent.click(await screen.findByRole('button', { name: 'Lưu Biển Mỹ Khê' }))
  fireEvent.click(screen.getByRole('button', { name: 'Lưu Cầu Rồng' }))
  fireEvent.click(screen.getByRole('tab', { name: 'Ăn uống' }))
  fireEvent.click(screen.getByRole('button', { name: 'Lưu Mì Quảng Bên Hiên' }))
  openSaved()
  fireEvent.click(await screen.findByRole('button', { name: 'Chọn tất cả' }))
  fireEvent.click(within(screen.getByRole('region', { name: 'Địa điểm đã chọn' })).getByRole('button', { name: 'Tạo lịch trình' }))
  const modal = screen.getByRole('dialog', { name: 'Tạo lịch trình' })
  fireEvent.change(within(modal).getByLabelText('Tên chuyến đi'), { target: { value: 'Biển và hương vị' } })
  fireEvent.change(within(modal).getByLabelText('Ngày bắt đầu'), { target: { value: '2026-12-18' } })
  fireEvent.change(within(modal).getByLabelText('Ngày kết thúc'), { target: { value: '2026-12-20' } })
  fireEvent.click(within(modal).getByRole('radio', { name: 'Gợi ý lịch trình' }))
  fireEvent.click(await within(modal).findByRole('checkbox', { name: /Đêm nhạc Đà Nẵng/ }))
  await submitTrip(modal)
  await screen.findByRole('heading', { name: 'Biển và hương vị' })
  let trip = getTravelSnapshot('mock').trips.find(t => t.name === 'Biển và hương vị')!
  expect(trip.days.flatMap(day => day.stops)).toHaveLength(3)
  expect(trip.status).toBe('planned')
  const festival = trip.days[0].stops.find(stop => stop.event)
  expect(festival?.event?.date).toBe('2026-12-18')
  expect(festival?.startTime).toBe('18:00')
  expect(screen.getByRole('region', { name: 'Timeline chuyến đi' })).toBeTruthy()
  expect(screen.getByRole('complementary', { name: 'Bản đồ chuyến đi' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Chỉnh sửa giờ Biển Mỹ Khê' }))
  const edit = screen.getByRole('dialog', { name: 'Chỉnh sửa Biển Mỹ Khê' })
  fireEvent.change(within(edit).getByLabelText('Giờ bắt đầu'), { target: { value: '10:00' } })
  fireEvent.change(within(edit).getByLabelText('Thời lượng (phút)'), { target: { value: '60' } })
  fireEvent.click(within(edit).getByRole('button', { name: 'Lưu điểm dừng' }))
  fireEvent.change(screen.getByLabelText('Ghi chú Biển Mỹ Khê'), { target: { value: 'Mang theo nước uống' } })
  trip = getTravelSnapshot('mock').trips.find(t => t.id === trip.id)!
  fireEvent.change(screen.getByLabelText('Chuyển ngày cho Biển Mỹ Khê'), { target: { value: trip.days[1].id } })
  expect((screen.getByLabelText('Ghi chú Biển Mỹ Khê') as HTMLInputElement).value).toBe('Mang theo nước uống')
  openSaved()
  fireEvent.click(await screen.findByRole('button', { name: 'Bỏ lưu Biển Mỹ Khê' }))
  expect(getTravelSnapshot('mock').saved.some(p => p.id === mockPlaces[0].id)).toBe(false)
  const id = trip.id
  view.unmount(); show(`/trips/${encodeURIComponent(id)}`)
  await screen.findByRole('heading', { name: 'Biển và hương vị' })
  fireEvent.click(screen.getByRole('tab', { name: /Ngày 2/ }))
  expect((screen.getByLabelText('Ghi chú Biển Mỹ Khê') as HTMLInputElement).value).toBe('Mang theo nước uống')
  trip = getTravelSnapshot('mock').trips.find(t => t.id === id)!
  for (const day of trip.days) for (const stop of day.stops) expect(overlaps(day.stops.filter(s => s.id !== stop.id), stop)).toBe(false)
  const persisted = JSON.parse(localStorage.getItem(travelStorageKey('mock'))!)
  expect(persisted.trips.find((t: { id: string }) => t.id === id).days.flatMap((d: { stops: { place: { id: string } }[] }) => d.stops).some((s: { place: { id: string } }) => s.place.id === mockPlaces[0].id)).toBe(true)
})

it('validates reversed dates and out-of-province selections instead of silently dropping them', async () => {
  toggleSaved(mockPlaces[0]); toggleSaved(mockPlaces[10])
  show('/saved')
  fireEvent.click(screen.getByRole('button', { name: 'Chọn tất cả' }))
  fireEvent.click(within(screen.getByRole('region', { name: 'Địa điểm đã chọn' })).getByRole('button', { name: 'Tạo lịch trình' }))
  const modal = screen.getByRole('dialog', { name: 'Tạo lịch trình' })
  fireEvent.change(within(modal).getByLabelText('Tỉnh thành chuyến đi'), { target: { value: mockPlaces[0].provinceId } })
  fireEvent.change(within(modal).getByLabelText('Ngày bắt đầu'), { target: { value: '2026-12-20' } })
  fireEvent.change(within(modal).getByLabelText('Ngày kết thúc'), { target: { value: '2026-12-18' } })
  await submitTrip(modal)
  expect(within(modal).getByRole('alert').textContent).toContain('ngày kết thúc')
  expect(within(modal).getByRole('alert').textContent).toContain('tỉnh thành')
  expect(getTravelSnapshot('mock').trips.some(t => t.name === 'Khám phá Đà Nẵng')).toBe(false)
})

it('edits trip metadata, duplicates independently and requires confirmation before deletion', async () => {
  toggleSaved(mockPlaces[0])
  show('/trips')
  await screen.findByRole('heading', { name: 'Ba ngày ở Đà Nẵng' })
  fireEvent.click(screen.getByRole('button', { name: 'Chỉnh sửa Ba ngày ở Đà Nẵng' }))
  const modal = screen.getByRole('dialog', { name: 'Chỉnh sửa chuyến đi' })
  fireEvent.change(within(modal).getByLabelText('Tên chuyến đi'), { target: { value: 'Đà Nẵng của tôi' } })
  fireEvent.change(within(modal).getByLabelText('Trạng thái'), { target: { value: 'completed' } })
  fireEvent.click(within(modal).getByRole('button', { name: 'Lưu thay đổi' }))
  expect(await screen.findByRole('heading', { name: 'Đà Nẵng của tôi' })).toBeTruthy()
  openTrips()
  expect(await screen.findByText('Đã hoàn thành')).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Nhân bản Đà Nẵng của tôi' }))
  expect(await screen.findByRole('heading', { name: 'Đà Nẵng của tôi (bản sao)' })).toBeTruthy()
  openTrips()
  fireEvent.click(await screen.findByRole('button', { name: 'Xóa Đà Nẵng của tôi (bản sao)' }))
  let confirmation = screen.getByRole('dialog', { name: 'Xóa chuyến đi?' })
  fireEvent.click(within(confirmation).getByRole('button', { name: 'Giữ chuyến đi' }))
  expect(getTravelSnapshot('mock').trips).toHaveLength(4)
  fireEvent.click(screen.getByRole('button', { name: 'Xóa Đà Nẵng của tôi (bản sao)' }))
  confirmation = screen.getByRole('dialog', { name: 'Xóa chuyến đi?' })
  fireEvent.click(within(confirmation).getByRole('button', { name: 'Xóa chuyến đi' }))
  expect(getTravelSnapshot('mock').trips).toHaveLength(3)
  expect(getTravelSnapshot('mock').trips.some(t => t.name === 'Đà Nẵng của tôi')).toBe(true)
  expect(getTravelSnapshot('mock').saved).toHaveLength(1)
})

it('rejects overlapping manual edits and leaves the original stop intact', async () => {
  show(`/trips/${encodeURIComponent(mockTrips[0].id)}`)
  await screen.findByRole('heading', { name: mockTrips[0].name })
  fireEvent.click(screen.getByRole('button', { name: 'Chỉnh sửa giờ Biển Mỹ Khê' }))
  const modal = screen.getByRole('dialog', { name: 'Chỉnh sửa Biển Mỹ Khê' })
  fireEvent.change(within(modal).getByLabelText('Giờ bắt đầu'), { target: { value: '11:30' } })
  fireEvent.click(within(modal).getByRole('button', { name: 'Lưu điểm dừng' }))
  expect(within(modal).getByRole('alert').textContent).toContain('không trùng lịch')
  expect(getTravelSnapshot('mock').trips.find(t => t.id === mockTrips[0].id)!.days[0].stops[0].startTime).toBe('08:00')
})

it('shows capacity leftovers and lets users assign them to an added day', async () => {
  mockPlaces.slice(0, 8).forEach(toggleSaved)
  show('/trips')
  fireEvent.click(screen.getByRole('button', { name: 'Tạo lịch trình' }))
  const modal = screen.getByRole('dialog', { name: 'Tạo lịch trình' })
  fireEvent.change(within(modal).getByLabelText('Tên chuyến đi'), { target: { value: 'Một ngày nhiều điểm' } })
  await within(modal).findByRole('option', { name: 'Đà Nẵng' })
  fireEvent.change(within(modal).getByLabelText('Tỉnh thành chuyến đi'), { target: { value: mockPlaces[0].provinceId } })
  fireEvent.change(within(modal).getByLabelText('Ngày bắt đầu'), { target: { value: '2026-12-18' } })
  fireEvent.change(within(modal).getByLabelText('Ngày kết thúc'), { target: { value: '2026-12-18' } })
  fireEvent.change(within(modal).getByLabelText('Nhịp độ'), { target: { value: 'relaxed' } })
  const savedChoices = within(modal).getAllByRole('checkbox')
  savedChoices.forEach(choice => fireEvent.click(choice))
  fireEvent.click(within(modal).getByRole('radio', { name: 'Gợi ý lịch trình' }))
  await submitTrip(modal)
  await screen.findByRole('heading', { name: 'Một ngày nhiều điểm' })
  const pending = screen.getByRole('region', { name: 'Địa điểm chưa phân bổ' })
  expect(within(pending).getAllByRole('button', { name: 'Thêm vào ngày 1' })).toHaveLength(5)
  fireEvent.click(screen.getByRole('button', { name: 'Thêm ngày' }))
  fireEvent.click(screen.getByRole('tab', { name: /Ngày 2/ }))
  fireEvent.click(within(pending).getAllByRole('button', { name: 'Thêm vào ngày 2' })[0])
  const trip = getTravelSnapshot('mock').trips.find(t => t.name === 'Một ngày nhiều điểm')!
  expect(trip.days[1].stops).toHaveLength(1)
  expect(trip.unassigned).toHaveLength(4)
  const ids = [...trip.days.flatMap(day => day.stops.map(stop => stop.place.id)), ...trip.unassigned!.map(item => item.place.id)]
  expect(new Set(ids).size).toBe(8)
})
