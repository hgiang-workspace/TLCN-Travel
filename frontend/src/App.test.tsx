import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'
import App from './App'

vi.mock('./features/market/MarketPage', () => ({ MarketPage: () => <h1>Phân tích du lịch</h1> }))
vi.mock('./features/search/SemanticSearchPage', () => ({ SemanticSearchPage: () => <h1>Tìm kiếm ngữ nghĩa</h1> }))
vi.mock('./features/explore/ExplorerPage', () => ({ ExplorerPage: () => <h1>Khám phá Việt Nam</h1> }))
afterEach(cleanup)

it('opens the Figma discovery layout and keeps the original analysis layout reachable', async () => {
  render(<MemoryRouter><App /></MemoryRouter>)
  await screen.findByRole('heading', { name: 'Khám phá Việt Nam' })
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  expect(within(nav).getAllByRole('link').map(link => link.textContent)).toEqual([
    'Khám phá Du Lịch', 'Phân tích du lịch', 'Địa điểm đã lưu',
  ])
  expect(screen.queryByText('Tổng quan')).toBeNull()
  expect(screen.queryByText('Địa điểm & So sánh')).toBeNull()
  expect(screen.queryByText(/la bàn/i)).toBeNull()
  expect(document.querySelector('.explore-layout')).toBeTruthy()
  fireEvent.click(within(nav).getByRole('link', { name: 'Phân tích du lịch' }))
  await screen.findByRole('heading', { name: 'Phân tích du lịch' })
  expect(document.querySelector('.explore-layout')).toBeNull()
  expect(document.querySelector('.premium-shell')).toBeTruthy()
  const analysisNav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  expect(within(analysisNav).getAllByRole('link').map(link => link.textContent)).toEqual([
    'Khám phá Việt Nam', 'Phân tích du lịch', 'Tìm kiếm ngữ nghĩa',
  ])
  fireEvent.click(within(analysisNav).getByRole('link', { name: 'Tìm kiếm ngữ nghĩa' }))
  await screen.findByRole('heading', { name: 'Tìm kiếm ngữ nghĩa' })
})

it.each(['/places?id=old-place', '/unknown'])(
  'redirects a retired or unknown route to analysis: %s', async route => {
    render(<MemoryRouter initialEntries={[route]}><App /></MemoryRouter>)
    await screen.findByRole('heading', { name: 'Phân tích du lịch' })
  },
)
