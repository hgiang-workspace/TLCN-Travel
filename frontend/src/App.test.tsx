import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'
import App from './App'

vi.mock('./features/market/MarketPage', () => ({ MarketPage: () => <h1>Phân tích du lịch</h1> }))
vi.mock('./features/search/SemanticSearchPage', () => ({ SemanticSearchPage: () => <h1>Tìm kiếm ngữ nghĩa</h1> }))
vi.mock('./features/explore/ExplorerPage', () => ({ ExplorerPage: () => <h1>Khám phá Việt Nam</h1> }))
afterEach(cleanup)

it('keeps the same four destinations on discovery and analysis', async () => {
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter><App /></MemoryRouter></QueryClientProvider>)
  await screen.findByRole('heading', { name: 'Khám phá Việt Nam' })
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  expect(within(nav).getAllByRole('link').map(link => link.textContent)).toEqual([
    'Khám phá Du Lịch', 'Địa điểm đã lưu', 'Lịch trình của tôi', 'Phân tích du lịch',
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
  expect(analysisNav).toBe(nav)
  for (const menu of screen.getAllByRole('navigation')) {
    expect(within(menu).getAllByRole('link').map(link => link.textContent)).toEqual([
      'Khám phá Du Lịch', 'Địa điểm đã lưu', 'Lịch trình của tôi', 'Phân tích du lịch',
    ])
    expect(within(menu).getByRole('link', { current: 'page' }).textContent).toBe('Phân tích du lịch')
  }
})

it('keeps semantic search under discovery', async () => {
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter initialEntries={['/semantic-search']}><App /></MemoryRouter></QueryClientProvider>)
  await screen.findByRole('heading', { name: 'Tìm kiếm ngữ nghĩa' })
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  expect(within(nav).getByRole('link', { current: 'page' }).textContent).toBe('Khám phá Du Lịch')
})

it.each(['/places?id=old-place', '/unknown'])(
  'redirects a retired or unknown route to analysis: %s', async route => {
    render(<QueryClientProvider client={new QueryClient()}><MemoryRouter initialEntries={[route]}><App /></MemoryRouter></QueryClientProvider>)
    await screen.findByRole('heading', { name: 'Phân tích du lịch' })
  },
)
