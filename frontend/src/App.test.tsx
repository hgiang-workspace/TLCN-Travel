import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'
import App from './App'

vi.mock('./features/market/MarketPage', () => ({ MarketPage: () => <h1>Phân tích du lịch</h1> }))
vi.mock('./features/search/SemanticSearchPage', () => ({ SemanticSearchPage: () => <h1>Tìm kiếm ngữ nghĩa</h1> }))
vi.mock('./features/explore/ExplorerPage', () => ({ ExplorerPage: () => <h1>Khám phá Việt Nam</h1> }))
afterEach(cleanup)

it('keeps the Explore sidebar, logo and menu mounted while navigating between pages', async () => {
  render(<MemoryRouter><App /></MemoryRouter>)
  await screen.findByRole('heading', { name: 'Khám phá Việt Nam' })
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  const sidebar = document.querySelector('.explore-sidebar')
  const brand = screen.getByRole('link', { name: 'Du lịch Việt Nam — trang Khám phá' })
  const logoSrc = brand.querySelector('img')?.getAttribute('src')
  expect(sidebar).toBeTruthy()
  expect(logoSrc).toBeTruthy()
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
  expect(analysisNav).toBe(nav)
  expect(document.querySelector('.explore-sidebar')).toBe(sidebar)
  expect(screen.getByRole('link', { name: 'Du lịch Việt Nam — trang Khám phá' })).toBe(brand)
  expect(brand.querySelector('img')?.getAttribute('src')).toBe(logoSrc)
  expect(within(analysisNav).getAllByRole('link').map(link => link.textContent)).toEqual([
    'Khám phá Du Lịch', 'Phân tích du lịch', 'Địa điểm đã lưu',
  ])
  expect(within(nav).getByRole('link', { name: 'Phân tích du lịch' }).getAttribute('aria-current')).toBe('page')
  expect(within(nav).getByRole('link', { name: 'Khám phá Du Lịch' }).getAttribute('aria-current')).toBeNull()
  fireEvent.click(within(nav).getByRole('link', { name: 'Địa điểm đã lưu' }))
  await screen.findByRole('heading', { name: 'Khám phá Việt Nam' })
  expect(document.querySelector('.explore-sidebar')).toBe(sidebar)
  expect(within(nav).getByRole('link', { name: 'Địa điểm đã lưu' }).getAttribute('aria-current')).toBe('page')
  const mobileNav = screen.getByRole('navigation', { name: 'Điều hướng di động' })
  expect(within(mobileNav).getByRole('link', { name: 'Địa điểm đã lưu' }).getAttribute('aria-current')).toBe('page')
  fireEvent.click(brand)
  await waitFor(() => expect(within(nav).getByRole('link', { name: 'Khám phá Du Lịch' }).getAttribute('aria-current')).toBe('page'))
  expect(within(nav).getByRole('link', { name: 'Địa điểm đã lưu' }).getAttribute('aria-current')).toBeNull()
  expect(document.querySelector('.explore-sidebar')).toBe(sidebar)
})

it('keeps the semantic search URL reachable with the shared Explore menu', async () => {
  render(<MemoryRouter initialEntries={['/semantic-search']}><App /></MemoryRouter>)
  await screen.findByRole('heading', { name: 'Tìm kiếm ngữ nghĩa' })
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  expect(within(nav).getAllByRole('link').map(link => link.textContent)).toEqual([
    'Khám phá Du Lịch', 'Phân tích du lịch', 'Địa điểm đã lưu',
  ])
  expect(nav.querySelector('[aria-current="page"]')).toBeNull()
  expect(document.querySelector('.explore-sidebar')).toBeTruthy()
})

it.each(['/places?id=old-place', '/unknown'])(
  'redirects a retired or unknown route to analysis: %s', async route => {
    render(<MemoryRouter initialEntries={[route]}><App /></MemoryRouter>)
    await screen.findByRole('heading', { name: 'Phân tích du lịch' })
  },
)
