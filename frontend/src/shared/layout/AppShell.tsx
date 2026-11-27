import { BarChart3, Compass, LayoutDashboard, MapPin, Search, Sparkles } from 'lucide-react'
import { NavLink, Outlet, useLocation } from 'react-router'
import { AppProvider } from '../context/AppContext'
import { DemoBadge } from '../components/UI'

const nav = [
  { to: '/', label: 'Tổng quan', icon: LayoutDashboard, end: true },
  { to: '/market', label: 'Dashboard B2B', icon: BarChart3 },
  { to: '/explore', label: 'Khám phá', icon: Search },
  { to: '/places', label: 'Địa điểm & So sánh', icon: MapPin },
  { to: '/semantic-search', label: 'Ngữ nghĩa', icon: Sparkles },
]
const crumbs: Record<string, string> = {
  '/': 'Overview · Coverage', '/market': 'Xu hướng · Marketing · Chất lượng & Giao thông',
  '/explore': 'Keyword · Geo discovery', '/places': 'Profile · Evidence · Compare',
  '/semantic-search': 'Semantic Search Playground',
}

function Shell() {
  const { pathname } = useLocation()
  const semantic = pathname === '/semantic-search'
  const market = pathname === '/market'
  return <div className="min-h-screen bg-canvas font-sans text-ink">
    <aside className="fixed inset-y-0 left-0 z-20 hidden w-56 border-r border-line bg-white md:flex md:flex-col">
      <div className="px-7 pt-6"><div className="flex items-center gap-2 text-[23px] font-bold"><Compass className="size-6 text-brand" />la bàn</div><p className="mt-1 text-[9px] font-semibold text-muted">TRAVEL INTELLIGENCE</p></div>
      <p className="mt-12 px-7 text-[10px] font-semibold text-muted">WORKSPACE</p>
      <nav className="mt-3 space-y-1 px-4">{nav.map(({ icon: Icon, ...item }) => <NavLink key={item.to} {...item} className={({ isActive }) => `flex h-[43px] items-center gap-4 rounded-[10px] px-3 text-[13px] font-medium ${isActive ? 'bg-brand-soft font-semibold text-brand' : 'text-muted hover:bg-canvas'}`}><Icon className="size-4" />{item.label}</NavLink>)}</nav>
      <div className="mt-auto px-7 pb-10"><p className="text-[10px] font-semibold text-muted">DATA TRANSPARENCY</p><p className="demo-label mt-5 text-[11px] text-muted">{market ? 'Nguồn và độ phủ theo từng dashboard' : semantic ? 'TripAdvisor' : 'TripAdvisor · Gold đã xác minh'}</p></div>
    </aside>
    <div className="md:pl-56">
      <header className="sticky top-0 z-10 flex h-[74px] items-center justify-between border-b border-line bg-white px-5 md:px-[37px]">
        <p className="hidden text-xs font-medium text-muted sm:block">LA BÀN&nbsp;&nbsp; / &nbsp;&nbsp;{crumbs[pathname]}</p>
        {market ? <span className="chip chip-active ml-auto">Market Intelligence · B2B</span> : <div className="ml-auto flex items-center gap-2"><select aria-label="Khu vực" className="chip chip-active appearance-none pr-6" disabled><option>Toàn bộ dữ liệu TripAdvisor</option></select>{!semantic && <select aria-label="Kỳ dữ liệu" className="chip appearance-none pr-6" disabled><option>Gold build hiện tại</option></select>}<DemoBadge source={semantic ? 'TripAdvisor' : undefined} /></div>}
      </header>
      <main className="mobile-safe mx-auto min-h-[826px] max-w-[1216px] px-5 py-8 md:px-[38px]"><Outlet /></main>
    </div>
    <nav className="fixed inset-x-0 bottom-0 z-30 flex justify-around border-t border-line bg-white p-2 md:hidden">{nav.map(({ icon: Icon, ...item }) => <NavLink key={item.to} {...item} className={({ isActive }) => `flex flex-col items-center gap-1 rounded-lg px-2 py-1 text-[9px] ${isActive ? 'text-brand' : 'text-muted'}`}><Icon className="size-4" />{item.label}</NavLink>)}</nav>
  </div>
}

export function AppShell() { return <AppProvider><Shell /></AppProvider> }
