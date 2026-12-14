import { BarChart3, Compass, Sparkles, Pause, Play, ArrowUpRight } from 'lucide-react'
import { useState } from 'react'
import { NavLink, Outlet, useLocation } from 'react-router'
import { TravelAtmosphere } from '../../features/explore/TravelAtmosphere'
import { ExploreSidebar } from '../../features/explore/ExploreSidebar'
import './premium-shell.css'

const navigation = [
  { to: '/explore', label: 'Khám phá Việt Nam', icon: Compass },
  { to: '/market', label: 'Phân tích du lịch', icon: BarChart3 },
  { to: '/semantic-search', label: 'Tìm kiếm ngữ nghĩa', icon: Sparkles },
]

export function AppShell() {
  const { pathname } = useLocation()
  const exploring = pathname === '/explore' || pathname === '/'
  const [motion, setMotion] = useState(true)
  const current = navigation.find(item => item.to === pathname)?.label ?? 'Khám phá Việt Nam'
  if (exploring) return <div className="explore-layout">
    <ExploreSidebar />
    <main className="explore-main"><p className="explore-breadcrumb">TRAVEL INTELLIGENCE</p><Outlet /></main>
  </div>
  return <div className={`premium-shell min-h-screen bg-canvas font-sans text-ink ${exploring ? 'explorer-shell' : ''} ${!exploring && !motion ? 'shell-motion-paused' : ''}`}>
    <TravelAtmosphere />
    <aside className="premium-sidebar fixed inset-y-0 left-0 z-20 hidden w-56 flex-col border-r border-line bg-white md:flex">
      <div className="flex items-center gap-2 px-5 py-7">
        <Compass className="size-6 shrink-0 text-brand" aria-hidden="true" />
        <div><p className="text-lg font-semibold leading-tight">Du lịch Việt Nam</p>
          <p className="mt-1 text-[11px] text-muted">Phân tích & khám phá</p></div>
      </div>
      <p className="sidebar-section-label">KHÔNG GIAN DU LỊCH</p>
      <nav className="mt-5 space-y-2 px-3" aria-label="Điều hướng chính">
        {navigation.map(({ icon: Icon, ...item }) => <NavLink key={item.to} {...item}
          className={({ isActive }) => `flex min-h-12 items-center gap-3 rounded-xl px-3 text-[13px] font-medium ${isActive ? 'bg-brand-soft text-brand' : 'text-muted hover:bg-canvas'}`}>
          <Icon className="size-4 shrink-0" aria-hidden="true" />{item.label}
        </NavLink>)}
      </nav>
      <TravelAtmosphere compact />
      <div className="sidebar-signature"><span>VIETNAM, WORTH EXPLORING</span><ArrowUpRight size={16} /></div>
    </aside>
    <div className="md:pl-56">
      <main className="mobile-safe mx-auto min-h-screen max-w-[1600px] px-5 py-7 md:px-[30px] md:py-9"><div className="premium-topbar"><span>TRAVEL INTELLIGENCE <i /> <strong>{current}</strong></span>{!exploring && <button className="shell-motion-control" aria-pressed={motion} onClick={() => setMotion(!motion)}>{motion ? <Pause size={13} /> : <Play size={13} />}{motion ? 'Tắt chuyển động' : 'Bật chuyển động'}</button>}</div><Outlet /></main>
    </div>
    <nav className="fixed inset-x-0 bottom-0 z-30 flex justify-around border-t border-line bg-white p-2 md:hidden" aria-label="Điều hướng di động">
      {navigation.map(({ icon: Icon, ...item }) => <NavLink key={item.to} {...item}
        className={({ isActive }) => `flex flex-1 flex-col items-center gap-1 rounded-lg px-2 py-2 text-xs ${isActive ? 'bg-brand-soft text-brand' : 'text-muted'}`}>
        <Icon className="size-4" aria-hidden="true" />{item.label}
      </NavLink>)}
    </nav>
  </div>
}
