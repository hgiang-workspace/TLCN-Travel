import { BarChart3, Compass, Sparkles } from 'lucide-react'
import { NavLink, Outlet } from 'react-router'

const navigation = [
  { to: '/market', label: 'Phân tích du lịch', icon: BarChart3 },
  { to: '/semantic-search', label: 'Tìm kiếm ngữ nghĩa', icon: Sparkles },
]

export function AppShell() {
  return <div className="min-h-screen bg-canvas font-sans text-ink">
    <aside className="fixed inset-y-0 left-0 z-20 hidden w-56 flex-col border-r border-line bg-white md:flex">
      <div className="flex items-center gap-2 px-5 py-7">
        <Compass className="size-6 shrink-0 text-brand" aria-hidden="true" />
        <div><p className="text-lg font-semibold leading-tight">Du lịch Việt Nam</p>
          <p className="mt-1 text-[11px] text-muted">Phân tích & khám phá</p></div>
      </div>
      <nav className="mt-5 space-y-2 px-3" aria-label="Điều hướng chính">
        {navigation.map(({ icon: Icon, ...item }) => <NavLink key={item.to} {...item}
          className={({ isActive }) => `flex min-h-12 items-center gap-3 rounded-xl px-3 text-[13px] font-medium ${isActive ? 'bg-brand-soft text-brand' : 'text-muted hover:bg-canvas'}`}>
          <Icon className="size-4 shrink-0" aria-hidden="true" />{item.label}
        </NavLink>)}
      </nav>
    </aside>
    <div className="md:pl-56">
      <main className="mobile-safe mx-auto min-h-screen max-w-[1216px] px-5 py-7 md:px-[38px] md:py-9"><Outlet /></main>
    </div>
    <nav className="fixed inset-x-0 bottom-0 z-30 flex justify-around border-t border-line bg-white p-2 md:hidden" aria-label="Điều hướng di động">
      {navigation.map(({ icon: Icon, ...item }) => <NavLink key={item.to} {...item}
        className={({ isActive }) => `flex flex-1 flex-col items-center gap-1 rounded-lg px-2 py-2 text-xs ${isActive ? 'bg-brand-soft text-brand' : 'text-muted'}`}>
        <Icon className="size-4" aria-hidden="true" />{item.label}
      </NavLink>)}
    </nav>
  </div>
}
