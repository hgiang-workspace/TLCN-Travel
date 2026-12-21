import { Pause, Play } from 'lucide-react'
import { useState } from 'react'
import { Outlet, useLocation } from 'react-router'
import { TravelAtmosphere } from '../../features/explore/TravelAtmosphere'
import { ExploreSidebar } from '../../features/explore/ExploreSidebar'
import './premium-shell.css'

const pageTitles: Record<string, string> = {
  '/market': 'Phân tích du lịch',
  '/semantic-search': 'Tìm kiếm ngữ nghĩa',
}

export function AppShell() {
  const { pathname } = useLocation()
  const exploring = pathname === '/explore' || pathname.startsWith('/explore/place/') || pathname === '/'
  const [motion, setMotion] = useState(true)
  const current = pageTitles[pathname] ?? 'Khám phá Việt Nam'
  return <>
    <ExploreSidebar />
    {exploring ? <div className="explore-layout">
      <main className="explore-main"><p className="explore-breadcrumb">TRAVEL INTELLIGENCE</p><Outlet /></main>
    </div> : <div className={`premium-shell min-h-screen bg-canvas font-sans text-ink ${!motion ? 'shell-motion-paused' : ''}`}>
      <TravelAtmosphere />
      <div className="md:pl-56">
        <main className="mobile-safe mx-auto min-h-screen max-w-[1600px] px-5 py-7 md:px-[30px] md:py-9"><div className="premium-topbar"><span>TRAVEL INTELLIGENCE <i /> <strong>{current}</strong></span><button className="shell-motion-control" aria-pressed={motion} onClick={() => setMotion(!motion)}>{motion ? <Pause size={13} /> : <Play size={13} />}{motion ? 'Tắt chuyển động' : 'Bật chuyển động'}</button></div><Outlet /></main>
      </div>
    </div>}
  </>
}
