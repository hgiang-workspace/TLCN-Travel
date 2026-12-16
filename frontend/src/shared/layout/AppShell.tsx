import { Pause, Play } from 'lucide-react'
import { useState } from 'react'
import { Outlet, useLocation } from 'react-router'
import { TravelAtmosphere } from '../../features/explore/TravelAtmosphere'
import { ExploreSidebar } from '../../features/explore/ExploreSidebar'
import './premium-shell.css'

export function AppShell() {
  const { pathname } = useLocation()
  const [motion, setMotion] = useState(true)
  const market = pathname === '/market' || pathname === '/market/'

  return <div className="travel-layout">
    <div className="shared-travel-nav"><ExploreSidebar /></div>
    {market ? (
      <div className={`premium-shell min-h-screen font-sans text-ink ${motion ? '' : 'shell-motion-paused'}`}>
        <TravelAtmosphere />
        <main className="explore-main mobile-safe min-h-screen">
          <div className="premium-topbar">
            <span>TRAVEL INTELLIGENCE <i /> <strong>Phân tích du lịch</strong></span>
            <button className="shell-motion-control" aria-pressed={motion} onClick={() => setMotion(!motion)}>{motion ? <Pause size={13} /> : <Play size={13} />}{motion ? 'Tắt chuyển động' : 'Bật chuyển động'}</button>
          </div>
          <Outlet />
        </main>
      </div>
    ) : (
      <div className="explore-layout">
        <main className="explore-main">
          <p className="explore-breadcrumb">TRAVEL INTELLIGENCE</p>
          <Outlet />
        </main>
      </div>
    )}
  </div>
}
