import { Link, useLocation } from 'react-router'
import { useQueryClient } from '@tanstack/react-query'
import { prefetchMarket } from '../market/marketQueries'
import { BarChart3, Bookmark, Compass, Route } from 'lucide-react'
import './explore-search.css'

const icons = {
  brand: '45e8bc6457de6d24.svg', pin: '35da1a8103a120fa.svg',
  chart: '2830482f7b65e0c4.svg', heart: 'f7a7723edbe5431c.svg',
  favorite: 'a8a6c49b63e9b3fc.svg', spark: 'ca110ffc997bd907.svg',
  search: 'beebd4da4cee6af0.svg', add: '9476715cee8407cc.svg',
  check: '9dd1b17b66721988.svg', checkbox: 'e1d5237aeca61d94.svg',
  plus: 'e59c83ea2f788072.svg', minus: '533d311ab272dfc1.svg',
} as const

export function ExploreIcon({ name }: { name: keyof typeof icons }) {
  return <img className="explore-icon" src={`/figma/explore/${icons[name]}`} alt="" aria-hidden="true" />
}

export function ExploreSidebar() {
  const client = useQueryClient()
  const warmMarket = () => { void prefetchMarket(client) }
  const { pathname: route } = useLocation()
  const pathname = route.startsWith('/semantic-search') ? '/explore' : route
  const links = [
    { to: '/explore', label: 'Khám phá Du Lịch', icon: Compass },
    { to: '/saved', label: 'Địa điểm đã lưu', icon: Bookmark },
    { to: '/trips', label: 'Lịch trình của tôi', icon: Route },
    { to: '/market', label: 'Phân tích du lịch', icon: BarChart3, preload: warmMarket },
  ]
  return <>
    <aside className="explore-sidebar">
      <Link to="/explore" className="explore-brand" aria-label="Du lịch Việt Nam — trang Khám phá">
        <ExploreIcon name="brand" />
        <span><strong>Du lịch Việt Nam</strong><small>TRAVEL INTELLIGENCE</small></span>
      </Link>
      <p className="explore-sidebar-caption">KHÁM PHÁ VIỆT NAM</p>
      <nav aria-label="Điều hướng chính" className="explore-navigation">
        {links.map(({ icon: Icon, ...link }) => <Link key={link.label} to={link.to} onMouseEnter={link.preload} onFocus={link.preload} onPointerDown={link.preload} className={pathname === link.to || pathname.startsWith(link.to + '/') ? 'is-current' : ''} aria-current={pathname === link.to || pathname.startsWith(link.to + '/') ? 'page' : undefined}>
          <Icon size={18} />{link.label}
        </Link>)}
      </nav>
      <img className="explore-sidebar-art" src="/figma/explore/7745b59854610748.png" alt="Phong cảnh Việt Nam" />
    </aside>
    <nav className="explore-mobile-nav" aria-label="Điều hướng di động">
      {links.map(({ icon: Icon, ...link }) => <Link key={link.label} to={link.to} onMouseEnter={link.preload} onFocus={link.preload} onPointerDown={link.preload} className={pathname === link.to || pathname.startsWith(link.to + '/') ? 'is-current' : ''} aria-current={pathname === link.to || pathname.startsWith(link.to + '/') ? 'page' : undefined}>
        <Icon size={18} />{link.label}
      </Link>)}
    </nav>
  </>
}
