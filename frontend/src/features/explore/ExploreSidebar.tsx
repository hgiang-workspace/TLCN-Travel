import { Link, useLocation, useSearchParams } from 'react-router'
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
  const { pathname } = useLocation()
  const [params] = useSearchParams()
  const exploring = pathname === '/explore' || pathname.startsWith('/explore/place/') || pathname === '/'
  const saved = exploring && params.get('saved') === '1'
  const links = [
    { to: '/explore', label: 'Khám phá Du Lịch', icon: 'pin' as const, active: exploring && !saved },
    { to: '/market', label: 'Phân tích du lịch', icon: 'chart' as const, active: pathname === '/market' },
    { to: '/explore?saved=1', label: 'Địa điểm đã lưu', icon: 'heart' as const, active: saved },
  ]
  return <>
    <aside className="explore-sidebar">
      <Link to="/explore" className="explore-brand" aria-label="Du lịch Việt Nam — trang Khám phá">
        <ExploreIcon name="brand" />
        <span><strong>Du lịch Việt Nam</strong><small>TRAVEL INTELLIGENCE</small></span>
      </Link>
      <p className="explore-sidebar-caption">KHÁM PHÁ VIỆT NAM</p>
      <nav aria-label="Điều hướng chính" className="explore-navigation">
        {links.map(link => <Link key={link.label} to={link.to} className={link.active ? 'is-current' : ''} aria-current={link.active ? 'page' : undefined}>
          <ExploreIcon name={link.icon} />{link.label}
        </Link>)}
      </nav>
      <img className="explore-sidebar-art" src="/figma/explore/7745b59854610748.png" alt="Phong cảnh Việt Nam" />
    </aside>
    <nav className="explore-mobile-nav" aria-label="Điều hướng di động">
      {links.map(link => <Link key={link.label} to={link.to} className={link.active ? 'is-current' : ''} aria-current={link.active ? 'page' : undefined}>
        <ExploreIcon name={link.icon} />{link.label}
      </Link>)}
    </nav>
  </>
}
