import { useEffect, useRef, useState } from 'react'
import { Map, Popup, NavigationControl, addProtocol } from 'maplibre-gl'
import { Protocol } from 'pmtiles'
import 'maplibre-gl/dist/maplibre-gl.css'
import { streetStyle } from './streetStyle'

addProtocol('pmtiles', new Protocol().tile)
type Center = [string, number, number, string]
const normalize = (s: string) => s.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd').replace(/^(thanh pho|tinh) /, '').trim()

export default function StreetMap({ province }: { province: string }) {
  const host = useRef<HTMLDivElement>(null)
  const map = useRef<Map | null>(null)
  const [centers, setCenters] = useState<Center[]>([])
  const [query, setQuery] = useState('')
  const [status, setStatus] = useState('Đang tải đường phố…')
  const matches = normalize(query) ? centers.filter(c => normalize(c[0]).includes(normalize(query)))
    .sort((a,b) => normalize(a[0]).length - normalize(b[0]).length).slice(0, 6) : []

  useEffect(() => {
    let m: Map
    let sourceFailed = false
    const controller = new AbortController()
    try {
      m = new Map({ container: host.current!, style: streetStyle(location.origin),
        center: [105.852, 21.029], zoom: 13, minZoom: 4, maxZoom: 19,
        maxBounds: [[100, 5], [120, 26]], attributionControl: false, renderWorldCopies: false })
    } catch {
      queueMicrotask(() => setStatus('Không mở được WebGL. Hãy chọn Tỉnh thành.'))
      return
    }
    map.current = m
    m.addControl(new NavigationControl({ showCompass: false }), 'bottom-right')
    m.on('error', e => {
      if (('sourceId' in e && e.sourceId === 'vn') || e.error.message.includes('pmtiles')) {
        sourceFailed = true
        setStatus('Không tải được dữ liệu OSM. Hãy chọn Tỉnh thành.')
      }
    })
    m.on('movestart', () => { if (!sourceFailed) setStatus('Đang tải đường phố…') })
    m.on('idle', () => { if (!sourceFailed) setStatus('') })
    m.on('mouseenter', 'sights', () => { m.getCanvas().style.cursor = 'pointer' })
    m.on('mouseleave', 'sights', () => { m.getCanvas().style.cursor = '' })
    m.on('click', 'sights', e => {
      const p = e.features?.[0]?.properties
      if (!p) return
      new Popup({ offset: 10 }).setLngLat(e.lngLat)
        .setText((p['name:vi'] || p['name:latin'] || p.name || p.ref) + ' · OpenStreetMap').addTo(m)
    })
    fetch('/maps/centers.json', { signal: controller.signal }).then(r => r.json()).then(setCenters)
      .catch(() => { if (!controller.signal.aborted) setStatus('Không tải được danh sách địa danh.') })
    return () => { controller.abort(); m.remove(); map.current = null }
  }, [])

  useEffect(() => {
    if (!province || !centers.length) return
    const point = centers.find(c => normalize(c[0]) === normalize(province) && c[3] !== 'town')
    if (point) map.current?.jumpTo({ center: [point[1],point[2]], zoom: point[3] === 'city' ? 13 : 9 })
  }, [province, centers])

  return <div className="street-view">
    <div className="street-canvas" ref={host} aria-label="Đường phố OpenStreetMap" />
    <div className="explore-map-search">
      <input aria-label="Tìm địa danh OSM" placeholder="Tìm thành phố, thị trấn…" value={query}
        onChange={e => setQuery(e.target.value)} onKeyDown={e => { if (e.key === 'Escape') setQuery('') }} />
      {normalize(query) && <div className="explore-province-results">
        {matches.map(([name,x,y,kind]) => <button type="button" key={name+x+y+kind} onClick={() => {
          map.current?.flyTo({ center: [x,y], zoom: ['province','state'].includes(kind) ? 9 : 14, duration: 900 })
          setQuery('')
        }}>{name} · {kind === 'city' ? 'Thành phố' : kind === 'town' ? 'Thị trấn' : 'Tỉnh'} · {y.toFixed(2)}°, {x.toFixed(2)}°</button>)}
        {!matches.length && <p>Không tìm thấy địa danh OSM.</p>}
      </div>}
    </div>
    {status && <div role="status" className="street-status">{status}</div>}
    <div className="street-credit">Điểm xanh: địa điểm trên bản đồ OSM · <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">© OpenStreetMap contributors</a> · Natural Earth</div>
  </div>
}
