import { useEffect, useEffectEvent, useRef, useState } from 'react'
import { Map, Marker, LngLatBounds, Popup, NavigationControl, addProtocol } from 'maplibre-gl'
import { Protocol } from 'pmtiles'
import 'maplibre-gl/dist/maplibre-gl.css'
import { blog, type BlogPlace } from '../../api/explore'
import { streetStyle } from './streetStyle'

addProtocol('pmtiles', new Protocol().tile)
type Center = [string, number, number, string]
const normalize = (s: string) => s.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd').replace(/^(thanh pho|tinh) /, '').trim()

type Props = {
  province?: string
  places?: BlogPlace[]
  active?: string
  onSelect?: (id: string) => void
  onOpen?: (id: string) => void
}

export default function StreetMap({ province, places, active, onSelect, onOpen }: Props) {
  const results = places !== undefined
  const pins = useRef(new globalThis.Map<string, Marker>())
  const select = useEffectEvent((id: string) => onSelect?.(id))
  const open = useEffectEvent((id: string) => onOpen?.(id))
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
      const style = streetStyle(location.origin)
      if (results) style.layers = style.layers.filter(layer => layer.id !== 'sights')
      m = new Map({ container: host.current!, style,
        center: [105.852, 21.029], zoom: 13, minZoom: 4, maxZoom: 19,
        maxBounds: [[100, 5], [120, 26]], attributionControl: false, renderWorldCopies: false })
    } catch {
      queueMicrotask(() => setStatus('Trình duyệt không mở được bản đồ WebGL.'))
      return
    }
    map.current = m
    m.addControl(new NavigationControl({ showCompass: false }), 'bottom-right')
    m.on('error', e => {
      if (('sourceId' in e && e.sourceId === 'vn') || e.error.message.includes('pmtiles')) {
        sourceFailed = true
        setStatus('Không tải được dữ liệu bản đồ OSM.')
      }
    })
    m.on('movestart', () => { if (!sourceFailed) setStatus('Đang tải đường phố…') })
    m.on('idle', () => { if (!sourceFailed) setStatus('') })
    if (results) {
      const observer = new ResizeObserver(() => m.resize())
      observer.observe(host.current!)
      return () => { observer.disconnect(); m.remove(); map.current = null }
    }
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
  }, [results])

  useEffect(() => {
    if (!province || !centers.length) return
    const point = centers.find(c => normalize(c[0]) === normalize(province) && c[3] !== 'town')
    if (point) map.current?.jumpTo({ center: [point[1],point[2]], zoom: point[3] === 'city' ? 13 : 9 })
  }, [province, centers])

  useEffect(() => {
    const m = map.current
    if (!m || !places) return
    const markers = pins.current
    const bounds = new LngLatBounds()
    let currentPopup: Popup | undefined
    for (const place of places) {
      const { latitude, longitude, google_place_id: id } = place
      if (latitude == null || longitude == null || !Number.isFinite(latitude) ||
          !Number.isFinite(longitude) || Math.abs(latitude) > 90 || Math.abs(longitude) > 180) continue
      const point: [number, number] = [longitude, latitude]
      bounds.extend(point)
      const pin = document.createElement('button')
      pin.className = 'blog-pin'
      pin.setAttribute('aria-label', place.name || place.address || 'Xem địa điểm')
      const content = document.createElement('div')
      content.className = 'blog-pin-info'
      const image = document.createElement('img')
      image.alt = ''
      let photo = 0
      image.onerror = () => {
        const next = place.images[++photo]
        if (next) image.src = blog.photo(next)
        else image.remove()
      }
      if (place.images.length) content.append(image)
      for (const value of [place.name, place.address]) {
        if (!value) continue
        const line = document.createElement('div')
        line.textContent = value
        content.append(line)
      }
      const detail = document.createElement('button')
      detail.textContent = 'Xem chi tiết →'
      detail.onclick = () => open(id)
      content.append(detail)
      const popup = new Popup({ offset: 18, focusAfterOpen: false }).setDOMContent(content)
      popup.on('open', () => {
        currentPopup = popup
        if (place.images.length && !image.src) image.src = blog.photo(place.images[0])
        select(id)
        const rect = popup.getElement().getBoundingClientRect()
        const box = m.getContainer().getBoundingClientRect()
        const dx = Math.min(0, rect.left - box.left - 8) + Math.max(0, rect.right - box.right + 8)
        const dy = Math.min(0, rect.top - box.top - 8) + Math.max(0, rect.bottom - box.bottom + 8)
        if (dx || dy) m.panBy([dx, dy], { duration: 250 })
      })
      popup.on('close', () => {
        if (currentPopup !== popup) return
        currentPopup = undefined
        select('')
      })
      const marker = new Marker({ element: pin }).setLngLat(point).setPopup(popup).addTo(m)
      markers.set(id, marker)
    }
    if (bounds.isEmpty()) m.fitBounds([[102, 8], [110, 23.5]], { padding: 22, duration: 0 })
    else m.fitBounds(bounds, { padding: 46, maxZoom: 15, duration: 0 })
    return () => {
      markers.forEach(marker => marker.remove())
      markers.clear()
    }
  }, [places])

  useEffect(() => {
    const pin = active ? pins.current.get(active)?.getElement() : undefined
    pin?.classList.add('is-active')
    return () => pin?.classList.remove('is-active')
  }, [active, places])

  return <div className="street-view">
    <div className="street-canvas" ref={host} aria-label="Đường phố OpenStreetMap" />
    {!results && <div className="explore-map-search">
      <input aria-label="Tìm địa danh OSM" placeholder="Tìm thành phố, thị trấn…" value={query}
        onChange={e => setQuery(e.target.value)} onKeyDown={e => { if (e.key === 'Escape') setQuery('') }} />
      {normalize(query) && <div className="explore-province-results">
        {matches.map(([name,x,y,kind]) => <button type="button" key={name+x+y+kind} onClick={() => {
          map.current?.flyTo({ center: [x,y], zoom: ['province','state'].includes(kind) ? 9 : 14, duration: 900 })
          setQuery('')
        }}>{name} · {kind === 'city' ? 'Thành phố' : kind === 'town' ? 'Thị trấn' : 'Tỉnh'} · {y.toFixed(2)}°, {x.toFixed(2)}°</button>)}
        {!matches.length && <p>Không tìm thấy địa danh OSM.</p>}
      </div>}
    </div>}
    {status && <div role="status" className="street-status">{status}</div>}
    <div className="street-credit">{!results && 'Điểm xanh: địa điểm trên bản đồ OSM · '}<a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">© OpenStreetMap contributors</a> · Natural Earth</div>
  </div>
}
