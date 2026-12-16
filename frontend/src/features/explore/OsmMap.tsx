import { useMemo, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Maximize2, Minus, Plus } from 'lucide-react'
import { categoryLabels, displayName, hasCoordinates, placeKey, type Boundary, type Geometry, type OsmPlace, type Position } from '../../api/osm'

type MapAsset = {
  projection: { x0: number; y1: number; scale: number }
  features: { province_id: string; path: string }[]
  viewBox: string
}
type Box = [number, number, number, number]
type Project = (coordinate: Position) => Position
type Props = {
  boundary?: Boundary; places: OsmPlace[]; selected?: OsmPlace
  geometry?: Geometry | null; onSelect: (place: OsmPlace) => void
}

function projectedShape(geometry: Geometry, project: Project) {
  const rings = geometry.type === 'MultiPolygon' ? geometry.coordinates.flat()
    : geometry.type === 'Polygon' ? geometry.coordinates
    : geometry.type === 'LineString' ? [geometry.coordinates] : [[geometry.coordinates]]
  const points = rings.map(ring => ring.map(project))
  const close = geometry.type === 'LineString' ? '' : 'Z'
  const path = points.map(ring => 'M' + ring.join('L') + close).join('')
  return { path, points: points.flat() }
}

function fit(points: Position[]): Box {
  let left = Infinity, top = Infinity, right = -Infinity, bottom = -Infinity
  for (const [x, y] of points) {
    left = Math.min(left, x); top = Math.min(top, y)
    right = Math.max(right, x); bottom = Math.max(bottom, y)
  }
  const span = Math.max(right - left, bottom - top, 0.05) * 1.12
  return [(left + right - span) / 2, (top + bottom - span) / 2, span, span]
}

function scaleBox([x, y, w, h]: Box, factor: number): Box {
  const ratio = Math.max(.003, Math.min(1100, factor * w)) / w
  return [x + (1 - ratio) * w / 2, y + (1 - ratio) * h / 2, w * ratio, h * ratio]
}

export function OsmMap(props: Props) {
  const base = useQuery<MapAsset>({
    queryKey: ['foody-map-hdx-2020'],
    queryFn: async ({ signal }) => {
      const response = await fetch('/maps/vietnam-63-hdx-2020.json', { signal })
      if (!response.ok) throw new Error('Không tải được bản đồ nền')
      return response.json()
    },
    staleTime: Infinity,
  })
  if (base.isPending) return <p role="status">Đang tải bản đồ…</p>
  if (base.isError) return <p role="alert">Không tải được bản đồ nền. <button onClick={() => base.refetch()}>Thử lại</button></p>
  return <MapView {...props} base={base.data} />
}

function MapView({ base, places, selected, onSelect, boundary, geometry }: Props & { base: MapAsset }) {
  const drag = useRef<{ x: number; y: number; box: Box; moved: boolean } | null>(null)
  const [manual, setManual] = useState<{ box: Box; selected?: OsmPlace; boundary?: Boundary }>()
  const project = useMemo((): Project => {
    const { x0, y1, scale } = base.projection
    return ([lon, lat]) => {
      const mercator = Math.log(Math.tan(Math.PI / 4 + lat * Math.PI / 360)) * 180 / Math.PI
      return [(lon - x0) * scale + 20, (y1 - mercator) * scale + 20]
    }
  }, [base])
  const scope = useMemo(() => boundary && projectedShape(boundary.geometry, project), [boundary, project])
  const outline = useMemo(() => geometry && geometry.type !== 'Point' && projectedShape(geometry, project), [geometry, project])
  const markers = useMemo(() => places.filter(hasCoordinates).map(place => ({
    place, point: project([place.longitude, place.latitude]),
  })), [places, project])
  const home = useMemo(() => {
    if (scope) return fit(scope.points)
    const points = markers.map(m => m.point)
    return points.length ? fit(points) : base.viewBox.split(' ').map(Number) as Box
  }, [scope, markers, base])
  function focus(): Box {
    if (!selected || !hasCoordinates(selected)) return home
    if (outline) return fit(outline.points)
    const [x, y] = project([selected.longitude, selected.latitude])
    const size = Math.min(home[2], 0.85)
    return [x - size / 2, y - size / 2, size, size]
  }
  const box = manual && manual.selected === selected && manual.boundary === boundary ? manual.box : focus()
  const move = (next: Box) => setManual({ box: next, selected, boundary })
  const density = Math.sqrt(markers.length) * box[2] / home[2]
  const radius = box[2] / Math.min(220, Math.max(72, density * 4))
  const pins = useMemo(() => {
    const circles = markers.map(({ place, point: [x, y] }) => {
      const active = place === selected
      const label = displayName(place)
      const key = placeKey(place)
      return <circle key={key} data-osm={key} className={place.category}
        cx={x} cy={y} r={active ? radius * 2 : radius}
        role="button" tabIndex={0} aria-pressed={active}
        aria-label={`${label} · ${categoryLabels[place.category]}`}
        onClick={() => onSelect(place)}
        onKeyDown={e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onSelect(place) } }}>
        <title>{label} · {place.subcategory || categoryLabels[place.category]}</title>
      </circle>
    })
    // Draw the selected point above nearby markers.
    const index = selected && markers.findIndex(m => m.place === selected)
    if (index !== undefined && index >= 0) circles.push(...circles.splice(index, 1))
    return circles
  }, [markers, onSelect, radius, selected])
  return <div className="osm-canvas">
    <div className="osm-controls">
      <button aria-label="Phóng to" onClick={() => move(scaleBox(box, .55))}><Plus size={17} /></button>
      <button aria-label="Thu nhỏ" onClick={() => move(scaleBox(box, 1.8))}><Minus size={17} /></button>
      <button aria-label="Vừa khung điểm đến" onClick={() => move(home)}><Maximize2 size={16} /></button>
    </div>
    <svg aria-label="Bản đồ địa điểm OpenStreetMap" viewBox={box.join(' ')}
      onPointerDown={e => {
        if (e.button === 0) drag.current = { x: e.clientX, y: e.clientY, box, moved: false }
      }}
      onPointerMove={e => {
        const start = drag.current
        const matrix = e.currentTarget.getScreenCTM()
        if (!start || !matrix) return
        const dx = e.clientX - start.x, dy = e.clientY - start.y
        if (!start.moved && Math.hypot(dx, dy) < 4) return
        start.moved = true
        e.currentTarget.setPointerCapture(e.pointerId)
        move([start.box[0] - dx / matrix.a, start.box[1] - dy / matrix.d, start.box[2], start.box[3]])
      }}
      onPointerUp={() => { drag.current = null }}
      onPointerCancel={() => { drag.current = null }}>
      {base.features.map(p => <path key={p.province_id} d={p.path} fill="#e3ebdb" fillRule="evenodd" stroke="#fffef7" vectorEffect="non-scaling-stroke" />)}
      {scope && <path data-layer="boundary" d={scope.path} fill="#bcdcbc" fillRule="evenodd" stroke="#39765a" strokeWidth={1.7} vectorEffect="non-scaling-stroke" />}
      {outline && <path data-layer="place" d={outline.path} fill={geometry?.type === 'LineString' ? 'none' : '#edbb6080'} fillRule="evenodd" stroke="#984908" strokeWidth={2} vectorEffect="non-scaling-stroke" />}
      {pins}
    </svg>
  </div>
}
