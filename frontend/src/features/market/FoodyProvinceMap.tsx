import { useEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getJson } from '../../api/client'

type Province = {
  province_id: string; province_name: string; region_id: string; region_name: string
  place_count: number; rated_place_count: number; priced_place_count: number
  rating_sum: number | null; rating_mean: number | null
  price_min_mean: number | null; price_max_mean: number | null; price_midpoint_mean: number | null
  price_min_sum: number | null; price_max_sum: number | null; mapped_place_count: number
}
type Shape = { province_id: string; province_name: string; path: string; bounds: number[] }
type Place = { observation_sk: string; province_id: string; name: string | null; address: string | null; source_url: string | null; price_valid: boolean; price_min_source: number | null; price_max_source: number | null; latitude: number | null; longitude: number | null; location_status: string; rating_valid: boolean; rating_source: number | null }
type MapAsset = { viewBox: string; features: Shape[]; boundary_sha256: string; projection: { x0: number; y1: number; scale: number } }
const money = (n: number | null) => n === null ? 'Chưa có dữ liệu' : `${Math.round(n).toLocaleString('vi-VN')} đ`
const priceRange = (low: number | null, high: number | null) => low === null || high === null ? 'Chưa có dữ liệu' : `${money(low)} – ${money(high)}`
type Metric = 'price' | 'rating' | 'places'
const count = (n: number) => n.toLocaleString('vi-VN')
const rating = (n: number | null) => n === null ? 'Chưa có dữ liệu' : `${n.toLocaleString('vi-VN', { maximumFractionDigits: 2 })}/10`
const control = 'rounded-xl border border-line bg-white px-3 py-2 text-sm'
type Box = [number, number, number, number]
const readBox = (value: string): Box => value.split(/\s+/).map(Number) as Box
function scaleBox(box: Box, factor: number, x = box[0] + box[2] / 2, y = box[1] + box[3] / 2): Box {
  const width = Math.max(0.02, Math.min(2000, box[2] * factor))
  const ratio = width / box[2]
  return [x - (x - box[0]) * ratio, y - (y - box[1]) * ratio, width, box[3] * ratio]
}

type PriceRow = { id: string; name: string; low: number | null; high: number | null }
type PriceKey = 'name' | 'low' | 'high'

function PriceTable({ rows, byPlace, selected, onSelect, expanded }: {
  rows: PriceRow[]; byPlace: boolean; selected: string; onSelect: (id: string) => void; expanded: boolean
}) {
  const [sort, setSort] = useState<{ key: PriceKey; ascending: boolean }>()
  const columns = [
    ['name', byPlace ? 'Cơ sở' : 'Tỉnh thành'],
    ['low', byPlace ? 'Giá thấp' : 'Giá thấp TB'],
    ['high', byPlace ? 'Giá cao' : 'Giá cao TB'],
  ] as const
  const ordered = sort ? [...rows].sort((a, b) => {
    const direction = sort.ascending ? 1 : -1
    if (sort.key === 'name') return direction * a.name.localeCompare(b.name, 'vi')
    const left = a[sort.key]
    const right = b[sort.key]
    if (left === null || right === null) return Number(left === null) - Number(right === null)
    return direction * (left - right)
  }) : rows
  return <div className="mt-3 max-h-[440px] overflow-auto">
    <table className="w-full text-right text-sm tabular-nums" aria-label={byPlace ? 'Giá từng cơ sở' : 'Giá trung bình theo tỉnh'}>
      <thead className="sticky top-0 bg-slate-50 text-xs text-muted">
        <tr>{columns.map(([key, label]) => {
          const active = sort?.key === key
          return <th key={key} scope="col" className="px-2 py-3 first:text-left"
            aria-sort={active ? sort.ascending ? 'ascending' : 'descending' : 'none'}>
            <button className="whitespace-nowrap hover:text-brand"
              onClick={() => setSort({ key, ascending: !active || !sort.ascending })}>
              {label} <span aria-hidden="true">{active ? sort.ascending ? '↑' : '↓' : '↕'}</span>
            </button>
          </th>
        })}</tr>
      </thead>
      <tbody className="divide-y divide-slate-100">
        {(expanded ? ordered : ordered.slice(0, 5)).map(row => <tr key={row.id}
          className={'cursor-pointer hover:bg-slate-50 ' + (selected === row.id ? 'bg-teal-50' : '')}
          onClick={() => onSelect(row.id)}>
          <th scope="row" className="px-2 py-4 text-left font-medium">
            <button className="text-left hover:text-brand" aria-pressed={selected === row.id}>{row.name}</button>
          </th>
          {[row.low, row.high].map((value, index) => <td key={index} className="whitespace-nowrap px-2">
            {value === null ? '—' : money(value)}
          </td>)}
        </tr>)}
      </tbody>
    </table>
  </div>
}

export function FoodyProvinceMap() {
  const [expanded, setExpanded] = useState(false)
  const [region, setRegion] = useState('all')
  const [selected, setSelected] = useState('vn63:ho-chi-minh')
  const [metric, setMetric] = useState<Metric>('price')
  const [zoom, setZoom] = useState(false)
  const [business, setBusiness] = useState('')
  const [manualBox, setManualBox] = useState<Box | null>(null)
  const svgRef = useRef<SVGSVGElement>(null)
  const drag = useRef<{ x: number; y: number; box: Box; moved: boolean } | null>(null)
  const suppressClick = useRef(false)
  const choose = (id: string) => { setExpanded(false); setSelected(id); setZoom(Boolean(id)); setBusiness(''); setManualBox(null) }
  const data = useQuery({ queryKey: ['foody-map-price-places'], queryFn: ({ signal }) => getJson<{ items: Province[]; places: Place[]; boundary_sha256: string }>('/api/v1/foody/map', undefined, signal) })
  const shapes = useQuery({ queryKey: ['foody-map-hdx-2020'], queryFn: async ({ signal }) => {
    const response = await fetch('/maps/vietnam-63-hdx-2020.json', { signal })
    if (!response.ok) throw new Error('Không tải được ranh giới')
    return await response.json() as MapAsset
  } })
  useEffect(() => {
    const svg = svgRef.current
    if (!svg) return
    const wheel = (event: WheelEvent) => {
      event.preventDefault()
      const box = readBox(svg.getAttribute('viewBox')!)
      const matrix = svg.getScreenCTM()
      if (!matrix) return
      const point = svg.createSVGPoint()
      point.x = event.clientX; point.y = event.clientY
      const anchor = point.matrixTransform(matrix.inverse())
      setManualBox(scaleBox(box, Math.exp(Math.max(-0.3, Math.min(0.3, event.deltaY * 0.002))), anchor.x, anchor.y))
    }
    svg.addEventListener('wheel', wheel, { passive: false })
    return () => svg.removeEventListener('wheel', wheel)
  }, [data.isSuccess, shapes.isSuccess])
  if (data.isPending || shapes.isPending) return <article className="col-span-full rounded-3xl bg-white p-7" role="status">Đang tải bản đồ Foody…</article>
  if (data.isError || shapes.isError) return <article className="col-span-full rounded-3xl bg-white p-7" role="alert">Không tải được bản đồ Foody. <button className={control} onClick={() => { void data.refetch(); void shapes.refetch() }}>Thử lại</button></article>
  if (data.data.boundary_sha256 !== shapes.data.boundary_sha256) return <article role="alert" className="col-span-full p-7">Phiên bản ranh giới không khớp dữ liệu. Cần kiểm tra release trước khi hiển thị điểm.</article>
  const byId = new Map(data.data.items.map(p => [p.province_id, p]))
  const filtered = data.data.items.filter(p => region === 'all' || p.region_id === region)
  if (!filtered.length) return <article className="col-span-full p-7" role="status">Chưa có dữ liệu Foody.</article>
  const current = filtered.find(p => p.province_id === selected) ?? filtered[0]
  const scope = zoom ? [current] : filtered
  const places = scope.reduce((s, p) => s + p.place_count, 0)
  const rated = scope.reduce((s, p) => s + p.rated_place_count, 0)
  const sum = scope.reduce((s, p) => s + (p.rating_sum ?? 0), 0)
  const priced = scope.reduce((s, p) => s + p.priced_place_count, 0)
  const lowSum = scope.reduce((s, p) => s + (p.price_min_sum ?? 0), 0)
  const highSum = scope.reduce((s, p) => s + (p.price_max_sum ?? 0), 0)
  const businesses = data.data.places.filter(p => p.province_id === current.province_id)
  const markerPlaces = businesses.filter(p => p.location_status === 'inside_source_province_boundary' && p.latitude !== null && p.longitude !== null)
  const chosenBusiness = businesses.find(p => p.observation_sk === business)
  const bounds = shapes.data.features.find(s => s.province_id === current.province_id)?.bounds
  const zoomBox = bounds ? `${bounds[0] - 8} ${bounds[1] - 8} ${bounds[2] - bounds[0] + 16} ${bounds[3] - bounds[1] + 16}` : shapes.data.viewBox
  const viewBox = manualBox ?? readBox(zoom ? zoomBox : shapes.data.viewBox)
  const radius = Math.max(viewBox[2], viewBox[3]) / 180
  const resetView = () => { setManualBox(null); setExpanded(false); setZoom(false); setBusiness('') }
  const project = (p: Place) => {
    const { x0, y1, scale } = shapes.data.projection
    const y = Math.log(Math.tan(Math.PI / 4 + (p.latitude ?? 0) * Math.PI / 360)) * 180 / Math.PI
    return { x: ((p.longitude ?? 0) - x0) * scale + 20, y: (y1 - y) * scale + 20 }
  }
  // Fixed bins across regions keep colors comparable after filtering.
  const colors = metric === 'price'
    ? ['#ffedd5', '#fdba74', '#fb923c', '#ea580c', '#9a3412']
    : metric === 'rating'
      ? ['#dcfce7', '#86efac', '#4ade80', '#16a34a', '#166534']
      : ['#dbeafe', '#93c5fd', '#60a5fa', '#2563eb', '#1e3a8a']
  const thresholds = metric === 'price' ? [50000, 100000, 200000, 500000] : metric === 'rating' ? [6, 7, 8, 9] : [20, 35, 45, 55]
  const labels = metric === 'price' ? ['<50 nghìn', '50–<100 nghìn', '100–<200 nghìn', '200–<500 nghìn', '≥500 nghìn đ'] : metric === 'rating' ? ['Dưới 6', '6–<7', '7–<8', '8–<9', '9–10'] : ['Dưới 20', '20–34', '35–44', '45–54', '55 trở lên']
  const color = (p: Province | undefined) => {
    if (!p) return '#e5e7eb'
    const value = metric === 'price' ? p.price_midpoint_mean : metric === 'rating' ? p.rating_mean : p.place_count
    if (value === null) return '#e5e7eb'
    return colors[thresholds.filter(t => value >= t).length]
  }
  const byPlace = zoom && metric !== 'places'
  const entries = (byPlace ? businesses.map(p => ({
    id: p.observation_sk, name: p.name || 'Chưa có tên',
    low: p.price_valid ? p.price_min_source : null, high: p.price_valid ? p.price_max_source : null,
    value: metric === 'rating' ? (p.rating_valid ? p.rating_source : null)
      : p.price_valid && p.price_min_source !== null && p.price_max_source !== null
        ? (p.price_min_source + p.price_max_source) / 2 : null,
  })) : filtered.map(p => ({
    id: p.province_id, name: p.province_name, low: p.price_min_mean, high: p.price_max_mean,
    value: metric === 'rating' ? p.rating_mean : metric === 'price' ? p.price_midpoint_mean : p.place_count,
  })))
  const rows = entries.filter(row => row.value !== null &&
    (metric !== 'price' || (row.low !== null && row.high !== null))).sort((a, b) => Number(b.value) - Number(a.value))
  const totalRows = byPlace ? entries.length : rows.length
  const max = metric === 'rating' ? 10 : rows[0]?.value || 1
  const missing = byPlace ? entries.filter(row => row.value === null) : []
  const stats = [
    ['Cơ sở thu thập', count(places), zoom ? current.province_name : region === 'all' ? 'Cả nước' : 'Miền ' + current.region_name],
    ['Khoảng giá trung bình', priceRange(priced ? lowSum / priced : null, priced ? highSum / priced : null), count(priced) + ' cơ sở có giá hợp lệ'],
    ['Điểm Foody', rating(rated ? sum / rated : null), count(rated) + ' cơ sở có điểm'],
  ]
  return <article className="col-span-full min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7" aria-label="Bản đồ Foody theo tỉnh">
    <p className="text-xs font-semibold uppercase tracking-widest text-muted">Foody · Bản đồ 63 tỉnh/thành cũ</p>
    <h3 className="mt-2 text-2xl font-semibold">Ẩm thực theo địa phương</h3>
    <div className="my-5 flex flex-wrap items-center gap-3">
      <label>Vùng <select className={control} value={region} onChange={e => { setRegion(e.target.value); resetView(); setBusiness('') }}><option value="all">Cả nước</option><option value="north">Bắc</option><option value="central">Trung</option><option value="south">Nam</option></select></label>
      <label>Chỉ số <select className={control} value={metric} onChange={e => { setExpanded(false); setMetric(e.target.value as Metric) }}><option value="price">Mức giá</option><option value="rating">Điểm Foody</option><option value="places">Số cơ sở thu thập</option></select></label>
      <label>Tỉnh <select className={control} value={zoom ? current.province_id : ""} onChange={e => choose(e.target.value)}><option value="">Tất cả</option>{[...filtered].sort((a, b) => a.province_name.localeCompare(b.province_name, 'vi')).map(p => <option value={p.province_id} key={p.province_id}>{p.province_name}</option>)}</select></label>
      <button className={control} onClick={() => { resetView(); setRegion("all") }}>Xem toàn quốc</button>
    </div>
    <dl className="mb-5 grid gap-3 sm:grid-cols-3">
      {stats.map(([label, value, note]) => <div key={label} className="rounded-2xl bg-teal-50/60 p-4">
        <dt className="text-sm text-muted">{label}</dt>
        <dd className="my-1 text-xl font-semibold tabular-nums">{value}</dd>
        <dd className="text-xs text-muted">{note}</dd>
      </div>)}
    </dl>
    <div className="grid gap-6 lg:grid-cols-[minmax(0,1fr)_minmax(260px,0.7fr)]">
      <div className="rounded-2xl bg-slate-50 p-3">
        <div className="mb-2 flex flex-wrap items-center gap-2"><button className={control} aria-label="Phóng to bản đồ" onClick={() => setManualBox(scaleBox(viewBox, 0.65))}>＋</button><button className={control} aria-label="Thu nhỏ bản đồ" onClick={() => setManualBox(scaleBox(viewBox, 1 / 0.65))}>−</button><button className={control} onClick={() => setManualBox(null)}>Vừa khung</button></div>
        <svg ref={svgRef} viewBox={viewBox.join(' ')} className="mx-auto h-[420px] max-h-[75vh] w-full touch-none cursor-grab active:cursor-grabbing" aria-label="Bản đồ tỉnh: chọn bằng chuột hoặc bộ lọc tỉnh"
          onClickCapture={e => { if (suppressClick.current) { e.stopPropagation(); e.preventDefault(); suppressClick.current = false } }}
          onPointerDown={e => { if (e.button !== 0) return; suppressClick.current = false; drag.current = { x: e.clientX, y: e.clientY, box: viewBox, moved: false } }}
          onPointerMove={e => {
            const start = drag.current
            if (!start) return
            const svg = e.currentTarget
            const matrix = svg.getScreenCTM()
            if (!matrix) return
            const distance = Math.hypot(e.clientX - start.x, e.clientY - start.y)
            if (!start.moved && distance < 4) return
            start.moved = true; suppressClick.current = true
            if (!svg.hasPointerCapture(e.pointerId)) svg.setPointerCapture(e.pointerId)
            const inverse = matrix.inverse()
            const dx = (e.clientX - start.x) * inverse.a + (e.clientY - start.y) * inverse.c
            const dy = (e.clientX - start.x) * inverse.b + (e.clientY - start.y) * inverse.d
            setManualBox([start.box[0] - dx, start.box[1] - dy, start.box[2], start.box[3]])
          }}
          onPointerUp={e => { drag.current = null; if (e.currentTarget.hasPointerCapture(e.pointerId)) e.currentTarget.releasePointerCapture(e.pointerId) }}
          onPointerCancel={() => { drag.current = null; suppressClick.current = false }}>
          {shapes.data.features.map(shape => {
            const p = byId.get(shape.province_id)
            const active = !!p && (region === 'all' || p.region_id === region)
            const chosen = zoom && current.province_id === shape.province_id
            return <path key={shape.province_id} d={shape.path} fill={active ? color(p) : '#f1f5f9'} fillRule="evenodd" stroke={chosen ? '#183d38' : '#fff'} strokeWidth={chosen ? 2 : 0.7} vectorEffect="non-scaling-stroke" className={active ? 'cursor-pointer hover:brightness-90 focus:outline-none focus:stroke-amber-600' : ''} role="button" aria-label={`${shape.province_name}: ${p ? metric === 'price' ? priceRange(p.price_min_mean, p.price_max_mean) : metric === 'rating' ? rating(p.rating_mean) : `${count(p.place_count)} cơ sở` : 'Chưa có dữ liệu'}`} aria-pressed={chosen} aria-disabled={!active} tabIndex={active ? 0 : -1} onClick={() => { if (active) choose(shape.province_id) }} onKeyDown={e => { if (active && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); choose(shape.province_id) } }}>
              <title>{shape.province_name}: {p ? metric === 'price' ? priceRange(p.price_min_mean, p.price_max_mean) : metric === 'rating' ? rating(p.rating_mean) : `${count(p.place_count)} cơ sở` : 'Chưa có dữ liệu'}</title>
            </path>
          })}
          {zoom && markerPlaces.map(p => {
            const point = project(p)
            return <circle key={p.observation_sk} cx={point.x} cy={point.y} r={business === p.observation_sk ? radius * 1.5 : radius} fill={business === p.observation_sk ? '#b45309' : '#1d4ed8'} stroke="white" strokeWidth={0.8} vectorEffect="non-scaling-stroke" tabIndex={0} role="button" aria-label={p.name ?? 'Cơ sở Foody'} onClick={() => setBusiness(p.observation_sk)} onKeyDown={e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); setBusiness(p.observation_sk) } }}><title>{p.name}: {p.price_valid ? priceRange(p.price_min_source, p.price_max_source) : 'Chưa có giá hợp lệ'}</title></circle>
          })}
        </svg>
        <div className="mt-2 flex flex-wrap gap-3 text-xs">{metric === 'price' && <span>Màu theo giá giữa khoảng</span>}{labels.map((label, i) => <span className="flex items-center gap-1" key={label}><span className="inline-block h-3 w-3 rounded-sm" style={{ background: colors[i] }} />{label}</span>)}<span>■ Thiếu dữ liệu</span></div>
      </div>
      <div aria-live="polite">
        {chosenBusiness && <div className="mb-4 rounded-2xl border border-blue-200 bg-blue-50 p-4"><button className="float-right text-sm" onClick={() => setBusiness('')}>Đóng</button><h4 className="font-semibold">{chosenBusiness.name ?? 'Chưa có tên'}</h4><p className="mt-2 text-sm">{chosenBusiness.address ?? 'Chưa có địa chỉ'}</p><p className="mt-2 text-sm">{chosenBusiness.price_valid ? priceRange(chosenBusiness.price_min_source, chosenBusiness.price_max_source) : 'Chưa có giá hợp lệ'}</p><p className="mt-2 text-sm">Điểm Foody: {rating(chosenBusiness.rating_valid ? chosenBusiness.rating_source : null)}</p>{chosenBusiness.source_url && /^https?:\/\//.test(chosenBusiness.source_url) && <a className="text-sm underline" target="_blank" rel="noreferrer" href={chosenBusiness.source_url}>Xem nguồn Foody</a>}</div>}
        <h4 className="mt-3 text-lg font-semibold">{byPlace ? 'Cơ sở tại ' + current.province_name : 'So sánh các tỉnh thành'}</h4>
        {!rows.length && <p>Chưa có dữ liệu để so sánh.</p>}
        {metric === 'price' ? <PriceTable key={byPlace ? current.province_id : region}
          rows={expanded ? [...rows, ...missing] : rows} expanded={expanded} byPlace={byPlace}
          selected={business} onSelect={byPlace ? setBusiness : choose} /> : <>
        <p className="mb-4 text-sm text-muted">{metric === 'rating' ? 'Điểm Foody' : 'Số cơ sở thu thập'}{rows.length > 5 && !expanded && " · Top 5"}</p>
        <ol className="max-h-[440px] space-y-1 overflow-y-auto pr-2">
          {(expanded ? rows : rows.slice(0, 5)).map(({ id, name, value }) => <li key={id}>
            <button className="w-full rounded-lg p-2 text-left text-sm hover:bg-slate-50 aria-pressed:bg-slate-100"
              aria-pressed={byPlace ? business === id : zoom && current.province_id === id}
              onClick={() => byPlace ? setBusiness(id) : choose(id)}>
              <span className="flex flex-wrap justify-between gap-x-3"><span className="break-words">{name}</span>
                <strong className="ml-auto tabular-nums">{metric === 'rating' ? rating(value) : count(Number(value))}</strong>
              </span>
              <span className="mt-2 block h-1.5 rounded-full bg-slate-100">
                <span className="block h-full rounded-full" style={{
                  width: Number(value) / max * 100 + '%',
                  background: colors[3],
                }} />
              </span>
            </button>
          </li>)}
          {expanded && missing.map(row => <li key={row.id}>
            <button className="flex w-full justify-between gap-3 p-2 text-left text-sm" onClick={() => setBusiness(row.id)}>
              {row.name}<span className="text-muted">—</span>
            </button>
          </li>)}
        </ol></>}
        {totalRows > Math.min(rows.length, 5) && <button className="mt-2 text-sm font-medium text-brand" aria-expanded={expanded}
          onClick={() => setExpanded(!expanded)}>
          {expanded ? 'Thu gọn' : 'Xem tất cả (' + totalRows + ')'}
        </button>}
      </div>
    </div>
    <p className="mt-2 text-xs text-muted"><a className="underline" href="https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/" target="_blank" rel="noreferrer">Bản đồ 2020 · Government of Viet Nam / HDX · geoBoundaries · CC BY 3.0 IGO</a></p>
  </article>
}
