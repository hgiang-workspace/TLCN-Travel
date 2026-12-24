import { TransportDestinationPicker } from './TransportDestinationPicker'
import { OperatorBars as RangeChart } from './OperatorBars'
import { directKm, loadTransportDirectory, meanFare, type FareRow } from './transportFares'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ArrowRight, Bus, Plane, TrainFront, MapPin } from 'lucide-react'
import { getJson } from '../../api/client'

function operatorRanges(rows: FareRow[], metric: 'price_vnd' | 'duration_min') {
  const groups = new Map<string, { name: string; mode: string; low: number; high: number }>()
  for (const row of rows) {
    const value = Number(row[metric])
    if (!Number.isFinite(value) || value <= 0) continue
    const key = JSON.stringify([row.transport_type, row.operator_name])
    const existing = groups.get(key)
    if (existing) {
      existing.low = Math.min(existing.low, value)
      existing.high = Math.max(existing.high, value)
    } else {
      groups.set(key, { name: row.operator_name, mode: row.transport_type, low: value, high: value })
    }
  }
  return [...groups.values()].sort((a, b) => a.name.localeCompare(b.name, 'vi') || a.mode.localeCompare(b.mode))
}

const modes = [
  { key: 'bus', label: 'Xe khách', Icon: Bus, color: '#33857c' },
  { key: 'flight', label: 'Máy bay', Icon: Plane, color: '#6b7dc4' },
  { key: 'train', label: 'Tàu hỏa', Icon: TrainFront, color: '#c58b39' },
]

export function TransportComparison() {
  const [destination, setDestination] = useState('')
  const [mode, setMode] = useState('all')
  const [day, setDay] = useState('')
  const query = useQuery({ queryKey: ['transport-dashboard'], queryFn: ({ signal }) =>
    getJson<{ items: FareRow[]; reference_fares?: (FareRow & { collected_at_utc: string })[] }>('/api/v1/transport/dashboard', undefined, signal) })
  const directory = useQuery({ queryKey: ['transport-fare-directory'], retry: false, staleTime: 300_000,
    queryFn: ({ signal }) => loadTransportDirectory(signal) })
  if (query.isPending) return <p role="status">Đang tải giao thông…</p>
  if (query.isError) return <div role="alert">Không tải được giao thông. <button onClick={() => { void query.refetch() }}>Thử lại</button></div>
  const gold = query.data.items
  const labels = { ...directory.data?.labels }
  for (const listing of directory.data?.listings ?? []) {
    if (listing.province) labels[listing.requested_destination] = listing.province
  }
  const routeKey = (r: FareRow) => JSON.stringify([r.requested_destination, r.transport_type])
  const covered = new Set(gold.map(routeKey))
  const reference = (query.data.reference_fares ?? [])
    .filter(r => !covered.has(routeKey(r)))
    .map(r => ({ ...r, checkedAt: r.collected_at_utc }))
  for (const row of reference) covered.add(routeKey(row))
  const missing = (directory.data?.listings ?? []).filter(r => !covered.has(routeKey(r)))
  const all: FareRow[] = [...gold, ...reference, ...missing].map(r => ({
    ...r, province: labels?.[r.requested_destination] ?? r.province,
  }))
  if (!all.length && directory.isPending) return <p role="status">Đang tải điểm đến…</p>
  if (!all.length) return <p>Chưa có dữ liệu giao thông.</p>
  const operators = new Map<string, Set<string>>()
  for (const row of all) {
    const names = operators.get(row.requested_destination) ?? new Set<string>()
    names.add(row.operator_name)
    operators.set(row.requested_destination, names)
  }
  const current = operators.has(destination) ? destination : [...operators].sort((a,b) =>
    b[1].size - a[1].size || a[0].localeCompare(b[0], 'vi'))[0][0]
  const route = all.filter(r => r.requested_destination === current)
  const selectedMode = route.some(r => r.transport_type === mode) ? mode : 'all'
  const selected = route.filter(r => selectedMode === 'all' || r.transport_type === selectedMode)
  const days = [...new Set(selected.flatMap(r => r.departure_date ? [r.departure_date] : []))].sort().reverse()
  const selectedDay = days.includes(day) ? day : days[0]
  const isReference = !selectedDay
  const rows = selected.filter(r => isReference ? Number(r.price_vnd) > 0 : r.departure_date === selectedDay)
  const average = meanFare(rows)
  const km = directKm(current)
  const money = (price: number) => price.toLocaleString('vi-VN') + ' đ'
  const choose = (place: string, transport: string) => {
    setDestination(place)
    setMode(transport)
    setDay('')
  }
  const prices = operatorRanges(rows, 'price_vnd')
  const times = operatorRanges(rows, 'duration_min')
  const colors = prices.concat(times.filter(t => !prices.some(p => p.mode === t.mode && p.name === t.name)))
  return <section className="col-span-full min-w-0 space-y-4" aria-label="So sánh giao thông từ TP.HCM">
    <header className="rounded-3xl border border-line bg-white p-5 sm:p-6">
      <p className="text-xs font-semibold uppercase tracking-widest text-[#33857c]">Giao thông · VeXeRe</p>
      <h3 className="mt-2 text-2xl font-semibold">Từ TP.HCM, đi đâu và đi với hãng nào?</h3>
      <div className="mt-5 grid items-end gap-4 lg:grid-cols-[2fr_1fr_1fr]">
        <TransportDestinationPicker items={all} selected={current} onSelect={choose} />
        <div className="rounded-xl bg-[#edf5ef] p-4">
          <p className="text-sm">Giá vé trung bình{isReference ? ' tham khảo' : ''}</p>
          <strong className="text-2xl text-brand">{average.value === null ? 'Chưa có giá' : money(average.value)}</strong>
        </div>
        <div className="rounded-xl bg-[#f5f3e9] p-4">
          <p className="text-sm" title="Tọa độ đại diện từ dự án và GeoNames (https://www.geonames.org/), CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)">Khoảng cách đường chim bay</p>
          <strong className="text-2xl text-brand">{km === null ? 'Chưa có tọa độ' : '≈ ' + km.toLocaleString('vi-VN') + ' km'}</strong>
        </div>
      </div>
      <div className="mt-4 flex flex-wrap items-center gap-2">
        <button className={'chip ' + (selectedMode === 'all' ? 'chip-active' : '')} aria-pressed={selectedMode === 'all'} onClick={() => choose(current, 'all')}>Tất cả phương tiện</button>
        {modes.map(({ key, label, Icon }) => {
          const offers = route.filter(r => r.transport_type === key)
          if (!offers.length) return null
          return <button key={key} className={'chip inline-flex items-center gap-2 ' + (selectedMode === key ? 'chip-active' : '')}
            aria-pressed={selectedMode === key} onClick={() => choose(current, key)}>
            <Icon size={16} />{label}{offers[0].checkedAt ? ' · tham khảo' : ''}
          </button>
        })}
        {days.length > 1 && <select aria-label="Ngày khởi hành" value={selectedDay} onChange={e => setDay(e.target.value)}>
          {days.map(value => <option key={value} value={value}>{value.split('-').reverse().join('/')}</option>)}
        </select>}
      </div>
      {directory.isError && <button className="mt-2 text-sm underline" onClick={() => void directory.refetch()}>Thử tải lại các điểm đến bổ sung</button>}
    </header>
    {(prices.length > 0 || times.length > 0) && <div className={'grid min-w-0 gap-4 ' + (prices.length && times.length ? 'xl:grid-cols-2' : '')}>
      {prices.length > 0 && <RangeChart groups={prices} colorGroups={colors} metric="price" reference={isReference} />}
      {times.length > 0 && <RangeChart groups={times} colorGroups={colors} metric="time" />}
    </div>}
    <article className="rounded-3xl border border-line bg-white p-6">
      <h4 className="flex items-center gap-2 font-semibold"><MapPin size={18} />TP.HCM <ArrowRight size={16} /> {current}</h4>
      <div className="mt-3 flex flex-wrap gap-2">{modes.flatMap(({ key, label }) =>
        [...new Set(rows.filter(r => r.transport_type === key).map(r => r.operator_name))].map(name => {
          const row = rows.find(r => r.transport_type === key && r.operator_name === name)!
          return <span key={key + name} className="rounded-lg bg-slate-50 px-3 py-2 text-sm">{label} · {name}
            {isReference && row.source_url && <a className="ml-2 text-brand underline" target="_blank" rel="noreferrer" href={row.source_url}>
              {row.price_vnd ? money(Number(row.price_vnd)) : 'Xem nguồn'}</a>}
          </span>
        }))}</div>
    </article>


  </section>
}
