import { TransportDestinationPicker } from './TransportDestinationPicker'
import { OperatorBars as RangeChart } from './OperatorBars'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ArrowRight, Bus, Plane, TrainFront, MapPin, ChevronDown } from 'lucide-react'
import { getJson } from '../../api/client'

type Offer = { offer_sk: string; requested_destination: string; operator_name: string; transport_type: string; departure_date: string; price_vnd: number | string; duration_min: number; source_url: string | null; pickup_raw: string | null; dropoff_raw: string | null }
type Group = { name: string; mode: string; count: number; low: number; high: number; fast: number; slow: number }
const modes = [
  { key: 'bus', label: 'Xe khách', Icon: Bus, color: '#33857c' },
  { key: 'flight', label: 'Máy bay', Icon: Plane, color: '#6b7dc4' },
  { key: 'train', label: 'Tàu hỏa', Icon: TrainFront, color: '#c58b39' },
]
const money = (value: number) => `${value.toLocaleString('vi-VN')} đ`
const duration = (value: number) => `${Math.floor(value / 60)}g${value % 60 ? ` ${value % 60}p` : ''}`

export function TransportComparison() {
  const [destination, setDestination] = useState('')
  const [mode, setMode] = useState('all')
  const query = useQuery({ queryKey: ['transport-dashboard'], queryFn: ({ signal }) => getJson<{ items: Offer[] }>('/api/v1/transport/dashboard', undefined, signal) })
  if (query.isPending) return <p role="status">Đang tải giao thông…</p>
  if (query.isError) return <div role="alert">Không tải được giao thông. <button onClick={() => { void query.refetch() }}>Thử lại</button></div>
  const all = query.data.items
  if (!all.length) return <p>Chưa có dữ liệu giao thông.</p>
  const destinations = [...new Set(all.map(r => r.requested_destination))].sort((a,b) => a.localeCompare(b,'vi'))
  // Start with the richest comparison instead of an arbitrary single-provider route.
  const defaultDestination = [...destinations].sort((a,b) => new Set(all.filter(r => r.requested_destination === b).map(r => r.operator_name)).size - new Set(all.filter(r => r.requested_destination === a).map(r => r.operator_name)).size)[0]
  const current = destinations.includes(destination) ? destination : defaultDestination
  const days = [...new Set(all.filter(r => r.requested_destination === current).map(r => r.departure_date))].sort()
  const selectedDay = days[0]
  const route = all.filter(r => r.requested_destination === current && r.departure_date === selectedDay)
  const rows = route.filter(r => mode === 'all' || r.transport_type === mode)
  const groups: Group[] = []
  for (const row of rows) {
    const price = Number(row.price_vnd)
    const existing = groups.find(g => g.name === row.operator_name && g.mode === row.transport_type)
    if (existing) { existing.count++; existing.low = Math.min(existing.low,price); existing.high = Math.max(existing.high,price); existing.fast = Math.min(existing.fast,row.duration_min); existing.slow = Math.max(existing.slow,row.duration_min) }
    else groups.push({ name: row.operator_name, mode: row.transport_type, count: 1, low: price, high: price, fast: row.duration_min, slow: row.duration_min })
  }
  const ordered = [...groups].sort((a,b) => a.name.localeCompare(b.name, 'vi') || a.mode.localeCompare(b.mode))
  return <section className="col-span-full min-w-0 space-y-4" aria-label="So sánh giao thông từ TP.HCM">
    <header className="rounded-3xl border border-line bg-white p-5 sm:p-6"><p className="text-xs font-semibold uppercase tracking-widest text-[#33857c]">Giao thông · Vexere</p><h3 className="mt-2 text-2xl font-semibold">Từ TP.HCM, đi đâu và đi với hãng nào?</h3><p className="mt-2 text-sm text-muted">Chọn điểm đến; rê chuột trong danh sách để xem icon phương tiện và chọn nhanh.</p><div className="mt-4"><TransportDestinationPicker items={all} selected={current} onSelect={(value, transport) => { setDestination(value); setMode(transport) }} /></div></header>
    <article className="rounded-3xl border border-line bg-white p-6 sm:p-8"><p className="text-xs font-semibold uppercase tracking-widest text-muted">01 · Phương tiện & hãng khai thác</p><div className="my-5 flex items-center gap-3 text-lg font-semibold"><MapPin size={20} className="text-[#33857c]" />TP.HCM <ArrowRight className="text-slate-400" /> {current}</div><div className="grid gap-4 lg:grid-cols-3">{modes.map(({key,label,Icon,color}) => {
      const observed = route.filter(r => r.transport_type === key)
      const names = [...new Set(observed.map(r => r.operator_name))]
      return <div key={key} className="rounded-2xl border border-line p-5" style={{ background: observed.length ? `${color}08` : '#fafafa' }}><div className="flex items-center gap-3"><span className="rounded-xl bg-white p-3" style={{color}}><Icon size={24} /></span><div><h4 className="font-semibold">{label}</h4><p className="text-xs text-muted">{observed.length ? `${names.length} ${key === 'train' ? 'đoàn tàu' : 'hãng'}` : 'Chưa có dữ liệu'}</p></div></div><div className="mt-4 flex flex-wrap gap-2">{names.map(name => <span key={name} className="rounded-lg border border-line bg-white px-3 py-2 text-sm">{name}</span>)}</div>{!observed.length && <p className="mt-4 text-xs text-muted">Không đồng nghĩa tuyến này không có {label.toLowerCase()}.</p>}</div>
    })}</div></article>
    <div className="flex flex-wrap items-center gap-2"><span className="mr-2 text-sm text-muted">So sánh:</span><button className={`rounded-full border px-4 py-2 text-sm ${mode === 'all' ? 'bg-[#33857c] text-white' : 'border-line bg-white'}`} onClick={() => { setMode('all') }}>Tất cả phương tiện</button>{modes.filter(m => route.some(r => r.transport_type === m.key)).map(m => <button key={m.key} className={`rounded-full border px-4 py-2 text-sm ${mode === m.key ? 'bg-[#33857c] text-white' : 'border-line bg-white'}`} onClick={() => { setMode(m.key) }}>{m.label}</button>)}</div>
    {groups.length < 2 && <p className="rounded-2xl bg-amber-50 p-4 text-sm text-amber-800">Tuyến đang xem chỉ có {groups.length} hãng; chọn điểm đến khác để so sánh nhiều hãng.</p>}
    {groups.length > 0 && <><p className="text-sm text-muted">Hiển thị đủ {groups.length} hãng hoặc đoàn tàu · Cùng thứ tự ở hai biểu đồ</p><div className="grid min-w-0 gap-4 xl:grid-cols-2"><RangeChart groups={ordered} colorGroups={ordered} metric="price" /><RangeChart groups={ordered} colorGroups={ordered} metric="time" /></div></>}
    <p className="px-2 text-xs text-muted">Các mức thấp nhất có thể thuộc hai vé khác nhau. Điểm đón/trả và loại ghế có thể khác; đây là so sánh giá và thời lượng, không phải xếp hạng chất lượng hãng.</p>
    <details className="rounded-2xl border border-line bg-white p-5"><summary className="flex cursor-pointer items-center justify-between font-semibold">Xem {rows.length} vé và điểm đón/trả <ChevronDown size={18} /></summary><div className="mt-4 overflow-x-auto"><table className="w-full text-left text-sm"><thead><tr>{['Hãng','Giá vé','Thời lượng','Điểm đón','Điểm trả','Nguồn'].map(v => <th className="p-3" key={v}>{v}</th>)}</tr></thead><tbody>{[...rows].sort((a,b) => Number(a.price_vnd)-Number(b.price_vnd)).map(r => <tr key={r.offer_sk} className="border-t border-line"><td className="p-3 font-medium">{r.operator_name}</td><td className="whitespace-nowrap p-3">{money(Number(r.price_vnd))}</td><td className="whitespace-nowrap p-3">{duration(r.duration_min)}</td><td className="p-3">{r.pickup_raw ?? 'Chưa rõ'}</td><td className="p-3">{r.dropoff_raw ?? 'Chưa rõ'}</td><td className="p-3">{r.source_url && /^https?:\/\//.test(r.source_url) && <a href={r.source_url} target="_blank" rel="noreferrer" className="text-[#33857c] underline">Xem vé</a>}</td></tr>)}</tbody></table></div></details>
    <p className="px-2 text-xs text-muted">Nguồn Vexere · Sàng lọc văn bản tự động · Giá tại thời điểm thu thập, không phải giá hiện tại hoặc toàn bộ thị trường. Tàu SE là mã đoàn tàu, không phải hãng riêng. Phương tiện hiển thị theo dữ liệu đạt sàng lọc của từng tuyến.</p>
  </section>
}
