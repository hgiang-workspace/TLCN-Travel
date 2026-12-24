import { useEffect, useRef, useState } from 'react'
import { Bus, Check, ChevronDown, Plane, TrainFront } from 'lucide-react'

import { normalizeTravelText } from '../../services/travelService'

type Route = { requested_destination: string; transport_type: string; operator_name: string; province?: string }
const modes = [
  { key: 'bus', label: 'Xe khách', Icon: Bus },
  { key: 'flight', label: 'Máy bay', Icon: Plane },
  { key: 'train', label: 'Tàu hỏa', Icon: TrainFront },
]

export function TransportDestinationPicker({ items, selected, onSelect }: {
  items: Route[]; selected: string; onSelect: (destination: string, mode: string) => void
}) {
  const [open, setOpen] = useState(false)
  const [search, setSearch] = useState('')
  const root = useRef<HTMLDivElement>(null)
  const trigger = useRef<HTMLButtonElement>(null)
  const searchRef = useRef<HTMLInputElement>(null)
  useEffect(() => {
    if (!open) return
    searchRef.current?.focus()
    const outside = (event: PointerEvent) => {
      if (!root.current?.contains(event.target as Node)) setOpen(false)
    }
    document.addEventListener('pointerdown', outside)
    return () => document.removeEventListener('pointerdown', outside)
  }, [open])
  const needle = normalizeTravelText(search.trim())
  const destinations = [...new Set(items.filter(r =>
    [r.requested_destination, r.province ?? ''].some(value => normalizeTravelText(value).includes(needle))
  ).map(r => r.requested_destination))]
    .sort((a, b) => a.localeCompare(b, 'vi'))
  const choose = (destination: string, mode = 'all') => {
    onSelect(destination, mode); setOpen(false); setSearch(''); trigger.current?.focus()
  }
  return <div ref={root} className="relative w-full sm:max-w-lg" onKeyDown={e => {
    if (e.key === 'Escape') { setOpen(false); trigger.current?.focus() }
  }}>
    <span id="transport-destination-label" className="text-sm text-muted">Điểm đến từ TP.HCM</span>
    <button ref={trigger} type="button" aria-labelledby="transport-destination-label transport-destination-value" aria-expanded={open} aria-haspopup="dialog" className="mt-2 flex w-full items-center justify-between rounded-xl border border-line bg-slate-50 px-4 py-3 text-left font-semibold" onClick={() => { setOpen(!open); setSearch('') }}>
      <span id="transport-destination-value">{selected}</span><ChevronDown size={18} className={open ? 'rotate-180' : ''} />
    </button>
    {open && <div role="dialog" aria-label="Chọn điểm đến và phương tiện" className="absolute left-0 right-0 top-full z-30 mt-2 rounded-2xl border border-line bg-white p-3 shadow-xl">
      <input ref={searchRef} aria-label="Tìm điểm đến" placeholder="Tìm tỉnh hoặc điểm đến…" className="w-full rounded-lg border border-line px-3 py-2 text-sm" value={search} onChange={e => setSearch(e.target.value)} />
      <ul className="max-h-[min(48vh,360px)] space-y-1 overflow-y-auto">
        {destinations.map(destination => {
          const rows = items.filter(r => r.requested_destination === destination)
          const province = rows[0].province
          return <li key={destination} className={`group flex items-center gap-1 rounded-xl px-2 transition-colors hover:bg-[#edf5f1] focus-within:bg-[#edf5f1] ${selected === destination ? 'bg-[#edf5f1]' : ''}`}>
            <button type="button" className="flex min-w-0 flex-1 items-center gap-2 py-3 text-left text-sm" onClick={() => choose(destination)}>{selected === destination && <Check size={15} className="shrink-0 text-[#33857c]" />}<span>{destination}{province && province !== destination && <small aria-hidden="true" className="ml-2 text-muted">{province}</small>}</span></button>
            <div className={`flex shrink-0 gap-1 transition-opacity ${selected === destination ? '' : 'sm:opacity-0 sm:group-hover:opacity-100 sm:group-focus-within:opacity-100'}`}>
              {modes.filter(m => rows.some(r => r.transport_type === m.key)).map(({ key, label, Icon }) => {
                const names = [...new Set(rows.filter(r => r.transport_type === key).map(r => r.operator_name))]
                return <button type="button" key={key} title={`${label}: ${names.join(', ')}`} aria-label={`${label} đến ${destination}`} className="rounded-lg border border-line bg-white p-2 text-[#33857c] hover:bg-[#dceee9] focus-visible:outline-2" onClick={() => choose(destination, key)}><Icon size={18} aria-hidden="true" /></button>
              })}
            </div>
          </li>
        })}
        {!destinations.length && <li className="p-3 text-sm text-muted">Không tìm thấy điểm đến.</li>}
      </ul>
    </div>}
  </div>
}
