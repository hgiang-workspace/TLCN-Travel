import { Bus, MapPin, Plane, TrainFront } from 'lucide-react'

type Route = { requested_destination: string; transport_type: string; operator_name: string }
const modes = [
  { key: 'bus', label: 'Xe khách', Icon: Bus },
  { key: 'flight', label: 'Máy bay', Icon: Plane },
  { key: 'train', label: 'Tàu hỏa', Icon: TrainFront },
]

export function TransportTree({ items, selected, onSelect }: { items: Route[]; selected: string; onSelect: (destination: string) => void }) {
  const destinations = [...new Set(items.map(row => row.requested_destination))].sort((a,b) => a.localeCompare(b,'vi'))
  return <article className="rounded-3xl border border-line bg-white p-6 sm:p-8" aria-label="Cây tuyến giao thông từ TP.HCM">
    <h3 className="text-xl font-semibold">Từ TP.HCM có thể đi đến đâu?</h3>
    <p className="mt-2 text-sm text-muted">Các tuyến có dữ liệu · Bấm điểm đến để mở nhánh phương tiện, hãng và cập nhật biểu đồ bên dưới.</p>
    <details className="mt-4"><summary className="cursor-pointer rounded-xl bg-[#edf5f1] px-4 py-3 font-semibold text-[#276a61]">Mở cây tuyến · {destinations.length} điểm đến</summary>
    <div className="mt-6 flex justify-center"><div className="flex items-center gap-3 rounded-2xl bg-[#33857c] px-8 py-4 text-lg font-semibold text-white"><MapPin />TP. Hồ Chí Minh</div></div>
    <div className="mx-auto h-8 w-px bg-[#8cb9b1]" />
    <div className="grid gap-x-6 gap-y-3 border-t-2 border-[#b9d6d0] pt-5 sm:grid-cols-2 xl:grid-cols-3">
      {destinations.map(destination => {
        const rows = items.filter(row => row.requested_destination === destination)
        const active = selected === destination
        return <div key={destination} className="relative border-l-2 border-[#b9d6d0] pl-4">
          <span className="absolute left-0 top-5 w-4 border-t-2 border-[#b9d6d0]" />
          <button aria-expanded={active} className={`flex w-full items-center justify-between gap-3 rounded-xl border px-4 py-3 text-left ${active ? 'border-[#33857c] bg-[#edf5f1] font-semibold text-[#276a61]' : 'border-line bg-slate-50'}`} onClick={() => onSelect(destination)}>
            <span>{destination}</span><span className="flex gap-2">{modes.filter(m => rows.some(row => row.transport_type === m.key)).map(({key,label,Icon}) => <span title={label} key={key}><Icon size={17} aria-label={label} /></span>)}</span>
          </button>
          {active && <div className="ml-4 mt-3 space-y-3 border-l-2 border-[#b9d6d0] pl-4">{modes.filter(m => rows.some(row => row.transport_type === m.key)).map(({key,label,Icon}) => <div key={key}><div className="flex items-center gap-2 text-sm font-semibold text-[#276a61]"><Icon size={16} />{label}</div><ul className="ml-2 mt-2 space-y-1 border-l border-line pl-3 text-sm text-muted">{[...new Set(rows.filter(row => row.transport_type === key).map(row => row.operator_name))].map(name => <li key={name}>{name}</li>)}</ul></div>)}</div>}
        </div>
      })}
    </div>
    </details>
    <p className="mt-5 text-xs text-muted">Danh sách theo dữ liệu Vexere đã xử lý, chưa bao phủ toàn bộ tuyến từ TP.HCM.</p>
  </article>
}
