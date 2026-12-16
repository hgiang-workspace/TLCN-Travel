import { useState } from 'react'
import type { TripStop } from '../../types/travel'
import { overlaps, stopDuration } from '../../services/itineraryEngine'
import { Modal } from './TravelUI'

export function StopEditor({ stop, others, onSave, onClose }: { stop: TripStop; others: TripStop[]; onSave: (value: TripStop) => void; onClose: () => void }) {
  const [start, setStart] = useState(stop.startTime ?? '08:00')
  const [duration, setDuration] = useState(stopDuration(stop))
  const [note, setNote] = useState(stop.note)
  const [error, setError] = useState('')
  return <Modal title={`Chỉnh sửa ${stop.place.name}`} onClose={onClose}><form className="travel-form" onSubmit={event => {
    event.preventDefault()
    const next = { ...stop, startTime: start, durationMinutes: duration, note }
    if (stop.event && (start !== stop.event.startTime || duration !== stop.event.durationMinutes)) { setError('Sự kiện giữ nguyên giờ và thời lượng đã công bố.'); return }
    if (!Number.isInteger(duration) || overlaps(others, next)) { setError('Chọn giờ không trùng lịch và không vượt ngày; thời lượng 15–480 phút.'); return }
    onSave(next); onClose()
  }}><label>Giờ bắt đầu<input type="time" required value={start} readOnly={Boolean(stop.event)} onChange={e => setStart(e.target.value)} /></label><label>Thời lượng (phút)<input type="number" required min={15} max={480} step={1} value={duration} readOnly={Boolean(stop.event)} onChange={e => setDuration(Number(e.target.value))} /></label>
    {stop.event && <p>Sự kiện diễn ra ngày {stop.event.date} lúc {stop.event.startTime}.</p>}
    <label>Ghi chú<textarea value={note} maxLength={500} onChange={e => setNote(e.target.value)} /></label>{error && <p className="planner-form-error" role="alert">{error}</p>}<button className="travel-primary">Lưu điểm dừng</button></form></Modal>
}
