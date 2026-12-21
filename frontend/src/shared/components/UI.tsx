import { AlertCircle, Database, LoaderCircle } from 'lucide-react'
import type { LoadState } from '../../types/domain'

export function PanelTitle({ title, subtitle }: { title: string; subtitle?: string }) {
  return <div><h2 className="text-base font-semibold">{title}</h2>
    {subtitle && <p className="mt-1.5 text-xs text-muted">{subtitle}</p>}
  </div>
}

export function StateView({ state, onRetry }: { state: LoadState; onRetry?: () => void }) {
  const content = {
    loading: { icon: <LoaderCircle className="animate-spin" />, title: 'Đang tải dữ liệu…' },
    empty: { icon: <Database />, title: 'Không có dữ liệu' },
    error: { icon: <AlertCircle />, title: 'Không thể tải dữ liệu' },
    insufficient: { icon: <AlertCircle />, title: 'Chưa đủ dữ liệu để phân tích' },
    ready: { icon: <Database />, title: '' },
  }[state]
  return <div className="panel flex min-h-40 flex-col items-center justify-center gap-3 p-6 text-center text-muted">
    <span className="text-brand">{content.icon}</span><strong className="text-sm text-ink">{content.title}</strong>
    {state === 'error' && <button className="chip chip-active" onClick={onRetry}>Thử lại</button>}
  </div>
}

export function PageIntro({ title, subtitle }: { title: string; subtitle?: string }) {
  return <div><h1 className="text-2xl font-semibold leading-tight sm:text-3xl">{title}</h1>
    {subtitle && <p className="mt-2 text-sm text-muted">{subtitle}</p>}
  </div>
}
