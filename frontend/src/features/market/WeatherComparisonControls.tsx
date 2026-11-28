import type { useWeatherSelection } from './useWeatherSelection'

export function WeatherComparisonControls({ selection, scope }: {
  selection: ReturnType<typeof useWeatherSelection>; scope: string
}) {
  return <div className="mt-5 flex flex-wrap gap-4">
    <label className="flex min-w-0 flex-col gap-2 text-sm">
      Địa danh {scope}
      <select className="max-w-full rounded-xl border border-line bg-white px-3 py-2.5"
        value={selection.current?.normalization_group ?? ''} onChange={event => selection.setGroup(event.target.value)}>
        {selection.available.map(row => <option key={row.normalization_group} value={row.normalization_group}>
          {row.geo_name} · {row.keyword}
        </option>)}
      </select>
    </label>
    <label className="flex min-w-0 flex-col gap-2 text-sm">
      Điểm thời tiết dùng đối chiếu {scope}
      <select className="max-w-full rounded-xl border border-line bg-white px-3 py-2.5"
        value={selection.weatherPoint?.source_point_sk ?? ''} onChange={event => selection.choosePoint(event.target.value)}>
        <option value="" disabled>Chọn điểm thời tiết tương ứng…</option>
        {selection.weatherPoints.map(row => <option key={row.source_point_sk} value={row.source_point_sk}>
          {row.location_label_raw}
        </option>)}
      </select>
    </label>
  </div>
}
