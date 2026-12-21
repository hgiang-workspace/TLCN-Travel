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
  </div>
}
