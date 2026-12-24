import { expect, it } from 'vitest'
import { timeline, seasonal, correlations } from './trendIndicators'

function year(y: number, scores: number[]) {
  return scores.map((interest_score, i) => ({
    interest_score, period_start: y + '-' + String(i + 1).padStart(2, '0') + '-01',
  }))
}

it('compares calendar months and preserves gaps, zero and invalid observations', () => {
  const data = timeline([...year(2024, [0, 40, 20]), ...year(2025, [20, 50, 30]),
    year(2025, [0, 0, 30])[2], { ...year(2025, [0, 0, 0, 10])[3], source_is_partial: true }])
  expect(data[0].interest).toBe(0)
  expect(data[4].interest).toBeNull()
  expect(data.slice(12).map(p => p.yoy)).toEqual([null, 25, null, null])
  expect(data[14].interest).toBeNull()
  expect(data[15].interest).toBeNull()
})

it('normalizes each complete year separately and omits zero and partial years', () => {
  const profile = [30, ...Array(10).fill(20), 10]
  const result = seasonal(timeline([...year(2022, Array(12).fill(0)), ...year(2023, profile),
    ...year(2024, Array(12).fill(80)), ...year(2025, [99])]))
  expect(result.years).toEqual([2023, 2024])
  expect(result.indices[0].index).toBe(125)
  expect(result.high).toBe('T1')
  expect(result.low).toBe('T12')
  expect(result.cv).toBeCloseTo(10.2062)
})

it('uses tied ranks, excludes incomplete weather and suppresses small or constant samples', () => {
  const rows = year(2024, [1, 1, 2, 3, 4, 5, 6])
  const weather = rows.map(({ period_start, interest_score }, i) => ({
    period_start, expected_days: 30, available_days: i === 6 ? 20 : 30,
    temperature_mean_c: -(interest_score ** 2), rain_sum_mm: 0,
  }))
  const data = timeline(rows)
  expect(correlations(data, weather)[0].cells).toEqual([{ n: 6, rho: -1 }, { n: 6, rho: null }])
  expect(correlations(data, weather.slice(0, 5))[0].cells[0].rho).toBeNull()
})
