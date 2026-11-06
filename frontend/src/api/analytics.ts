import type {
  CoverageItem,
  MarketDomain,
  MarketOverview,
  ProvinceComparison,
  ProvinceComparisonRequest,
} from '../types/analytics'
import { ApiError, getJson } from './client'

export { ApiError as AnalyticsApiError }

export function getMarketOverview(): Promise<MarketOverview> {
  return getJson('/api/v1/market/overview')
}

export function getMarketDomains(): Promise<MarketDomain[]> {
  return getJson('/api/v1/market/domains')
}

export function compareProvinces(
  request: ProvinceComparisonRequest,
): Promise<ProvinceComparison[]> {
  const params = new URLSearchParams()
  request.provinceIds.forEach((id) => params.append('province_id', id))
  params.set('metric_id', request.metricId)
  if (request.domainId) params.set('domain_id', request.domainId)
  return getJson('/api/v1/market/provinces/compare', params)
}

export function getDataCoverage(provinceIds?: string[]): Promise<CoverageItem[]> {
  const params = new URLSearchParams()
  provinceIds?.forEach((id) => params.append('province_id', id))
  return getJson('/api/v1/data/coverage', params)
}
