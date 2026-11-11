import { afterEach, describe, expect, it, vi } from 'vitest'
import { getSemanticStatus, semanticSearch } from './semantic'
import { ApiError } from './client'

afterEach(() => vi.unstubAllGlobals())
describe('semantic API client', () => {
  it('encodes user values and passes the cancellation signal', async () => {
    const fetcher = vi.fn().mockResolvedValue({ ok: true, json: async () => ({ reviews: [] }) })
    vi.stubGlobal('fetch', fetcher)
    const controller = new AbortController()
    await semanticSearch({ q: 'biển & food?', mode: 'both', top_k: 5 }, controller.signal)
    const url = new URL(fetcher.mock.calls[0][0])
    expect(url.pathname).toBe('/api/v1/search/semantic')
    expect(url.searchParams.get('q')).toBe('biển & food?')
    expect(url.searchParams.get('mode')).toBe('both')
    expect(fetcher.mock.calls[0][1].signal).toBe(controller.signal)
  })
  it('maps unavailable and network failures to safe API errors', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: false, status: 503 }))
    await expect(getSemanticStatus()).rejects.toMatchObject({ status: 503 })
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('private credentials')))
    await expect(getSemanticStatus()).rejects.toBeInstanceOf(ApiError)
  })
})
