import { describe, expect, it } from 'vitest'
import type { CollectedVideo } from './collectedTikTok'
import { summarizeEngagement } from './tiktokEngagement'

function video(id: string, likes: number | null, comments: number | null, shares: number | null): CollectedVideo {
  return { source_video_id: id, description: null, source_url: null, observed_at_raw: null,
    observed_at_utc: null, like_count: likes, comment_count_reported: comments, share_count: shares }
}

describe('collected-video engagement calculations', () => {
  it('uses distinct group and within-video denominators, excluding missing counters', () => {
    const summary = summarizeEngagement([
      video('a', 90, 5, 5), video('b', 0, 20, 30), video('missing', 1000, null, 100), video('zero', 0, 0, 0),
    ])
    expect(summary.total).toBe(150)
    expect(summary.excluded).toBe(1)
    expect(summary.rows).toHaveLength(3)
    expect(summary.topOneShare).toBeCloseTo(100 / 150 * 100)
    expect(summary.topThreeShare).toBe(100)
    const second = summary.rows.find(row => row.source_video_id === 'b')!
    expect(second.contribution).toBeCloseTo(50 / 150 * 100)
    expect(second.likesPercent).toBe(0)
    expect(second.commentsPercent).toBe(40)
    expect(second.sharesPercent).toBe(60)
    expect(summary.rows.reduce((sum, row) => sum + row.contribution!, 0)).toBeCloseTo(100)
  })

  it('keeps actual zeros without inventing a 100% composition', () => {
    const summary = summarizeEngagement([video('a', 0, 0, 0)])
    expect(summary.excluded).toBe(0)
    expect(summary.total).toBe(0)
    expect(summary.topOneShare).toBeNull()
    expect(summary.topThreeShare).toBeNull()
    expect(summary.rows[0].likesPercent).toBeNull()
    expect(summary.rows[0].contribution).toBeNull()
  })

  it('refuses duplicate video IDs instead of double counting', () => {
    const summary = summarizeEngagement([video('a', 1, 2, 3), video('a', 1, 2, 3)])
    expect(summary.error).toBeTruthy()
    expect(summary.rows).toHaveLength(0)
  })

  it('excludes invalid counts and has a deterministic tie order', () => {
    const summary = summarizeEngagement([
      video('z', 1, 2, 3), video('a', 1, 2, 3), video('negative', -1, 2, 3),
      video('nan', Number.NaN, 2, 3), video('fractional', 1.5, 2, 3),
    ])
    expect(summary.excluded).toBe(3)
    expect(summary.rows.map(row => row.source_video_id)).toEqual(['a', 'z'])
    expect(summary.topOneShare).toBe(50)
  })
})
