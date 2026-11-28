import type { CollectedVideo } from './collectedTikTok'

function validCount(value: number | null): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

export function summarizeEngagement(videos: CollectedVideo[]) {
  if (new Set(videos.map(video => video.source_video_id)).size !== videos.length) {
    return { error: 'Danh sách có video trùng ID; chưa tính tỷ trọng.', rows: [], excluded: videos.length, total: 0, topOneShare: null, topThreeShare: null }
  }
  const complete = videos.flatMap(video => {
    const { like_count: likes, comment_count_reported: comments, share_count: shares } = video
    if (!validCount(likes) || !validCount(comments) || !validCount(shares)) return []
    const total = likes + comments + shares
    if (!Number.isSafeInteger(total)) return []
    return [{ ...video, likes, comments, shares, total }]
  }).sort((a, b) => b.total - a.total || a.source_video_id.localeCompare(b.source_video_id))
  const total = complete.reduce((sum, row) => sum + row.total, 0)
  if (!Number.isSafeInteger(total)) {
    return { error: 'Tổng tương tác vượt giới hạn số chính xác; chưa tính tỷ trọng.', rows: [], excluded: videos.length, total: 0, topOneShare: null, topThreeShare: null }
  }
  const rows = complete.map((row, index) => ({
    ...row,
    label: `Video ${index + 1} · ${row.source_video_id.slice(-5)}`,
    contribution: total > 0 ? row.total / total * 100 : null,
    likesPercent: row.total > 0 ? row.likes / row.total * 100 : null,
    commentsPercent: row.total > 0 ? row.comments / row.total * 100 : null,
    sharesPercent: row.total > 0 ? row.shares / row.total * 100 : null,
  }))
  return {
    error: null, rows, excluded: videos.length - complete.length, total,
    topOneShare: total > 0 ? rows[0].total / total * 100 : null,
    topThreeShare: total > 0 ? rows.slice(0, 3).reduce((sum, row) => sum + row.total, 0) / total * 100 : null,
  }
}
