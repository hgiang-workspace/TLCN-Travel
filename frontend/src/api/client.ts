const API_BASE_URL = (
  import.meta.env.VITE_API_BASE_URL ?? 'http://localhost:8000'
).replace(/\/$/, '')

export class ApiError extends Error {
  readonly status?: number

  constructor(message: string, status?: number) {
    super(message)
    this.status = status
  }
}

export async function getJson<T>(
  path: string,
  params?: URLSearchParams,
  signal?: AbortSignal,
): Promise<T> {
  const query = params?.size ? `?${params.toString()}` : ''
  let response: Response
  try {
    response = await fetch(`${API_BASE_URL}${path}${query}`, {
      headers: { Accept: 'application/json' },
      signal,
    })
  } catch (error) {
    if (signal?.aborted) throw error
    throw new ApiError('Không thể kết nối tới API.')
  }
  if (!response.ok) {
    throw new ApiError(
      response.status === 404
        ? 'Không tìm thấy địa điểm.'
        : response.status === 503
          ? 'Dịch vụ dữ liệu tạm thời chưa sẵn sàng.'
          : 'Yêu cầu dữ liệu không hợp lệ.',
      response.status,
    )
  }
  return (await response.json()) as T
}
