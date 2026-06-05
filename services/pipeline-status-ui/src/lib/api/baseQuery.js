// RTK Query baseQuery wrapping our doRequest axios helper. The standard
// fetchBaseQuery would also work but we route through axios so toast +
// interceptor behaviour matches the rest of the app.
import doRequest from './api'

export const axiosBaseQuery =
  () =>
  async ({ url, method = 'GET', data, params, headers, responseType }) => {
    try {
      const result = await doRequest[method.toLowerCase()]({
        url,
        data,
        params,
        headers,
        responseType,
      })
      return { data: result }
    } catch (err) {
      return {
        error: {
          status: err?.status || 'FETCH_ERROR',
          data: err,
        },
      }
    }
  }

export default axiosBaseQuery
