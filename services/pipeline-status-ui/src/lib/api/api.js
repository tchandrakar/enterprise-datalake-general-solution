/* eslint-disable no-param-reassign */
import axios from 'axios'

import showToast from '../../utils/showToast'

// Pure axios-backed `doRequest` adapted from
// mcheck-provider-web-ui-v2/src/lib/api/api.js. We drop the auth-redirect /
// download-blob branches that are tied to the PDA stack, keep the same shape
// so callers (and a future RTK Query baseQuery) can use it uniformly.

const BASE_URL = import.meta.env.VITE_API_BASE || '/api/v1'

const axiosInstance = axios.create({
  baseURL: BASE_URL,
  withCredentials: false,
  headers: {
    Accept: 'application/json',
    'Content-Type': 'application/json',
  },
})

axiosInstance.interceptors.request.use(config => {
  // Auth header injection point. The POC runs trust-localhost so we leave it
  // off, but a real deployment would attach a Bearer token here.
  const token =
    typeof window !== 'undefined' ? window.localStorage.getItem('token') : null
  if (token) config.headers.Authorization = `Bearer ${token}`
  return config
})

axiosInstance.interceptors.response.use(
  res => res,
  error => {
    const status = error?.response?.status
    const body = error?.response?.data
    const msg =
      body?.message ||
      body?.error ||
      error?.message ||
      'Something went wrong contacting the control plane.'

    // Don't toast on background polling cancellations.
    if (axios.isCancel(error)) {
      return Promise.reject(error)
    }

    if (status === 401) {
      showToast({
        type: 'error',
        message: 'Session expired. Reload to continue.',
      })
    } else if (status >= 500) {
      showToast({ type: 'error', message: `Server error (${status}): ${msg}` })
    } else if (status >= 400) {
      showToast({ type: 'warning', message: msg })
    } else {
      showToast({ type: 'error', message: msg })
    }
    return Promise.reject(error?.response?.data || error)
  }
)

async function requestConfig({
  method = 'GET',
  url = '',
  data,
  params,
  headers,
  responseType,
}) {
  const response = await axiosInstance.request({
    method,
    url,
    data,
    params,
    headers,
    responseType,
  })
  return response?.data
}

const doRequest = {
  get: opts => requestConfig({ method: 'GET', ...opts }),
  post: opts => requestConfig({ method: 'POST', ...opts }),
  put: opts => requestConfig({ method: 'PUT', ...opts }),
  patch: opts => requestConfig({ method: 'PATCH', ...opts }),
  delete: opts => requestConfig({ method: 'DELETE', ...opts }),
}

export { axiosInstance, BASE_URL }
export default doRequest
