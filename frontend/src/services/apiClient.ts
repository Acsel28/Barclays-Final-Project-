import axios from 'axios';
import type { AxiosInstance } from 'axios';
let csrfToken = '';
export function setCsrfToken(token: string) { csrfToken = token; }
export function sessionClient(instance: AxiosInstance) {
  instance.defaults.withCredentials = true;
  instance.interceptors.request.use(config => {
    if (csrfToken && !['get','head','options'].includes(config.method || 'get')) config.headers.set('X-CSRF-TOKEN', csrfToken);
    return config;
  });
  instance.interceptors.response.use(response => response, error => {
    if (error.response?.status === 401 && !error.config?.url?.includes('/auth/') && typeof window !== 'undefined')
      window.dispatchEvent(new Event('auth-expired'));
    return Promise.reject(error);
  });
  return instance;
}
export const IS_MOCK_MODE = import.meta.env.VITE_USE_MOCK_DATA === 'true';
export const client = sessionClient(axios.create({ baseURL: import.meta.env.VITE_API_BASE_URL || 'http://localhost:8080/api/v1', timeout: 15000 }));
export function apiError(error: unknown): string {
  if (axios.isAxiosError(error)) {
    const body = error.response?.data as { message?: string; errors?: { field: string; message: string }[] } | undefined;
    return body?.errors?.map(e => e.field + ': ' + e.message).join('; ') || body?.message
      || (error.response ? 'Request failed (' + error.response.status + ').' : 'Backend unavailable. Check Spring Boot and CouchDB.');
  }
  return error instanceof Error ? error.message : 'Request failed.';
}
const pending = new Map<string, Promise<unknown>>();
export function get<T>(path: string): Promise<T> {
  const existing = pending.get(path);
  if (existing) return existing as Promise<T>;
  const request = client.get<{success: boolean; message: string; data: T}>(path).then(res => {
    if (!res.data.success) throw new Error(res.data.message);
    return res.data.data;
  }).catch(error => { throw new Error(apiError(error)); }).finally(() => pending.delete(path));
  pending.set(path, request);
  return request;
}
export async function mutate(path: string, method: 'put' | 'post', data: unknown): Promise<void> {
  try {
    const response = await client.request<{success: boolean; message: string}>({url: path, method, data});
    if (!response.data.success) throw new Error(response.data.message || 'Operation failed.');
  }
  catch (error) { throw new Error(apiError(error)); }
}
