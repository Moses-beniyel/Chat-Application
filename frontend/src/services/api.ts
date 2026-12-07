const API_BASE = '/api';

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    ...init,
    credentials: 'include',
    headers: { 'Content-Type': 'application/json', ...init.headers },
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(data.error || `Request failed (${response.status})`);
  return data as T;
}

export const api = {
  login: (username: string, password: string) => request<{ success: boolean; username: string }>('/auth/login', {
    method: 'POST', body: JSON.stringify({ username, password }),
  }),
  register: (username: string, password: string) => request<{ success: boolean; username: string }>('/auth/register', {
    method: 'POST', body: JSON.stringify({ username, password }),
  }),
  logout: () => request<{ success: boolean }>('/auth/logout', { method: 'POST' }),
  me: () => request<{ username: string }>('/users/me'),
  conversations: () => request<{ conversations: { id: string; name: string; type: string }[] }>('/conversations'),
  messages: () => request<{ messages: { username: string; content: string; timestamp: string }[] }>('/messages'),
  presence: () => request<{ users: { username: string; online: boolean }[] }>('/presence'),
  health: () => request<{ status: string }>('/health'),
};
