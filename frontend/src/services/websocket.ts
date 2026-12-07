import type { ServerEvent } from '../types/chat';

export type ChatSocket = {
  send: (event: Record<string, unknown>) => boolean;
  close: () => void;
};

export function connectChat(
  onEvent: (event: ServerEvent) => void,
  onState: (connected: boolean) => void,
): ChatSocket {
  let socket: WebSocket | null = null;
  let stopped = false;
  let retry = 0;
  let retryTimer: number | undefined;
  let heartbeatTimer: number | undefined;

  const connect = () => {
    if (stopped) return;
    const scheme = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    socket = new WebSocket(`${scheme}//${window.location.host}/ws`);
    socket.onopen = () => {
      retry = 0;
      onState(true);
      heartbeatTimer = window.setInterval(() => {
        if (socket?.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ type: 'PING' }));
      }, 5000);
    };
    socket.onmessage = (message) => {
      try { onEvent(JSON.parse(message.data) as ServerEvent); } catch { /* Ignore malformed server event. */ }
    };
    socket.onerror = () => onState(false);
    socket.onclose = () => {
      onState(false);
      if (heartbeatTimer) window.clearInterval(heartbeatTimer);
      if (!stopped) {
        const delay = Math.min(1000 * 2 ** retry, 15000);
        retry += 1;
        retryTimer = window.setTimeout(connect, delay);
      }
    };
  };

  connect();
  return {
    send(event) {
      if (!socket || socket.readyState !== WebSocket.OPEN) return false;
      socket.send(JSON.stringify(event));
      return true;
    },
    close() {
      stopped = true;
      if (retryTimer) window.clearTimeout(retryTimer);
      if (heartbeatTimer) window.clearInterval(heartbeatTimer);
      socket?.close();
    },
  };
}
