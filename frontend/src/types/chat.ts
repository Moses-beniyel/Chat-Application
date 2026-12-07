export type ChatMessage = {
  id: string;
  username: string;
  content: string;
  timestamp: string;
  mine?: boolean;
  status?: 'sending' | 'sent' | 'failed';
  recipient?: string;
};

export type ServerEvent = {
  type: string;
  username?: string;
  recipient?: string;
  content?: string;
  timestamp?: string;
  status?: string;
  requestId?: string;
  message?: string;
  online?: boolean;
  typing?: boolean;
};

export type PresenceUser = { username: string; online: boolean };
