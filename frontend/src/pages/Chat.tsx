import { FormEvent, KeyboardEvent, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Bell, CheckCheck, ChevronDown, CircleHelp, LogOut, MessageCircle, MoreHorizontal, Paperclip, Search, Send, Settings2, Smile, Users, Wifi, WifiOff } from 'lucide-react';
import { api } from '../services/api';
import '../styles/sidebar.css';
import { connectChat, type ChatSocket } from '../services/websocket';
import type { ChatMessage, PresenceUser, ServerEvent } from '../types/chat';

type Props = { username: string; onLogout: () => void };
const initials = (name: string) => name.slice(0, 2).toUpperCase();
const timeLabel = (value: string) => {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? '' : date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
};

export default function Chat({ username, onLogout }: Props) {
  const [messages, setMessages] = useState<ChatMessage[]>([]);
  const [users, setUsers] = useState<PresenceUser[]>([]);
  const [selectedUser, setSelectedUser] = useState<string | null>(null);
  const [text, setText] = useState('');
  const [connected, setConnected] = useState(false);
  const [typingUser, setTypingUser] = useState('');
  const [search, setSearch] = useState('');
  const [error, setError] = useState('');
  const socketRef = useRef<ChatSocket | null>(null);
  const bottomRef = useRef<HTMLDivElement>(null);

  const addMessage = useCallback((message: ChatMessage) => {
    setMessages(old => old.some(m => m.id === message.id) ? old : [...old, message]);
  }, []);

  const onEvent = useCallback((event: ServerEvent) => {
    if (event.type === 'CHAT_READY') setConnected(true);
    if (event.type === 'MESSAGE_RECEIVED' && event.username && event.content && event.username !== username) {
      addMessage({ id: crypto.randomUUID(), username: event.username, content: event.content, timestamp: new Date().toISOString(), mine: event.username === username });
    }
    if (event.type === 'DIRECT_MESSAGE_RECEIVED' && event.username && event.content && event.recipient === username) {
      addMessage({
        id: crypto.randomUUID(),
        username: event.username,
        content: event.content,
        timestamp: new Date().toISOString(),
        mine: false,
        recipient: username,
        status: 'sent',
      });
    }
    if (event.type === 'USER_ONLINE' || event.type === 'USER_OFFLINE') {
      setUsers(old => {
        const next = old.filter(u => u.username !== event.username);
        if (!event.username) return old;
        return [...next, { username: event.username, online: event.type === 'USER_ONLINE' }].sort((a,b) => a.username.localeCompare(b.username));
      });
    }
    if (event.type === 'TYPING_UPDATE' && event.username !== username) setTypingUser(event.typing ? (event.username || '') : '');
    if (event.type === 'MESSAGE_ACK' && event.requestId) {
      setMessages(old => old.map(message => message.id === event.requestId ? { ...message, status: 'sent' } : message));
    }
    if (event.type === 'ERROR') {
      setError(event.message || 'Message could not be sent.');
      if (event.requestId) {
        setMessages(old => old.map(message => message.id === event.requestId ? { ...message, status: 'failed' } : message));
      }
    }
  }, [addMessage, username]);

  useEffect(() => {
    api.messages().then(data => setMessages(data.messages.map((m, i) => ({
      id: `history-${i}-${m.timestamp}`, username: m.username, content: m.content,
      timestamp: m.timestamp, mine: m.username === username, status: 'sent',
    })))).catch(e => setError(e.message));
    api.presence().then(data => setUsers(data.users)).catch(() => undefined);
    socketRef.current = connectChat(onEvent, setConnected);
    return () => socketRef.current?.close();
  }, [onEvent, username]);

  useEffect(() => { bottomRef.current?.scrollIntoView({ behavior: 'smooth' }); }, [messages, typingUser]);

  const filteredUsers = useMemo(() => users.filter(u => u.username.toLowerCase().includes(search.toLowerCase())), [users, search]);
  const onlineCount = users.filter(u => u.online).length;
  const visibleMessages = useMemo(() => messages.filter(message => {
    if (!selectedUser) return !message.recipient;
    return message.mine
      ? message.recipient === selectedUser
      : message.username === selectedUser && message.recipient === username;
  }), [messages, selectedUser, username]);

  function sendMessage(event?: FormEvent) {
    event?.preventDefault();
    const content = text.trim();
    if (!content || !socketRef.current) return;
    const requestId = crypto.randomUUID();
    const payload: { content: string; recipient?: string } = { content };
    const eventType = selectedUser ? 'DIRECT_MESSAGE' : 'MESSAGE_SEND';
    if (selectedUser) payload.recipient = selectedUser;
    const ok = socketRef.current.send({ type: eventType, requestId, payload });
    if (ok) {
      addMessage({
        id: requestId,
        username,
        content,
        timestamp: new Date().toISOString(),
        mine: true,
        status: 'sending',
        ...(selectedUser ? { recipient: selectedUser } : {}),
      });
      setText(''); setError('');
    } else setError('Not connected. Your message was not sent.');
  }


  function onInputKey(event: KeyboardEvent<HTMLTextAreaElement>) {
    if (event.key === 'Enter' && !event.shiftKey) { event.preventDefault(); sendMessage(); }
  }

  async function logout() {
    socketRef.current?.close();
    try { await api.logout(); } finally { onLogout(); }
  }

  return <main className="app-shell">
    <aside className="sidebar">
      <div className="sidebar-top"><div className="brand"><div className="brand-mark"><MessageCircle size={19}/></div><span>pulse<span className="brand-dot">.</span></span></div><button className="icon-button" aria-label="More options"><MoreHorizontal size={20}/></button></div>
      <div className="workspace-label"><span className="workspace-avatar">P</span><div><strong>Personal workspace</strong><small>Free workspace</small></div><ChevronDown size={15}/></div>
      <div className="sidebar-section"><div className="section-heading"><span>MESSAGES</span><button className="tiny-icon" aria-label="Settings"><Settings2 size={15}/></button></div><button className={`nav-item ${selectedUser ? '' : 'active'}`} onClick={() => setSelectedUser(null)}><MessageCircle size={17}/><span>General chat</span><span className="nav-pill">#</span></button><button className="nav-item" onClick={() => document.querySelector<HTMLInputElement>('.people-section input')?.focus()}><Users size={17}/><span>People</span></button></div>
      <div className="people-section"><div className="section-heading"><span>PEOPLE <b>{users.length}</b></span><button className="tiny-icon"><MoreHorizontal size={15}/></button></div><div className="search-box"><Search size={15}/><input value={search} onChange={e => setSearch(e.target.value)} placeholder="Find someone" /></div><div className="people-list">{filteredUsers.map(user => <button type="button" className={`person-row ${selectedUser === user.username ? 'selected' : ''}`} key={user.username} onClick={() => user.username !== username && setSelectedUser(user.username)} aria-pressed={selectedUser === user.username}><div className="avatar small">{initials(user.username)}<i className={user.online ? 'online' : ''}/></div><span>{user.username}{user.username === username ? ' (you)' : ''}</span></button>)}{filteredUsers.length === 0 && <div className="empty-small">No people found</div>}</div></div>
      <div className="sidebar-bottom"><div className="profile-row"><div className="avatar">{initials(username)}</div><div className="profile-meta"><strong>{username}</strong><small><span className="status-dot"/> Active now</small></div><button className="icon-button" onClick={logout} title="Sign out"><LogOut size={17}/></button></div></div>
    </aside>
    <section className="chat-area">
      <header className="chat-header"><div className="chat-title"><div className="channel-icon"><MessageCircle size={19}/></div><div><h1>{selectedUser || 'General chat'}</h1><p>{selectedUser ? <><span className={users.find(user => user.username === selectedUser)?.online ? 'green-dot' : 'offline-dot'}/>{users.find(user => user.username === selectedUser)?.online ? 'Online' : 'Offline'} <span className="header-separator">·</span> Private conversation</> : <><span className="green-dot"/>{onlineCount} online <span className="header-separator">·</span> Everyone in your workspace</>}</p></div></div><div className="header-actions"><div className={`connection ${connected ? 'is-online' : ''}`}>{connected ? <Wifi size={15}/> : <WifiOff size={15}/>}<span>{connected ? 'Connected' : 'Reconnecting'}</span></div><button className="icon-button" aria-label="Notifications"><Bell size={18}/></button><button className="icon-button" aria-label="Help"><CircleHelp size={18}/></button></div></header>
      <div className="message-scroll">{visibleMessages.length === 0 && <div className="welcome-block"><div className="welcome-symbol"><MessageCircle size={24}/></div><h2>{selectedUser ? `Start a conversation with ${selectedUser}` : 'Welcome to General'}</h2><p>{selectedUser ? 'Messages here are only visible to you and this person.' : "This is the beginning of your team's conversation. Say hello and get things moving."}</p><div className="welcome-line"><span/> TODAY <span/></div></div>}
        <div className="messages">{visibleMessages.map((message, index) => {
          const previous = visibleMessages[index - 1];
          const grouped = previous?.username === message.username;
          return <article className={`message-row ${message.mine ? 'mine' : ''} ${grouped ? 'grouped' : ''}`} key={message.id}>{!grouped && <div className="avatar message-avatar">{initials(message.username)}</div>}<div className="message-content">{!grouped && <div className="message-meta"><strong>{message.username}</strong><time>{timeLabel(message.timestamp)}</time></div>}<div className="message-bubble">{message.content}</div>{message.mine && <div className="message-status">{message.status === 'sending' ? 'Sending…' : message.status === 'failed' ? 'Not sent' : <><CheckCheck size={13}/> Sent</>}</div>}</div></article>;
        })}</div>{typingUser && <div className="typing-indicator"><span className="typing-dots"><i/><i/><i/></span>{typingUser} is typing</div>}<div ref={bottomRef}/></div>
      <div className="composer-wrap">{error && <div className="inline-error">{error}</div>}<form className="composer" onSubmit={sendMessage}><textarea value={text} onChange={e => setText(e.target.value)} onKeyDown={onInputKey} placeholder={selectedUser ? `Message ${selectedUser}…` : 'Message everyone…'} rows={1} maxLength={1000}/><div className="composer-tools"><div className="tool-group"><button type="button" className="tool-button" title="Attachments (coming soon)" disabled><Paperclip size={18}/></button><button type="button" className="tool-button" title="Emoji (coming soon)" disabled><Smile size={18}/></button><span className="composer-hint">Enter to send · Shift + Enter for new line</span></div><button className="send-button" type="submit" disabled={!text.trim() || !connected}><Send size={17}/><span>Send</span></button></div></form><div className="composer-foot">{selectedUser ? 'Private messages are only delivered to this person.' : "Messages are sent through your organization's C++ chat server."}</div></div>
    </section>
  </main>;
}
