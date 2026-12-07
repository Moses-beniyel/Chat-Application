import { useEffect, useState } from 'react';
import { api } from './services/api';
import Login from './pages/Login';
import Chat from './pages/Chat';

export default function App() {
  const [username, setUsername] = useState<string | null>(null);
  const [checking, setChecking] = useState(true);

  useEffect(() => {
    api.me().then((data) => setUsername(data.username)).catch(() => setUsername(null)).finally(() => setChecking(false));
  }, []);

  if (checking) return <div className="splash"><div className="brand-mark">P</div><span>Starting Pulse Chat…</span></div>;
  return username ? <Chat username={username} onLogout={() => setUsername(null)} /> : <Login onAuthenticated={setUsername} />;
}
