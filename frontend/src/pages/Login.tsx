import { FormEvent, useState } from 'react';
import { ArrowRight, LockKeyhole, MessageCircle, ShieldCheck, UserRound } from 'lucide-react';
import { api } from '../services/api';

type Props = { onAuthenticated: (username: string) => void };

export default function Login({ onAuthenticated }: Props) {
  const [mode, setMode] = useState<'login' | 'register'>('login');
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [confirm, setConfirm] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);

  async function submit(event: FormEvent) {
    event.preventDefault();
    setError('');
    if (mode === 'register' && password !== confirm) { setError('Passwords do not match.'); return; }
    setBusy(true);
    try {
      const result = mode === 'login'
        ? await api.login(username.trim(), password)
        : await api.register(username.trim(), password);
      onAuthenticated(result.username);
    } catch (e) { setError(e instanceof Error ? e.message : 'Something went wrong.'); }
    finally { setBusy(false); }
  }

  return <main className="auth-shell">
    <section className="auth-story">
      <div className="brand"><div className="brand-mark"><MessageCircle size={22} /></div><span>pulse<span className="brand-dot">.</span></span></div>
      <div className="story-copy">
        <div className="eyebrow"><span className="eyebrow-dot" /> YOUR SPACE TO CONNECT</div>
        <h1>Good conversations<br /><em>move us forward.</em></h1>
        <p>A focused place for your people, your ideas, and everything worth sharing.</p>
        <div className="story-points"><div><span className="point-icon"><ShieldCheck size={17}/></span><span>Private by design</span></div><div><span className="point-icon"><MessageCircle size={17}/></span><span>Instant conversations</span></div></div>
      </div>
      <div className="story-footer">BUILT FOR BETTER CONVERSATIONS <span>•</span> PULSE CHAT</div>
      <div className="orb orb-one"/><div className="orb orb-two"/>
    </section>
    <section className="auth-panel">
      <div className="auth-card">
        <div className="mobile-brand brand"><div className="brand-mark"><MessageCircle size={20}/></div><span>pulse<span className="brand-dot">.</span></span></div>
        <div className="auth-heading"><div className="eyebrow">{mode === 'login' ? 'WELCOME BACK' : 'GET STARTED'}</div><h2>{mode === 'login' ? 'Sign in to Pulse' : 'Create your account'}</h2><p>{mode === 'login' ? 'Pick up right where your conversations left off.' : 'A few details and you’re ready to connect.'}</p></div>
        <form onSubmit={submit} className="auth-form">
          <label>Username</label><div className="field"><UserRound size={18}/><input value={username} onChange={e => setUsername(e.target.value)} placeholder="e.g. moses" minLength={3} maxLength={20} required autoComplete="username" /></div>
          <label>Password</label><div className="field"><LockKeyhole size={18}/><input type="password" value={password} onChange={e => setPassword(e.target.value)} placeholder="At least 8 characters" minLength={8} maxLength={64} required autoComplete={mode === 'login' ? 'current-password' : 'new-password'} /></div>
          {mode === 'register' && <><label>Confirm password</label><div className="field"><LockKeyhole size={18}/><input type="password" value={confirm} onChange={e => setConfirm(e.target.value)} placeholder="Enter password again" required autoComplete="new-password" /></div></>}
          {error && <div className="form-error">{error}</div>}
          <button className="primary-button" disabled={busy}>{busy ? 'Please wait…' : mode === 'login' ? 'Sign in' : 'Create account'}<ArrowRight size={17}/></button>
        </form>
        <div className="auth-switch">{mode === 'login' ? 'New to Pulse?' : 'Already have an account?'} <button onClick={() => { setMode(mode === 'login' ? 'register' : 'login'); setError(''); }}> {mode === 'login' ? 'Create an account' : 'Sign in'}</button></div>
        <div className="auth-note"><ShieldCheck size={14}/> Your connection is protected by your server session.</div>
      </div>
    </section>
  </main>;
}
