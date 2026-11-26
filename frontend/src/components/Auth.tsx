import {createContext, useCallback, useContext, useEffect, useState} from 'react';
import type {FormEvent, ReactNode} from 'react';
import {client, setCsrfToken} from '../services/apiClient';
import {LoadingState} from './shared/States';

type Session = {username: string; roles: ('USER'|'SYSTEM_ADMIN')[]; csrfToken: string};
type Auth = {user: Session|null; login: (username:string,password:string)=>Promise<void>; logout: ()=>Promise<void>};
const Context = createContext<Auth|null>(null);
export function useAuth() {
  const auth = useContext(Context);
  if (!auth) throw new Error('Authentication provider is missing.');
  return auth;
}
export function AuthProvider({children}:{children:ReactNode}) {
  const [user,setUser] = useState<Session|null>(null);
  const [loading,setLoading] = useState(true);
  const [unavailable,setUnavailable] = useState(false);
  const refresh = useCallback(async()=>{
    try {
      const session = (await client.get<Session>('/auth/session')).data;
      setCsrfToken(session.csrfToken);setUser(session);setUnavailable(false);
    } catch(error) {
      setUser(null);setCsrfToken('');
      setUnavailable(!(error && typeof error==='object' && 'response' in error &&
        (error.response as {status?:number})?.status===401));
    } finally {setLoading(false);}
  },[]);
  useEffect(()=>{
    void refresh();
    const expired=()=>{setUser(null);setCsrfToken('');};
    const visible=()=>{if(document.visibilityState==='visible')void refresh();};
    window.addEventListener('auth-expired',expired);
    document.addEventListener('visibilitychange',visible);
    return()=>{window.removeEventListener('auth-expired',expired);document.removeEventListener('visibilitychange',visible);};
  },[refresh]);
  async function login(username:string,password:string) {
    const csrf=(await client.get<{token:string}>('/auth/csrf')).data;
    setCsrfToken(csrf.token);
    await client.post('/auth/login',new URLSearchParams({username,password}));
    const session=(await client.get<Session>('/auth/session')).data;
    setCsrfToken(session.csrfToken);setUser(session);setUnavailable(false);
  }
  async function logout() {
    await client.post('/auth/logout');setCsrfToken('');setUser(null);
  }
  if(loading)return <LoadingState/>;
  return <Context.Provider value={{user,login,logout}}>
    {unavailable&&<div className="alert alert-error" role="alert">Cannot verify your session. Check the backend and sign in again.</div>}
    {user?children:<LoginPage/>}
  </Context.Provider>;
}
function LoginPage() {
  const {login}=useAuth();
  const [username,setUsername]=useState('');
  const [password,setPassword]=useState('');
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState('');
  async function submit(event:FormEvent<HTMLFormElement>) {
    event.preventDefault();if(busy)return;setBusy(true);setError('');
    try{await login(username,password);setPassword('');}
    catch(error){
      const status=(error as {response?:{status:number}})?.response?.status;
      setError(status===401?'Invalid username or password.':'Sign in failed. Check the backend and try again.');
    }finally{setBusy(false);}
  }
  return <main style={{minHeight:'100vh',display:'grid',placeItems:'center',background:'var(--color-bg)',padding:24}}>
    <section className="card" style={{width:'100%',maxWidth:420}}>
      <div className="card-header"><div><h1 className="page-title">Barclays</h1>
        <p className="card-subtitle">Trade Confirmation &amp; Exception Management</p></div></div>
      <form className="card-body" onSubmit={event=>void submit(event)}>
        <h2 className="card-title mb-4">Sign in</h2>
        {error&&<div className="alert alert-error mb-4" role="alert">{error}</div>}
        <label className="form-label" htmlFor="username">Username</label>
        <input className="form-control mb-4" id="username" autoComplete="username" required value={username}
          disabled={busy} onChange={event=>setUsername(event.target.value)}/>
        <label className="form-label" htmlFor="password">Password</label>
        <input className="form-control mb-4" id="password" type="password" autoComplete="current-password" required
          value={password} disabled={busy} onChange={event=>setPassword(event.target.value)}/>
        <button className="btn btn-primary" type="submit" disabled={busy} style={{width:'100%'}}>{busy?'Signing in...':'Sign in'}</button>
      </form>
    </section>
  </main>;
}
