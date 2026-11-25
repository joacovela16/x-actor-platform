import { useCallback, useEffect, useState } from 'react';
import App from './App';
import { api, ApiError, UNAUTHORIZED_EVENT } from './api/client';
import { Login } from './views/Login';

type State = { kind: 'checking' } | { kind: 'in'; user: string | null } | { kind: 'out' };

/** Muestra el ingreso cuando el servidor lo pide (al cargar, o cuando una llamada responde 401 porque la sesión venció). */
export function AuthGate() {
  const [state, setState] = useState<State>({ kind: 'checking' });

  useEffect(() => {
    api
      .me()
      .then((r) => setState({ kind: 'in', user: r.user }))
      // Un servidor sin login, o uno viejo sin /auth/me, deja entrar.
      .catch((e: unknown) => setState(e instanceof ApiError && e.status === 401 ? { kind: 'out' } : { kind: 'in', user: null }));
    const out = () => setState({ kind: 'out' });
    window.addEventListener(UNAUTHORIZED_EVENT, out);
    return () => window.removeEventListener(UNAUTHORIZED_EVENT, out);
  }, []);

  const logout = useCallback(() => {
    api.logout().finally(() => setState({ kind: 'out' }));
  }, []);

  if (state.kind === 'checking') return null;
  if (state.kind === 'out') return <Login onLogin={(user) => setState({ kind: 'in', user })} />;
  return <App user={state.user} onLogout={state.user ? logout : undefined} />;
}
