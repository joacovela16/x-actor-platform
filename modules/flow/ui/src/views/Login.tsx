import { useState } from 'react';
import { LogInIcon } from 'lucide-react';
import { api, errorMessage } from '../api/client';
import { Alert } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';

/** El ingreso: usuario y contraseña de los que el servidor conoce (`FLOW_USERS`). */
export function Login({ onLogin }: { onLogin: (user: string) => void }) {
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      const r = await api.login(username.trim(), password);
      onLogin(r.user);
    } catch (err) {
      setError(errorMessage(err));
      setPassword('');
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="flex min-h-dvh items-center justify-center bg-base-200 px-4 py-10">
      <form onSubmit={submit} className="w-full max-w-sm rounded-box border border-base-300 bg-base-100 p-6 shadow-sm">
        <h1 className="mb-1 text-xl font-semibold">Flow</h1>
        <p className="mb-5 text-sm text-base-content/60">Ingresá con tu usuario.</p>
        <label className="mb-3 block">
          <span className="mb-1 block text-sm font-medium">Usuario</span>
          <Input autoFocus autoComplete="username" autoCapitalize="none" value={username} onChange={(e) => setUsername(e.target.value)} className="w-full" required />
        </label>
        <label className="mb-4 block">
          <span className="mb-1 block text-sm font-medium">Contraseña</span>
          <Input type="password" autoComplete="current-password" value={password} onChange={(e) => setPassword(e.target.value)} className="w-full" required />
        </label>
        {error && (
          <Alert variant="error" className="mb-4">
            {error}
          </Alert>
        )}
        <Button type="submit" className="w-full" disabled={busy || !username || !password}>
          <LogInIcon />
          {busy ? 'Ingresando…' : 'Ingresar'}
        </Button>
      </form>
    </div>
  );
}
