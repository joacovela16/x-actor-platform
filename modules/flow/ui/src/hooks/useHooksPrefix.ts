import { useEffect, useState } from 'react';
import { api } from '../api/client';

const DEFAULT = 'hooks';
let cached: Promise<string> | null = null;

/** El prefijo bajo el que el servidor sirve los triggers HTTP (`hooks` salvo que se configure otro). Se pide una vez. */
export function useHooksPrefix(): string {
  const [prefix, setPrefix] = useState(DEFAULT);
  useEffect(() => {
    cached ??= api.server().then((s) => s.hooksPrefix || DEFAULT).catch(() => {
      cached = null;
      return DEFAULT;
    });
    let alive = true;
    void cached.then((p) => alive && setPrefix(p));
    return () => {
      alive = false;
    };
  }, []);
  return prefix;
}
