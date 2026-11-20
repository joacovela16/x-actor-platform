import { useEffect, useState } from 'react';
import { api } from '../api/client';
import type { FlowDef } from '../api/types';
import { renderType } from '../graph/graph';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Badge } from '@/components/ui/badge';
import { FormField } from '@/components/ui/form-field';

interface Props {
  /** `inputs`: lo que la instancia llamada guarda en su journal. `transient`: lo que recibe solo en memoria. */
  which?: 'inputs' | 'transient';
  flowId: string | undefined;
  value: Record<string, string>;
  onChange: (v: Record<string, string>) => void;
  paths: string[];
}

/**
 * Entradas de un `core.subflow`: para cada input del flujo llamado, la ruta del estado del llamador que lo rellena.
 * Lee el flujo llamado con GET /api/flows/{id} para conocer sus inputs.
 */
export function SubflowInputs({ which = 'inputs', flowId, value, onChange, paths }: Props) {
  const [called, setCalled] = useState<FlowDef | null>(null);
  const [error, setError] = useState<string | null>(null);

  // Lo anterior se queda en pantalla mientras se escribe el id; se busca cuando se deja de teclear un momento, así el panel no
  // alterna entre «Cargando…» y el resultado en cada tecla.
  useEffect(() => {
    if (!flowId) {
      setCalled(null);
      setError(null);
      return;
    }
    let alive = true;
    const t = setTimeout(() => {
      api
        .getFlow(flowId)
        .then((f) => {
          if (!alive) return;
          setCalled(f);
          setError(null);
        })
        .catch(() => {
          if (!alive) return;
          setCalled(null);
          setError(`No se encuentra el flujo '${flowId}'.`);
        });
    }, 300);
    return () => {
      alive = false;
      clearTimeout(t);
    };
  }, [flowId]);

  if (!flowId) return <p className="text-xs text-base-content/60">Elige primero el flujo a ejecutar.</p>;
  if (error) return <p className="my-0.5 text-xs text-error">{error}</p>;
  if (!called) return <p className="text-xs text-base-content/60">Cargando entradas de '{flowId}'…</p>;

  const decls = which === 'transient' ? called.transient ?? [] : called.inputs;
  const declared = new Set(decls.map((d) => d.name));
  const extra = Object.keys(value).filter((k) => !declared.has(k));
  const set = (name: string, path: string) => {
    const next = { ...value };
    if (path.trim() === '') delete next[name];
    else next[name] = path;
    onChange(next);
  };

  return (
    <div className="subflow-inputs">
      {which === 'inputs' && decls.length > 0 && (
        <p className="text-xs text-base-content/60">Cruzan la frontera y <strong>se guardan</strong> en el journal y la auditoría del flujo llamado.</p>
      )}
      {which === 'transient' && decls.length > 0 && (
        <p className="text-xs text-base-content/60">Cruzan la frontera <strong>solo en memoria</strong>: el flujo llamado los ve en transient.*, nunca se guardan.</p>
      )}
      {decls.length === 0 && (
        <p className="text-xs text-base-content/60">{which === 'transient' ? 'El flujo llamado no declara valores en memoria.' : 'El flujo llamado no tiene entradas.'}</p>
      )}
      {decls.map((d) => (
        <FormField
          key={d.name}
          label={<>
            {d.name} <span>({renderType(d.type)})</span>
            {value[d.name] === undefined && <Badge variant={which === 'transient' ? 'outline' : 'warning'}>sin rellenar</Badge>}
            {which === 'transient' && <Badge variant="secondary">en memoria</Badge>}
          </>}
        >
          <Input
            className="font-mono"
            list={which === 'transient' ? 'state-paths-transient' : 'state-paths'}
            value={value[d.name] ?? ''}
            placeholder="ruta en el estado del llamador"
            onChange={(e) => set(d.name, e.target.value)}
          />
        </FormField>
      ))}
      {extra.map((k) => (
        <div className="my-0.5 text-xs text-error flex flex-wrap items-center justify-between gap-2" key={k}>
          <span>'{k}' no existe en el flujo llamado</span>
          <Button variant="ghost" className="text-error hover:text-error" type="button" onClick={() => set(k, '')}>quitar</Button>
        </div>
      ))}
      <datalist id={which === 'transient' ? 'state-paths-transient' : 'state-paths'}>
        {paths.map((p) => <option key={p} value={p} />)}
      </datalist>
    </div>
  );
}
