import { latestMajors } from '@/lib/plugins';
import { categoryClass } from '../lib/category';
import { useMemo, useState, type ReactNode } from 'react';
import type { CatalogEntry, FlowMode } from '../api/types';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Badge } from '@/components/ui/badge';

interface Props {
  catalog: CatalogEntry[];
  onAdd: (kind: string) => void;
  /** El modo del flujo: los nodos que no pueden ir en él se muestran apagados y no se añaden. */
  mode?: FlowMode;
}

/** Si un tipo de nodo puede ir en un flujo de ese modo, y si no, por qué. Un efímero admite streams que terminan (el body de la
 * petición, una lista); los que esperan o no terminan (cron, colas) son `durable`. */
export function fitsMode(c: CatalogEntry, mode: FlowMode): string | null {
  if (mode === 'ephemeral' && c.durability === 'durable') return 'espera o no termina: no va en un flujo con «HTTP in»';
  return null;
}

/** `Database/SQL` → `['Database', 'SQL']`; una categoría sin `/` no tiene subcategoría. */
export function splitCategory(category: string): [string, string | null] {
  const i = category.indexOf('/');
  if (i < 0) return [category.trim(), null];
  return [category.slice(0, i).trim(), category.slice(i + 1).trim() || null];
}

interface Group {
  name: string;
  /** Los nodos sin subcategoría. */
  items: CatalogEntry[];
  subs: [string, CatalogEntry[]][];
  count: number;
}

/** Los grupos abiertos: por defecto todos están colapsados. */
const STORAGE_KEY = 'flow.palette.expanded';

function loadExpanded(): Set<string> {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    return new Set(raw ? (JSON.parse(raw) as string[]) : []);
  } catch {
    return new Set();
  }
}

function saveExpanded(s: Set<string>) {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify([...s]));
  } catch {
    /* sin almacenamiento: se olvida al recargar */
  }
}

/** Paleta de nodos en dos niveles, categoría y subcategoría (`Database/SQL`), cada uno colapsable; empiezan colapsados. Se arrastra al lienzo, o se
 * añade con el botón (útil en pantallas táctiles). Mientras se busca, todo se muestra abierto. */
export function Palette({ catalog, onAdd, mode = 'durable' }: Props) {
  const [q, setQ] = useState('');
  const [expanded, setExpanded] = useState<Set<string>>(loadExpanded);
  const needle = q.trim().toLowerCase();

  const groups = useMemo(() => {
    const map = new Map<string, { items: CatalogEntry[]; subs: Map<string, CatalogEntry[]> }>();
    for (const c of latestMajors(catalog)) {
      if (needle && !`${c.label} ${c.kind} ${c.category} ${c.description ?? ''}`.toLowerCase().includes(needle)) continue;
      const [main, sub] = splitCategory(c.category);
      const g = map.get(main) ?? { items: [] as CatalogEntry[], subs: new Map<string, CatalogEntry[]>() };
      if (sub) g.subs.set(sub, [...(g.subs.get(sub) ?? []), c]);
      else g.items.push(c);
      map.set(main, g);
    }
    return [...map.entries()]
      .map(([name, g]): Group => {
        const subs = [...g.subs.entries()].sort(([a], [b]) => a.localeCompare(b));
        return { name, items: g.items, subs, count: g.items.length + subs.reduce((n, [, xs]) => n + xs.length, 0) };
      })
      .sort((a, b) => a.name.localeCompare(b.name));
  }, [catalog, needle]);

  const isOpen = (key: string) => !!needle || expanded.has(key);
  const toggle = (key: string) =>
    setExpanded((prev) => {
      const next = new Set(prev);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      saveExpanded(next);
      return next;
    });
  const allKeys = groups.flatMap((g) => [g.name, ...g.subs.map(([s]) => `${g.name}/${s}`)]);
  const allCollapsed = groups.every((g) => !expanded.has(g.name));
  const setAll = (close: boolean) => {
    const next = close ? new Set<string>() : new Set([...expanded, ...allKeys]);
    saveExpanded(next);
    setExpanded(next);
  };

  const item = (c: CatalogEntry) => {
    const misfit = fitsMode(c, mode);
    return (
      <div
        key={c.kind}
        className={`palette-item ${categoryClass(c.kind)} ${misfit ? 'opacity-45' : ''}`}
        title={misfit ? `${c.label}: ${misfit}` : c.description || undefined}
        draggable={!misfit}
        onDragStart={(e) => {
          e.dataTransfer.setData('application/x-flow-kind', c.kind);
          e.dataTransfer.effectAllowed = 'copy';
        }}
      >
        <div>
          <div className="palette-label">
            {c.label}
            {c.role && c.role !== 'node' && <Badge variant="secondary" className="h-4 px-1.5 text-[10px]">{c.role === 'source' ? 'fuente' : c.role === 'sink' ? 'sumidero' : 'operador'}</Badge>}
            {c.durability === 'durable' && <Badge variant="outline" className="h-4 px-1.5 text-[10px]" title="Espera o no termina: solo en flujos durables">durable</Badge>}
            {c.durability === 'ephemeral' && <Badge variant="outline" className="h-4 px-1.5 text-[10px]" title="Vive con la petición: vuelve efímero el flujo">efímero</Badge>}
          </div>
          <div className="text-xs text-base-content/60 font-mono">{c.kind}</div>
        </div>
        <Button variant="ghost" size="xs" type="button" onClick={() => onAdd(c.kind)} aria-label={`Añadir ${c.label}`} disabled={!!misfit}>
          Añadir
        </Button>
      </div>
    );
  };

  const header = (key: string, label: string, count: number, level: 1 | 2): ReactNode => {
    const open = isOpen(key);
    return (
      <button
        type="button"
        className={`palette-toggle ${level === 1 ? 'palette-toggle-main' : 'palette-toggle-sub'}`}
        aria-expanded={open}
        onClick={() => toggle(key)}
        disabled={!!needle}
      >
        <span className={`palette-caret ${open ? 'open' : ''}`} aria-hidden>
          ▸
        </span>
        <span className="flex-1 truncate text-left">{label}</span>
        <span className="text-[10px] text-base-content/50">{count}</span>
      </button>
    );
  };

  return (
    <div className="palette">
      {/* La búsqueda queda fija arriba al desplazar la lista (el panel tiene 8px de padding: se compensa para cubrirlo). */}
      <div className="sticky -top-2 z-10 -mx-2 flex gap-1 border-b bg-base-100 px-2 py-2">
        <Input placeholder="Buscar nodo…" value={q} onChange={(e) => setQ(e.target.value)} aria-label="Buscar nodo" />
        <Button variant="ghost" size="xs" type="button" className="shrink-0 self-center" onClick={() => setAll(!allCollapsed)} disabled={!!needle} title={allCollapsed ? 'Expandir todo' : 'Colapsar todo'}>
          {allCollapsed ? '⊞' : '⊟'}
        </Button>
      </div>
      {groups.length === 0 && <p className="text-xs text-base-content/60">Ningún nodo coincide.</p>}
      {groups.map((g) => (
        <section className="palette-group" key={g.name}>
          {header(g.name, g.name, g.count, 1)}
          {isOpen(g.name) && (
            <div className="palette-body">
              {g.items.map(item)}
              {g.subs.map(([sub, items]) => {
                const key = `${g.name}/${sub}`;
                return (
                  <div className="palette-sub" key={key}>
                    {header(key, sub, items.length, 2)}
                    {isOpen(key) && <div className="palette-body">{items.map(item)}</div>}
                  </div>
                );
              })}
            </div>
          )}
        </section>
      ))}
    </div>
  );
}
