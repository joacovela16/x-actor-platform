import type { FlowDef, FlowMode, OutputDecl } from '../api/types';
import { SearchSelect } from '@/components/ui/search-select';
import { OutputsEditor } from './OutputsEditor';
import { FormField } from '@/components/ui/form-field';
import { Input } from '@/components/ui/input';

interface Props {
  flow: FlowDef;
  paths: string[];
  onChange: (patch: Partial<FlowDef>) => void;
}

/** Propiedades del flujo: nombre, modo, inputs, valores en memoria (transient) y outputs (con target en el estado propio del flujo). */
export function FlowSettings({ flow, paths, onChange }: Props) {
  const mode: FlowMode = flow.mode ?? 'durable';
  return (
    <div className="props">
      <h2>Flujo</h2>
      <p className="text-xs text-base-content/60 font-mono">{flow.id} · revisión {flow.revision}</p>
      <FormField label="Nombre">
        <Input  value={flow.name} onChange={(e) => onChange({ name: e.target.value })} />
      </FormField>
      <FormField label="Modo">
        <SearchSelect<FlowMode>
          aria-label="Modo"
          value={mode}
          onChange={(m) => onChange({ mode: m === 'durable' ? undefined : m, ...(m === 'ephemeral' ? { transient: undefined } : {}) })}
          options={[
            { value: 'durable', label: 'durable: instancia en el journal, auditada, puede esperar' },
            { value: 'ephemeral', label: 'efímero: en memoria mientras se atiende una petición' },
          ]}
        />
        <span className="text-xs text-base-content/60">
          {mode === 'ephemeral'
            ? 'La puerta de entrada: empieza en nodos «HTTP in», arma un estado que se descarta al responder (usuario, token, permisos…) y llama a flujos durables con «Run flow». No deja instancia ni auditoría; sirve sus rutas solo si está habilitado.'
            : 'Cada ejecución es una instancia que sobrevive a reinicios y queda auditada.'}
        </span>
      </FormField>

      <section>
        <h3>Entradas</h3>
        <p className="text-xs text-base-content/60">Valores que el estado tiene al empezar. Un trigger o el flujo llamador los rellena.</p>
        <OutputsEditor
          decls={flow.inputs}
          onChange={(inputs: OutputDecl[]) => onChange({ inputs })}
          nameLabel="nombre de la entrada"
          paths={paths}
          emptyText="Sin entradas."
        />
      </section>

      {mode === 'durable' && (
        <section>
          <h3>En memoria (transient)</h3>
          <p className="text-xs text-base-content/60">
            Valores que quien llama pasa solo en memoria, por ejemplo un token: los nodos los ven en <code>transient.nombre</code>, pero
            nunca llegan al journal ni a la auditoría. Tras un reinicio no están: lo necesario para seguir va en Entradas.
          </p>
          <OutputsEditor
            decls={flow.transient ?? []}
            onChange={(transient: OutputDecl[]) => onChange({ transient: transient.length ? transient : undefined })}
            nameLabel="nombre del valor"
            paths={paths}
            emptyText="Sin valores en memoria."
          />
        </section>
      )}

      <section>
        <h3>Salidas</h3>
        <p className="text-xs text-base-content/60">Valores del estado que este flujo expone a quien lo llama. El target es su ruta en el estado propio.</p>
        <OutputsEditor
          decls={flow.outputs}
          onChange={(outputs: OutputDecl[]) => onChange({ outputs })}
          nameLabel="nombre de la salida"
          paths={paths}
          emptyText="Sin salidas."
        />
      </section>
    </div>
  );
}
