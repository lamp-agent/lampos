import { useEffect, useState } from "react";
import { eligibleAccounts, snapshots, type ConnectorCatalog, type Snapshot, type SnapshotKind } from "../../lib/connectorSnapshots";
import { api } from "../../lib/gateway";
import { Icon } from "../workbench/Symbol";

export function useSnapshotAccounts(selected?: Snapshot) {
  const [catalog, setCatalog] = useState<ConnectorCatalog>();
  const [failed, setFailed] = useState(false);
  const [revision, setRevision] = useState(0);
  const enabled = !!selected;

  useEffect(() => {
    if (!enabled) {
      setCatalog(undefined);
      setFailed(false);
      return;
    }
    const controller = new AbortController();
    api<ConnectorCatalog>("/connectors", { signal: controller.signal, cache: "no-store" }).then(result => {
      if (!controller.signal.aborted) setCatalog(result);
    }).catch(() => {
      if (!controller.signal.aborted) setFailed(true);
    });
    return () => controller.abort();
  }, [enabled, revision]);

  function refresh() {
    setCatalog(undefined);
    setFailed(false);
    setRevision(value => value + 1);
  }

  const accounts = catalog && selected ? eligibleAccounts(catalog, selected.kind) : [];
  const valid = !selected || accounts.some(account => account.id === selected.connection_id);
  return { accounts, valid, failed, loading: enabled && !catalog && !failed, refresh };
}

export function SnapshotFields({ selected, state, onChange }: {
  selected?: Snapshot;
  state: ReturnType<typeof useSnapshotAccounts>;
  onChange: (next?: Snapshot) => void;
}) {
  const { accounts, failed, valid, loading, refresh } = state;
  const template = selected && Object.hasOwn(snapshots, selected.kind) ? snapshots[selected.kind] : undefined;
  return (
    <div role="group" aria-label="Read-only snapshot" className="pulse-form-wide pulse-snapshot" data-active={!!selected}>
      <label className="studio-field">
        <span><Icon name="shield" size={14} /> Read-only snapshot</span>
        <select value={selected?.kind ?? ""} onChange={event => {
          const kind = event.target.value as SnapshotKind | "";
          onChange(kind ? { kind, connection_id: "" } : undefined);
        }}>
          <option value="">Off</option>
          {selected && !template && <option value={selected.kind} disabled>Unsupported snapshot</option>}
          {Object.entries(snapshots).map(([kind, option]) => <option key={kind} value={kind}>{option.title}</option>)}
        </select>
      </label>
      {selected && template && <>
        <p>{template.detail}</p>
        <div className="pulse-snapshot-account">
          <label className="studio-field">
            <span>Google account</span>
            <select required disabled={loading || !accounts.length} value={valid ? selected.connection_id : ""}
              onChange={event => onChange({ kind: selected.kind, connection_id: event.target.value })}>
              <option value="" disabled>{loading ? "Checking accounts…" : "Choose a read-only account"}</option>
              {accounts.map(account => (
                <option key={account.id} value={account.id}>{account.account_label || "Default"} · {account.id.slice(-8)}</option>
              ))}
            </select>
          </label>
          <button type="button" className="studio-button" aria-label="Refresh Google accounts" disabled={loading} onClick={refresh}>
            <Icon name="refresh" size={16} />
          </button>
        </div>
        {failed ? <p className="pulse-error" role="alert">Could not verify Google accounts. Refresh to try again.</p> :
          !loading && !valid && selected.connection_id ? (
            <p className="pulse-error" role="alert">The saved account is unavailable. Choose a read-only account or turn this snapshot off.</p>
          ) : !loading && !accounts.length ? (
            <p role="status">No eligible Google accounts. In Connections, choose read-only permissions for this service. Accounts with additional permissions are excluded.</p>
          ) : null}
        <small>Each run uses the selected account. The agent needs <code>{template.tool}</code> and the matching Google permission.</small>
      </>}
    </div>
  );
}
