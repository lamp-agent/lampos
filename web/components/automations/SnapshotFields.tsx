import { useEffect, useState } from "react";
import { eligibleAccounts, emptySnapshot, prepAccounts, snapshots, type ConnectorCatalog, type Snapshot, type SnapshotKind } from "../../lib/connectorSnapshots";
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
  const writers = catalog && selected?.kind === "google_calendar_prep" ? prepAccounts(catalog, selected.connection_id) : [];
  const readValid = !selected || accounts.some(account => account.id === selected.connection_id);
  const writeValid = selected?.kind !== "google_calendar_prep" || writers.some(account => account.id === selected.prep_connection_id);
  return { accounts, writers, readValid, writeValid, valid: readValid && writeValid, failed, loading: enabled && !catalog && !failed, refresh };
}

export function SnapshotFields({ selected, state, allowPrep, paused, onChange }: {
  selected?: Snapshot;
  state: ReturnType<typeof useSnapshotAccounts>;
  allowPrep: boolean;
  paused: boolean;
  onChange: (next?: Snapshot) => void;
}) {
  const { accounts, writers, failed, readValid, writeValid, loading, refresh } = state;
  const prep = selected?.kind === "google_calendar_prep";
  const template = selected && Object.hasOwn(snapshots, selected.kind) ? snapshots[selected.kind] : undefined;
  return (
    <div role="group" aria-label="Read-only snapshot" className="pulse-form-wide pulse-snapshot" data-active={!!selected}>
      <label className="studio-field">
        <span><Icon name="shield" size={14} /> Read-only snapshot</span>
        <select disabled={paused} value={selected?.kind ?? ""} onChange={event => {
          const kind = event.target.value as SnapshotKind | "";
          onChange(kind ? emptySnapshot(kind) : undefined);
        }}>
          <option value="">Off</option>
          {selected && !template && <option value={selected.kind} disabled>Unsupported snapshot</option>}
          {Object.entries(snapshots).map(([kind, option]) =>
            (kind !== "google_calendar_prep" || allowPrep) && <option key={kind} value={kind}>{option.title}</option>)}
        </select>
      </label>
      {selected && template && <>
        <p>{template.detail}</p>
        <div className="pulse-snapshot-account">
          <label className="studio-field">
            <span>{prep ? "Watch · Read only" : "Google account"}</span>
            <select required disabled={loading || !accounts.length} value={readValid ? selected.connection_id : ""}
              onChange={event => onChange(prep ? { ...selected, connection_id: event.target.value, prep_connection_id: "" }
                : { kind: selected.kind, connection_id: event.target.value })}>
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
        {prep && <label className="studio-field">
          <span>Prepare · After approval</span>
          <select required disabled={loading || !readValid || !writers.length} value={writeValid ? selected.prep_connection_id : ""}
            onChange={event => onChange({ ...selected, prep_connection_id: event.target.value })}>
            <option value="" disabled>{loading ? "Checking accounts…" : "Choose a separate connection"}</option>
            {writers.map(account => (
              <option key={account.id} value={account.id}>{account.account_label || "Default"} · {account.id.slice(-8)}</option>
            ))}
          </select>
        </label>}
        {paused && <p role="status">Select your connections again and save to resume this schedule.</p>}
        {failed ? <p className="pulse-error" role="alert">Could not verify Google accounts. Refresh to try again.</p> :
          !loading && !readValid && selected.connection_id ? (
            <p className="pulse-error" role="alert">The saved account is unavailable. Choose a read-only account or turn this snapshot off.</p>
          ) : !loading && prep && !writeValid && selected.prep_connection_id ? (
            <p className="pulse-error" role="alert">The saved preparation connection is unavailable. Choose it again after reconnecting.</p>
          ) : !loading && prep && (!accounts.length || !writers.length) ? (
            <p role="status">Two Google connections are required. In Connections, add Calendar · Read only and Calendar · Preparation under different labels. Extra permissions are excluded.</p>
          ) : !loading && !accounts.length ? (
            <p role="status">No eligible Google accounts. In Connections, choose read-only permissions for this service. Accounts with additional permissions are excluded.</p>
          ) : null}
        {prep ? <small className="pulse-form-wide">Choose the same Google account twice. Only an approved proposal can add a block. Saving changes restarts the baseline.</small>
          : <small>Each run uses the selected account. The agent needs <code>{template.tool}</code> and the matching Google permission.</small>}
      </>}
    </div>
  );
}
