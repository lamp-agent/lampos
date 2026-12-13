// Keep these grants aligned with api/pulse.Snapshot.RequiredScope. The
// runtime rechecks the connection and the agent policy on every firing.
export const googleRead = {
  events: "https://www.googleapis.com/auth/calendar.events.readonly",
  calendar: "https://www.googleapis.com/auth/calendar.readonly",
  mail: "https://www.googleapis.com/auth/gmail.readonly",
};

export interface OAuthConnection {
  id: string;
  provider: string;
  account_label: string;
  scopes: string[];
  status: string;
}

export interface ConnectorCatalog {
  connections: OAuthConnection[];
  configured_providers: string[];
}

export const snapshots = {
  google_calendar_next_24h: {
    title: "Calendar · Next 24 hours",
    detail: "Up to 10 events from your primary calendar, with shortened titles and start and end times.",
    tool: "gcal_list_events",
    grants: [googleRead.events, googleRead.calendar],
  },
  gmail_unread_counts: {
    title: "Gmail · Unread counts",
    detail: "Unread message and thread counts in your inbox. No subjects or message bodies.",
    tool: "gmail_list_messages",
    grants: [googleRead.mail],
  },
};

export type SnapshotKind = keyof typeof snapshots;
export type Snapshot = { kind: SnapshotKind; connection_id: string };

const permitted = new Set(Object.values(googleRead));

export function eligibleAccounts(catalog: ConnectorCatalog, kind: SnapshotKind) {
  if (!catalog.configured_providers.includes("google") || !Object.hasOwn(snapshots, kind)) return [];
  return catalog.connections.filter(account =>
    account.provider === "google" && account.status === "ACTIVE" && account.id &&
    Array.isArray(account.scopes) && account.scopes.every(scope => permitted.has(scope)) &&
    snapshots[kind].grants.some(scope => account.scopes.includes(scope))
  );
}
