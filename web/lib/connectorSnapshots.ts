// Keep these grants aligned with api/pulse.Snapshot.RequiredScope. The
// runtime rechecks the connection and the agent policy on every firing.
export const googleRead = {
  events: "https://www.googleapis.com/auth/calendar.events.readonly",
  calendar: "https://www.googleapis.com/auth/calendar.readonly",
  mail: "https://www.googleapis.com/auth/gmail.readonly",
};

// pulse.CalendarWriteScope accepts exactly one of these beside calendar.readonly.
export const googleOwnedEvents = "https://www.googleapis.com/auth/calendar.events.owned";
export const googleEvents = "https://www.googleapis.com/auth/calendar.events";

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
  google_calendar_prep: {
    title: "Calendar · Meeting changes",
    detail: "The first scan records the next 24 hours. When a meeting moves by 15 minutes or more, review a private 15-minute block in your Pulse inbox.",
    tool: "gcal_list_events",
    grants: [googleRead.calendar],
  },
};

export type SnapshotKind = keyof typeof snapshots;
export type Snapshot =
  | { kind: Exclude<SnapshotKind, "google_calendar_prep">; connection_id: string }
  | { kind: "google_calendar_prep"; connection_id: string; prep_connection_id: string };

export function emptySnapshot(kind: SnapshotKind): Snapshot {
  return kind === "google_calendar_prep" ? { kind, connection_id: "", prep_connection_id: "" }
    : { kind, connection_id: "" };
}

const permitted = new Set(Object.values(googleRead));
const connectionID = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

function activeGoogle(catalog: ConnectorCatalog) {
  if (!catalog.configured_providers.includes("google")) return [];
  return catalog.connections.filter(account => account.provider === "google" && account.status === "ACTIVE" &&
    typeof account.id === "string" && account.id && Array.isArray(account.scopes));
}

export function eligibleAccounts(catalog: ConnectorCatalog, kind: SnapshotKind) {
  if (!Object.hasOwn(snapshots, kind)) return [];
  return activeGoogle(catalog).filter(account =>
    (kind !== "google_calendar_prep" || (connectionID.test(account.id) && account.scopes.length === 1)) &&
    account.scopes.every(scope => permitted.has(scope)) &&
    snapshots[kind].grants.some(scope => account.scopes.includes(scope))
  );
}

export function prepAccounts(catalog: ConnectorCatalog, readID: string) {
  return activeGoogle(catalog).filter(({ id, scopes }) =>
    connectionID.test(id) && id.toLowerCase() !== readID.toLowerCase() &&
    scopes.length === 2 && scopes.includes(googleRead.calendar) &&
    (scopes.includes(googleOwnedEvents) || scopes.includes(googleEvents))
  );
}
