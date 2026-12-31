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

// The Agent detail response is scoped to the authenticated viewer. Keep only these
// five facts, never the prompt, remote tools or the complete policy.
interface CalendarAgentSnapshot {
  definition?: { agent_id?: string; latest_version?: number; status?: string };
  version?: {
    agent_id?: string;
    version?: number;
    tool_policy?: {
      always_loaded_tools?: string[] | null;
      allowed_tools?: string[] | null;
      connector_scopes?: { google?: string[] | null };
    };
  };
}

export function calendarAccess(agent: string, snapshot?: CalendarAgentSnapshot) {
  const definition = snapshot?.definition, version = snapshot?.version;
  const policy = version?.tool_policy;
  if (!agent || definition?.agent_id !== agent || definition.status !== "ACTIVE" ||
      version?.agent_id !== agent || version.version !== definition.latest_version ||
      !Number.isSafeInteger(version.version) || !version.version || version.version < 1 ||
      !policy || typeof policy !== "object") return;
  const validList = (list: unknown) => list === null || (Array.isArray(list) && list.every(item => typeof item === "string"));
  // A partial response cannot prove that a grant is missing. Both tool
  // lists are present (possibly null) on the full Agent detail response.
  if (!validList(policy.allowed_tools) || !validList(policy.always_loaded_tools)) return;
  const tools = [...(policy.allowed_tools ?? []), ...(policy.always_loaded_tools ?? [])];
  const scopes = policy.connector_scopes?.google;
  if (policy.connector_scopes != null &&
      (typeof policy.connector_scopes !== "object" || Array.isArray(policy.connector_scopes))) return;
  if (scopes !== undefined && !validList(scopes)) return;
  return {
    list: tools.includes("gcal_list_events"),
    create: tools.includes("gcal_create_event"),
    read: !!scopes?.includes(googleRead.calendar),
    owned: !!scopes?.includes(googleOwnedEvents),
    editable: !!scopes?.includes(googleEvents),
  };
}

export function missingCalendarAccess(access: ReturnType<typeof calendarAccess>, writer?: OAuthConnection) {
  if (!access) return [];
  const missing: string[] = [];
  if (!access.list) missing.push("gcal_list_events");
  if (!access.create) missing.push("gcal_create_event");
  if (!access.read) missing.push("calendar.readonly");
  if (writer?.scopes.includes(googleEvents)) {
    if (!access.editable) missing.push("calendar.events");
  } else if (!access.owned && (writer || !access.editable)) {
    missing.push("calendar.events.owned");
  }
  return missing;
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
