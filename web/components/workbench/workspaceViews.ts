export const workspaceViews = [
  { id: "memory", label: "Memory Studio", icon: "brain", hint: "Edit your profile and explore what your agents remember" },
  { id: "connections", label: "Connections", title: "Connections Hub", icon: "plug", hint: "Manage connected apps, messaging channels, and plugins" },
  { id: "automations", label: "Automations", title: "Automations & Pulse", icon: "clock", hint: "Schedule work and respond to incoming events" },
  { id: "settings", label: "Settings", icon: "settings", hint: "Manage your workspace, appearance, team, and devices" },
] as const;

export type WorkspaceView = (typeof workspaceViews)[number]["id"];
