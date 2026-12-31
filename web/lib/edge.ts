export interface EdgeTarget {
  target_edge_device_id?: string;
  target_mount_id?: string;
}

export interface EdgeMount {
  mount_id: string;
  device_id: string;
  alias: string;
  root_path_display: string;
  exec_policy: string;
  capabilities?: { read: boolean; write?: boolean; exec?: boolean; preview_ports?: number[] };
  status: string;
  online: boolean;
}

export interface EdgeDevice {
  device_id: string;
  device_name: string;
  os_arch: string;
  status: string;
  online: boolean;
  last_seen_at?: string;
  mounts: EdgeMount[] | null;
}
