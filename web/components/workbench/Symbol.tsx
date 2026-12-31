import {
  Activity,
  Archive,
  ArrowRight,
  ArrowUp,
  Brain,
  Check,
  ChevronDown,
  Clock,
  Command,
  Copy,
  Cpu,
  Database,
  Download,
  FlaskConical,
  FolderKanban,
  GitBranch,
  Headphones,
  Image as ImageIcon,
  Inbox,
  KeyRound,
  Laptop,
  Layers,
  LogOut,
  Maximize2,
  Mic,
  MicOff,
  Minimize2,
  Monitor,
  Moon,
  PanelLeft,
  Phone,
  PhoneOff,
  Plug,
  Plus,
  Power,
  Radio,
  RefreshCw,
  Search,
  Settings,
  ShieldCheck,
  SlidersHorizontal,
  Sparkles,
  Square,
  Sun,
  Terminal,
  Trash2,
  Upload,
  Users,
  Video,
  Volume2,
  X,
} from "lucide-react";
import type { ComponentType } from "react";

type LucideProps = { size?: number; strokeWidth?: number; "aria-hidden"?: boolean };

const icons: Record<string, ComponentType<LucideProps>> = {
  phone: Phone,
  hangup: PhoneOff,
  mic: Mic,
  "mic-off": MicOff,
  chevron: ChevronDown,
  dot: Sparkles,
  panes: PanelLeft,
  stack: Layers,
  plus: Plus,
  close: X,
  send: ArrowUp,
  image: ImageIcon,
  video: Video,
  desktop: Monitor,
  devices: Laptop,
  exit: LogOut,
  power: Power,
  wave: Activity,
  arrow: ArrowRight,
  folder: FolderKanban,
  inbox: Inbox,
  archive: Archive,
  stop: Square,
  terminal: Terminal,
  sun: Sun,
  moon: Moon,
  sparkles: Sparkles,
  search: Search,
  command: Command,
  shield: ShieldCheck,
  cpu: Cpu,
  copy: Copy,
  check: Check,
  radio: Radio,
  maximize: Maximize2,
  minimize: Minimize2,
  flask: FlaskConical,
  sliders: SlidersHorizontal,
  headphones: Headphones,
  volume: Volume2,
  brain: Brain,
  database: Database,
  plug: Plug,
  clock: Clock,
  settings: Settings,
  upload: Upload,
  download: Download,
  trash: Trash2,
  refresh: RefreshCw,
  users: Users,
  key: KeyRound,
  "git-branch": GitBranch,
};

export function Icon({ name, size = 17 }: { name: string; size?: number }) {
  const Glyph = icons[name] ?? Sparkles;
  return <Glyph aria-hidden={true} size={size} strokeWidth={1.75} />;
}

export function Brand() {
  return (
    <div className="brand">
      <span className="brand-symbol" aria-hidden="true">
        <svg viewBox="0 0 32 32" width="32" height="32" fill="none" stroke="currentColor" strokeWidth="2.3">
          {[0, 60, 120].map((angle) => (
            <ellipse key={angle} cx="16" cy="16" rx="14" ry="7.6" transform={`rotate(${angle} 16 16)`} />
          ))}
        </svg>
      </span>
      <strong>LampOS</strong>
    </div>
  );
}
