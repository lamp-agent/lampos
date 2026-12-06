import {
  Activity,
  Archive,
  ArrowRight,
  ArrowUp,
  Check,
  ChevronDown,
  Command,
  Copy,
  Cpu,
  FlaskConical,
  FolderKanban,
  Headphones,
  Image as ImageIcon,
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
  Plus,
  Power,
  Radio,
  Search,
  ShieldCheck,
  SlidersHorizontal,
  Sparkles,
  Square,
  Sun,
  Terminal,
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
};

export function Icon({ name, size = 17 }: { name: string; size?: number }) {
  const Glyph = icons[name] ?? Sparkles;
  return <Glyph aria-hidden={true} size={size} strokeWidth={1.75} />;
}

export function Brand() {
  return (
    <div className="brand">
      <span className="brand-symbol" aria-hidden="true">
        <svg viewBox="0 0 28 28" width="18" height="18" fill="none">
          <ellipse cx="14" cy="14" rx="11" ry="5" stroke="currentColor" strokeWidth="1.8" transform="rotate(-30 14 14)" opacity="0.92" />
          <ellipse cx="14" cy="14" rx="11" ry="5" stroke="currentColor" strokeWidth="1.8" transform="rotate(30 14 14)" opacity="0.72" />
          <circle cx="14" cy="14" r="3.6" fill="currentColor" />
        </svg>
      </span>
      <strong>LampOS</strong>
    </div>
  );
}

export function Orb({ small = false }: { small?: boolean }) {
  return (
    <div aria-hidden="true" className={"orb" + (small ? " small" : "")}>
      <span className="orb-aura" />
      <i />
      <i />
      <i />
      <b />
    </div>
  );
}
