import type { RunDetail, RunState, RunSummary, SystemMetricSnapshot } from '@/api/types';

export interface StepProgressInfo {
  pct: number;
  passed: number;
  total: number;
}

export type BadgeVariant =
  | 'default'
  | 'secondary'
  | 'outline'
  | 'success'
  | 'warning'
  | 'destructive'
  | 'info';

export interface ParsedRunState {
  label: string;
  detail: string;
  variant: BadgeVariant;
  isFailed: boolean;
  isActive: boolean;
}

export type HealthTone = 'healthy' | 'degraded' | 'error';

export interface MetricsChartPoint {
  time: string;
  timestamp: number;
  cpuPct: number;
  memoryMb: number;
  netRxKbps: number;
  netTxKbps: number;
  tasksCreated: number;
  tasksCompleted: number;
}

export function formatDurationMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || Number.isNaN(Number(ms))) {
    return '—';
  }
  const n = Number(ms);
  if (n < 1000) return `${Math.round(n)} ms`;
  if (n < 60_000) return `${(n / 1000).toFixed(2)} s`;
  const mins = Math.floor(n / 60_000);
  const secs = ((n % 60_000) / 1000).toFixed(1);
  return `${mins}m ${secs}s`;
}

export function formatUptime(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || Number.isNaN(Number(seconds))) {
    return '0s';
  }
  const total = Math.max(0, Math.floor(seconds));
  const days = Math.floor(total / 86_400);
  const hours = Math.floor((total % 86_400) / 3600);
  const mins = Math.floor((total % 3600) / 60);
  const secs = total % 60;

  if (days > 0) return `${days}d ${hours}h ${mins}m`;
  if (hours > 0) return `${hours}h ${mins}m ${secs}s`;
  if (mins > 0) return `${mins}m ${secs}s`;
  return `${secs}s`;
}

export function formatBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined || Number.isNaN(Number(bytes))) {
    return '—';
  }
  const b = Number(bytes);
  if (b < 1024) return `${b} B`;
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
  if (b < 1024 * 1024 * 1024) return `${(b / (1024 * 1024)).toFixed(2)} MB`;
  return `${(b / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

export function formatJsonOrText(val: unknown): string {
  if (val === null || val === undefined) return '';
  if (typeof val === 'string') return val;
  return JSON.stringify(val, null, 2);
}

export function formatTimestamp(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString();
}

export function formatRelativeTime(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '—';
  const diffSec = Math.max(0, Math.floor((Date.now() - d.getTime()) / 1000));
  if (diffSec < 45) return 'Just now';
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m ago`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 24) return `${diffHr}h ago`;
  const diffDay = Math.floor(diffHr / 24);
  if (diffDay < 7) return `${diffDay}d ago`;
  return d.toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
}

export function parseRunState(state: RunState | string | null | undefined): ParsedRunState {
  if (state === 'Completed') {
    return {
      label: 'Completed',
      detail: 'Success',
      variant: 'success',
      isFailed: false,
      isActive: false,
    };
  }
  if (typeof state === 'object' && state !== null && 'Failed' in state) {
    return {
      label: 'Failed',
      detail: `Failed: ${state.Failed}`,
      variant: 'destructive',
      isFailed: true,
      isActive: false,
    };
  }
  if (state === 'Cancelled') {
    return {
      label: 'Cancelled',
      detail: 'Cancelled',
      variant: 'warning',
      isFailed: false,
      isActive: false,
    };
  }
  if (state === 'Queued') {
    return {
      label: 'Queued',
      detail: 'Queued (waiting for capacity)',
      variant: 'info',
      isFailed: false,
      isActive: true,
    };
  }
  const raw = typeof state === 'string' ? state : JSON.stringify(state);
  const isActive =
    raw === 'Submitted' ||
    raw === 'Compiling' ||
    raw === 'Pending' ||
    raw === 'Queued' ||
    raw === 'Running';
  return {
    label: raw,
    detail: raw,
    variant: 'info',
    isFailed: false,
    isActive,
  };
}

export function classifyHealthStatus(status: string): HealthTone {
  if (
    status === 'Green' ||
    status === 'Active' ||
    status === 'Healthy' ||
    status.startsWith('Green')
  ) {
    return 'healthy';
  }
  if (
    status.startsWith('Offline') ||
    status.startsWith('Degraded') ||
    status.startsWith('Disabled')
  ) {
    return 'degraded';
  }
  return 'error';
}

export function healthToneToBadgeVariant(tone: HealthTone): BadgeVariant {
  if (tone === 'healthy') return 'success';
  if (tone === 'degraded') return 'warning';
  return 'destructive';
}

export function vuStateToBadgeVariant(
  vuState: string | null | undefined,
  fallbackVariant: BadgeVariant,
): BadgeVariant {
  if (!vuState) return fallbackVariant;
  if (vuState === 'Completed') return 'success';
  if (vuState === 'Failed' || vuState === 'TimedOut') return 'destructive';
  if (vuState === 'Cancelled') return 'warning';
  return 'info';
}

export function extractBaseNamespace(namespace: string | null | undefined): string {
  if (!namespace) return 'unknown';
  const parts = namespace.split('/');
  return parts.length > 1 ? parts.slice(0, -1).join('/') : namespace;
}

export function computeMetricsChartSeries(
  history: SystemMetricSnapshot[],
): MetricsChartPoint[] {
  return history.map((point, idx) => {
    let netRxKbps = 0;
    let netTxKbps = 0;
    if (idx > 0) {
      const prev = history[idx - 1];
      const dt = point.timestamp - prev.timestamp;
      if (dt > 0) {
        netRxKbps = Math.max(0, (point.network_rx - prev.network_rx) / 1024 / dt);
        netTxKbps = Math.max(0, (point.network_tx - prev.network_tx) / 1024 / dt);
      }
    }
    return {
      time: new Date(point.timestamp * 1000).toLocaleTimeString([], {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
      }),
      timestamp: point.timestamp,
      cpuPct: Number(point.cpu_usage.toFixed(1)),
      memoryMb: Number((point.memory_used / 1024 / 1024).toFixed(1)),
      netRxKbps: Number(netRxKbps.toFixed(2)),
      netTxKbps: Number(netTxKbps.toFixed(2)),
      tasksCreated: point.tasks_created,
      tasksCompleted: point.tasks_completed,
    };
  });
}

export function computeStepSuccessPct(
  run: RunDetail,
  summary?: RunSummary | null,
): StepProgressInfo | null {
  if (summary && summary.total_steps > 0) {
    return {
      passed: summary.passed_steps,
      total: summary.total_steps,
      pct: Math.round((summary.passed_steps / summary.total_steps) * 100),
    };
  }
  if (run.vu_stats && run.vu_stats.length > 0) {
    let passed = 0;
    let failed = 0;
    for (const vu of run.vu_stats) {
      passed += vu.steps_passed || 0;
      failed += vu.steps_failed || 0;
    }
    const total = passed + failed;
    if (total > 0) {
      return {
        passed,
        total,
        pct: Math.round((passed / total) * 100),
      };
    }
    return { passed: 0, total: 0, pct: 0 };
  }
  return null;
}

export function buildFailedGradientStyle(pct: number): string {
  const clamped = Math.max(0, Math.min(100, Math.round(pct)));
  if (clamped <= 0) {
    return 'linear-gradient(90deg, rgba(244, 63, 94, 0.12) 0%, rgba(244, 63, 94, 0.12) 100%)';
  }
  if (clamped >= 100) {
    return 'linear-gradient(90deg, rgba(16, 185, 129, 0.34) 0%, rgba(16, 185, 129, 0.28) 78%, rgba(244, 63, 94, 0.38) 100%)';
  }
  const greenStop = Math.max(0, clamped - 6);
  const redStop = Math.min(100, clamped + 6);
  return `linear-gradient(90deg, rgba(16, 185, 129, 0.34) 0%, rgba(16, 185, 129, 0.28) ${greenStop}%, rgba(244, 63, 94, 0.34) ${redStop}%, rgba(244, 63, 94, 0.26) 100%)`;
}
