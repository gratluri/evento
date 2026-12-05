import type { RunDetail, RunSummary } from '@/api/types';
import { Badge } from '@/components/ui/badge';
import {
  buildFailedGradientStyle,
  computeStepSuccessPct,
  parseRunState,
} from '@/lib/format';
import { cn } from '@/lib/utils';

interface RunStatusBadgeProps {
  run: RunDetail;
  summary?: RunSummary | null;
  className?: string;
}

export function RunStatusBadge({ run, summary, className }: RunStatusBadgeProps) {
  const stateInfo = parseRunState(run.state);

  if (stateInfo.isFailed) {
    const progress = computeStepSuccessPct(run, summary);
    if (progress !== null) {
      return (
        <span
          data-testid="failed-status-pill"
          title={`${progress.passed}/${progress.total} steps succeeded (${progress.pct}%)`}
          style={{ backgroundImage: buildFailedGradientStyle(progress.pct) }}
          className={cn(
            'inline-flex items-center justify-center rounded-full border border-rose-500/40 px-2.5 py-0.5 text-xs font-semibold whitespace-nowrap shrink-0 tabular-nums text-rose-800 dark:text-rose-100',
            className,
          )}
        >
          Failed · {progress.pct}%
        </span>
      );
    }
  }

  return (
    <Badge variant={stateInfo.variant} className={className}>
      {stateInfo.label}
    </Badge>
  );
}
