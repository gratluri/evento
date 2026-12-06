import * as React from 'react';
import {
  AlertTriangle,
  CheckCircle2,
  Plus,
  Trash2,
  XCircle,
} from 'lucide-react';
import { ReplayTrafficIcon } from '@/components/icons/evento-icons';
import { batchReplayRuns, fetchEnvironments, replayRun } from '@/api/client';
import type {
  BatchReplayItemResult,
  ReplayConfigOverrides,
  RunDetail,
} from '@/api/types';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';

interface VariableRow {
  id: number;
  key: string;
  value: string;
}

interface ReplayDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  targetRuns: RunDetail[];
  onReplayComplete: (results: BatchReplayItemResult[]) => void;
  onInspectRun: (runId: string) => void;
}

export function ReplayDialog({
  open,
  onOpenChange,
  targetRuns,
  onReplayComplete,
  onInspectRun,
}: ReplayDialogProps) {
  const [virtualUsers, setVirtualUsers] = React.useState('');
  const [envOverride, setEnvOverride] = React.useState('keep');
  const [availableEnvs, setAvailableEnvs] = React.useState<string[]>(['default']);
  const [mockStrategy, setMockStrategy] = React.useState('keep');
  const [traceMode, setTraceMode] = React.useState('keep');
  const [strictVars, setStrictVars] = React.useState('keep');
  const [varRows, setVarRows] = React.useState<VariableRow[]>([]);
  const nextVarId = React.useRef(1);

  const [submitting, setSubmitting] = React.useState(false);
  const [submitError, setSubmitError] = React.useState<string | null>(null);
  const [batchResults, setBatchResults] = React.useState<BatchReplayItemResult[] | null>(
    null,
  );

  React.useEffect(() => {
    if (open) {
      setVirtualUsers('');
      setEnvOverride('keep');
      setMockStrategy('keep');
      setTraceMode('keep');
      setStrictVars('keep');
      setVarRows([]);
      setSubmitting(false);
      setSubmitError(null);
      setBatchResults(null);
      fetchEnvironments()
        .then((envs) => {
          const names = envs.map((e) => e.name);
          if (names.length > 0) setAvailableEnvs(names);
        })
        .catch(() => {
          // Keep default list when offline
        });
    }
  }, [open]);

  const isBatch = targetRuns.length > 1;
  const legacyCount = targetRuns.filter((r) => r.replayable === false).length;

  const addVariableRow = () => {
    const id = nextVarId.current++;
    setVarRows((prev) => [...prev, { id, key: '', value: '' }]);
  };

  const updateVariableRow = (id: number, field: 'key' | 'value', val: string) => {
    setVarRows((prev) =>
      prev.map((row) => (row.id === id ? { ...row, [field]: val } : row)),
    );
  };

  const removeVariableRow = (id: number) => {
    setVarRows((prev) => prev.filter((row) => row.id !== id));
  };

  const buildOverrides = (): {
    config?: ReplayConfigOverrides;
    variables?: Record<string, string>;
    validationError?: string;
  } => {
    const config: ReplayConfigOverrides = {};
    if (virtualUsers.trim() !== '') {
      const parsedVus = Number(virtualUsers.trim());
      if (!Number.isInteger(parsedVus) || parsedVus < 1) {
        return { validationError: 'Virtual Users must be an integer >= 1.' };
      }
      config.virtual_users = parsedVus;
    }
    if (mockStrategy !== 'keep') {
      config.mock_strategy = mockStrategy;
    }
    if (traceMode !== 'keep') {
      config.trace_mode = traceMode;
    }
    if (strictVars === 'true') {
      config.strict_variables = true;
    } else if (strictVars === 'false') {
      config.strict_variables = false;
    }
    if (envOverride !== 'keep') {
      config.env = envOverride;
    }

    const variables: Record<string, string> = {};
    for (const row of varRows) {
      const k = row.key.trim();
      if (!k) continue;
      variables[k] = row.value;
    }

    return {
      config: Object.keys(config).length > 0 ? config : undefined,
      variables: Object.keys(variables).length > 0 ? variables : undefined,
    };
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (targetRuns.length === 0) return;

    const { config, variables, validationError } = buildOverrides();
    if (validationError) {
      setSubmitError(validationError);
      return;
    }

    setSubmitting(true);
    setSubmitError(null);

    try {
      if (!isBatch) {
        const source = targetRuns[0];
        const res = await replayRun(source.run_id, { config, variables });
        const item: BatchReplayItemResult = {
          source_run_id: source.run_id,
          status: res.status,
          run_id: res.run_id,
          replayed_from_run_id: res.replayed_from_run_id,
          namespace: res.namespace,
          http_status: 202,
        };
        onReplayComplete([item]);
        onOpenChange(false);
      } else {
        const resp = await batchReplayRuns({
          run_ids: targetRuns.map((r) => r.run_id),
          config,
          variables,
        });
        setBatchResults(resp.results);
        onReplayComplete(resp.results);
        if (resp.failed === 0) {
          onOpenChange(false);
        }
      }
    } catch (err) {
      setSubmitError(err instanceof Error ? err.message : 'Replay request failed');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-lg max-h-[88vh] overflow-y-auto">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <ReplayTrafficIcon className="size-4 text-primary" />
            {isBatch
              ? `Replay ${targetRuns.length} Test Runs`
              : `Replay Run ${targetRuns[0]?.run_id.substring(0, 8) ?? ''}`}
          </DialogTitle>
          <DialogDescription>
            Re-execute persisted YAML plans with optional execution config and variable overrides.
          </DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSubmit} className="space-y-4">
          {/* Target Runs List */}
          <div className="rounded-md border border-border bg-muted/30 p-2.5 space-y-1.5 max-h-32 overflow-y-auto">
            {targetRuns.map((run) => (
              <div
                key={run.run_id}
                className="flex items-center justify-between gap-2 text-xs"
              >
                <div className="truncate">
                  <span className="font-medium">{run.plan?.namespace ?? 'unknown'}</span>{' '}
                  <span className="font-mono text-muted-foreground">
                    ({run.run_id.substring(0, 8)}...)
                  </span>
                </div>
                {run.replayable === false ? (
                  <Badge variant="warning">No YAML</Badge>
                ) : (
                  <Badge variant="secondary">Ready</Badge>
                )}
              </div>
            ))}
          </div>

          {legacyCount > 0 && (
            <Alert variant="warning">
              <AlertTriangle className="size-4" />
              <AlertTitle>Legacy Run(s) Detected</AlertTitle>
              <AlertDescription>
                {legacyCount} selected run(s) have no persisted YAML and will return an explicit
                failure if included.
              </AlertDescription>
            </Alert>
          )}

          {/* Optional Config Overrides */}
          <div className="space-y-3 rounded-md border border-border p-3">
            <div className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
              Optional Config Overrides
            </div>

            <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
              <div className="space-y-1">
                <label htmlFor="replay-vus" className="text-xs font-medium">
                  Virtual Users
                </label>
                <Input
                  id="replay-vus"
                  type="number"
                  min={1}
                  placeholder="Keep original"
                  value={virtualUsers}
                  onChange={(e) => setVirtualUsers(e.target.value)}
                />
              </div>

              <div className="space-y-1">
                <label className="text-xs font-medium">Mock Strategy</label>
                <Select value={mockStrategy} onValueChange={setMockStrategy}>
                  <SelectTrigger aria-label="Mock Strategy override">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="keep">Keep original</SelectItem>
                    <SelectItem value="auto">auto</SelectItem>
                    <SelectItem value="required">required</SelectItem>
                    <SelectItem value="disabled">disabled</SelectItem>
                  </SelectContent>
                </Select>
              </div>

              <div className="space-y-1">
                <label className="text-xs font-medium">Trace Mode</label>
                <Select value={traceMode} onValueChange={setTraceMode}>
                  <SelectTrigger aria-label="Trace Mode override">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="keep">Keep original</SelectItem>
                    <SelectItem value="full">full</SelectItem>
                    <SelectItem value="failures_only">failures_only</SelectItem>
                    <SelectItem value="off">off</SelectItem>
                  </SelectContent>
                </Select>
              </div>

              <div className="space-y-1">
                <label className="text-xs font-medium">Strict Variables</label>
                <Select value={strictVars} onValueChange={setStrictVars}>
                  <SelectTrigger aria-label="Strict Variables override">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="keep">Keep original</SelectItem>
                    <SelectItem value="true">Enabled</SelectItem>
                    <SelectItem value="false">Disabled</SelectItem>
                  </SelectContent>
                </Select>
              </div>

              <div className="space-y-1 sm:col-span-2">
                <label className="text-xs font-medium">Environment Namespace</label>
                <Select value={envOverride} onValueChange={setEnvOverride}>
                  <SelectTrigger aria-label="Environment override">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="keep">Keep original</SelectItem>
                    {availableEnvs.map((env) => (
                      <SelectItem key={env} value={env}>
                        {env}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </div>

            {/* Variable Overrides */}
            <div className="pt-2 space-y-2 border-t border-border">
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium">Variable Overrides</span>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-7 px-2 text-xs"
                  onClick={addVariableRow}
                >
                  <Plus className="size-3.5" />
                  Add Variable
                </Button>
              </div>

              {varRows.map((row) => (
                <div key={row.id} className="flex items-center gap-2">
                  <Input
                    aria-label="Variable key"
                    placeholder="Key"
                    value={row.key}
                    onChange={(e) => updateVariableRow(row.id, 'key', e.target.value)}
                    className="h-8 text-xs font-mono"
                  />
                  <Input
                    aria-label="Variable value"
                    placeholder="Value"
                    value={row.value}
                    onChange={(e) => updateVariableRow(row.id, 'value', e.target.value)}
                    className="h-8 text-xs font-mono"
                  />
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon"
                    className="size-8 shrink-0 text-muted-foreground hover:text-rose-500"
                    onClick={() => removeVariableRow(row.id)}
                    aria-label="Remove variable"
                  >
                    <Trash2 className="size-3.5" />
                  </Button>
                </div>
              ))}
            </div>
          </div>

          {submitError && (
            <Alert variant="destructive">
              <XCircle className="size-4" />
              <AlertTitle>Replay Failed</AlertTitle>
              <AlertDescription className="break-words">{submitError}</AlertDescription>
            </Alert>
          )}

          {batchResults && (
            <div className="rounded-md border border-border p-3 space-y-2 text-xs">
              <div className="font-semibold">Batch Replay Outcome</div>
              <div className="space-y-1.5 max-h-40 overflow-y-auto">
                {batchResults.map((item) => (
                  <div
                    key={item.source_run_id}
                    className="flex items-start justify-between gap-2 rounded border border-border bg-muted/20 p-2"
                  >
                    <div className="space-y-0.5 min-w-0">
                      <div className="flex items-center gap-1.5 font-mono">
                        {item.run_id ? (
                          <CheckCircle2 className="size-3.5 text-emerald-500 shrink-0" />
                        ) : (
                          <XCircle className="size-3.5 text-rose-500 shrink-0" />
                        )}
                        <span>{item.source_run_id.substring(0, 8)}...</span>
                      </div>
                      {item.error && (
                        <div className="text-rose-500 break-words">
                          HTTP {item.http_status}: {item.error}
                        </div>
                      )}
                    </div>
                    {item.run_id && (
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="h-6 px-2 text-[11px] shrink-0"
                        onClick={() => {
                          onInspectRun(item.run_id!);
                          onOpenChange(false);
                        }}
                      >
                        Inspect {item.run_id.substring(0, 8)}
                      </Button>
                    )}
                  </div>
                ))}
              </div>
            </div>
          )}

          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => onOpenChange(false)}
              disabled={submitting}
            >
              Close
            </Button>
            <Button type="submit" disabled={submitting || targetRuns.length === 0}>
              <ReplayTrafficIcon className="size-3.5" />
              {submitting
                ? 'Replaying...'
                : isBatch
                  ? `Replay ${targetRuns.length} Runs`
                  : 'Start Replay'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
