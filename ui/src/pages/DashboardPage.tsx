import { ArrowRight, Network } from 'lucide-react';
import type { RunDetail, SystemMetricSnapshot, SystemStatus } from '@/api/types';
import {
  McpToolingIcon,
  RunManagerIcon,
  SledStorageIcon,
} from '@/components/icons/evento-icons';
import { MetricsCharts } from '@/components/MetricsCharts';
import { RunStatusBadge } from '@/components/RunStatusBadge';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  classifyHealthStatus,
  formatDurationMs,
  formatUptime,
  healthToneToBadgeVariant,
} from '@/lib/format';

interface DashboardPageProps {
  status: SystemStatus | null;
  metricsHistory: SystemMetricSnapshot[];
  recentRuns: RunDetail[];
  onInspectRun: (runId: string) => void;
  onViewAllRuns: () => void;
  onOpenCluster?: () => void;
}

export function DashboardPage({
  status,
  metricsHistory,
  recentRuns,
  onInspectRun,
  onViewAllRuns,
  onOpenCluster,
}: DashboardPageProps) {
  const coreStatus = status?.evento_core ?? 'Loading';
  const storageBackendRaw =
    status?.storage_backend ??
    (status?.postgres_store === 'Green' ? 'postgres' : 'sqlite');
  const storageLabel =
    storageBackendRaw.toLowerCase() === 'postgres' ? 'PostgreSQL' : 'SQLite';
  const storageStatus =
    status?.storage_status ?? status?.sled_store ?? 'Loading';
  const clusterMode = status?.cluster_mode ?? 'standalone';
  const managersOnline = status?.managers_online ?? 1;
  const workersOnline = status?.workers_online ?? 1;
  const mcpStatus = status?.mcp_server ?? 'Loading';

  const coreVariant = healthToneToBadgeVariant(classifyHealthStatus(coreStatus));
  const storageVariant = healthToneToBadgeVariant(
    classifyHealthStatus(storageStatus),
  );
  const clusterVariant = healthToneToBadgeVariant(
    managersOnline > 0 ? 'healthy' : 'error',
  );
  const mcpVariant = healthToneToBadgeVariant(classifyHealthStatus(mcpStatus));

  const latestRuns = recentRuns.slice(0, 5);

  return (
    <div id="dashboard" className="space-y-6">
      <section aria-labelledby="health-heading" className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 id="health-heading" className="text-sm font-semibold uppercase tracking-wider text-muted-foreground">
            System Health
          </h2>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
          <Card id="card-evento">
            <CardHeader className="flex-row items-center justify-between space-y-0 pb-1">
              <CardTitle className="flex items-center gap-2">
                <RunManagerIcon className="size-4 text-primary" />
                Core Engine
              </CardTitle>
              <Badge id="badge-evento" variant={coreVariant}>
                <span id="status-evento">{coreStatus}</span>
              </Badge>
            </CardHeader>
            <CardContent>
              <div id="uptime" className="text-2xl font-bold tabular-nums">
                {formatUptime(status?.uptime_seconds)}
              </div>
              <p className="text-xs text-muted-foreground mt-1 tabular-nums">
                Uptime ({status?.uptime_seconds ?? 0}s)
              </p>
            </CardContent>
          </Card>

          <Card id="card-storage">
            <CardHeader className="flex-row items-center justify-between space-y-0 pb-1">
              <CardTitle className="flex items-center gap-2">
                <SledStorageIcon className="size-4 text-emerald-500" />
                Unified Storage
              </CardTitle>
              <Badge id="badge-storage" variant={storageVariant}>
                <span id="status-storage">{storageStatus}</span>
              </Badge>
            </CardHeader>
            <CardContent>
              <div className="text-2xl font-bold">{storageLabel}</div>
              <p className="text-xs text-muted-foreground mt-1">
                {storageLabel === 'PostgreSQL'
                  ? 'Shared multi-manager SQL store'
                  : 'Embedded SQLite (WAL mode)'}
              </p>
            </CardContent>
          </Card>

          <Card
            id="card-cluster"
            role={onOpenCluster ? 'button' : undefined}
            tabIndex={onOpenCluster ? 0 : undefined}
            onClick={onOpenCluster}
            onKeyDown={(e) => {
              if (onOpenCluster && (e.key === 'Enter' || e.key === ' ')) {
                e.preventDefault();
                onOpenCluster();
              }
            }}
            className={onOpenCluster ? 'cursor-pointer hover:border-primary/50 transition-colors' : undefined}
          >
            <CardHeader className="flex-row items-center justify-between space-y-0 pb-1">
              <CardTitle className="flex items-center gap-2">
                <Network className="size-4 text-sky-500" />
                Cluster Topology
              </CardTitle>
              <Badge id="badge-cluster" variant={clusterVariant}>
                <span id="status-cluster">{clusterMode}</span>
              </Badge>
            </CardHeader>
            <CardContent>
              <div className="text-2xl font-bold tabular-nums">
                {managersOnline} Mgr · {workersOnline} Wkr
              </div>
              <p className="text-xs text-muted-foreground mt-1">
                Click to inspect live nodes &amp; pills
              </p>
            </CardContent>
          </Card>

          <Card id="card-mcp">
            <CardHeader className="flex-row items-center justify-between space-y-0 pb-1">
              <CardTitle className="flex items-center gap-2">
                <McpToolingIcon className="size-4 text-violet-500" />
                MCP Server
              </CardTitle>
              <Badge id="badge-mcp" variant={mcpVariant}>
                <span id="status-mcp">{mcpStatus}</span>
              </Badge>
            </CardHeader>
            <CardContent>
              <div className="text-2xl font-bold">
                {classifyHealthStatus(mcpStatus) === 'healthy' ? 'SSE Active' : 'Inactive'}
              </div>
              <p className="text-xs text-muted-foreground mt-1">AI agent control plane</p>
            </CardContent>
          </Card>
        </div>
      </section>

      <section aria-labelledby="metrics-heading" className="space-y-3">
        <h2 id="metrics-heading" className="text-sm font-semibold uppercase tracking-wider text-muted-foreground">
          System Metrics (Past 2 Hours)
        </h2>
        <MetricsCharts history={metricsHistory} />
      </section>

      <section aria-labelledby="recent-runs-heading" className="space-y-3">
        <Card>
          <CardHeader className="flex-row items-center justify-between space-y-0">
            <div>
              <CardTitle id="recent-runs-heading" className="text-base">
                Recent Test Runs
              </CardTitle>
              <CardDescription>
                Latest executions stored in SQL. Click any row to inspect VU timelines.
              </CardDescription>
            </div>
            <Button variant="outline" size="sm" onClick={onViewAllRuns}>
              View All Runs
              <ArrowRight className="size-3.5" />
            </Button>
          </CardHeader>
          <CardContent className="p-0">
            {latestRuns.length === 0 ? (
              <div className="px-5 pb-5 text-xs text-muted-foreground">
                No test runs recorded yet. Submit a plan via CLI, REST API, or MCP.
              </div>
            ) : (
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Namespace</TableHead>
                    <TableHead>Run ID</TableHead>
                    <TableHead>Status</TableHead>
                    <TableHead>VUs</TableHead>
                    <TableHead>Duration</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {latestRuns.map((run) => (
                    <TableRow
                      key={run.run_id}
                      className="cursor-pointer"
                      onClick={() => onInspectRun(run.run_id)}
                    >
                      <TableCell className="font-medium">
                        {run.plan?.namespace ?? 'unknown'}
                      </TableCell>
                      <TableCell className="font-mono text-xs text-muted-foreground">
                        {run.run_id.substring(0, 8)}...
                      </TableCell>
                      <TableCell>
                        <RunStatusBadge run={run} />
                      </TableCell>
                      <TableCell className="tabular-nums">
                        {run.plan?.config?.virtual_users ?? 0}
                      </TableCell>
                      <TableCell className="tabular-nums">
                        {formatDurationMs(run.elapsed_ms)}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            )}
          </CardContent>
        </Card>
      </section>
    </div>
  );
}
