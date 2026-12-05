import * as React from 'react';
import {
  AlertTriangle,
  Menu,
  Moon,
  PanelLeftClose,
  PanelLeftOpen,
  RefreshCw,
  Sun,
  X,
} from 'lucide-react';
import {
  AdminApiIcon,
  ControlFlowDagIcon,
  EventoMarkIcon,
} from '@/components/icons/evento-icons';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Separator } from '@/components/ui/separator';
import { Switch } from '@/components/ui/switch';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

export type ActiveTab = 'dashboard' | 'runs';

interface AppShellProps {
  activeTab: ActiveTab;
  onSelectTab: (tab: ActiveTab) => void;
  theme: 'dark' | 'light';
  onToggleTheme: () => void;
  autoRefresh: boolean;
  onToggleAutoRefresh: (checked: boolean) => void;
  onManualRefresh: () => void;
  isRefreshing: boolean;
  backendReachable: boolean;
  statusError: string | null;
  version: string;
  children: React.ReactNode;
}

export function AppShell({
  activeTab,
  onSelectTab,
  theme,
  onToggleTheme,
  autoRefresh,
  onToggleAutoRefresh,
  onManualRefresh,
  isRefreshing,
  backendReachable,
  statusError,
  version,
  children,
}: AppShellProps) {
  const [mobileMenuOpen, setMobileMenuOpen] = React.useState(false);
  const [sidebarCollapsed, setSidebarCollapsed] = React.useState<boolean>(() => {
    try {
      return localStorage.getItem('evento-sidebar-collapsed') === 'true';
    } catch {
      return false;
    }
  });

  const toggleSidebarCollapsed = () => {
    setSidebarCollapsed((prev) => {
      const next = !prev;
      try {
        localStorage.setItem('evento-sidebar-collapsed', String(next));
      } catch {
        // Ignore storage failures
      }
      return next;
    });
  };

  const navItems: Array<{
    id: ActiveTab;
    label: string;
    icon: React.ComponentType<{ className?: string }>;
  }> = [
    { id: 'dashboard', label: 'Dashboard', icon: AdminApiIcon },
    { id: 'runs', label: 'Test Runs', icon: ControlFlowDagIcon },
  ];

  const handleNavClick = (tab: ActiveTab) => {
    onSelectTab(tab);
    setMobileMenuOpen(false);
  };

  return (
    <div className="min-h-screen flex bg-background text-foreground">
      {/* Mobile Sidebar Backdrop */}
      {mobileMenuOpen && (
        <div
          className="fixed inset-0 z-40 bg-black/50 lg:hidden"
          onClick={() => setMobileMenuOpen(false)}
          aria-hidden="true"
        />
      )}

      {/* Left Navigation Sidebar */}
      <aside
        data-collapsed={sidebarCollapsed ? 'true' : 'false'}
        className={cn(
          'fixed inset-y-0 left-0 z-50 shrink-0 flex flex-col border-r border-sidebar-border bg-sidebar text-sidebar-foreground transition-all duration-200 lg:static lg:translate-x-0',
          sidebarCollapsed ? 'w-16' : 'w-60',
          mobileMenuOpen ? 'translate-x-0' : '-translate-x-full',
        )}
      >
        <div
          className={cn(
            'flex h-14 items-center border-b border-sidebar-border',
            sidebarCollapsed ? 'justify-center px-2' : 'justify-between px-4',
          )}
        >
          <div className="flex items-center gap-2.5 min-w-0">
            <div className="flex size-8 shrink-0 items-center justify-center rounded-md bg-orange-500/12 text-foreground border border-orange-500/25">
              <EventoMarkIcon className="size-4" />
            </div>
            {!sidebarCollapsed && (
              <div className="truncate">
                <span className="text-base font-bold tracking-tight">Evento</span>
                <span className="ml-1.5 text-[10px] font-medium uppercase tracking-wider text-muted-foreground">
                  Admin
                </span>
              </div>
            )}
          </div>

          {!sidebarCollapsed && (
            <Button
              variant="ghost"
              size="icon"
              className="hidden lg:inline-flex size-7 text-muted-foreground hover:text-foreground"
              onClick={toggleSidebarCollapsed}
              aria-label="Collapse sidebar"
              title="Collapse sidebar"
            >
              <PanelLeftClose className="size-4" />
            </Button>
          )}

          <Button
            variant="ghost"
            size="icon"
            className="lg:hidden"
            onClick={() => setMobileMenuOpen(false)}
            aria-label="Close navigation"
          >
            <X className="size-4" />
          </Button>
        </div>

        {sidebarCollapsed && (
          <div className="hidden lg:flex justify-center pt-2">
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="icon"
                  className="size-8 text-muted-foreground hover:text-foreground"
                  onClick={toggleSidebarCollapsed}
                  aria-label="Expand sidebar"
                >
                  <PanelLeftOpen className="size-4" />
                </Button>
              </TooltipTrigger>
              <TooltipContent side="right">Expand sidebar</TooltipContent>
            </Tooltip>
          </div>
        )}

        <nav className="flex-1 p-2.5 space-y-1" aria-label="Primary Navigation">
          {navItems.map((item) => {
            const Icon = item.icon;
            const active = activeTab === item.id;
            const button = (
              <button
                key={item.id}
                type="button"
                onClick={() => handleNavClick(item.id)}
                className={cn(
                  'w-full flex items-center rounded-md text-sm font-medium transition-colors cursor-pointer text-left',
                  sidebarCollapsed ? 'justify-center p-2.5' : 'gap-2.5 px-3 py-2',
                  active
                    ? 'bg-sidebar-accent text-sidebar-accent-foreground border border-border/70 shadow-xs'
                    : 'text-muted-foreground hover:bg-sidebar-accent/60 hover:text-sidebar-foreground',
                )}
                aria-current={active ? 'page' : undefined}
                aria-label={item.label}
              >
                <Icon className={cn('size-4 shrink-0', active ? 'text-primary' : '')} />
                {!sidebarCollapsed && <span className="truncate">{item.label}</span>}
              </button>
            );

            if (sidebarCollapsed) {
              return (
                <Tooltip key={item.id}>
                  <TooltipTrigger asChild>{button}</TooltipTrigger>
                  <TooltipContent side="right">{item.label}</TooltipContent>
                </Tooltip>
              );
            }
            return button;
          })}
        </nav>

        <div className="p-2.5 border-t border-sidebar-border space-y-2.5">
          {sidebarCollapsed ? (
            <div className="flex flex-col items-center gap-2">
              <Tooltip>
                <TooltipTrigger asChild>
                  <span
                    className="inline-flex size-8 items-center justify-center rounded-md border border-border/60"
                    aria-label={backendReachable ? 'Server Connected' : 'Server Unreachable'}
                  >
                    <span
                      className={cn(
                        'size-2 rounded-full',
                        backendReachable ? 'bg-emerald-500' : 'bg-rose-500',
                      )}
                    />
                  </span>
                </TooltipTrigger>
                <TooltipContent side="right">
                  Server Link: {backendReachable ? 'Connected' : 'Unreachable'}
                </TooltipContent>
              </Tooltip>

              <Tooltip>
                <TooltipTrigger asChild>
                  <Button
                    variant="outline"
                    size="icon"
                    onClick={onToggleTheme}
                    aria-label={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`}
                    className="size-8"
                  >
                    {theme === 'dark' ? (
                      <Sun className="size-3.5" />
                    ) : (
                      <Moon className="size-3.5" />
                    )}
                  </Button>
                </TooltipTrigger>
                <TooltipContent side="right">
                  Switch to {theme === 'dark' ? 'light' : 'dark'} theme
                </TooltipContent>
              </Tooltip>
            </div>
          ) : (
            <>
              <div className="flex items-center justify-between px-1">
                <span className="text-xs text-muted-foreground">Server Link</span>
                <Badge variant={backendReachable ? 'success' : 'destructive'}>
                  <span
                    className={cn(
                      'size-1.5 rounded-full',
                      backendReachable ? 'bg-emerald-500' : 'bg-rose-500',
                    )}
                  />
                  {backendReachable ? 'Connected' : 'Unreachable'}
                </Badge>
              </div>
              <Separator />
              <div className="flex items-center justify-between px-1">
                <span className="text-xs text-muted-foreground">Appearance</span>
                <Button
                  variant="outline"
                  size="sm"
                  onClick={onToggleTheme}
                  aria-label={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`}
                  className="h-7 px-2.5 text-xs"
                >
                  {theme === 'dark' ? (
                    <>
                      <Sun className="size-3.5" />
                      Light
                    </>
                  ) : (
                    <>
                      <Moon className="size-3.5" />
                      Dark
                    </>
                  )}
                </Button>
              </div>
            </>
          )}

          <Separator />
          <div
            data-testid="evento-version"
            className={cn(
              'text-[11px] font-mono text-muted-foreground tabular-nums px-1',
              sidebarCollapsed ? 'text-center' : 'flex items-center justify-between',
            )}
            title={`Evento v${version}`}
          >
            {sidebarCollapsed ? (
              <span>v{version}</span>
            ) : (
              <>
                <span>Evento</span>
                <span>v{version}</span>
              </>
            )}
          </div>
        </div>
      </aside>

      {/* Main Column */}
      <div className="flex-1 flex flex-col min-w-0">
        <header className="sticky top-0 z-30 h-14 border-b border-border bg-background/90 backdrop-blur-sm px-4 lg:px-6 flex items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <Button
              variant="ghost"
              size="icon"
              className="lg:hidden"
              onClick={() => setMobileMenuOpen(true)}
              aria-label="Open navigation"
            >
              <Menu className="size-4" />
            </Button>
            <h1 className="text-base font-semibold tracking-tight">
              {activeTab === 'dashboard' ? 'System Overview' : 'Test Executions'}
            </h1>
          </div>

          <div className="flex items-center gap-3">
            <label className="flex items-center gap-2 text-xs text-muted-foreground cursor-pointer select-none">
              <Switch
                checked={autoRefresh}
                onCheckedChange={onToggleAutoRefresh}
                aria-label="Auto refresh"
              />
              <span className="hidden sm:inline">Auto-refresh</span>
            </label>
            <Button
              variant="outline"
              size="sm"
              onClick={onManualRefresh}
              disabled={isRefreshing}
              aria-label="Refresh data"
            >
              <RefreshCw className={cn('size-3.5', isRefreshing && 'animate-spin')} />
              <span className="hidden sm:inline">Refresh</span>
            </Button>
          </div>
        </header>

        <main className="flex-1 p-4 lg:p-6 space-y-6 max-w-[1600px] w-full mx-auto">
          {statusError && (
            <Alert variant="warning" role="alert">
              <AlertTriangle className="size-4" />
              <AlertTitle>Backend Connection Degraded</AlertTitle>
              <AlertDescription>
                Unable to reach `/api/status` ({statusError}). Previously loaded telemetry remains
                visible while Evento retries automatically.
              </AlertDescription>
            </Alert>
          )}
          {children}
        </main>
      </div>
    </div>
  );
}
