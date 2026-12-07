import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { TestCasesPage } from '@/pages/TestCasesPage';

const sampleCases = [
  {
    id: 'tc-1111',
    namespace: 'shop/smoke/health',
    name: 'Health Smoke',
    description: 'Health check',
    yaml_content: 'test: shop.smoke.health\nscenario: []',
    status: 'active',
    env: 'dev',
    tags: ['smoke'],
    owner: 'qa',
    story_ref: 'STORY-42',
    version: 2,
    created_at: '2026-12-06T22:00:00Z',
    updated_at: '2026-12-06T22:05:00Z',
    last_run_id: 'run-1111',
    last_run_state: 'Completed',
    last_run_at: '2026-12-06T22:06:00Z',
  },
  {
    id: 'tc-2222',
    namespace: 'shop/orders/create',
    name: 'Create Order',
    description: 'Draft test',
    yaml_content: 'test: shop.orders.create\nscenario: []',
    status: 'draft',
    env: 'dev',
    tags: ['regression'],
    owner: 'agent',
    story_ref: 'STORY-99',
    version: 1,
    created_at: '2026-12-06T22:00:00Z',
    updated_at: '2026-12-06T22:02:00Z',
    last_run_id: null,
    last_run_state: null,
    last_run_at: null,
  },
];

const sampleSuites = [
  {
    id: 'suite-1',
    name: 'smoke-gate',
    description: 'Pre-release smoke gate',
    test_case_ids: ['tc-1111'],
    tag_filter: ['smoke'],
    env: 'dev',
    concurrency: 4,
    fail_fast: false,
    created_at: '2026-12-06T22:00:00Z',
    updated_at: '2026-12-06T22:00:00Z',
    last_suite_run_id: 'sr-1',
    last_suite_run_state: 'passed',
  },
];

const sampleSuiteRuns = [
  {
    suite_run_id: 'sr-1',
    suite_id: 'suite-1',
    suite_name: 'smoke-gate',
    env: 'dev',
    state: 'passed',
    fail_fast: false,
    concurrency: 4,
    total: 1,
    passed: 1,
    failed: 0,
    skipped: 0,
    members: [
      {
        test_case_id: 'tc-1111',
        test_case_version: 2,
        namespace: 'shop/smoke/health',
        run_id: 'run-1111',
        state: 'Completed',
      },
    ],
    started_at: '2026-12-06T22:05:00Z',
    completed_at: '2026-12-06T22:06:00Z',
  },
];

const sampleSchedules = [
  {
    id: 'sched-1',
    name: 'nightly-smoke',
    target: { type: 'suite', suite_id: 'suite-1' },
    kind: { type: 'cron', expression: '0 2 * * *' },
    timezone: 'UTC',
    enabled: true,
    next_run_at: '2026-12-07T02:00:00Z',
    last_outcome: 'triggered',
    last_run_id: 'run-1111',
    created_at: '2026-12-06T22:00:00Z',
    updated_at: '2026-12-06T22:00:00Z',
  },
];

describe('TestCasesPage', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === '/api/v1/testcases') {
          return new Response(JSON.stringify(sampleCases), { status: 200 });
        }
        if (url === '/api/v1/suites') {
          return new Response(JSON.stringify(sampleSuites), { status: 200 });
        }
        if (url === '/api/v1/suite-runs') {
          return new Response(JSON.stringify(sampleSuiteRuns), { status: 200 });
        }
        if (url === '/api/v1/schedules') {
          return new Response(JSON.stringify(sampleSchedules), { status: 200 });
        }
        if (url === '/api/v1/schedules/sched-1') {
          return new Response(
            JSON.stringify({
              ...sampleSchedules[0],
              name: 'nightly-smoke-v2',
              kind: { type: 'cron', expression: '*/30 * * * *' },
              timezone: 'America/Chicago',
            }),
            { status: 200 },
          );
        }
        if (url === '/api/v1/testcases/tc-1111/versions') {
          return new Response(
            JSON.stringify([
              {
                test_case_id: 'tc-1111',
                version: 2,
                yaml_content: 'test: shop.smoke.health\nscenario: []',
                status: 'active',
                tags: ['smoke'],
                created_at: '2026-12-06T22:05:00Z',
              },
            ]),
            { status: 200 },
          );
        }
        return new Response(JSON.stringify({}), { status: 200 });
      }),
    );
  });

  it('renders test cases, filters by tag/story, and navigates suites & schedules', async () => {
    const onInspectRun = vi.fn();
    const user = userEvent.setup();
    render(<TestCasesPage onInspectRun={onInspectRun} />);

    await waitFor(() => {
      expect(screen.getByText('shop/smoke/health')).toBeInTheDocument();
      expect(screen.getByText('shop/orders/create')).toBeInTheDocument();
    });

    const tagInput = screen.getByPlaceholderText('Filter tag (e.g. smoke)');
    await user.type(tagInput, 'smoke');
    expect(screen.getByText('shop/smoke/health')).toBeInTheDocument();
    expect(screen.queryByText('shop/orders/create')).not.toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Suites & Runs/i }));
    await waitFor(() => {
      expect(screen.getByText('smoke-gate')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('tab', { name: /Schedules/i }));
    await waitFor(() => {
      expect(screen.getByText('nightly-smoke')).toBeInTheDocument();
    });

    await user.click(screen.getByTitle('Edit schedule'));
    const cronInput = screen.getByPlaceholderText('Cron expression (e.g. */15 * * * *)');
    await user.clear(cronInput);
    await user.type(cronInput, '*/30 * * * *');
    await user.click(screen.getByRole('button', { name: 'Save Changes' }));
    await waitFor(() => {
      expect(screen.getByText(/Updated schedule 'nightly-smoke-v2'/)).toBeInTheDocument();
    });
  });
});
