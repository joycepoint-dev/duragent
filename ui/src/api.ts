export interface AgentRun {
  runId: string;
  parentRunId?: string;
  rootRunId?: string;
  forkedFromRun?: string;
  forkedFromSeq?: number;
  agentType: string;
  workflowVersion?: string;
  status: string;
  priority?: number;
  inputJson?: string;
  outputJson?: string;
  errorMessage?: string;
  currentSeq?: number;
  maxSteps?: number;
  budgetUsdLimit?: number;
  budgetUsdUsed?: number;
  waitingSignal?: string;
  wakeAt?: string;
  leaseOwner?: string;
  createdAt?: string;
  updatedAt?: string;
  overrideModel?: string;
  overridePrompt?: string;
}

export interface RunEvent {
  runId: string;
  seq: number;
  eventType: string;
  stepName?: string;
  idempotencyKey?: string;
  payloadJson?: string;
  costUsd?: number;
  promptTokens?: number;
  completionTokens?: number;
  latencyMs?: number;
  createdAt?: string;
}

export interface StatsSnapshot {
  version: string;
  status_counts: Record<string, number>;
  total_runs: number;
  total_events: number;
  total_usd_used: number;
  active_workers: number;
  pending_approvals: number;
  reclaimed_leases_total?: number;
  timers_fired_total?: number;
}

export interface TreeRunRecord {
  run_id: string;
  parent_run_id?: string | null;
  root_run_id: string;
  agent_type: string;
  workflow_version: string;
  status: string;
  current_seq: number;
  budget_usd_used: number;
  budget_usd_limit: number;
  waiting_signal?: string | null;
  input_payload?: unknown;
  created_at?: string;
}

export class DuragentApi {
  constructor(private readonly baseUrl: string) {}

  private url(path: string): string {
    const clean = this.baseUrl.replace(/\/+$/, "");
    return `${clean}${path}`;
  }

  private async rpc<T>(method: string, body: Record<string, unknown> = {}): Promise<T> {
    const res = await fetch(this.url(`/duragent.v1.DuragentService/${method}`), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (!res.ok) {
      const text = await res.text();
      throw new Error(`${method} failed (${res.status}): ${text}`);
    }
    return (await res.json()) as T;
  }

  async getStats(): Promise<StatsSnapshot> {
    const res = await fetch(this.url("/api/stats"));
    if (!res.ok) throw new Error(`GET /api/stats failed (${res.status})`);
    return (await res.json()) as StatsSnapshot;
  }

  async getInbox(): Promise<TreeRunRecord[]> {
    const res = await fetch(this.url("/api/inbox"));
    if (!res.ok) throw new Error(`GET /api/inbox failed (${res.status})`);
    const data = (await res.json()) as { runs?: TreeRunRecord[] };
    return data.runs ?? [];
  }

  async getRunTree(runId: string): Promise<{ root_run_id: string; runs: TreeRunRecord[] }> {
    const res = await fetch(this.url(`/api/runs/${encodeURIComponent(runId)}/tree`));
    if (!res.ok) throw new Error(`GET /api/runs/${runId}/tree failed (${res.status})`);
    return (await res.json()) as { root_run_id: string; runs: TreeRunRecord[] };
  }

  async listRuns(statusFilter?: string, limit = 50): Promise<AgentRun[]> {
    const body: Record<string, unknown> = { limit };
    if (statusFilter && statusFilter !== "ALL") {
      body.statusFilter = `RUN_STATUS_${statusFilter}`;
    }
    const res = await this.rpc<{ runs?: AgentRun[] }>("ListRuns", body);
    return res.runs ?? [];
  }

  async getRun(runId: string): Promise<{ run: AgentRun; events: RunEvent[] }> {
    const res = await this.rpc<{ run: AgentRun; events?: RunEvent[] }>("GetRun", {
      runId,
      includeEvents: true,
    });
    return { run: res.run, events: res.events ?? [] };
  }

  async submitRun(params: {
    agentType: string;
    workflowVersion: string;
    inputJson: string;
    budgetUsdLimit: number;
    maxSteps: number;
  }): Promise<AgentRun> {
    const res = await this.rpc<{ run: AgentRun }>("SubmitRun", params);
    return res.run;
  }

  async sendSignal(targetRunId: string, signalName: string, payload: unknown): Promise<{ runWoken?: boolean }> {
    return await this.rpc<{ runWoken?: boolean }>("SendSignal", {
      targetRunId,
      signalName,
      payloadJson: JSON.stringify(payload),
    });
  }

  async forkRun(params: {
    sourceRunId: string;
    fromSeq: number;
    overrideModel?: string;
    overridePrompt?: string;
    overrideEventPayloads?: Record<string, string>;
  }): Promise<AgentRun> {
    const res = await this.rpc<{ run: AgentRun }>("ForkRun", params);
    return res.run;
  }

  async cancelRun(runId: string, cascade = true): Promise<number> {
    const res = await this.rpc<{ canceledCount?: number }>("CancelRun", {
      runId,
      cascade,
      reason: "canceled from Web UI",
    });
    return res.canceledCount ?? 0;
  }
}

export function shortStatus(raw: string | undefined): string {
  if (!raw) return "UNKNOWN";
  return raw.replace(/^RUN_STATUS_/, "");
}

export function shortEventType(raw: string | undefined): string {
  if (!raw) return "EVENT";
  return raw.replace(/^EVENT_TYPE_/, "");
}

export function prettyJson(raw: string | undefined): string {
  if (!raw) return "{}";
  try {
    return JSON.stringify(JSON.parse(raw), null, 2);
  } catch {
    return raw;
  }
}
