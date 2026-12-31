import { useCallback, useEffect, useMemo, useState } from "react";
import {
  Activity,
  CheckCircle2,
  Clock,
  Cpu,
  DollarSign,
  GitBranch,
  Inbox,
  Play,
  RefreshCw,
  ShieldAlert,
  XCircle,
} from "lucide-react";
import {
  AgentRun,
  DuragentApi,
  RunEvent,
  StatsSnapshot,
  TreeRunRecord,
  prettyJson,
  shortEventType,
  shortStatus,
} from "./api";

type Tab = "dashboard" | "inspector" | "inbox";

const STATUS_BADGE: Record<string, string> = {
  QUEUED: "bg-amber-500/15 text-amber-300 border-amber-500/30",
  RUNNING: "bg-sky-500/15 text-sky-300 border-sky-500/30",
  SUSPENDED: "bg-violet-500/15 text-violet-300 border-violet-500/30",
  COMPLETED: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
  FAILED: "bg-rose-500/15 text-rose-300 border-rose-500/30",
  CANCELED: "bg-slate-600/25 text-slate-300 border-slate-500/30",
};

export default function App() {
  const [kernelUrl, setKernelUrl] = useState<string>("http://localhost:8080");
  const api = useMemo(() => new DuragentApi(kernelUrl), [kernelUrl]);

  const [tab, setTab] = useState<Tab>("dashboard");
  const [stats, setStats] = useState<StatsSnapshot | null>(null);
  const [runs, setRuns] = useState<AgentRun[]>([]);
  const [statusFilter, setStatusFilter] = useState<string>("ALL");
  const [inbox, setInbox] = useState<TreeRunRecord[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState<boolean>(false);

  // Selected run inspector state
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [detailRun, setDetailRun] = useState<AgentRun | null>(null);
  const [detailEvents, setDetailEvents] = useState<RunEvent[]>([]);
  const [detailTree, setDetailTree] = useState<TreeRunRecord[]>([]);
  const [expandedSeq, setExpandedSeq] = useState<number | null>(null);

  // Fork modal state
  const [forkTargetEvent, setForkTargetEvent] = useState<RunEvent | null>(null);
  const [forkModel, setForkModel] = useState<string>("");
  const [forkPrompt, setForkPrompt] = useState<string>("");
  const [forkPayloadDraft, setForkPayloadDraft] = useState<string>("");

  // Quick submit form
  const [showSubmit, setShowSubmit] = useState<boolean>(false);
  const [submitAgent, setSubmitAgent] = useState<string>("refund_agent");
  const [submitVersion, setSubmitVersion] = useState<string>("v1");
  const [submitInput, setSubmitInput] = useState<string>('{"order_id":"ord_ui_001"}');
  const [submitBudget, setSubmitBudget] = useState<string>("0.50");

  // Inbox comment map
  const [comments, setComments] = useState<Record<string, string>>({});

  const refreshAll = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [s, r, ib] = await Promise.all([
        api.getStats(),
        api.listRuns(statusFilter, 100),
        api.getInbox(),
      ]);
      setStats(s);
      setRuns(r);
      setInbox(ib);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  }, [api, statusFilter]);

  const loadRunDetail = useCallback(
    async (runId: string) => {
      setSelectedRunId(runId);
      setTab("inspector");
      setError(null);
      try {
        const [{ run, events }, tree] = await Promise.all([
          api.getRun(runId),
          api.getRunTree(runId),
        ]);
        setDetailRun(run);
        setDetailEvents(events);
        setDetailTree(tree.runs ?? []);
      } catch (e) {
        setError(e instanceof Error ? e.message : String(e));
      }
    },
    [api]
  );

  useEffect(() => {
    void refreshAll();
    const timer = window.setInterval(() => {
      void refreshAll();
    }, 5000);
    return () => window.clearInterval(timer);
  }, [refreshAll]);

  const handleSubmitRun = async () => {
    setError(null);
    try {
      const created = await api.submitRun({
        agentType: submitAgent.trim(),
        workflowVersion: submitVersion.trim() || "v1",
        inputJson: submitInput,
        budgetUsdLimit: Number(submitBudget) || 1.0,
        maxSteps: 100,
      });
      setShowSubmit(false);
      await refreshAll();
      await loadRunDetail(created.runId);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const openForkModal = (ev: RunEvent) => {
    setForkTargetEvent(ev);
    setForkModel(detailRun?.overrideModel ?? "");
    setForkPrompt(detailRun?.overridePrompt ?? "");
    setForkPayloadDraft(prettyJson(ev.payloadJson));
  };

  const handleExecuteFork = async () => {
    if (!detailRun || !forkTargetEvent) return;
    setError(null);
    try {
      const origFormatted = prettyJson(forkTargetEvent.payloadJson);
      const overrides: Record<string, string> = {};
      if (forkPayloadDraft.trim() && forkPayloadDraft.trim() !== origFormatted.trim()) {
        JSON.parse(forkPayloadDraft);
        overrides[String(forkTargetEvent.seq)] = forkPayloadDraft;
      }
      const forked = await api.forkRun({
        sourceRunId: detailRun.runId,
        fromSeq: forkTargetEvent.seq,
        overrideModel: forkModel.trim() || undefined,
        overridePrompt: forkPrompt.trim() || undefined,
        overrideEventPayloads: Object.keys(overrides).length > 0 ? overrides : undefined,
      });
      setForkTargetEvent(null);
      await refreshAll();
      await loadRunDetail(forked.runId);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const handleApproval = async (run: TreeRunRecord, approved: boolean) => {
    setError(null);
    try {
      const signalName = run.WaitingSignal || "human_approval";
      await api.sendSignal(run.RunID, signalName, {
        approved,
        comment: comments[run.RunID] || (approved ? "Approved via Console" : "Rejected via Console"),
      });
      await refreshAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const maxStepLatency = Math.max(1, ...detailEvents.map((e) => e.latencyMs ?? 1));

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      {/* Top Navigation */}
      <header className="border-b border-slate-800 bg-slate-900/80 backdrop-blur sticky top-0 z-20">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 h-16 flex items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="h-9 w-9 rounded-lg bg-indigo-500/20 border border-indigo-400/40 flex items-center justify-center text-indigo-300">
              <Cpu className="h-5 w-5" />
            </div>
            <div>
              <div className="font-semibold tracking-tight text-white flex items-center gap-2">
                Duragent Console
                {stats?.version && (
                  <span className="text-xs font-mono px-1.5 py-0.5 rounded bg-slate-800 text-indigo-300">
                    v{stats.version}
                  </span>
                )}
              </div>
              <div className="text-xs text-slate-400">Durable Agent Execution OS Kernel</div>
            </div>
          </div>

          <nav className="flex items-center gap-1 bg-slate-950 p-1 rounded-lg border border-slate-800">
            <button
              onClick={() => setTab("dashboard")}
              className={`px-3 py-1.5 rounded-md text-sm flex items-center gap-1.5 transition ${
                tab === "dashboard" ? "bg-indigo-600 text-white" : "text-slate-300 hover:bg-slate-800"
              }`}
            >
              <Activity className="h-4 w-4" /> Dashboard
            </button>
            <button
              onClick={() => setTab("inspector")}
              className={`px-3 py-1.5 rounded-md text-sm flex items-center gap-1.5 transition ${
                tab === "inspector" ? "bg-indigo-600 text-white" : "text-slate-300 hover:bg-slate-800"
              }`}
            >
              <GitBranch className="h-4 w-4" /> Time-Travel
            </button>
            <button
              onClick={() => setTab("inbox")}
              className={`px-3 py-1.5 rounded-md text-sm flex items-center gap-1.5 transition ${
                tab === "inbox" ? "bg-indigo-600 text-white" : "text-slate-300 hover:bg-slate-800"
              }`}
            >
              <Inbox className="h-4 w-4" />
              Approvals
              {inbox.length > 0 && (
                <span className="ml-1 px-1.5 py-0.5 text-xs rounded-full bg-violet-500 text-white font-semibold">
                  {inbox.length}
                </span>
              )}
            </button>
          </nav>

          <div className="flex items-center gap-2">
            <input
              value={kernelUrl}
              onChange={(e) => setKernelUrl(e.target.value)}
              className="hidden md:block bg-slate-950 border border-slate-700 rounded-md px-2.5 py-1.5 text-xs font-mono text-slate-300 w-48"
              title="Kernel URL"
            />
            <button
              onClick={() => setShowSubmit(true)}
              className="px-3 py-1.5 rounded-md bg-emerald-600 hover:bg-emerald-500 text-white text-sm font-medium flex items-center gap-1.5"
            >
              <Play className="h-3.5 w-3.5" /> Submit
            </button>
            <button
              onClick={() => void refreshAll()}
              className="p-2 rounded-md border border-slate-700 hover:bg-slate-800 text-slate-300"
              title="Refresh"
            >
              <RefreshCw className={`h-4 w-4 ${loading ? "animate-spin" : ""}`} />
            </button>
          </div>
        </div>
      </header>

      <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
        {error && (
          <div className="p-3 rounded-lg bg-rose-500/15 border border-rose-500/40 text-rose-200 text-sm flex items-center gap-2">
            <ShieldAlert className="h-4 w-4 shrink-0" />
            <span className="font-mono break-all">{error}</span>
          </div>
        )}

        {/* OVERVIEW DASHBOARD TAB */}
        {tab === "dashboard" && (
          <div className="space-y-6">
            <div className="grid grid-cols-2 md:grid-cols-4 lg:grid-cols-6 gap-3">
              {(["QUEUED", "RUNNING", "SUSPENDED", "COMPLETED", "FAILED", "CANCELED"] as const).map(
                (st) => (
                  <button
                    key={st}
                    onClick={() => setStatusFilter(statusFilter === st ? "ALL" : st)}
                    className={`text-left p-4 rounded-xl border transition ${
                      statusFilter === st
                        ? "border-indigo-400 bg-slate-900"
                        : "border-slate-800 bg-slate-900/60 hover:border-slate-700"
                    }`}
                  >
                    <div className="text-xs font-mono text-slate-400">{st}</div>
                    <div className="text-2xl font-bold mt-1 text-white">
                      {stats?.status_counts?.[st] ?? 0}
                    </div>
                  </button>
                )
              )}
            </div>

            <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
              <div className="p-4 rounded-xl border border-slate-800 bg-slate-900/60 flex items-center justify-between">
                <div>
                  <div className="text-xs text-slate-400">Cumulative USD Cost</div>
                  <div className="text-xl font-mono font-semibold text-emerald-300 mt-1">
                    ${(stats?.total_usd_used ?? 0).toFixed(6)}
                  </div>
                </div>
                <DollarSign className="h-6 w-6 text-emerald-400/70" />
              </div>
              <div className="p-4 rounded-xl border border-slate-800 bg-slate-900/60 flex items-center justify-between">
                <div>
                  <div className="text-xs text-slate-400">Active Worker Leases</div>
                  <div className="text-xl font-mono font-semibold text-sky-300 mt-1">
                    {stats?.active_workers ?? 0}
                  </div>
                </div>
                <Cpu className="h-6 w-6 text-sky-400/70" />
              </div>
              <div className="p-4 rounded-xl border border-slate-800 bg-slate-900/60 flex items-center justify-between">
                <div>
                  <div className="text-xs text-slate-400">WAL Events / Reclaimed Leases</div>
                  <div className="text-xl font-mono font-semibold text-indigo-300 mt-1">
                    {stats?.total_events ?? 0} / {stats?.reclaimed_leases_total ?? 0}
                  </div>
                </div>
                <Clock className="h-6 w-6 text-indigo-400/70" />
              </div>
            </div>

            {/* Runs Table */}
            <div className="rounded-xl border border-slate-800 bg-slate-900/60 overflow-hidden">
              <div className="px-4 py-3 border-b border-slate-800 flex items-center justify-between">
                <h2 className="font-semibold text-sm text-slate-200">
                  Recent Agent Runs {statusFilter !== "ALL" && `(Filter: ${statusFilter})`}
                </h2>
                <span className="text-xs text-slate-400">Click any run for Time-Travel Timeline</span>
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-sm">
                  <thead className="bg-slate-950/60 text-xs uppercase text-slate-400 font-mono">
                    <tr>
                      <th className="text-left px-4 py-2.5">Run ID</th>
                      <th className="text-left px-4 py-2.5">Agent</th>
                      <th className="text-left px-4 py-2.5">Status</th>
                      <th className="text-left px-4 py-2.5">Steps</th>
                      <th className="text-left px-4 py-2.5">Budget Used</th>
                      <th className="text-left px-4 py-2.5">Waiting / Fork</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/70 font-mono text-xs">
                    {runs.length === 0 ? (
                      <tr>
                        <td colSpan={6} className="px-4 py-8 text-center text-slate-500">
                          No runs found. Click &ldquo;Submit&rdquo; to launch an agent run.
                        </td>
                      </tr>
                    ) : (
                      runs.map((r) => {
                        const st = shortStatus(r.status);
                        return (
                          <tr
                            key={r.runId}
                            onClick={() => void loadRunDetail(r.runId)}
                            className="hover:bg-slate-800/50 cursor-pointer transition"
                          >
                            <td className="px-4 py-2.5 text-indigo-300">{r.runId.slice(0, 12)}…</td>
                            <td className="px-4 py-2.5 text-slate-200">
                              {r.agentType}
                              <span className="text-slate-500">@{r.workflowVersion || "v1"}</span>
                            </td>
                            <td className="px-4 py-2.5">
                              <span
                                className={`px-2 py-0.5 rounded-full border text-[11px] ${
                                  STATUS_BADGE[st] ?? "bg-slate-800 text-slate-300 border-slate-700"
                                }`}
                              >
                                {st}
                              </span>
                            </td>
                            <td className="px-4 py-2.5 text-slate-300">
                              {r.currentSeq ?? 0}/{r.maxSteps ?? 100}
                            </td>
                            <td className="px-4 py-2.5 text-emerald-300">
                              ${(r.budgetUsdUsed ?? 0).toFixed(5)}
                            </td>
                            <td className="px-4 py-2.5 text-slate-400">
                              {r.waitingSignal
                                ? `wait:${r.waitingSignal}`
                                : r.forkedFromRun
                                  ? `fork@${r.forkedFromSeq}`
                                  : "-"}
                            </td>
                          </tr>
                        );
                      })
                    )}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
        )}

        {/* TIME-TRAVEL INSPECTOR TAB */}
        {tab === "inspector" && (
          <div className="space-y-6">
            {!detailRun ? (
              <div className="p-10 rounded-xl border border-slate-800 bg-slate-900/50 text-center text-slate-400">
                Select a run from the Dashboard to inspect its WAL Step Timeline, Call Tree, and CoW Fork controls.
              </div>
            ) : (
              <>
                <div className="p-5 rounded-xl border border-slate-800 bg-slate-900/60 flex flex-wrap items-center justify-between gap-4">
                  <div className="space-y-1">
                    <div className="flex items-center gap-2.5">
                      <span className="font-mono text-sm text-indigo-300">{detailRun.runId}</span>
                      <span
                        className={`px-2 py-0.5 rounded-full border text-xs font-mono ${
                          STATUS_BADGE[shortStatus(detailRun.status)] ?? ""
                        }`}
                      >
                        {shortStatus(detailRun.status)}
                      </span>
                    </div>
                    <div className="text-xs text-slate-400 font-mono">
                      {detailRun.agentType}@{detailRun.workflowVersion || "v1"} · Budget $
                      {(detailRun.budgetUsdUsed ?? 0).toFixed(6)} / $
                      {(detailRun.budgetUsdLimit ?? 1).toFixed(2)}
                      {detailRun.forkedFromRun &&
                        ` · Forked from ${detailRun.forkedFromRun.slice(0, 8)}@seq=${detailRun.forkedFromSeq}`}
                      {detailRun.overrideModel && ` · Override Model: ${detailRun.overrideModel}`}
                    </div>
                  </div>
                  <div className="flex items-center gap-2">
                    <button
                      onClick={() => selectedRunId && void loadRunDetail(selectedRunId)}
                      className="px-3 py-1.5 rounded-md border border-slate-700 hover:bg-slate-800 text-xs"
                    >
                      Refresh Trace
                    </button>
                    <button
                      onClick={async () => {
                        await api.cancelRun(detailRun.runId, true);
                        await loadRunDetail(detailRun.runId);
                      }}
                      className="px-3 py-1.5 rounded-md bg-rose-600/80 hover:bg-rose-600 text-white text-xs"
                    >
                      Cancel Tree
                    </button>
                  </div>
                </div>

                <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
                  {/* Step Timeline Waterfall */}
                  <div className="lg:col-span-2 rounded-xl border border-slate-800 bg-slate-900/60 overflow-hidden">
                    <div className="px-4 py-3 border-b border-slate-800 font-semibold text-sm flex items-center justify-between">
                      <span>WAL Step Timeline Waterfall ({detailEvents.length} events)</span>
                      <span className="text-xs text-slate-400 font-normal">
                        Click &ldquo;Fork Here&rdquo; to branch & override any step
                      </span>
                    </div>
                    <div className="divide-y divide-slate-800/80">
                      {detailEvents.map((ev) => {
                        const evType = shortEventType(ev.eventType);
                        const isTerminal =
                          evType === "RUN_COMPLETED" ||
                          evType === "RUN_FAILED" ||
                          evType === "RUN_CANCELED";
                        const barPct = Math.max(
                          6,
                          Math.min(100, Math.round(((ev.latencyMs ?? 1) / maxStepLatency) * 100))
                        );
                        const isExpanded = expandedSeq === ev.seq;
                        return (
                          <div key={ev.seq} className="p-4 space-y-2">
                            <div className="flex items-center justify-between gap-3">
                              <button
                                onClick={() => setExpandedSeq(isExpanded ? null : ev.seq)}
                                className="flex items-center gap-2.5 text-left"
                              >
                                <span className="font-mono text-xs px-1.5 py-0.5 rounded bg-slate-800 text-slate-300">
                                  #{ev.seq}
                                </span>
                                <span className="font-mono text-xs font-semibold text-indigo-300">
                                  {evType}
                                </span>
                                <span className="font-mono text-xs text-slate-300">
                                  {ev.stepName || "-"}
                                </span>
                              </button>
                              <div className="flex items-center gap-3 text-xs font-mono text-slate-400">
                                <span>{ev.latencyMs ?? 0}ms</span>
                                {(ev.promptTokens || ev.completionTokens) ? (
                                  <span>
                                    {ev.promptTokens ?? 0}→{ev.completionTokens ?? 0} tok
                                  </span>
                                ) : null}
                                {ev.costUsd ? (
                                  <span className="text-emerald-300">${ev.costUsd.toFixed(6)}</span>
                                ) : null}
                                {!isTerminal && (
                                  <button
                                    onClick={() => openForkModal(ev)}
                                    className="px-2 py-1 rounded bg-indigo-600/80 hover:bg-indigo-500 text-white text-[11px] flex items-center gap-1"
                                  >
                                    <GitBranch className="h-3 w-3" /> Fork Here
                                  </button>
                                )}
                              </div>
                            </div>
                            <div className="h-1.5 rounded-full bg-slate-800 overflow-hidden">
                              <div
                                className={`h-full rounded-full ${
                                  evType === "LLM_COMPLETED"
                                    ? "bg-indigo-500"
                                    : evType === "TOOL_COMPLETED"
                                      ? "bg-emerald-500"
                                      : evType === "RUN_FAILED"
                                        ? "bg-rose-500"
                                        : "bg-violet-500"
                                }`}
                                style={{ width: `${barPct}%` }}
                              />
                            </div>
                            {isExpanded && (
                              <pre className="p-3 rounded-lg bg-slate-950 border border-slate-800 text-xs font-mono text-slate-300 overflow-x-auto">
                                {prettyJson(ev.payloadJson)}
                              </pre>
                            )}
                          </div>
                        );
                      })}
                    </div>
                  </div>

                  {/* Multi-Agent Tree & I/O */}
                  <div className="space-y-4">
                    <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-3">
                      <h3 className="text-sm font-semibold text-slate-200">
                        Multi-Agent Call Tree ({detailTree.length})
                      </h3>
                      <div className="space-y-2">
                        {detailTree.map((node) => {
                          const isCurrent = node.RunID === detailRun.runId;
                          const isChild = Boolean(node.ParentRunID);
                          return (
                            <button
                              key={node.RunID}
                              onClick={() => void loadRunDetail(node.RunID)}
                              className={`w-full text-left p-2.5 rounded-lg border text-xs font-mono transition ${
                                isCurrent
                                  ? "border-indigo-400 bg-indigo-500/10"
                                  : "border-slate-800 bg-slate-950/60 hover:border-slate-700"
                              } ${isChild ? "ml-3 w-[calc(100%-0.75rem)]" : ""}`}
                            >
                              <div className="flex items-center justify-between">
                                <span className="text-slate-200 truncate">
                                  {isChild ? "└─ " : ""}
                                  {node.AgentType}
                                </span>
                                <span className="text-[10px] text-slate-400">{node.Status}</span>
                              </div>
                              <div className="text-[11px] text-slate-500 mt-0.5">
                                {node.RunID.slice(0, 10)} · seq={node.CurrentSeq} · $
                                {node.BudgetUSDUsed.toFixed(5)}
                              </div>
                            </button>
                          );
                        })}
                      </div>
                    </div>

                    <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-2">
                      <h3 className="text-sm font-semibold text-slate-200">Run Output / Error</h3>
                      <pre className="p-3 rounded-lg bg-slate-950 border border-slate-800 text-xs font-mono text-slate-300 overflow-x-auto max-h-64">
                        {detailRun.errorMessage
                          ? detailRun.errorMessage
                          : prettyJson(detailRun.outputJson)}
                      </pre>
                    </div>
                  </div>
                </div>
              </>
            )}
          </div>
        )}

        {/* HUMAN-IN-THE-LOOP APPROVAL INBOX TAB */}
        {tab === "inbox" && (
          <div className="space-y-4">
            <div className="flex items-center justify-between">
              <h2 className="text-lg font-semibold text-white">
                Human-in-the-Loop Approval Inbox ({inbox.length})
              </h2>
              <span className="text-xs text-slate-400">
                Suspended runs consume 0 Worker CPU / 0 RAM until signaled
              </span>
            </div>

            {inbox.length === 0 ? (
              <div className="p-10 rounded-xl border border-slate-800 bg-slate-900/50 text-center text-slate-400">
                No suspended runs waiting for human approval right now.
              </div>
            ) : (
              <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                {inbox.map((item) => (
                  <div
                    key={item.RunID}
                    className="p-5 rounded-xl border border-violet-500/30 bg-slate-900/70 space-y-3"
                  >
                    <div className="flex items-center justify-between">
                      <div>
                        <div className="font-semibold text-white">
                          {item.AgentType}@{item.WorkflowVersion}
                        </div>
                        <div className="text-xs font-mono text-slate-400">{item.RunID}</div>
                      </div>
                      <span className="px-2 py-0.5 rounded-full text-xs font-mono bg-violet-500/20 text-violet-300 border border-violet-500/40">
                        {item.WaitingSignal || "human_approval"}
                      </span>
                    </div>
                    <pre className="p-2.5 rounded-lg bg-slate-950 border border-slate-800 text-xs font-mono text-slate-300 overflow-x-auto">
                      {JSON.stringify(item.InputPayload ?? {}, null, 2)}
                    </pre>
                    <input
                      type="text"
                      placeholder="Reviewer comment (optional)…"
                      value={comments[item.RunID] ?? ""}
                      onChange={(e) =>
                        setComments((prev) => ({ ...prev, [item.RunID]: e.target.value }))
                      }
                      className="w-full rounded-md bg-slate-950 border border-slate-700 px-3 py-1.5 text-sm text-slate-200"
                    />
                    <div className="flex items-center gap-2 pt-1">
                      <button
                        onClick={() => void handleApproval(item, true)}
                        className="flex-1 py-2 rounded-md bg-emerald-600 hover:bg-emerald-500 text-white text-sm font-medium flex items-center justify-center gap-1.5"
                      >
                        <CheckCircle2 className="h-4 w-4" /> Approve
                      </button>
                      <button
                        onClick={() => void handleApproval(item, false)}
                        className="flex-1 py-2 rounded-md bg-rose-600/80 hover:bg-rose-600 text-white text-sm font-medium flex items-center justify-center gap-1.5"
                      >
                        <XCircle className="h-4 w-4" /> Reject
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
      </main>

      {/* FORK & TIME-TRAVEL DIFF MODAL */}
      {forkTargetEvent && detailRun && (
        <div className="fixed inset-0 z-50 bg-black/70 flex items-center justify-center p-4">
          <div className="w-full max-w-3xl rounded-xl border border-slate-700 bg-slate-900 p-6 space-y-4">
            <div className="flex items-center justify-between">
              <h3 className="text-lg font-semibold text-white flex items-center gap-2">
                <GitBranch className="h-5 w-5 text-indigo-400" />
                CoW Fork From Step #{forkTargetEvent.seq} ({forkTargetEvent.stepName})
              </h3>
              <button
                onClick={() => setForkTargetEvent(null)}
                className="text-slate-400 hover:text-white text-sm"
              >
                Close
              </button>
            </div>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
              <div>
                <label className="text-xs text-slate-400 block mb-1">Override LLM Model</label>
                <input
                  value={forkModel}
                  onChange={(e) => setForkModel(e.target.value)}
                  placeholder="e.g. gpt-4o"
                  className="w-full rounded-md bg-slate-950 border border-slate-700 px-3 py-1.5 text-sm font-mono"
                />
              </div>
              <div>
                <label className="text-xs text-slate-400 block mb-1">Override System Prompt</label>
                <input
                  value={forkPrompt}
                  onChange={(e) => setForkPrompt(e.target.value)}
                  placeholder="Optional system instruction override"
                  className="w-full rounded-md bg-slate-950 border border-slate-700 px-3 py-1.5 text-sm"
                />
              </div>
            </div>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
              <div>
                <label className="text-xs text-slate-400 block mb-1">Original Event Payload</label>
                <pre className="h-48 p-3 rounded-lg bg-slate-950 border border-slate-800 text-xs font-mono text-slate-400 overflow-auto">
                  {prettyJson(forkTargetEvent.payloadJson)}
                </pre>
              </div>
              <div>
                <label className="text-xs text-indigo-300 block mb-1">
                  Override Event Payload (JSON)
                </label>
                <textarea
                  value={forkPayloadDraft}
                  onChange={(e) => setForkPayloadDraft(e.target.value)}
                  className="w-full h-48 p-3 rounded-lg bg-slate-950 border border-indigo-500/50 text-xs font-mono text-slate-100"
                />
              </div>
            </div>
            <div className="flex justify-end gap-2">
              <button
                onClick={() => setForkTargetEvent(null)}
                className="px-4 py-2 rounded-md border border-slate-700 text-sm text-slate-300"
              >
                Cancel
              </button>
              <button
                onClick={() => void handleExecuteFork()}
                className="px-4 py-2 rounded-md bg-indigo-600 hover:bg-indigo-500 text-white text-sm font-medium"
              >
                Fork & Replay Branch
              </button>
            </div>
          </div>
        </div>
      )}

      {/* QUICK SUBMIT MODAL */}
      {showSubmit && (
        <div className="fixed inset-0 z-50 bg-black/70 flex items-center justify-center p-4">
          <div className="w-full max-w-md rounded-xl border border-slate-700 bg-slate-900 p-6 space-y-4">
            <h3 className="text-lg font-semibold text-white">Submit Agent Run</h3>
            <div className="space-y-3">
              <div>
                <label className="text-xs text-slate-400 block mb-1">Agent Type</label>
                <input
                  value={submitAgent}
                  onChange={(e) => setSubmitAgent(e.target.value)}
                  className="w-full rounded-md bg-slate-950 border border-slate-700 px-3 py-1.5 text-sm font-mono"
                />
              </div>
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="text-xs text-slate-400 block mb-1">Version</label>
                  <input
                    value={submitVersion}
                    onChange={(e) => setSubmitVersion(e.target.value)}
                    className="w-full rounded-md bg-slate-950 border border-slate-700 px-3 py-1.5 text-sm font-mono"
                  />
                </div>
                <div>
                  <label className="text-xs text-slate-400 block mb-1">Budget Limit ($)</label>
                  <input
                    value={submitBudget}
                    onChange={(e) => setSubmitBudget(e.target.value)}
                    className="w-full rounded-md bg-slate-950 border border-slate-700 px-3 py-1.5 text-sm font-mono"
                  />
                </div>
              </div>
              <div>
                <label className="text-xs text-slate-400 block mb-1">Input JSON</label>
                <textarea
                  value={submitInput}
                  onChange={(e) => setSubmitInput(e.target.value)}
                  rows={3}
                  className="w-full rounded-md bg-slate-950 border border-slate-700 px-3 py-1.5 text-xs font-mono"
                />
              </div>
            </div>
            <div className="flex justify-end gap-2">
              <button
                onClick={() => setShowSubmit(false)}
                className="px-4 py-2 rounded-md border border-slate-700 text-sm text-slate-300"
              >
                Cancel
              </button>
              <button
                onClick={() => void handleSubmitRun()}
                className="px-4 py-2 rounded-md bg-emerald-600 hover:bg-emerald-500 text-white text-sm font-medium"
              >
                Launch Run
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
