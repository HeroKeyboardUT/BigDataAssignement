import clsx from "clsx";
import { CheckCircle2, ChevronRight, CircleAlert, CircleX, ExternalLink, Inbox, Loader2, RotateCw } from "lucide-react";
import { useEffect, useMemo, useState, type ReactNode } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { DecisionBadge } from "../components/AssessmentView";
import { GradeChip } from "../components/charts";
import { Card, ErrorBox, PageHeader, Segmented } from "../components/ui";
import type { Decision, Grade } from "../lib/api";
import { compact, num, pct } from "../lib/format";

// ---- API shapes (src/hcdw/api/ingest.py, src/hcdw/worker.py) --------------------------------------
type BatchStatus = "received" | "processing" | "published" | "rejected";
type RunStatus = "published" | "rejected" | "failed";
type Row = Record<string, unknown>;

interface PipelineStatus {
  engine: string;
  mode: string;
  reload_on_publish: boolean;
  worker: { alive: boolean; state?: string; batch_id?: string };
  batches: Record<BatchStatus, number>;
}
interface Batch {
  batch_id: string;
  received_at: string;
  origin: string;
  status: BatchStatus;
  run_id: string | null;
  reason: string | null;
  files: { source: string; file: string; format: string; rows: number }[];
}
interface RunSummary {
  run_id: string;
  batch_id: string;
  engine: string;
  mode?: string;
  status: RunStatus;
  reason: string | null;
  started_at: string;
  duration_sec: number;
  delivered: Record<string, number>;
}
interface Check { name: string; passed: boolean; detail: string }
interface Run extends RunSummary {
  mode_note?: string;
  batches: string[];
  affected?: { customers: number; bureau_credits: number };
  stages?: { name: string; sec: number }[];
  counts?: {
    extracted?: Record<string, number> | null;
    lake?: { bronze?: Record<string, number> } | null;
    cleaned_applications?: number | null;
    loaded?: Record<string, number> | null;
  };
  scoring?: { scored: boolean; reason?: string; scope?: string; scope_reason?: string; n_scored?: number } | null;
  quality?: { passed: boolean; checks: Check[] };
  quarantine?: Record<string, { reasons: Record<string, number>; sample: Row[] }>;
  samples?: { delivered?: Record<string, Row[]>; warehouse?: { application?: Row[]; assessment?: Row[]; rule_hits?: Row[] } };
}

/** GET polled every `ms` (no cache: this page shows live state). */
function usePoll<T>(url: string | null, ms = 3000): { data?: T; error?: string } {
  const [state, setState] = useState<{ data?: T; error?: string }>({});
  useEffect(() => {
    if (!url) return;
    let live = true;
    setState({});
    const load = () =>
      fetch(url)
        .then(async (r) => {
          if (!r.ok) throw new Error((await r.json().catch(() => ({})))?.detail ?? `${r.status} ${r.statusText}`);
          return r.json() as Promise<T>;
        })
        .then((data) => live && setState({ data }))
        .catch((e: Error) => live && setState((s) => ({ data: s.data, error: e.message })));
    load();
    const id = window.setInterval(load, ms);
    return () => { live = false; window.clearInterval(id); };
  }, [url, ms]);
  return state;
}

// ---- small helpers -----------------------------------------------------------------------------------
const sum = (d?: Record<string, number> | null) => (d ? Object.values(d).reduce((a, b) => a + (b ?? 0), 0) : 0);
function clock(iso?: string): string {
  if (!iso) return "–";
  const d = new Date(iso);
  const time = d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  return d.toDateString() === new Date().toDateString() ? time : `${d.toLocaleDateString()} ${time}`;
}
function ago(iso?: string): string {
  if (!iso) return "";
  const s = (Date.now() - new Date(iso).getTime()) / 1000;
  if (s < 60) return "just now";
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86400) return `${Math.floor(s / 3600)} h ago`;
  return new Date(iso).toLocaleDateString();
}
const plural = (n: number, word: string) => `${compact(n)} ${word}${n === 1 ? "" : word.endsWith("ch") ? "es" : "s"}`;
const secs = (v?: number) => (v === undefined ? "–" : v < 10 ? `${v.toFixed(1)}s` : `${Math.round(v)}s`);

/** Stages grouped into the four phases a reader follows; colours are shared by the stepper and the time bar. */
const PHASES = [
  { key: "ingest", label: "Ingest", bar: "bg-accent/45", stages: ["copy", "affected", "extract", "lake_spark_start", "lake_bronze"] },
  { key: "build", label: "Build", bar: "bg-accent", stages: ["aggregate", "lake_silver", "lake_gold", "contract", "clean", "load"] },
  { key: "score", label: "Score", bar: "bg-highlight", stages: ["score"] },
  { key: "publish", label: "Publish", bar: "bg-good", stages: ["quality"] },
] as const;
const STAGE_LABEL: Record<string, string> = {
  copy: "Copy warehouse", affected: "Affected customers", extract: "Extract", lake_spark_start: "Spark start",
  lake_bronze: "Bronze", aggregate: "Aggregate", lake_silver: "Silver", lake_gold: "Gold", contract: "Contract",
  clean: "Clean", load: "Load", score: "Score", quality: "Quality checks",
};
const phaseOf = (stage: string) => PHASES.find((p) => (p.stages as readonly string[]).includes(stage));

// ---- page ----------------------------------------------------------------------------------------------
/** Pipeline (/pipeline): batches received by the ingest door and what the worker did with each. */
export default function Pipeline() {
  const [params, setParams] = useSearchParams();
  const status = usePoll<PipelineStatus>("/api/pipeline/status");
  const runs = usePoll<RunSummary[]>("/api/pipeline/runs?limit=40");
  const batches = usePoll<Batch[]>("/api/ingest?limit=60");
  const selected = params.get("run") ?? runs.data?.[0]?.run_id ?? null;
  const run = usePoll<Run>(selected ? `/api/pipeline/runs/${selected}` : null, 15000);
  const byBatch = useMemo(() => new Map((batches.data ?? []).map((b) => [b.batch_id, b])), [batches.data]);
  const waiting = (batches.data ?? []).filter((b) => b.status === "received" || b.status === "processing");
  const s = status.data;

  return (
    <div className="space-y-5">
      <PageHeader title="Pipeline">{s && <WorkerBadge s={s} />}</PageHeader>
      {(status.error || runs.error || batches.error) && <ErrorBox message={(status.error ?? runs.error ?? batches.error)!} />}

      <div className="grid items-start gap-5 lg:grid-cols-[minmax(300px,360px)_1fr]">
        <section className="card overflow-hidden lg:sticky lg:top-20" aria-label="Batches">
          <header className="flex items-center justify-between border-b border-line px-4 py-3">
            <p className="card-title">Batches</p>
            {s && (
              <p className="num text-xs text-ink-3">
                {num(s.batches.published)} published · {num(s.batches.rejected)} rejected
              </p>
            )}
          </header>
          <ul className="max-h-[72vh] divide-y divide-line overflow-y-auto">
            {waiting.map((b) => <WaitingItem key={b.batch_id} b={b} />)}
            {(runs.data ?? []).map((r) => (
              <RunItem key={r.run_id} r={r} origin={byBatch.get(r.batch_id)?.origin} active={r.run_id === selected}
                onSelect={() => setParams({ run: r.run_id })} />
            ))}
            {runs.data && runs.data.length === 0 && waiting.length === 0 && (
              <li className="flex flex-col items-center gap-2 px-4 py-10 text-center text-sm text-ink-3">
                <Inbox className="h-6 w-6" aria-hidden />
                No batch yet. Send files to <code>POST /api/ingest</code> or run <code>hcdw ingest</code>.
              </li>
            )}
          </ul>
        </section>

        <div className="min-w-0">
          {run.data ? <RunDetail run={run.data} batch={byBatch.get(run.data.batch_id)} reloadOnPublish={s?.reload_on_publish} />
            : run.error ? <ErrorBox message={run.error} />
            : selected || !runs.data ? <div className="card h-96 animate-pulse" />
            : <Card title="No run yet"><p className="text-sm text-ink-2">Runs appear here once the worker has processed a batch.</p></Card>}
        </div>
      </div>
    </div>
  );
}

function WorkerBadge({ s }: { s: PipelineStatus }) {
  const w = s.worker;
  const busy = w.alive && w.state === "processing";
  return (
    <div className="flex flex-wrap items-center gap-2 text-[13px]">
      <span className={clsx("pill", w.alive ? "pill-ok" : "pill-bad")}>
        {busy ? <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden />
          : <span className={clsx("h-2 w-2 rounded-full", w.alive ? "bg-good" : "bg-bad")} aria-hidden />}
        {busy ? "Worker busy" : w.alive ? "Worker online" : "Worker offline"}
      </span>
      <span className="pill pill-neutral">{s.engine} · {s.mode}</span>
      {!w.alive && <span className="text-xs text-ink-3">start it: <code>hcdw worker</code></span>}
    </div>
  );
}

function WaitingItem({ b }: { b: Batch }) {
  return (
    <li className="flex gap-3 bg-highlight-soft/40 px-4 py-3">
      <Loader2 className="mt-0.5 h-4 w-4 shrink-0 animate-spin text-ink-2" aria-hidden />
      <div className="min-w-0 text-[13px]">
        <p className="font-semibold text-ink">{b.status === "processing" ? "Processing…" : "Waiting for the worker"}</p>
        <p className="num text-ink-3">{clock(b.received_at)} · {b.origin} · {plural(b.files.length, "file")} · {plural(b.files.reduce((a, f) => a + f.rows, 0), "row")}</p>
      </div>
    </li>
  );
}

const RUN_LOOK: Record<RunStatus, { icon: typeof CheckCircle2; cls: string; word: string }> = {
  published: { icon: CheckCircle2, cls: "text-good", word: "Published" },
  rejected: { icon: CircleX, cls: "text-bad", word: "Rejected" },
  failed: { icon: RotateCw, cls: "text-highlight", word: "Failed, will retry" },
};

function RunItem({ r, origin, active, onSelect }: { r: RunSummary; origin?: string; active: boolean; onSelect: () => void }) {
  const ok = r.status === "published";
  const look = RUN_LOOK[r.status] ?? RUN_LOOK.rejected;
  const Icon = look.icon;
  return (
    <li>
      <button onClick={onSelect} aria-current={active}
        className={clsx("flex w-full gap-3 px-4 py-3 text-left transition", active ? "bg-accent-soft" : "hover:bg-raised/60")}>
        <Icon className={clsx("mt-0.5 h-4 w-4 shrink-0", look.cls)} aria-hidden />
        <span className="sr-only">{look.word}.</span>
        <div className="min-w-0 flex-1 text-[13px]">
          <div className="flex items-baseline justify-between gap-2">
            <p className="font-semibold text-ink">{clock(r.started_at)} <span className="font-normal text-ink-3">· {ago(r.started_at)}</span></p>
            <span className="num shrink-0 text-ink-2">{secs(r.duration_sec)}</span>
          </div>
          <p className="num truncate text-ink-3">
            {[r.mode, r.engine, origin].filter(Boolean).join(" · ")}{ok ? ` · +${plural(sum(r.delivered), "row")}` : ""}
          </p>
          {!ok && r.reason && <p className={clsx("mt-0.5 line-clamp-2 text-xs", r.status === "failed" ? "text-ink-2" : "text-bad")}>{r.reason}</p>}
        </div>
        <ChevronRight className={clsx("mt-0.5 h-4 w-4 shrink-0", active ? "text-accent-ink" : "text-ink-3")} aria-hidden />
      </button>
    </li>
  );
}

// ---- one run -------------------------------------------------------------------------------------------
type Tab = "delivered" | "warehouse" | "quality";

function RunDetail({ run, batch, reloadOnPublish }: { run: Run; batch?: Batch; reloadOnPublish?: boolean }) {
  const [tab, setTab] = useState<Tab>("delivered");
  const stages = (run.stages ?? []).filter((st) => st.name !== "lake" && phaseOf(st.name));
  const failedChecks = run.quality?.checks.filter((c) => !c.passed) ?? [];
  const nFiles = Object.keys(run.delivered ?? {}).length;
  const ok = run.status === "published";

  return (
    <div className="space-y-5">
      <Card>
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div className="min-w-0">
            <h2 className="text-[19px] font-bold text-ink">
              Batch received {clock(batch?.received_at ?? run.started_at)}{batch ? ` via ${batch.origin}` : ""}
            </h2>
            <p className="num mt-0.5 text-[13px] text-ink-2">
              {plural(nFiles, "file")} · {plural(sum(run.delivered), "row")} · engine {run.engine} · {run.mode ?? "backfill"}
              {run.affected ? ` · ${plural(run.affected.customers, "customer")} affected` : ""}
            </p>
            <p className="mt-1 truncate font-mono text-[11px] text-ink-3" title={`run ${run.run_id} · batch ${run.batch_id}`}>
              {run.batch_id}
            </p>
          </div>
          <OutcomePill status={run.status} />
        </div>

        {run.mode_note && <p className="callout mt-4 text-[13px] text-ink-2">{run.mode_note}</p>}
        {!ok && run.reason && <div className="mt-4"><ErrorBox message={run.reason} /></div>}

        <PhaseStepper run={run} stages={stages} failedChecks={failedChecks.length} />
        <TimeBar stages={stages} total={run.duration_sec} />
      </Card>

      <Outcome run={run} reloadOnPublish={reloadOnPublish} />

      {run.quarantine && Object.keys(run.quarantine).length > 0 && (
        <Card title="Quarantined rows" actions={<span className="text-xs text-ink-3">
          {ok ? "refused by the shared data rules; the rest of the batch went on" : "refused by the shared data rules"}</span>}>
          <div className="flex flex-wrap gap-2">
            {Object.entries(run.quarantine).flatMap(([table, q]) => Object.entries(q.reasons).map(([reason, n]) => (
              <span key={table + reason} className="pill pill-warn"><b className="num">{num(n)}</b> {table} · <code>{reason}</code></span>
            )))}
          </div>
          <div className="mt-3 space-y-2">
            {Object.entries(run.quarantine).map(([table, q]) => <DataTable key={table} rows={q.sample} caption={table} />)}
          </div>
        </Card>
      )}

      <Card actions={
        <Segmented<Tab> ariaLabel="Run data" value={tab} onChange={setTab} options={[
          { value: "delivered", label: `Delivered (${nFiles})` },
          { value: "warehouse", label: "In the warehouse" },
          { value: "quality", label: run.quality ? `Quality ${run.quality.checks.length - failedChecks.length}/${run.quality.checks.length}` : "Quality" },
        ]} />} title="Data">
        {tab === "delivered" && <Delivered run={run} batch={batch} />}
        {tab === "warehouse" && <InWarehouse run={run} />}
        {tab === "quality" && <Quality run={run} />}
      </Card>
    </div>
  );
}

function OutcomePill({ status }: { status: RunStatus }) {
  if (status === "published") return <span className="pill pill-ok px-3 py-1 text-[13px]"><CheckCircle2 className="h-4 w-4" aria-hidden /> Published</span>;
  return <span className="pill pill-bad px-3 py-1 text-[13px]"><CircleAlert className="h-4 w-4" aria-hidden /> {status === "failed" ? "Failed, will retry" : "Rejected"}</span>;
}

function PhaseStepper({ run, stages, failedChecks }: { run: Run; stages: { name: string; sec: number }[]; failedChecks: number }) {
  const ran = new Set(stages.map((s) => phaseOf(s.name)?.key));
  const ok = run.status === "published";
  // Where it stopped: Publish when the checks failed, else the first phase that did not finish (the run log
  // keeps the stages that ran before the error); unknown when the log has no stage at all.
  const stopped = ok || (!stages.length && !failedChecks) ? null
    : failedChecks > 0 ? "publish" : PHASES.find((p) => !ran.has(p.key))?.key ?? "publish";
  // What each phase really read: backfill reads every batch again, incremental only the new one.
  const read = run.counts?.lake?.bronze ? sum(run.counts.lake.bronze) : sum(run.counts?.extracted);
  const incremental = run.mode === "incremental";
  const apps = run.counts?.cleaned_applications;
  const detail: Record<string, ReactNode> = {
    ingest: incremental
      ? `${plural(sum(run.delivered), "new row")} · ${plural(run.affected?.customers ?? 0, "customer")}`
      : `${plural(read || sum(run.delivered), "row")} read · ${plural(run.batches.length, "batch")}`,
    build: incremental
      ? `aggregates for ${plural(run.affected?.customers ?? 0, "customer")} · dw rebuilt`
      : apps != null ? `${compact(apps)} applications rebuilt` : "–",
    score: !run.scoring ? "–" : run.scoring.scored
      ? `${compact(run.scoring.n_scored)} graded (${run.scoring.scope === "affected" ? "affected only" : "all"})` : "skipped: no model",
    publish: run.quality ? `${run.quality.checks.length - failedChecks}/${run.quality.checks.length} checks` : "–",
  };
  return (
    <ol className="mt-5 grid grid-cols-2 gap-2 sm:grid-cols-4">
      {PHASES.map((p, i) => {
        const sec = stages.filter((s) => phaseOf(s.name)?.key === p.key).reduce((a, s) => a + s.sec, 0);
        const isStop = stopped === p.key;
        const done = ran.has(p.key) && !isStop;
        const skipped = !ran.has(p.key) && !isStop;
        return (
          <li key={p.key} className={clsx("relative rounded-xl border-[1.5px] px-3 py-2.5",
            isStop ? "border-bad/60 bg-bad-soft" : done ? "border-line bg-surface" : "border-dashed border-line opacity-60")}>
            <div className="flex items-center gap-2">
              <span className={clsx("h-2.5 w-2.5 rounded-full", isStop ? "bg-bad" : skipped ? "bg-line" : p.bar)} aria-hidden />
              <p className="text-[12px] font-semibold uppercase tracking-[0.06em] text-ink-2">{i + 1} · {p.label}</p>
            </div>
            <p className="num mt-1 text-[18px] font-bold text-ink">{done || (isStop && sec > 0) ? secs(sec) : "–"}</p>
            <p className="num text-[12px] text-ink-3">{isStop ? (run.status === "failed" ? "failed here" : "rejected here") : done ? detail[p.key] : "not reached"}</p>
          </li>
        );
      })}
    </ol>
  );
}

function TimeBar({ stages, total }: { stages: { name: string; sec: number }[]; total: number }) {
  const t = stages.reduce((a, s) => a + s.sec, 0) || 1;
  if (!stages.length) return null;
  return (
    <div className="mt-4">
      <div className="flex h-2.5 overflow-hidden rounded-full bg-raised" role="img" aria-label="Time per stage">
        {stages.map((s) => (
          <div key={s.name} className={clsx(phaseOf(s.name)?.bar, "border-r border-surface last:border-0")}
            style={{ width: `${(s.sec / t) * 100}%` }} title={`${STAGE_LABEL[s.name] ?? s.name}: ${s.sec.toFixed(2)}s`} />
        ))}
      </div>
      <div className="mt-2 flex flex-wrap gap-x-4 gap-y-1 text-[12px] text-ink-3">
        {stages.map((s) => (
          <span key={s.name} className="num inline-flex items-center gap-1.5">
            <span className={clsx("h-2 w-2 rounded-sm", phaseOf(s.name)?.bar)} aria-hidden />
            {STAGE_LABEL[s.name] ?? s.name} {s.sec.toFixed(1)}s
          </span>
        ))}
        <span className="num ml-auto">total {secs(total)}</span>
      </div>
    </div>
  );
}

/** What the warehouse concluded for the applications of this batch. */
function Outcome({ run, reloadOnPublish }: { run: Run; reloadOnPublish?: boolean }) {
  const assessments = run.samples?.warehouse?.assessment ?? [];
  const hits = run.samples?.warehouse?.rule_hits ?? [];
  if (run.status !== "published") return null;
  return (
    <Card title="Outcome" actions={<span className="text-xs text-ink-3">how the warehouse now grades this batch</span>}>
      {reloadOnPublish === false && assessments.length > 0 && (
        <p className="callout mb-3 text-[13px] text-ink-2">
          The other pages read the warehouse the API opened at start-up: restart <code>hcdw serve</code> (or run it
          with <code>--reload-on-publish</code>) to see this batch there.
        </p>
      )}
      {assessments.length === 0 ? (
        <p className="text-sm text-ink-3">
          {run.scoring && !run.scoring.scored ? `Not graded: ${run.scoring.reason}`
            : "This batch carries no new application (history rows only), or more than the run log keeps."}
        </p>
      ) : (
        <ul className="divide-y divide-line">
          {assessments.map((a) => {
            const id = a.application_id as number;
            const codes = hits.filter((h) => h.application_id === id).map((h) => String(h.rule_code));
            return (
              <li key={id} className="flex flex-wrap items-center gap-x-4 gap-y-2 py-2.5">
                <GradeChip grade={(a.final_grade as Grade) ?? null} />
                <Link to={`/applications-details?id=${id}`} className="num inline-flex items-center gap-1 text-[14px] font-semibold text-ink hover:text-accent-ink">
                  #{id} <ExternalLink className="h-3.5 w-3.5" aria-hidden />
                </Link>
                <DecisionBadge decision={a.decision as Decision} />
                <span className="num text-[13px] text-ink-2">PD <b className="text-ink">{pct(a.pd, 1)}</b></span>
                {a.recommended_credit != null && (
                  <span className="num text-[13px] text-ink-2">credit up to <b className="text-ink">{compact(a.recommended_credit)}</b></span>
                )}
                <span className="flex flex-wrap gap-1">
                  {codes.length ? codes.map((c) => <span key={c} className="pill pill-bad text-xs">{c}</span>)
                    : <span className="pill pill-neutral text-xs">no rule violated</span>}
                </span>
              </li>
            );
          })}
        </ul>
      )}
    </Card>
  );
}

function Delivered({ run, batch }: { run: Run; batch?: Batch }) {
  const files = Object.keys(run.samples?.delivered ?? {});
  const [file, setFile] = useState<string | null>(null);
  const current = file && files.includes(file) ? file : files[0];
  const meta = new Map((batch?.files ?? []).map((f) => [f.file, f]));
  if (!files.length) return <p className="text-sm text-ink-3">–</p>;
  return (
    <div className="space-y-3">
      <div className="flex flex-wrap gap-2">
        {files.map((f) => (
          <button key={f} className="chip" aria-pressed={f === current} onClick={() => setFile(f)}>
            {f.replace(/\.[^.]+$/, "")}
            <span className="rounded bg-raised px-1.5 py-0.5 text-[10px] uppercase text-ink-3">{meta.get(f)?.format ?? f.split(".").pop()}</span>
            <span className="num text-ink-3">{compact(run.delivered[f])}</span>
          </button>
        ))}
      </div>
      <DataTable rows={run.samples?.delivered?.[current] ?? []} caption={`first rows of ${current}, as delivered`} />
    </div>
  );
}

function InWarehouse({ run }: { run: Run }) {
  const w = run.samples?.warehouse;
  if (!w || !Object.values(w).some((rows) => rows?.length)) return <p className="text-sm text-ink-3">{run.status === "published" ? "Nothing of this batch to show." : "The batch was not published."}</p>;
  const app = w.application?.[0];
  return (
    <div className="space-y-4">
      <DataTable rows={w.assessment ?? []} caption="dw.fact_risk_assessment" />
      <DataTable rows={w.rule_hits ?? []} caption="dw.fact_rule_hit" />
      {app && <FieldList row={app} caption={`mart.v_application_wide · application ${app.application_id}`} />}
    </div>
  );
}

function Quality({ run }: { run: Run }) {
  const checks = run.quality?.checks ?? [];
  const failed = checks.filter((c) => !c.passed);
  if (!checks.length) return <p className="text-sm text-ink-3">The run stopped before the checks.</p>;
  return (
    <div className="space-y-3">
      {failed.length === 0
        ? <span className="pill pill-ok"><CheckCircle2 className="h-3.5 w-3.5" aria-hidden /> All {checks.length} checks passed</span>
        : failed.map((c) => <p key={c.name} className="flex gap-2 text-sm"><CircleAlert className="mt-0.5 h-4 w-4 shrink-0 text-bad" aria-hidden /><span><code>{c.name}</code> {c.detail}</span></p>)}
      <details>
        <summary className="cursor-pointer text-[13px] text-ink-2">Every check</summary>
        <ul className="mt-2 grid gap-x-6 gap-y-1 text-[12px] sm:grid-cols-2">
          {checks.map((c) => (
            <li key={c.name} className="flex gap-1.5">
              {c.passed ? <CheckCircle2 className="h-3.5 w-3.5 shrink-0 text-good" aria-hidden /> : <CircleX className="h-3.5 w-3.5 shrink-0 text-bad" aria-hidden />}
              <span className="text-ink-2"><code>{c.name}</code> <span className="text-ink-3">{c.detail}</span></span>
            </li>
          ))}
        </ul>
      </details>
    </div>
  );
}

const cell = (v: unknown) => (v === null || v === undefined || v === "" ? "–" : typeof v === "number" ? (Number.isInteger(v) ? String(v) : v.toFixed(4).replace(/0+$/, "").replace(/\.$/, "")) : String(v));

/** A few rows, every column, scrolling sideways. */
function DataTable({ rows, caption }: { rows: Row[]; caption: string }) {
  if (!rows.length) return null;
  const cols = Object.keys(rows[0]);
  return (
    <div>
      <p className="eyebrow mb-1">{caption} <span className="normal-case tracking-normal">· {rows.length} row(s), {cols.length} columns</span></p>
      <div className="overflow-x-auto rounded-lg border border-line">
        <table className="table whitespace-nowrap">
          <thead><tr>{cols.map((c) => <th key={c}>{c}</th>)}</tr></thead>
          <tbody>{rows.map((r, i) => <tr key={i}>{cols.map((c) => <td key={c} className="num">{cell(r[c])}</td>)}</tr>)}</tbody>
        </table>
      </div>
    </div>
  );
}

/** One wide row as field / value pairs (69 columns read better down than across). */
function FieldList({ row, caption }: { row: Row; caption: string }) {
  return (
    <div>
      <p className="eyebrow mb-1">{caption}</p>
      <dl className="grid gap-x-6 rounded-lg border border-line px-3 py-2 text-[12.5px] sm:grid-cols-2 xl:grid-cols-3">
        {Object.entries(row).map(([k, v]) => (
          <div key={k} className="flex justify-between gap-3 border-b border-line/60 py-1">
            <dt className="truncate text-ink-3">{k}</dt>
            <dd className="num truncate text-right text-ink">{cell(v)}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}
