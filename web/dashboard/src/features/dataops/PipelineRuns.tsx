import { useState } from "react";
import { groups, number, Pages, ReportState, Status, useReport, when } from "./report";

type Run = {
  dag_id: string; dag_run_id: string; group: string; state: string; status: string;
  queued_at?: string; started_at?: string; run_after?: string; finished_at?: string;
  last_scheduling_decision_at?: string; wait_seconds?: number; airflow_url?: string;
};
type Signal = { id: string; status: string; heartbeat_at?: string };
type RunsReport = {
  checked_at: string; status: string; signals: Signal[]; runs: Run[]; has_more: boolean;
  active_status?: string; failed_status?: string; task_status?: string;
};
type Task = {
  task_id: string; map_index: number; state: string; try_number?: number; max_tries?: number;
  queue?: string; pool?: string; wait_seconds?: number; started_at?: string; finished_at?: string; log_url?: string;
};
type RunReport = {
  checked_at: string; status: string; run?: Run; tasks: Task[]; task_status?: string; has_more: boolean;
};

const labels: Record<string, string> = {
  airflow_api: "API Airflow", airflow_scheduler: "Scheduler", airflow_dag_processor: "Bộ nạp DAG",
};

function wait(seconds?: number) {
  if (seconds == null) return "—";
  return seconds < 60 ? `${number.format(seconds)} giây`
    : `${number.format(Math.floor(seconds / 60))} phút ${seconds % 60} giây`;
}

function RunDetail({ scope, run, revision }: { scope: string; run: Run; revision: number }) {
  const [offset, setOffset] = useState(0);
  const state = useReport<RunReport>("dataops/run", {
    scope_id: scope, dag_id: run.dag_id, run_id: run.dag_run_id, offset: String(offset),
  }, revision, 30_000);
  const report = state.report;
  const details = report?.run ?? run;
  return <section className="dataops-detail" aria-labelledby="dataops-run-details">
    <h4 id="dataops-run-details">Lượt chạy <code>{run.dag_run_id}</code></h4>
    <dl>
      <div><dt>DAG</dt><dd>{details.dag_id}</dd></div>
      <div><dt>Trạng thái Airflow</dt><dd><Status value={details.state} /></dd></div>
      <div><dt>Vào hàng đợi</dt><dd>{when(details.queued_at)}</dd></div>
      <div><dt>Thời gian chờ DAG</dt><dd>{wait(details.wait_seconds)}</dd></div>
      <div><dt>Bắt đầu</dt><dd>{when(details.started_at)}</dd></div>
      <div><dt>Kết thúc</dt><dd>{when(details.finished_at)}</dd></div>
      <div><dt>Lập lịch gần nhất</dt><dd>{when(details.last_scheduling_decision_at)}</dd></div>
    </dl>
    {details.airflow_url && <a href={details.airflow_url} target="_blank" rel="noreferrer">Mở lượt chạy trong Airflow</a>}
    <ReportState loading={state.loading} error={state.error} />
    {report && report.status !== "OK" && <p role="status">Chi tiết Airflow · <Status value={report.task_status ?? report.status} /></p>}
    {report?.status === "OK" && !report.tasks.length && <p role="status">Chưa có task được ghi nhận.</p>}
    {!!report?.tasks.length && <div className="dataops-table">
      <table aria-label="Task trong lượt chạy">
        <thead><tr><th scope="col">Task</th><th scope="col">Trạng thái</th><th scope="col">Lần thử</th>
          <th scope="col">Thời gian chờ</th><th scope="col">Queue / pool</th><th scope="col">Log</th></tr></thead>
        <tbody>{report.tasks.map((task) => <tr key={`${task.task_id}-${task.map_index}`}>
          <th scope="row">{task.task_id}{task.map_index >= 0 && ` [${task.map_index}]`}</th>
          <td><Status value={task.state} /></td>
          <td>{task.try_number ?? "—"}</td><td>{wait(task.wait_seconds)}</td>
          <td>{task.queue ?? "—"}<small>{task.pool}</small></td>
          <td>{task.log_url && (task.try_number ?? 0) > 0
            ? <a href={task.log_url} target="_blank" rel="noreferrer">Mở log Airflow</a> : "—"}</td>
        </tr>)}</tbody>
      </table>
    </div>}
    <Pages offset={offset} step={100} hasMore={report?.has_more ?? false} onChange={setOffset} />
  </section>;
}

export function PipelineRuns({ scope, revision }: { scope: string; revision: number }) {
  const [group, setGroup] = useState("");
  const [hours, setHours] = useState("24");
  const [offset, setOffset] = useState(0);
  const [selected, select] = useState<Run>();
  const state = useReport<RunsReport>("dataops/runs", {
    scope_id: scope, hours, offset: String(offset), ...(group ? { group } : {}),
  }, revision, 30_000);
  const report = state.report;
  return <section className="dataops-audit" aria-labelledby="dataops-runs">
    <header className="dataops-heading"><h3 id="dataops-runs">Lượt chạy Airflow</h3></header>
    <div className="dataops-filters">
      <label>Nhóm pipeline<select value={group} onChange={(event) => { setGroup(event.target.value); setOffset(0); select(undefined); }}>
        <option value="">Tất cả</option>
        {Object.entries(groups).map(([id, label]) => <option key={id} value={id}>{label}</option>)}
      </select></label>
      <label>Thời gian xem lỗi<select value={hours} onChange={(event) => { setHours(event.target.value); setOffset(0); select(undefined); }}>
        <option value="6">6 giờ</option><option value="24">24 giờ</option><option value="168">7 ngày</option>
      </select></label>
    </div>
    <ReportState loading={state.loading} error={state.error} />
    {report && <>
      <p>Kiểm tra lúc {when(report.checked_at)} · UTC+7</p>
      <ul className="dataops-signals">{report.signals.map((item) => <li key={item.id}>
        <strong>{labels[item.id] ?? item.id}</strong> <Status value={item.status} />
        {item.heartbeat_at && <small>Heartbeat · {when(item.heartbeat_at)}</small>}
      </li>)}</ul>
      {report.status !== "OK" && <p role="status">Tín hiệu theo dõi · <Status value={report.status} /></p>}
      {report.task_status && report.task_status !== "OK" && <p role="status">Dữ liệu task · <Status value={report.task_status} /></p>}
      {report.active_status && report.active_status !== "OK" && <p role="status">Lượt chưa kết thúc · <Status value={report.active_status} /></p>}
      {report.failed_status && report.failed_status !== "OK" && <p role="status">Lượt thất bại · <Status value={report.failed_status} /></p>}
      {!report.runs.length && (report.status === "OK" || (report.active_status === "OK" && report.failed_status === "OK")) &&
        <p role="status">Không có lượt chưa kết thúc hoặc thất bại trên trang này.</p>}
      {!!report.runs.length && <div className="dataops-table">
        <table aria-labelledby="dataops-runs">
          <thead><tr><th scope="col">DAG và lượt chạy</th><th scope="col">Trạng thái</th>
            <th scope="col">Bắt đầu</th><th scope="col">Thời gian chờ DAG</th></tr></thead>
          <tbody>{report.runs.map((run) => <tr key={`${run.dag_id}/${run.dag_run_id}`}>
            <th scope="row"><button type="button" className="dataops-text-button" onClick={() => select(run)}>{run.dag_id}
              <small>{run.dag_run_id}</small></button></th>
            <td><Status value={run.status} />{run.status !== run.state && <small>Airflow ghi · {run.state}</small>}</td>
            <td>{when(run.started_at ?? run.run_after)}</td><td>{wait(run.wait_seconds)}</td>
          </tr>)}</tbody>
        </table>
      </div>}
      <Pages offset={offset} step={100} hasMore={report.has_more} onChange={(value) => { setOffset(value); select(undefined); }} />
      {selected && <RunDetail key={`${selected.dag_id}/${selected.dag_run_id}`} scope={scope} run={selected} revision={revision} />}
    </>}
  </section>;
}
