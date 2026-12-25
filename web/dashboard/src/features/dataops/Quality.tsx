import { useState } from "react";
import { number, Pages, ReportState, Status, useReport, when } from "./report";

type Check = {
  pipeline_run_id: string; check_phase: string; dataset_id: string; source_id?: string; job_name?: string;
  run_status?: string; orchestrator_run_id?: string; code_git_sha?: string; config_hash?: string;
  run_started_at?: string; rule_id: string; rule_version: string; scope_key: string; severity: string; status: string;
  observed_value_json?: string; expected_value_json?: string; failed_row_count?: number | null;
  snapshot_table?: string; snapshot_id?: string; checked_at: string; values_truncated: boolean;
};
type QualityReport = {
  checked_at: string; window_start: string; status: string; has_more: boolean; results: Check[];
  options: Partial<Record<"dataset" | "source" | "pipeline", string[]>>; options_truncated?: boolean;
  summary?: {
    check_count: number; passed_checks: number; warning_checks: number; rejected_checks: number;
    blocked_checks: number; other_failed_checks: number; skipped_checks: number;
    checks_with_row_count: number; failed_row_count: number | null;
  } | null;
};

function severity(value: string) {
  return ({ fatal: "Chặn công bố", reject: "Từ chối dòng", warning: "Cảnh báo", info: "Thông tin" })[value] ?? value;
}

function checkId(item: Check) {
  return JSON.stringify([item.pipeline_run_id, item.check_phase, item.dataset_id, item.rule_id, item.rule_version, item.scope_key]);
}

function CheckDetail({ item, onSnapshot }: { item: Check; onSnapshot: (table: string, snapshot: string) => void }) {
  return <section className="dataops-detail" aria-labelledby="dataops-quality-detail">
    <h4 id="dataops-quality-detail">Rule <code>{item.rule_id}</code></h4>
    <dl>
      <div><dt>Phiên bản rule</dt><dd>{item.rule_version}</dd></div>
      <div><dt>Mức nghiêm trọng</dt><dd>{severity(item.severity)}</dd></div>
      <div><dt>Phase</dt><dd>{item.check_phase}</dd></div>
      <div><dt>Phạm vi rule</dt><dd>{item.scope_key}</dd></div>
      <div><dt>Lượt xử lý</dt><dd>{item.pipeline_run_id}</dd></div>
      <div><dt>Pipeline</dt><dd>{item.job_name ?? "—"}</dd></div>
      <div><dt>Trạng thái lượt xử lý</dt><dd><Status value={item.run_status ?? "UNKNOWN"} /></dd></div>
      <div><dt>Bắt đầu xử lý</dt><dd>{when(item.run_started_at)}</dd></div>
      <div><dt>Mã lượt điều phối</dt><dd>{item.orchestrator_run_id ?? "—"}</dd></div>
      <div><dt>Snapshot</dt><dd>{item.snapshot_table && item.snapshot_id
        ? <button type="button" className="dataops-text-button" onClick={() => onSnapshot(item.snapshot_table!, item.snapshot_id!)}>
          {item.snapshot_table} · {item.snapshot_id} · Truy xuất nguồn gốc
        </button> : "Chưa ghi snapshot"}</dd></div>
    </dl>
    <div className="dataops-quality-values">
      <div><strong>Giá trị đo</strong><pre>{item.observed_value_json ?? "Chưa có số liệu"}</pre></div>
      <div><strong>Ngưỡng / kỳ vọng</strong><pre>{item.expected_value_json ?? "Chưa có số liệu"}</pre></div>
    </div>
    {item.values_truncated && <p>Giá trị quá dài được rút gọn ở 4.096 ký tự.</p>}
  </section>;
}

export function Quality({ scope, revision, onSnapshot }: {
  scope: string; revision: number; onSnapshot: (table: string, snapshot: string) => void;
}) {
  const [days, setDays] = useState("7");
  const [filters, setFilters] = useState({ dataset: "", source: "", pipeline: "" });
  const [applied, apply] = useState(filters);
  const [offset, setOffset] = useState(0);
  const [selected, select] = useState("");
  const state = useReport<QualityReport>("dataops/quality", {
    scope_id: scope, days, offset: String(offset), ...Object.fromEntries(Object.entries(applied).filter(([, value]) => value)),
  }, revision);
  const report = state.report;
  const summary = report?.summary;
  const check = report?.results.find((item) => checkId(item) === selected);
  const labels = { dataset: "Dataset", source: "Nguồn", pipeline: "Pipeline" };
  return <section className="dataops-audit" aria-labelledby="dataops-quality">
    <header className="dataops-heading"><h3 id="dataops-quality">Chất lượng dữ liệu</h3></header>
    <form className="dataops-filters" onSubmit={(event) => {
      event.preventDefault(); apply(filters); setOffset(0); select("");
    }}>
      <label>Khoảng thời gian<select value={days} onChange={(event) => { setDays(event.target.value); setOffset(0); select(""); }}>
        <option value="7">7 ngày</option><option value="30">30 ngày</option>
      </select></label>
      {(Object.keys(labels) as (keyof typeof labels)[]).map((field) => <label key={field}>{labels[field]}
        <input list={`quality-${field}`} value={filters[field]} maxLength={256} placeholder="Tất cả"
          onChange={(event) => setFilters({ ...filters, [field]: event.target.value })} />
        <datalist id={`quality-${field}`}>
          {(report?.options[field] ?? []).map((option) => <option key={option} value={option}>
            {option === "__unknown__" ? "Chưa ghi nguồn" : option}
          </option>)}
        </datalist>
      </label>)}
      <button type="submit">Áp dụng bộ lọc</button>
    </form>
    <ReportState loading={state.loading} error={state.error} />
    {report && <p>Audit từ {when(report.window_start)} đến {when(report.checked_at)} · UTC+7</p>}
    {report && report.status !== "OK" && <p role="status"><Status value={report.status} /></p>}
    {report?.options_truncated && <p>Có thể nhập chính xác tên ngoài danh sách gợi ý.</p>}
    {summary && <>
      <dl className="dataops-summary">
        <div><dt>Kết quả kiểm tra</dt><dd>{number.format(summary.check_count)}</dd></div>
        <div><dt>Đạt</dt><dd>{number.format(summary.passed_checks)}</dd></div>
        <div><dt>Cảnh báo</dt><dd>{number.format(summary.warning_checks)}</dd></div>
        <div><dt>Từ chối dòng</dt><dd>{number.format(summary.rejected_checks)}</dd></div>
        <div><dt>Chặn công bố</dt><dd>{number.format(summary.blocked_checks)}</dd></div>
        <div><dt>Lỗi khác</dt><dd>{number.format(summary.other_failed_checks)}</dd></div>
        <div><dt>Bỏ qua</dt><dd>{number.format(summary.skipped_checks)}</dd></div>
        <div><dt>Lượt dòng vi phạm</dt><dd>{summary.failed_row_count == null
          ? "Chưa có số liệu" : number.format(summary.failed_row_count)}</dd></div>
      </dl>
      <p>{number.format(summary.checks_with_row_count)} kết quả có số dòng. Một dòng có thể vi phạm nhiều rule.</p>
    </>}
    {!!report?.results.length && <div className="dataops-table">
      <table aria-labelledby="dataops-quality">
        <thead><tr><th scope="col">Rule / dataset</th><th scope="col">Kết quả</th><th scope="col">Mức nghiêm trọng</th>
          <th scope="col">Dòng vi phạm</th><th scope="col">Kiểm tra</th></tr></thead>
        <tbody>{report.results.map((item) => <tr key={checkId(item)}>
          <th scope="row"><button type="button" className="dataops-text-button" onClick={() => select(checkId(item))}>
            {item.rule_id}<small>{item.dataset_id}</small></button></th>
          <td><Status value={item.status} /></td><td>{severity(item.severity)}</td>
          <td>{item.failed_row_count == null ? "—" : number.format(item.failed_row_count)}</td>
          <td>{when(item.checked_at)}</td>
        </tr>)}</tbody>
      </table>
    </div>}
    <Pages offset={offset} step={50} hasMore={report?.has_more ?? false} onChange={(value) => { setOffset(value); select(""); }} />
    {check && <CheckDetail item={check} onSnapshot={onSnapshot} />}
  </section>;
}
