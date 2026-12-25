import { useState } from "react";
import { Pages, ReportState, Status, useReport, when } from "./report";

export type LineageTarget =
  | { kind: "release" | "replay" | "event"; id: string }
  | { kind: "snapshot"; table: string; snapshot: string };

type AuditRun = {
  pipeline_run_id: string; job_name?: string; code_git_sha?: string; image_digest?: string;
  config_hash?: string; parameter_set_id?: string; orchestrator_run_id?: string;
  run_status?: string; run_started_at?: string; role: string; quality_status?: string;
};
type Snapshot = { table_name: string; snapshot_id: string; role: string; runs?: AuditRun[] };
type Edge = {
  root_position: number; lineage_edge_id: string; pipeline_run_id: string; input_kind: string;
  input_object_id?: string; input_source_id?: string; input_table?: string; input_snapshot_id?: string;
  output_table: string; output_snapshot_id: string; transform_role: string; mapping_version?: string; created_at?: string;
};
type LineageReport = {
  status: string; roots: Snapshot[]; edges: Edge[]; manifest_inputs?: Snapshot[]; event_revision?: number;
  has_more: boolean; audit_truncated?: boolean;
};

const kinds = { release: "Release Impact", replay: "Release Replay", event: "Sự kiện lũ", snapshot: "Snapshot" };

function targetName(target: LineageTarget) {
  return target.kind === "snapshot" ? `${target.table} · ${target.snapshot}` : `${kinds[target.kind]} · ${target.id}`;
}

function AuditDetails({ run }: { run: AuditRun }) {
  return <details>
    <summary>{run.job_name ?? "Lượt xử lý"} · <code>{run.pipeline_run_id}</code> · {run.role}</summary>
    <dl>
      <div><dt>Trạng thái</dt><dd><Status value={run.run_status ?? "UNKNOWN"} /></dd></div>
      <div><dt>Bắt đầu xử lý</dt><dd>{when(run.run_started_at)}</dd></div>
      <div><dt>Lượt điều phối</dt><dd>{run.orchestrator_run_id ?? "—"}</dd></div>
      <div><dt>Commit mã nguồn</dt><dd>{run.code_git_sha ?? "—"}</dd></div>
      <div><dt>Image digest</dt><dd>{run.image_digest ?? "—"}</dd></div>
      <div><dt>Phiên bản cấu hình</dt><dd>{run.config_hash ?? "—"}</dd></div>
      <div><dt>Bộ tham số</dt><dd>{run.parameter_set_id ?? "—"}</dd></div>
    </dl>
  </details>;
}

export function Lineage({ scope, revision, initial }: { scope: string; revision: number; initial?: LineageTarget }) {
  const [trail, setTrail] = useState<LineageTarget[]>(initial ? [initial] : []);
  const [kind, setKind] = useState<LineageTarget["kind"]>(initial?.kind ?? "release");
  const [identifier, setIdentifier] = useState(initial && initial.kind !== "snapshot" ? initial.id : "");
  const [table, setTable] = useState(initial?.kind === "snapshot" ? initial.table : "");
  const [snapshot, setSnapshot] = useState(initial?.kind === "snapshot" ? initial.snapshot : "");
  const [offset, setOffset] = useState(0);
  const target = trail.at(-1);
  const params: Record<string, string> = { scope_id: scope, offset: String(offset), ...target };
  const state = useReport<LineageReport>(target ? "dataops/lineage" : null, params, revision);
  const report = state.report;

  function trace(table: string, snapshot: string) {
    const upstream: LineageTarget = { kind: "snapshot", table, snapshot };
    const found = trail.findIndex((item) => targetName(item) === targetName(upstream));
    setTrail(found >= 0 ? trail.slice(0, found + 1) : [...trail, upstream]);
    setOffset(0);
  }

  return <section className="dataops-audit" aria-labelledby="dataops-lineage">
    <header className="dataops-heading"><h3 id="dataops-lineage">Truy xuất nguồn gốc</h3></header>
    <form className="dataops-filters" onSubmit={(event) => {
      event.preventDefault();
      const next = kind === "snapshot" ? { kind, table: table.trim(), snapshot: snapshot.trim() } : { kind, id: identifier.trim() };
      setTrail([next]); setOffset(0);
    }}>
      <label>Điểm bắt đầu<select value={kind} onChange={(event) => setKind(event.target.value as LineageTarget["kind"])}>
        {Object.entries(kinds).map(([id, label]) => <option key={id} value={id}>{label}</option>)}
      </select></label>
      {kind === "snapshot" ? <>
        <label>Bảng<input value={table} placeholder="silver.observed_flood_event" maxLength={256}
          pattern="[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){1,2}" required
          onChange={(event) => setTable(event.target.value)} /></label>
        <label>Mã snapshot<input value={snapshot} inputMode="numeric" maxLength={19} pattern="[0-9]{1,19}" required
          onChange={(event) => setSnapshot(event.target.value)} /></label>
      </> : <label>{kind === "event" ? "Mã sự kiện" : "Mã release"}<input value={identifier} pattern="[A-Za-z0-9_\-]{1,128}"
        onChange={(event) => setIdentifier(event.target.value)} maxLength={128} required /></label>}
      <button type="submit">Tra cứu</button>
    </form>
    {!!trail.length && <nav aria-label="Đường dẫn truy xuất" className="dataops-trail">
      {trail.map((item, index) => index === trail.length - 1
        ? <strong key={targetName(item)} aria-current="location">{targetName(item)}</strong>
        : <button type="button" key={targetName(item)} onClick={() => { setTrail(trail.slice(0, index + 1)); setOffset(0); }}>
          {targetName(item)}
        </button>)}
    </nav>}
    <ReportState loading={state.loading} error={state.error} />
    {report?.event_revision != null && <p>Phiên bản sự kiện · {report.event_revision}</p>}
    {report?.status === "NO_DATA" && !report.roots.length && <p role="status">Chưa tìm thấy bản công bố hoặc sự kiện đã audit.</p>}
    {report && !["OK", "NO_DATA"].includes(report.status) && <p role="status"><Status value={report.status} /></p>}
    {!!report?.manifest_inputs?.length && <details>
      <summary>Snapshot đầu vào ghi trong manifest ({report.manifest_inputs.length})</summary>
      <ul>{report.manifest_inputs.map((item) =>
        <li key={`${item.table_name}-${item.snapshot_id}`}>{item.table_name} · {item.snapshot_id}</li>
      )}</ul>
    </details>}
    {report?.roots.map((root, index) => {
      const edges = report.edges.filter((edge) => edge.root_position === index);
      return <article className="dataops-detail" key={`${root.table_name}-${root.snapshot_id}-${index}`}>
        <h4>{root.table_name} · <code>{root.snapshot_id}</code></h4>
        {root.runs?.map((run) => <AuditDetails key={`${run.pipeline_run_id}-${run.role}`} run={run} />)}
        {!!edges.length && <div className="dataops-table">
          <table aria-label={`Đầu vào có lineage của ${root.table_name} ${root.snapshot_id}`}>
            <thead><tr><th scope="col">Đầu vào</th><th scope="col">Vai trò</th><th scope="col">Phiên bản xử lý</th>
              <th scope="col">Lượt tạo liên kết</th></tr></thead>
            <tbody>{edges.map((edge) => <tr key={edge.lineage_edge_id}>
              <th scope="row">{edge.input_kind === "iceberg_snapshot" && edge.input_table && edge.input_snapshot_id
                ? <button type="button" className="dataops-text-button" onClick={() => trace(edge.input_table!, edge.input_snapshot_id!)}>
                  {edge.input_table} · {edge.input_snapshot_id}
                </button>
                : <>Raw object · <code>{edge.input_object_id ?? "—"}</code><small>{edge.input_source_id}</small></>}</th>
              <td>{edge.transform_role}</td><td>{edge.mapping_version ?? "—"}</td><td>{edge.pipeline_run_id}</td>
            </tr>)}</tbody>
          </table>
        </div>}
        {!edges.length && offset === 0 && !report.has_more && ["OK", "NO_DATA"].includes(report.status) &&
          <p>{root.runs?.length ? "Chưa có liên kết lineage cho bước này." : "Chưa có liên kết lineage hoặc bản ghi audit cho bước này."}</p>}
      </article>;
    })}
    {report?.audit_truncated && <p role="status">Chỉ hiển thị tối đa 100 tham chiếu audit.</p>}
    <Pages offset={offset} step={100} hasMore={report?.has_more ?? false} onChange={setOffset} />
  </section>;
}
