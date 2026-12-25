import { useEffect, useState } from "react";
import { RefreshCw } from "lucide-react";
import { get } from "../../api/client";
import { Lineage, type LineageTarget } from "./Lineage";
import { PipelineRuns } from "./PipelineRuns";
import { Quality } from "./Quality";
import { groups, number, Status, when } from "./report";
import "./dataops.css";

type Dependency = { id: string; status: string; ready_versions?: number; heartbeat_at?: string };
type Pipeline = {
  job_name: string;
  label: string;
  group: string;
  status: string;
  started_at?: string | null;
  finished_at?: string | null;
  published_at?: string | null;
  last_success_at?: string | null;
  output_row_count?: number | null;
};
type Publication = {
  id: string;
  status: string;
  target_time?: string;
  published_at?: string;
  record_id?: string;
  graph_version?: string;
};
type Report = {
  checked_at: string;
  dependencies: Dependency[];
  audit_status: string;
  pipelines: Pipeline[];
  publications: Publication[];
};

const dependencyLabels: Record<string, string> = {
  trino: "Trino · audit lakehouse",
  airflow_api: "Airflow · cơ sở dữ liệu",
  airflow_scheduler: "Airflow · lập lịch",
  airflow_dag_processor: "Airflow · nạp DAG",
  redis: "Redis · thời tiết Live",
  routing: "API định tuyến",
  neo4j: "Neo4j · KG",
};
const publications: Record<string, string> = {
  CURRENT: "Live · Hiện tại",
  PROJECTED: "Live · Dự phóng",
  REPLAY: "Historical Replay",
};
const views = {
  overview: "Tổng quan", runs: "Lượt chạy Airflow", quality: "Chất lượng dữ liệu", lineage: "Truy xuất nguồn gốc",
};

export function DataOps({ scope }: { scope: string }) {
  const [revision, refresh] = useState(0);
  const [view, setView] = useState<keyof typeof views>("overview");
  const [lineageTarget, setLineageTarget] = useState<LineageTarget>();
  const [lineageRevision, setLineageRevision] = useState(0);
  const [group, setGroup] = useState("");
  const [state, setState] = useState<{ scope: string; report?: Report; error?: string; loading: boolean }>();
  const current = state?.scope === scope ? state : undefined;
  const report = current?.report;
  const loading = current?.loading ?? true;

  useEffect(() => {
    if (view !== "overview") return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function read() {
      setState((previous) => ({ scope, report: previous?.scope === scope ? previous.report : undefined, loading: true }));
      try {
        const report = await get<Report>("dataops", { scope_id: scope }, controller.signal);
        if (!controller.signal.aborted) setState({ scope, report, loading: false });
      } catch {
        if (!controller.signal.aborted) {
          setState((previous) => ({
            scope, report: previous?.scope === scope ? previous.report : undefined, loading: false,
            error: "Chưa đọc được trạng thái DataOps. Kiểm tra kết nối hoặc quyền truy cập rồi thử lại.",
          }));
        }
      } finally {
        if (!controller.signal.aborted) timer = setTimeout(read, 60_000);
      }
    }
    void read();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [scope, revision, view]);

  function openLineage(target: LineageTarget) {
    setLineageTarget(target);
    setLineageRevision((value) => value + 1);
    setView("lineage");
  }

  const pipelines = report?.pipelines.filter((job) => !group || job.group === group) ?? [];
  return (
    <section className="dataops" aria-labelledby="dataops-title">
      <header className="dataops-heading">
        <div>
          <h2 id="dataops-title">DataOps</h2>
          {report && <p>Kiểm tra lúc {when(report.checked_at)} · UTC+7</p>}
        </div>
        <button type="button" disabled={view === "overview" && loading} onClick={() => refresh((value) => value + 1)}>
          <RefreshCw size={16} aria-hidden="true" /> Làm mới
        </button>
      </header>
      <nav className="dataops-nav" aria-label="Mục DataOps">
        {Object.entries(views).map(([id, label]) => <button key={id} type="button" aria-pressed={view === id}
          onClick={() => setView(id as keyof typeof views)}>{label}</button>)}
      </nav>
      {view === "runs" && <PipelineRuns key={scope} scope={scope} revision={revision} />}
      {view === "quality" && <Quality key={scope} scope={scope} revision={revision}
        onSnapshot={(table, snapshot) => openLineage({ kind: "snapshot", table, snapshot })} />}
      {view === "lineage" && <Lineage key={`${scope}-${lineageRevision}`} scope={scope} revision={revision} initial={lineageTarget} />}
      {view === "overview" && <>
      {loading && <p role="status">{report ? "Đang cập nhật…" : "Đang kiểm tra DataOps…"}</p>}
      {current?.error && <p className="notice" role="alert">{current.error}{report && " Đang hiển thị lần kiểm tra gần nhất."}</p>}
      {report && <>
        <section aria-labelledby="dataops-dependencies">
          <h3 id="dataops-dependencies">Phụ thuộc</h3>
          <ul className="dataops-cards">
            {report.dependencies.map((dependency) => (
              <li key={dependency.id}>
                <strong>{dependencyLabels[dependency.id] ?? dependency.id}</strong>
                <Status value={dependency.status} />
                {dependency.heartbeat_at && <small>Heartbeat · {when(dependency.heartbeat_at)}</small>}
                {dependency.ready_versions != null && <small>{number.format(dependency.ready_versions)} phiên bản KG READY</small>}
              </li>
            ))}
          </ul>
        </section>
        <section aria-labelledby="dataops-publications">
          <h3 id="dataops-publications">Bản công bố gần nhất</h3>
          <ul className="dataops-cards">
            {report.publications.map((publication) => (
              <li key={publication.id}>
                <strong>{publications[publication.id] ?? publication.id}</strong>
                <Status value={publication.status} />
                {publication.target_time && (
                  <small>{publication.id === "REPLAY" ? "Timeline bắt đầu" : "Giờ hiệu lực"} · {when(publication.target_time)}</small>
                )}
                {publication.published_at && <small>Công bố · {when(publication.published_at)}</small>}
                {publication.graph_version && <small title={publication.graph_version}>KG · {publication.graph_version}</small>}
                {publication.record_id && (
                  <button type="button" className="dataops-text-button" onClick={() => openLineage({
                    kind: publication.id === "REPLAY" ? "replay" : "release", id: publication.record_id!,
                  })}>Truy xuất nguồn gốc</button>
                )}
                {publication.id === "REPLAY" && publication.record_id && (
                  <a href={"/?" + new URLSearchParams({ replay: publication.record_id, scope })}>Mở Historical Replay</a>
                )}
              </li>
            ))}
          </ul>
        </section>
        <section className="dataops-audit" aria-labelledby="dataops-pipelines">
          <header className="dataops-heading">
            <div>
              <h3 id="dataops-pipelines">Lần chạy pipeline gần nhất</h3>
              <p>Đọc từ audit lakehouse của toàn stack.</p>
            </div>
            <label>
              Nhóm pipeline
              <select value={group} onChange={(event) => setGroup(event.target.value)}>
                <option value="">Tất cả</option>
                {Object.entries(groups).map(([id, label]) => <option key={id} value={id}>{label}</option>)}
              </select>
            </label>
          </header>
          {report.audit_status === "UNAVAILABLE" ? <p role="status">Chưa đọc được audit từ Trino.</p>
            : !pipelines.some((job) => job.started_at) && <p role="status">Chưa có lần chạy được ghi nhận cho nhóm này.</p>}
          {pipelines.length > 0 && (
            <div className="dataops-table">
              <table aria-labelledby="dataops-pipelines">
                <thead><tr>
                  <th scope="col">Pipeline</th><th scope="col">Trạng thái</th><th scope="col">Lần chạy</th>
                  <th scope="col">Thành công gần nhất</th><th scope="col">Số dòng đầu ra</th>
                </tr></thead>
                <tbody>
                  {pipelines.map((job) => (
                    <tr key={job.job_name}>
                      <th scope="row">{job.label}<small>{job.job_name}</small></th>
                      <td><Status value={job.status} /></td>
                      <td>
                        {when(job.started_at)}
                        {job.finished_at && <small>Kết thúc · {when(job.finished_at)}</small>}
                      </td>
                      <td>{when(job.last_success_at)}</td>
                      <td>{job.output_row_count == null ? "—" : number.format(job.output_row_count)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      </>}
      </>}
    </section>
  );
}
