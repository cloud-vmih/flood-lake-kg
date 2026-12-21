import { useEffect, useState, type FormEvent, type ReactNode } from "react";

import type { ReleaseTarget, RouteEndpoint, RoutingResult } from "../../api/client";
import type { useRouting } from "./useRouting";

type RouteInput = {
  release_id: string;
  target_time: string;
  origin: RouteEndpoint;
  destination: RouteEndpoint;
  policy_mode: "published" | "strict";
  lookahead_hours: number;
};
type Scenario = {
  id: string;
  title: string;
  route: RouteInput;
  created_at: string;
  graph_version: string;
  result: { status: string; paths: Record<string, { length_m: number; travel_time_s: number | null }> };
};
type Publication = { state: string; run_id: string | null };
type Report = {
  id: string;
  edge_id: string;
  status: "OPEN" | "RESTRICTED" | "CLOSED";
  direction: string;
  valid_from: string;
  valid_to: string;
  evidence_url: string;
  note: string;
  reporter: string;
  decision?: { action: "approve" | "reject"; reviewer: string; note: string };
  publication?: Publication;
  state: string;
};

const clock = new Intl.DateTimeFormat("vi-VN", { timeZone: "Asia/Ho_Chi_Minh", dateStyle: "short", timeStyle: "short" });
const stateLabel: Record<string, string> = {
  pending: "Chờ xác minh", verified: "Đã xác minh", rejected: "Đã từ chối", queued: "Đang chờ Airflow",
  running: "Airflow đang xử lý", success: "DAG đã xử lý báo cáo", failed: "DAG bị lỗi",
  submitted: "Đã gửi Airflow", ready: "Chưa có lượt chạy", paused: "DAG đang tạm dừng",
};
const roadLabel = { OPEN: "Đã mở", RESTRICTED: "Hạn chế", CLOSED: "Đóng" };
const pathLabel: Record<string, string> = {
  baseline: "Đối chứng", risk_aware: "Cân nhắc rủi ro", alternative: "Thay thế", detour: "Tuyến vòng",
};

async function operations<T>(path: string, options: RequestInit = {}): Promise<T> {
  const response = await fetch("/api/v1/operations/" + path, {
    ...options, headers: options.body ? { "Content-Type": "application/json" } : undefined,
  });
  const data = await response.json();
  if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : "Kiểm tra lại thông tin hồ sơ.");
  return data as T;
}

function scoped(path: string, scope: string) {
  return path + "?" + new URLSearchParams({ scope_id: scope });
}

function write<T>(path: string, body: object) {
  return operations<T>(path, { method: "POST", body: JSON.stringify(body) });
}

function FormRow({ label, children }: { label: string; children: ReactNode }) {
  return <label className="operations-field"><span>{label}</span>{children}</label>;
}

function loadedEdges(result?: RoutingResult) {
  const paths = [result?.risk_aware, result?.baseline, result?.alternative, result?.detour];
  return [...new Set([
    ...paths.flatMap((path) => path?.ordered_edge_refs?.map((edge) => edge.edge_id) ?? []),
    ...(result?.excluded_baseline_segments?.map((edge) => edge.road_edge_id) ?? []),
  ])];
}

export function OperationsPanel({ scope, permissions, target, routing, canReportLive, initialScenario, audience }: {
  scope: string;
  permissions: string[];
  target: ReleaseTarget | null;
  routing: ReturnType<typeof useRouting>;
  canReportLive: boolean;
  initialScenario?: string;
  audience?: "analyst" | "officer" | "resident";
}) {
  const scenariosAllowed = permissions.includes("scenario.write");
  const canSubmit = permissions.includes("road_status.report");
  const canVerify = permissions.includes("road_status.verify");
  const canPublish = permissions.includes("road_status.publish");
  const roadsAllowed = canSubmit || canVerify || canPublish;
  const [section, setSection] = useState<"scenarios" | "roads" | "">("");
  const [scenarios, setScenarios] = useState<Scenario[]>([]);
  const [reports, setReports] = useState<Report[]>([]);
  const [revision, refresh] = useState(0);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const [decisionId, setDecisionId] = useState("");

  useEffect(() => {
    setSection(initialScenario && scenariosAllowed ? "scenarios" : "");
    setScenarios([]);
    setReports([]);
    setDecisionId("");
    setMessage("");
  }, [scope, scenariosAllowed, roadsAllowed, initialScenario]);

  useEffect(() => {
    if (!section) return;
    const controller = new AbortController();
    async function load() {
      try {
        if (section === "scenarios") {
          const { items } = await operations<{ items: Scenario[] }>(scoped("scenarios", scope), { signal: controller.signal });
          const list = initialScenario && !items.some((item) => item.id === initialScenario)
            ? [await operations<Scenario>(scoped("scenarios/" + encodeURIComponent(initialScenario), scope),
              { signal: controller.signal }), ...items] : items;
          if (!controller.signal.aborted) setScenarios(list);
        } else {
          const { items } = await operations<{ items: Report[] }>(scoped("road-reports", scope), { signal: controller.signal });
          if (!controller.signal.aborted) setReports(items);
        }
      } catch (error) {
        if (!controller.signal.aborted) setMessage(String(error instanceof Error ? error.message : error));
      }
    }
    void load();
    return () => controller.abort();
  }, [section, scope, revision, initialScenario]);

  async function action(run: () => Promise<void>) {
    setBusy(true);
    setMessage("");
    try {
      await run();
    } catch (error) {
      setMessage(error instanceof Error ? error.message : String(error));
    } finally {
      setBusy(false);
    }
  }

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = event.currentTarget;
    const title = new FormData(form).get("title");
    const route = routing.result;
    if (!route || !target || target.simulation_id) return;
    void action(async () => {
      await write<Scenario>("scenarios", { title, route: {
        release_id: target.release_id, target_time: target.target_time,
        origin: route.origin, destination: route.destination,
        policy_mode: routing.strict ? "strict" : "published", lookahead_hours: routing.lookahead,
      } });
      form.reset();
      refresh((value) => value + 1);
      setMessage("Đã lưu kịch bản theo release.");
    });
  }

  function submitRoad(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!target || !canReportLive) return;
    const form = event.currentTarget;
    const values = Object.fromEntries(new FormData(form));
    void action(async () => {
      // The form uses Vietnam local time for both endpoints, independent of the browser timezone.
      const validFrom = new Date(String(values.valid_from) + ":00+07:00");
      const validTo = new Date(String(values.valid_to) + ":00+07:00");
      if (validTo <= validFrom) throw new Error("Thời hạn kết thúc phải sau thời điểm bắt đầu.");
      await write<Report>("road-reports", { ...values, release_id: target.release_id,
        valid_from: validFrom.toISOString(), valid_to: validTo.toISOString() });
      form.reset();
      refresh((value) => value + 1);
      setMessage("Đã gửi báo cáo để xác minh.");
    });
  }

  function review(event: FormEvent<HTMLFormElement>, report: Report) {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    void action(async () => {
      await write<Report>(scoped("road-reports/" + report.id + "/decision", scope), Object.fromEntries(data));
      setDecisionId("");
      refresh((value) => value + 1);
      setMessage("Đã lưu quyết định xác minh.");
    });
  }

  function publication(report: Report, submit: boolean) {
    void action(async () => {
      const path = "road-reports/" + report.id;
      const status = submit
        ? (await write<Report>(scoped(path + "/publish", scope), {})).publication
        : await operations<Publication>(scoped(path + "/publication", scope));
      if (status) {
        setReports((rows) => rows.map((row) => row.id === report.id
          ? { ...row, publication: status, state: status.state } : row));
        setMessage((stateLabel[status.state] ?? status.state) + (status.run_id ? " · " + status.run_id : ""));
      }
    });
  }

  if (!scenariosAllowed && !roadsAllowed) return null;
  return <section className="routing-operations" aria-label="Hồ sơ điều phối">
    <div className="role-nav">
      {scenariosAllowed && <button type="button" aria-pressed={section === "scenarios"} onClick={() => {
        setMessage(""); setSection(section === "scenarios" ? "" : "scenarios");
      }}>Kịch bản đã lưu</button>}
      {roadsAllowed && <button type="button" aria-pressed={section === "roads"} onClick={() => {
        setMessage(""); setSection(section === "roads" ? "" : "roads");
      }}>Báo cáo tình trạng đường</button>}
    </div>
    {message && section && <p role="status">{message}</p>}
    {section === "scenarios" && <>
      {target && !target.simulation_id && (routing.result?.risk_aware || routing.result?.baseline) &&
        <form onSubmit={save} className="operations-form">
          <FormRow label="Tên kịch bản"><input name="title" minLength={3} maxLength={120} required /></FormRow>
          <button type="submit" disabled={busy}>Lưu phương án hiện tại</button>
        </form>}
      {scenarios.length === 0 && <p>Chưa có kịch bản đã lưu trong địa bàn.</p>}
      {scenarios.map((item) => <details key={item.id} open={item.id === initialScenario ? true : undefined}><summary>{item.title} · {clock.format(new Date(item.route.target_time))}</summary>
        <p>Release <code>{item.route.release_id}</code></p>
        <p>Graph <code>{item.graph_version}</code></p>
        {Object.entries(item.result.paths).map(([name, path]) => <p key={name}>
          {pathLabel[name]} · {(path.length_m / 1000).toFixed(1)} km
          {path.travel_time_s !== null && " · " + (path.travel_time_s / 60).toFixed(1) + " phút"}
        </p>)}
        {target?.release_id === item.route.release_id && Date.parse(target.target_time) === Date.parse(item.route.target_time)
          ? <button type="button" onClick={() => routing.restoreScenario(item.route)}>Mở lại trên bản đồ</button>
          : <a href={"/routing?" + new URLSearchParams({ workspace: audience ?? "officer", scope,
            release: item.route.release_id, target: item.route.target_time, scenario: item.id })}>Mở release của kịch bản</a>}
      </details>)}
    </>}
    {section === "roads" && <>
      {canSubmit && (canReportLive ? <details><summary>Gửi báo cáo mới</summary>
        <form className="operations-form" onSubmit={submitRoad}>
          <FormRow label="Mã cạnh đường"><input name="edge_id" list="operation-edges" maxLength={128} required /></FormRow>
          <datalist id="operation-edges">{loadedEdges(routing.result).map((id) => <option key={id} value={id} />)}</datalist>
          <FormRow label="Tình trạng"><select name="status" defaultValue="CLOSED">
            {Object.entries(roadLabel).map(([id, label]) => <option key={id} value={id}>{label}</option>)}
          </select></FormRow>
          <FormRow label="Chiều theo cạnh"><select name="direction"><option value="both">Hai chiều</option>
            <option value="forward">Thuận</option><option value="reverse">Ngược</option>
          </select></FormRow>
          <FormRow label="Có hiệu lực từ (UTC+7)"><input type="datetime-local" name="valid_from" required /></FormRow>
          <FormRow label="Hết hiệu lực lúc (UTC+7)"><input type="datetime-local" name="valid_to" required /></FormRow>
          <FormRow label="Liên kết bằng chứng"><input type="url" name="evidence_url" required /></FormRow>
          <FormRow label="Nội dung"><textarea name="note" minLength={3} maxLength={800} required /></FormRow>
          <button type="submit" disabled={busy}>Gửi để xác minh</button>
        </form>
      </details> : <p>Mở một release Live còn hiệu lực để gửi báo cáo mới.</p>)}
      {reports.length === 0 && <p>Chưa có báo cáo đường trong địa bàn.</p>}
      {reports.map((report) => <details key={report.id}><summary>
        {roadLabel[report.status]} · {report.edge_id} · {stateLabel[report.state] ?? report.state}
      </summary>
        <p>{clock.format(new Date(report.valid_from))} đến {clock.format(new Date(report.valid_to))} · {report.direction}</p>
        <p>{report.note}</p>
        <p>Người gửi {report.reporter} · <a href={report.evidence_url} target="_blank" rel="noreferrer">Xem bằng chứng</a></p>
        {report.decision && <p>{report.decision.reviewer} · {report.decision.note}</p>}
        {canVerify && report.state === "pending" &&
          <button type="button" onClick={() => setDecisionId(decisionId === report.id ? "" : report.id)}>Xác minh</button>}
        {decisionId === report.id && <form className="operations-form" onSubmit={(event) => review(event, report)}>
          <FormRow label="Quyết định"><select name="action"><option value="approve">Chấp thuận</option>
            <option value="reject">Từ chối</option></select></FormRow>
          <FormRow label="Căn cứ xác minh"><textarea name="note" minLength={3} maxLength={800} required /></FormRow>
          <button type="submit" disabled={busy}>Lưu quyết định</button>
        </form>}
        {canPublish && report.decision?.action === "approve" &&
          ["verified", "paused", "ready"].includes(report.state) &&
          <button type="button" disabled={busy} onClick={() => publication(report, true)}>Gửi Airflow công bố</button>}
        {report.decision?.action === "approve" &&
          <button type="button" disabled={busy} onClick={() => publication(report, false)}>Kiểm tra lượt chạy</button>}
        {report.publication?.run_id && <p><code>{report.publication.run_id}</code></p>}
      </details>)}
      <p className="operations-hint">Bản đồ dùng trạng thái mới khi Gold công bố release tiếp theo.</p>
    </>}
  </section>;
}
