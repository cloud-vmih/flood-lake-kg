import { useEffect, useState } from "react";
import type { RoutingPoint } from "../../api/client";
import type { useRouting } from "./useRouting";

type Place = {
  id: string;
  name: string;
  commune: string;
  kind: string;
  longitude: number;
  latitude: number;
};

const normalize = (s: string) => s.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().replace(/đ/g, "d");

export function CandidatePicker({
  choose,
  existing,
}: {
  existing: RoutingPoint[];
  choose: ReturnType<typeof useRouting>["changePoint"];
}) {
  const [open, setOpen] = useState(false);
  const [places, setPlaces] = useState<Place[]>();
  const [failed, setFailed] = useState(false);
  const [filter, setFilter] = useState("");
  useEffect(() => {
    if (!open || places) return;
    const controller = new AbortController();
    setFailed(false);
    fetch("/geography/route-candidates.json", { signal: controller.signal })
      .then((r) => {
        if (!r.ok) throw new Error();
        return r.json();
      })
      .then((doc) => {
        if (!Array.isArray(doc.candidates)) throw new Error();
        if (!controller.signal.aborted) setPlaces(doc.candidates);
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true);
      });
    return () => controller.abort();
  }, [open, places]);

  const terms = normalize(filter).trim().split(/\s+/);
  const present = new Set(existing.map((point) => point.catalog_id));
  const matches = (places || []).filter((p) => {
    if (present.has(p.id)) return false;
    const label = normalize(p.name + " " + p.commune);
    return terms.every((t) => label.includes(t));
  });
  return (
    <div className="candidate-picker">
      <button type="button" aria-expanded={open} onClick={() => setOpen(!open)}>
        {open ? "Ẩn danh mục bổ sung" : "Tìm thêm bản, trường học theo xã"}
      </button>
      {open && (
        <>
          <p className="muted">
            Ghim mô phỏng từ GeoNames và © OpenStreetMap. Chưa xác minh là điểm sơ tán. Hệ thống kiểm tra lại ghim
            theo mốc đang xem.
          </p>
          <input
            type="search"
            aria-label="Tìm địa danh bổ sung"
            placeholder="Tên bản, trường hoặc xã…"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
          />
          <p role="status">
            {failed
              ? "Không tải được danh mục."
              : !places
                ? "Đang tải…"
                : matches.length > 25
                  ? `Hiện 25/${matches.length} điểm. Nhập thêm để lọc.`
                  : `${matches.length} điểm`}
          </p>
          <ul>
            {matches.slice(0, 25).map((place) => (
              <li key={place.id}>
                <span>
                  {place.name}
                  <small>{place.commune}</small>
                </span>
                {(["origin", "destination"] as const).map((side) => (
                  <button
                    key={side}
                    type="button"
                    aria-label={`Chọn ${place.name} làm điểm ${side === "origin" ? "đi" : "đến"}`}
                    onClick={() => {
                      choose(
                        side,
                        { longitude: place.longitude, latitude: place.latitude },
                        place.name + " · " + place.commune,
                      );
                      setOpen(false);
                    }}
                  >
                    {side === "origin" ? "A" : "B"}
                  </button>
                ))}
              </li>
            ))}
          </ul>
        </>
      )}
    </div>
  );
}
