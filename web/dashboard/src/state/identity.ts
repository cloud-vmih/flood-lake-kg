import { useEffect, useState } from "react";
import { get } from "../api/client";

export type Audience = "analyst" | "officer" | "resident";

export interface DashboardIdentity {
  authenticated: boolean;
  login_available: boolean;
  local_preview: boolean;
  tomorrow_enabled?: boolean;
  roles: Exclude<Audience, "resident">[];
  permissions: string[];
  scopes: string[];
  public_scope: string;
}

export function useIdentity(scope: string) {
  const [identity, setIdentity] = useState<DashboardIdentity>();
  useEffect(() => {
    const controller = new AbortController();
    const guest: DashboardIdentity = {
      authenticated: false, login_available: false, local_preview: false, roles: [], permissions: [],
      scopes: [scope], public_scope: scope,
    };
    if (import.meta.env.DEV && import.meta.env.VITE_DASHBOARD_TEST_ACCESS === "true") {
      setIdentity({ ...guest, roles: ["analyst", "officer"], local_preview: true });
      return;
    }
    get<DashboardIdentity>("me", {}, controller.signal)
      .then(data => { if (!controller.signal.aborted) setIdentity(data); })
      .catch(() => { if (!controller.signal.aborted) setIdentity(guest); });
    return () => controller.abort();
  }, [scope]);
  return identity;
}
