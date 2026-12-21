import { useEffect, useState } from "react";

import { loadBasinBase, type BasinBase } from "../../api/client";

export function useBasinBase(scope: string, reference: string, active: boolean, refresh: number, publicRead = false) {
  const key = JSON.stringify([scope, reference, publicRead]);
  const [loaded, store] = useState<{ key: string; data: BasinBase } | null>(null);
  useEffect(() => {
    if (!active || loaded?.key === key) return;
    const controller = new AbortController();
    loadBasinBase(scope, reference, controller.signal, publicRead)
      .then((data) => { if (!controller.signal.aborted) store({ key, data }); })
      .catch(() => { /* The published map can still load independently. */ });
    return () => controller.abort();
  }, [active, key, loaded?.key, reference, refresh, scope, publicRead]);
  return active && loaded?.key === key ? loaded.data : null;
}
