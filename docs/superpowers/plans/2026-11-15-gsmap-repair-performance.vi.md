# GSMaP coverage repair performance — Implementation Plan

> For agentic workers: use subagent-driven-development or executing-plans. Existing behavior/proposed approach approved by user. Keep current branch and dirty work, no git integration, no data deletion. Optimize GSMaP; ERA5 monthly memory guard remains intact.

Goal: reduce repeated full-history audit, process168hourlyobjects per futureGSMaPrun, preserve active campaign/proofs and exact frozen AOI/inventory scope.

Architecture: GSMaP coordinator stores a durable verified-prefix cursor into its original immutable window list. Audit chunks bounded by the chosen execution limit (up to168 windows); continuation proves just processed immutable batch, advances only evidenced contiguous prefix. At end do one full-scope reconciliation before complete; missing proofs block or replan, never silently skip. Legacy campaign/current24-object plans remain byte-identical and executable with their own payload limit. Future plans may use168object execution limit via explicit locked configure_next_batch / --next-batch-limit; preserve original request limit24 and explicit pilotlimit1. A prepared successor keeps its own limit. Runtime evidence stays filtered to selected objects; use set membership for eligibility metadata filtering. Existing writer pools and fetch batch24/parallel4 unchanged.

Tasks:
1. TDD campaign cursor/chunk scan/final reconciliation/legacy migration/retry/crash and per-plan limits; runtime cap168GSMaP and efficient eligibility set. ERA5 behavior unchanged. No hand-editing control to bypass guards.
2. Full regression suite and real source batch timing; apply new code at safe task boundary without restarting active task. Build image. Audit immutable plan/control backup before activating; resume existing campaign rather than new range/reset.
3. Update runbook/performance log with measured bottleneck (continue8–9min,parse3min,fetch1min), actual improvements and rollout state. No invented ETA.

## Hướng tiếp theo — mới lập kế hoạch

[Audit đầu campaign và danh sách cần sửa](2026-11-16-weather-repair-worklist.vi.md)
tách discovery khỏi execution để continuation không tiếp tục tìm phần thiếu
trong inventory toàn nguồn. Đây là thay đổi tiếp theo, chưa thay thế code cursor
đã triển khai; migration phải giữ nguyên các plan hiện có.
