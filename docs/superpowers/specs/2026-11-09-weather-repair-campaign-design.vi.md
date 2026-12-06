# Thiết kế auto-next-batch Weather coverage repair

Thiết kế source + khoảng UTC nhập một lần đã được người dùng duyệt bằng “tiến hành đi”. Mở rộng luồng repair hiện có, không thêm DAG hoặc đổi policy lưu revision Silver.

## Hành vi

CLI `start-weather-coverage-repair` chuẩn bị campaign trước khi trigger source DAG. Campaign lưu dưới staging dùng chung, tách theo pipeline/source/stream; trạng thái và immutable plan tồn tại qua Docker restart. Cùng request đang active được resume, không tạo chuỗi trùng. Một pipeline chỉ có một campaign active; request khác bị từ chối rõ ràng. Campaign đã kết thúc không ngăn audit mới cùng phạm vi.

Mỗi run dùng mode coverage_repair hiện có, tối đa 24 object GSMaP/IFS hoặc một object tháng ERA5. Chỉ sau finalize Bronze/DQ/lineage/lifecycle/cleanup thành công mới lập plan tiếp và trigger run con. Run ID deterministic theo campaign và batch sequence; retry không reset hoặc tạo duplicate run. Không đợi child trong parent vì max_active_runs=1. Root CLI tạo control trước khi unpause, vì scheduled catchup có thể chen trước manual run; catchup/backfill/repair ngoài campaign phải skip/refuse khi active.

Các batch dùng coverage_repair_report và publication evidence đã có; skip complete, reparse audit thiếu, cache/fetch như trước. Hết action thì đánh dấu completed và không trigger child. Unrecoverable hoặc các logical window đã xử lý vẫn chưa hoàn tất thì dừng có lỗi/blocked, không lặp mãi hoặc false success. Không tự thêm timestamp chưa từng ingest, predecessor, hoặc mở rộng start/end. Không đổi watermark/retention/Raw identity/DQ severity/Silver key.

Pause giữ run đang chạy theo Airflow; child queued giữ nguyên. Docker restart tiếp tục task/run và control cũ. Khi batch thất bại, retry/clear failed task hoặc start cùng request resume cùng campaign; không bỏ qua dữ liệu lỗi. Status rõ ràng giới hạn completed = coverage repair cho inventory đã audit, không hứa đủ mọi timestamp của khoảng requested.

## Lưu state và an toàn

Control JSON atomic + file lock trong staging; không chứa credential. Ký SHA256 plans qua helper hiện có; không sửa plan cũ. Pin source config và grid selection: mismatch block. Validate campaign ID/sequence/paths không traversal. Chỉ chuyển next sequence một lần, lưu successor spec để parent task retry trả cùng spec. Không overwrite campaign khác hoặc xóa dữ liệu.

## API bàn giao

Runtime:
- `start_repair_campaign(*, start:datetime,end:datetime,limit:int)->dict`: trả `{campaign_id,status,dag_id,trigger_run_id,conf}`; conf gồm mode, campaign_id, batch_sequence, object_limit, auto_continue.
- `repair_campaign_plan(*,campaign_id:str,batch_sequence:int,run_id:str,grid:GridRegistration)->dict`: trả repair plan hiện có cộng `campaign_id`,`batch_sequence`.
- `continue_repair_campaign(plan:dict,*,run_id:str)->dict`: trả `{trigger:bool,trigger_run_id:str|None,conf:dict|None,status:str}`.
- `assert_no_active_repair_campaign()->None`: raise `RepairCampaignActive` khi active; factory chuyển thành AirflowSkipException cho scheduled catchup.

Module `repair_campaign.py` sở hữu persistence/transition/progress. Runtime dùng thin delegators và report/plan hiện có. Airflow consumes APIs trên, không đọc state files trực tiếp. CLI consumes start API, trigger Airflow CLI trong scheduler; `--prepare-only` không trigger, `--unpause` bật DAG sau khi control tồn tại. Root command retry kiểm tra run ID đã tồn tại trước khi tạo.

## Kiểm chứng

Tests tempdir: two+ batches, process restart, failed audit/recovery, no progress, empty scope, concurrent start, immutable scope/config, identical retry successor. Factory contract + import/serialization bằng Airflow thật; child deterministic skip_when_already_exists, default schedule unaffected khi không active. Full suite/Ruff. Live pilot tối đa ba giờ GSMaP, object_limit=1, chỉ sau code review và không có source task đang chạy; không trigger toàn lịch sử.
