# Lịch sử phiên bản

Ghi lại các thay đổi đáng nhớ, mới nhất trước. Tài liệu chính thức chỉ mô tả phiên bản hiện tại.

## 27–28/11 — phiên bản hiện tại

**Engine Spark (bài CO4033)**
- Thêm engine `spark` cạnh engine `duckdb`. Engine `duckdb` vẫn là mặc định và chạy như trước. Chọn bằng `pipeline.engine`, `HCDW_ENGINE` hoặc `hcdw etl --engine`.
- Thêm data lake bronze / silver / quarantine / gold ở `data/lake/` cho engine `spark`.
- Thêm danh mục nguồn `sources` trong `configs/settings.yaml`. Đây là danh sách nguồn duy nhất, thay cho danh sách viết cứng trong `extract.py`.
- Engine `duckdb` đọc thêm file JSON và Parquet theo đuôi file. File CSV đọc như trước.
- Thêm lệnh `hcdw make-sources` (nguồn mô phỏng nhiều định dạng), `hcdw parity` (đối chiếu hai engine) và `hcdw bench` (đo hiệu năng).
- `src/sql/transform/1*.sql` đổi cú pháp ép kiểu `x::KIỂU` sang `CAST(x AS KIỂU)`. Phép trừ ngày trong `11_application_calendar.sql` đi qua placeholder. Kết quả không đổi; mục đích là để engine `spark` chạy chính các file này.
- Thêm extra `spark` (`pyspark>=3.5.3,<3.6`) vào `pyproject.toml`.
- Thêm `docs/benchmark.md`: kết quả `hcdw bench` trên dữ liệu thật (25% đến 4×) và CSV so với Parquet.

**Quy tắc dữ liệu chung cho hai engine (bài CO4033)**
- Thêm `pipeline.rules: v1 | v2` (mặc định `v1`, như trước), `HCDW_RULES`; preset `v2` dùng `rules: v2`. Engine `spark` luôn chạy `v2`. Quy tắc `v2` (ép kiểu chặt, cách ly từng dòng) định nghĩa một lần trong `src/hcdw/rules.py`, sinh SQL cho DuckDB và Spark; silver của Spark viết bằng DataFrame API được thay bằng SQL này. Thêm lý do `duplicate_bureau_id`; quarantine của Spark đổi sang schema chung (`_table`, `_reason`, `_batch_id`, `_source`, `_source_file`, `_row`); thêm bảng `staging.quarantine`. `rules` hiệu lực vào báo cáo dựng kho, nhật ký chạy và dấu cấu hình incremental.

**Kho công bố thống nhất (bài CO4033)**
- Mỗi bảng staging thô thêm hai cột cuối `_batch_id` và `_source` (lineage), điền bởi cả hai engine và cả hai bộ quy tắc; file đọc từ thư mục nguồn mang `_batch_id = 'backfill'`. `contract.columns()` không trả hai cột này; `staging_columns()` trả mọi cột.
- Thêm schema `meta` và bảng `meta.build_info` (`05_meta.sql`): engine, mode, rules, storage, contract hash, các lô, thời điểm dựng; `pipeline.py` ghi ở mỗi lần dựng. `ops.contract_hash` là phần SQL / danh mục nguồn / quy tắc của dấu cấu hình incremental, tách ra để dùng chung.
- Engine `spark` nạp mọi bảng staging thô vào kho (trước chỉ `application`, `application_dates`, `bureau`; các bảng con có 0 dòng) và nạp quarantine của lake vào `staging.quarantine`. `extracted_rows` của engine `spark` liệt kê đủ 8 bảng.
- `hcdw parity` so mọi bảng staging (cả `staging.quarantine` khi hai kho cùng `rules: v2`) và mọi bảng `dw`: ghép theo khoá thật của từng bảng (`bureau` theo `sk_id_bureau`, `previous_application` theo `sk_id_prev`), so cả dòng khi bảng không có khoá hoặc khoá bị lặp; bỏ qua khoá thay thế của chiều (khoá ngoại thay bằng khoá nghiệp vụ), so `_batch_id` theo thứ hạng lô, bỏ qua `scored_at` / `built_at`.

**DuckDB ghi lake (bài CO4033)**
- Thêm `pipeline.storage: warehouse | lake` (mặc định `warehouse`, như trước), `HCDW_STORAGE`, `hcdw etl --storage`; preset `v2` dùng `storage: lake`. Engine `spark` luôn dựng trong lake (`--storage warehouse` với engine `spark` là lỗi cấu hình); engine `duckdb` với `storage: lake` cần `rules: v2`.
- Thêm `src/hcdw/lake.py`: layout của lake (đường dẫn từng tầng, xoá khi backfill, thay gold khi incremental) và `load_contract` duy nhất, chuyển từ `src/hcdw/spark/engine.py`; engine `spark` dùng layout này.
- Thêm `src/hcdw/etl/duckdb_lake.py`: engine `duckdb` ghi bronze / silver / quarantine / gold bằng `COPY ... (FORMAT PARQUET)`, backfill và incremental, cùng layout, cùng SQL quy tắc và tổng hợp như engine `spark`. Tách `incremental.aggregate_affected` khỏi `merge_aggregates_duckdb` để hai đường dùng chung.
- `storage` hiệu lực vào `meta.build_info`, báo cáo dựng kho, nhật ký chạy (`storage`) và `data/ops/state.json`; `lake_matches` và các lý do chạy backfill của incremental theo `storage` thay vì theo engine; đổi `storage` thì lần incremental sau chạy backfill.
- Thêm `parity.compare_lakes` (so hai lake từng tầng); ma trận đối chiếu thêm `duckdb-v2-lake`.

**Lake có commit, partition theo lô (bài CO4033)**
- Silver và quarantine của lake chia partition theo lô ở cả hai engine (`silver/<bảng>/_batch_id=<lô>/`, `quarantine/<bảng>/_batch_id=<lô>/`), như bronze; mã lô là tên thư mục, không còn là cột trong file. `lake.read_partitioned` là cách đọc duy nhất phía DuckDB (`load_contract`, worker, `compare_lakes`, incremental); Spark đọc partition dạng chữ (`spark.sql.sources.partitionColumnTypeInference.enabled=false`). Bảng không có dòng nào ở một tầng thì không có partition (trước đây engine `duckdb` ghi một file quarantine rỗng).
- Thêm `<lake>/_commits.json` và `lake.committed` / `commit` / `rollback` / `recover`. Worker commit lô sau khi công bố; lô bị từ chối hoặc lỗi bị rollback (xoá đúng partition của lô, gold về bản đã commit qua `gold_prev/`), nên lần sau vẫn incremental thay vì backfill; trước mỗi lần chạy incremental, worker gỡ partition của lô chưa commit mà một lần chạy chết giữa chừng để lại (nhật ký: `lake_recovered`). Backfill làm rỗng `_commits.json` trước khi xoá lake. `swap_gold` nhận thêm mã lô.
- `ops.incremental_blocker` với `storage: lake` dựa trên các lô đã commit của lake thay vì engine: đổi engine trên cùng lake vẫn chạy incremental. Bỏ `ops.lake_touched` và trường `lake_matches` của `state.json`. `storage: warehouse` giữ nguyên quy tắc cũ.
- `hcdw etl --storage lake` commit lô `backfill` của nó sau khi công bố, nên worker dựng lại lake (backfill) thay vì dựng tiếp.
- Engine `duckdb` ghi file Parquet của lake bằng `pyarrow` (truy vấn DuckDB đẩy ra Arrow) thay cho `COPY ... (FORMAT PARQUET)`: trình đọc vectorized của Spark 3.5 từ chối các đoạn bit-packed có đệm mà DuckDB 2.0 ghi.
- Lake dựng trước thay đổi này (silver không chia partition, không có `_commits.json`) không có lô nào được commit, nên lần chạy đầu của worker trên nó là backfill.

**Đo theo biến thể, tài liệu ba tầng (bài CO4033)**
- `hcdw bench` đo theo biến thể `<engine>-<rules>-<storage>` thay vì theo engine: thêm `--variants` (ví dụ `duckdb-v1-warehouse,duckdb-v2-lake,spark-v2-lake`). `--engines duckdb,spark` vẫn chạy như trước: mỗi engine với rules / storage đang cấu hình. Tổ hợp mà pipeline từ chối bị báo lỗi trước khi đo. Tiến trình đo B1 nhận `--rules` và `--storage` và truyền thẳng cho `pipeline.run`. B3 (`--latency`) đặt `HCDW_RULES` / `HCDW_STORAGE` cho từng biến thể, trả lại như cũ sau phép đo, và dùng khu `b3/<biến thể>/`.
- `bench.csv`, `bench_raw.csv` và `latency.csv` thêm cột `variant`, `rules`, `storage`; `bench.csv` lấy trung vị theo (mức, biến thể).
- Thêm `hcdw bench --out <thư mục>` (nơi ghi kết quả, mặc định `<bench_dir>/results`) và biến `BENCH_DIR` (thay `paths.bench_dir`).
- `docs/engines.md` và `docs/architecture.md` có bảng ba tầng bronze / silver / gold chung cho mọi tổ hợp engine × storage, và bảng công tắc kèm giá trị mặc định / preset `v2`. `docs/benchmark.md` ghi rõ lượt đo 27/11 thuộc biến thể nào, thêm phân tích chi phí cố định và chi phí theo dữ liệu, sửa lại phần giải thích vì sao Spark chậm hơn, và thêm bảng chờ đo cho `duckdb-v2-lake` và `spark-v2-lake`.

**Cửa nạp, worker, trang Pipeline (bài CO4033)**
- Thêm cửa nạp `POST /api/ingest` và lệnh `hcdw ingest`: mỗi lần gửi thành một lô trong `data/landing/`. Thêm `GET /api/ingest/sources` (hợp đồng dữ liệu của nguồn) và `GET /api/ingest[/{batch_id}]`.
- Thêm `hcdw worker`: dựng kho từ các lô đã công bố cộng lô mới, chấm điểm bằng mô hình có sẵn, công bố hoặc từ chối từng lô. Nhật ký mỗi lần chạy ở `data/ops/runs/`; đọc qua `GET /api/pipeline/runs[/{run_id}]` và `GET /api/pipeline/status`.
- Thêm trang web Pipeline (`/pipeline`).
- Thêm `api.reload_on_publish` (mặc định `false`, như trước) và `hcdw serve --reload-on-publish`.
- `hcdw etl`, `hcdw worker` và `hcdw score` dùng chung khoá `data/ops/pipeline.lock` (`hcdw score` báo lỗi ngay nếu một lệnh khác đang ghi kho).
- `pipeline.run` nhận thêm `files` (dựng từ danh sách file của các lô) và `score` (chấm điểm trước kiểm tra chất lượng). Mặc định không đổi.
- `dss.score`: tách lõi chấm điểm `score_applications` khỏi `score_all`; `hcdw score` chạy như trước.
- Engine `spark`: mỗi lần dựng xoá cả bốn tầng của lake trước khi viết lại; mỗi file vào bronze dưới lô của nó.
- Thêm `python-multipart` vào extra `api`.

**Chế độ incremental và Source Simulator (bài CO4033)**
- Thêm `pipeline.mode: backfill | incremental` (mặc định `backfill`, như trước), `HCDW_MODE`, `hcdw worker --mode`. Incremental chạy cho cả hai engine; worker tự chạy backfill khi không dựng tiếp được và ghi lý do. Trạng thái ở `data/ops/state.json`.
- Thêm `src/hcdw/incremental.py` (khách bị ảnh hưởng, tổng hợp lại cho nhóm khách, chép kết quả chấm) và phần incremental của engine `spark` (`build_lake_incremental`).
- Thêm `cleaning.income_cap_basis: all | train` (mặc định `all`, như trước).
- Thêm preset `v2` (`HCDW_PROFILE`, `--profile v2` cho `hcdw worker` và `hcdw serve`).
- Bộ dịch SQL tổng hợp chuyển từ `src/hcdw/spark/gold.py` sang `aggregate_queries` trong `src/hcdw/etl/aggregate.py`; `gold.queries()` gọi lại nó.
- `dss.score.score_applications` nhận `application_ids` để chấm một nhóm hồ sơ.
- `hcdw parity --incremental`; đối chiếu bỏ qua `scored_at` và so thêm `dw.fact_rule_hit`.
- `hcdw bench --latency` (B3).
- Thêm Source Simulator ở `tools/source_simulator/` (Streamlit, extra `simulator`) và 7 ca test JSON chạy trong pytest.
- Review toàn bộ: worker luôn ghi nhật ký và trạng thái lô, phân loại lỗi máy / lỗi dữ liệu, thử lại tối đa 3 lần, không chạy hai worker; cửa nạp đòi `Content-Length` và từ chối gửi chéo nguồn; mã lô cấp khi lô đã chép xong; JSON hỏng không làm sập API; incremental chấm lại tất cả khi lô chạm lịch sử của khoản vay lịch sử, chạy backfill khi mô hình hoặc cấu hình chấm điểm đổi; silver của Spark xếp "bản giao đầu tiên" theo lô và không để bản giao bị từ chối chặn bản đúng; ép số nguyên làm tròn như DuckDB; engine `duckdb` giữ mọi quyết định cách ly của Spark trên lô đã công bố; đối chiếu báo lỗi khi chỉ một kho được chấm.
- Trang Pipeline làm lại: danh sách lô bên trái, chi tiết bên phải (4 giai đoạn, thanh thời gian, thẻ Outcome, tab dữ liệu). `GET /api/pipeline/status` trả engine và chế độ của worker đang chạy, kèm `configured`.
- Source Simulator làm lại: nút kịch bản, form hồ sơ gọn, ô kết quả tự theo dõi lô (không cần Refresh), lịch sử các ca trong phiên, theme của web app (`tools/source_simulator/.streamlit/config.toml`). Chạy bằng `cd tools/source_simulator && streamlit run app.py`; `HCDW_API_URL` đặt địa chỉ API.
- Engine `duckdb` dựng từ các lô: trong lô đã công bố, dòng hồ sơ lặp lại hoặc thiếu mã bị bỏ qua (giữ quyết định của engine `spark`, để đổi engine không làm mọi lô sau bị từ chối).

**Hiệu năng silver của quy tắc `v2` (bài CO4033, 29/11)**
- Kết quả không đổi: cùng dòng nhận, cùng dòng quarantine (kể cả `_row` và bản trùng nào bị giữ lại), cùng layout lake và cùng kho công bố. Đo trên dữ liệu thật, backfill, máy rảnh: `duckdb-v2-lake` 98 s → 39 s (silver 62,6 → 17,8 s, bronze 24,4 → 8,5 s); `spark-v2-lake` 321 s → 151 s (silver 226,5 → 68,4 s, gold 41,6 → 31,1 s).
- `rules.cast_sql`: số nguyên tối đa 18 chữ số và số thập phân không mũ (tối đa 300 chữ số phần nguyên) đi đường ngắn, đọc thẳng một lần; giá trị khác vẫn qua đường thập phân như trước. Spark bỏ khoảng trắng bằng `trim(BOTH … FROM …)` thay cho regex, cùng tập ký tự.
- Silver chạy hai lượt (`rules.silver_relation`): lượt một không dựng `_row`, lượt hai chạy quy tắc đầy đủ chỉ trên các nhóm khoá có dòng bị từ chối hoặc dòng hoà nhau. Bước kiểm tra trùng không còn xếp theo các cột đã nằm trong khoá chia nhóm. `classify_sql` nhận thêm `raw`, trả thêm `_affected`, và chỉ giữ `_row` cho dòng bị từ chối. Thêm `affected_sql`, `restrict_sql`, `merge_sql`; `extract.silver_relation` / `drop_silver_relation` / `reasons` dùng chung cho hai đường DuckDB.
- Engine `spark`: bỏ `localCheckpoint` toàn bộ phân loại (tràn bộ nhớ, có lần OutOfMemoryError ở `pos_cash_balance`); mỗi lượt ghi vào Parquet tạm trong `spark.local.dir`, xoá sau khi ghi xong. Silver chạy ba bảng cùng lúc (`TABLE_THREADS`), bảng lớn trước; backfill và incremental dùng chung `_silver`. JVM thêm cờ `-XX:-DontCompileHugeMethods`.
- Engine `duckdb` với `storage: lake`: mỗi Arrow batch là một file Parquet riêng, tám file được mã hoá song song (`WRITERS`); tên file xếp theo thứ tự truy vấn.

**Đo lại: chỉ so `duckdb-v2-lake` với `spark-v2-lake` (bài CO4033, 29/11)**
- `docs/benchmark.md` chỉ còn phép so hai biến thể cùng khối việc. B1, B3 và đối chiếu incremental đo lại với mã hiện tại (`data/bench/results/variants/`, `data/bench/parity/parity_incremental_<engine>.json`); B2 giữ nguyên vì chỉ đo định dạng file.
- Bỏ khỏi trang các số của lượt 27/11 (B1) và 28/11 (B3, đối chiếu incremental), vốn đo `duckdb-v1-warehouse` và engine `spark` với silver viết bằng DataFrame API: B1 ở mức 100% là 12,2 s (DuckDB v1) và 156,4 s (Spark); B3 incremental là 7–10 s (DuckDB v1) và 22–26 s (Spark). File gốc vẫn ở `data/bench/results/`.
- Ví dụ `--variants` trong README và `docs/engines.md` đổi thành `duckdb-v2-lake,spark-v2-lake`.

## 15/11

**Phạm vi KPI trên web**
- Trước: KPI của Overview, Playground và `/api/grades` chỉ tính trên khoản vay lịch sử (tập train).
- Nay: mọi số tổng hợp tính trên mọi hồ sơ đã chấm. Tỷ lệ vỡ nợ, tỷ lệ của luật và AUC vẫn chỉ tính trên khoản vay lịch sử.
- `/api/grades` đổi mặc định từ `scope=train` sang `scope=all`.
- `POST /api/policy/simulate` chạy trên mọi hồ sơ. Response thêm `n_historical`, `transitions[].n_historical` và `rules[].n_violators_all`.
- Định nghĩa "danh mục" trong business_requirements.md đổi từ "khoản vay lịch sử" sang "mọi hồ sơ (đã chấm)".

**Giao diện**
- Trang OLAP (gồm tab Drill-down và Saved queries) gộp vào trang Analytics. Analytics gồm hai tab Cube (`POST /api/analytics/cube`) và SQL queries.
- Bỏ trạng thái lọc dùng chung giữa các trang. Cube không cache; các truy vấn khác của API (Overview, Grades, Rules, SQL queries, Explorer `book`) được nhớ bằng `lru_cache`.
- Overview thêm ô waffle "Out of every 100 applications · Historical loans".
- Playground: bảng Policy impact và bảng By grade thu gọn được thay bằng 5 ô KPI chính, Decision mix kèm Who moves, bảng Policy by grade và thẻ Rules. Thẻ Rules bật/tắt được từng luật và đổi ngưỡng của luật có `param`.
- Grades & model thêm nút chọn phạm vi All applications / Historical loans / New applications.
- Bỏ các trang Segments, Credit history, Score an applicant, và phần what-if trên Application details. Các endpoint what-if và simulator chỉ còn dùng qua API.
- Đường dẫn cũ chuyển hướng như sau:
  - `/segments?dim=X` → `/?dim=X`;
  - `/portfolio` → `/`;
  - `/credit-history` → `/?dim=credit_history_status`;
  - `/olap`, `/drilldown` → `/analytics`;
  - `/policy` → `/playground`;
  - `/assessment`, `/simulator` → `/applications-details`.

**Dữ liệu**
- Thêm nguồn mô phỏng `data/synthetic/application_dates.csv` (`hcdw synth-dates`). Nguồn này cho ngày nộp hồ sơ và ngày có kết quả.
- Khi có nguồn này, `dim_time` làm role-playing dimension trên cả fact hồ sơ vay.
- `data/sample/` được tạo lại và có thêm `application_dates.csv.gz`.

**Số liệu đo lại**

| Hạng mục | Trước | Nay |
|---|---|---|
| `hcdw etl` | khoảng 40 giây | khoảng 15 giây (13,6 giây) |
| `hcdw etl --score` | 81 giây | khoảng 1,5 phút (86 giây) |
| Dung lượng CSV | ghi 2,6 GB | 2,7 GB |
| Số kiểm tra chất lượng | 25 | 50 |
| Số trường lọc của Explorer | 44 | 45 |
| `POST /api/policy/simulate` | 27–35 ms (lần đầu 140 ms); 42–50 ms | đọc dữ liệu một lần khoảng 0,5 giây, sau đó khoảng 35–45 ms mỗi lần |
| Truy vấn OLAP | 50–200 ms lần đầu, dưới 5 ms khi có cache | cube khoảng 15–60 ms, không cache |
| Python (ghi trong tài liệu) | 3.12 | 3.11+ (theo `pyproject.toml`) |

- Số của dss_design.md §9.5 trước đây tính trên tập train: Duyệt mặc định 52,07%, Approve C 74,9%, Loosen 59,3%, Tighten 29,6%.
- Nay §9.5 tính trên mọi hồ sơ: 51,86% / 74,90% / 59,10% / 29,31%.
- Các số trên khoản vay lịch sử đo lại và không đổi so với 14/11.

## 14/11 — chốt thiết kế DSS

**Quyết định của người dùng**
- Giữ luật BR-RF-05. Bỏ luật DTI.
- Hạn mức A/B/C/D/E = 8/6/4/3/0 lần thu nhập, là giá trị ban đầu.
- Mọi chữ hiển thị trên web viết tiếng Anh. Quyết định này thay cho dòng "nhãn và chữ hiển thị trên giao diện viết tiếng Việt" trong plan.
- Simulator chỉ bắt buộc `amt_income` và `amt_credit`.
- Mốc QA cho `credit_history_status` lấy theo định nghĩa của kho: No bureau 10,12%, Clean history 7,62%, Current overdue 16,11%. Mốc này thay cho con số 15,90% trong plan và data_profiling.md.

**Ước tính trước khi có mô hình (thang tạm theo `ext_source_mean`)**
- Duyệt 48,0%, Thẩm định thêm 45,4%, Từ chối 6,5%.
- Vỡ nợ nhóm duyệt 3,59%; 15,7% hồ sơ bị hạ hạng.
- PD thật sau đó cho tỷ lệ duyệt cao hơn và nhóm duyệt sạch hơn (dss_design.md §9.3).

**Thay đổi giao diện code so với plan (chỉ thêm, không đổi tên hay bỏ)**
- `segment_risk` thêm `rate_key`, `rate_n`, `is_trigger`.
- `fact_risk_assessment` và `fact_rule_hit` thêm cột.
- `v_application_wide` thêm `downgraded`.
- `rules.load_catalog` đọc thêm `mart.rule_stats`.
- `model.pkl` thêm `features` và `fold_models`.
- `oof_pd.parquet` thêm `fold` và `pd_raw`.
- `predict.score` và `predict.explain` thêm tham số `folds`.
- `decision` dùng mã `approve|review|reject`, kèm `decision_label`.

**Điểm triển khai khác bản thiết kế Stage 1**
- Kiểm tra config chuyển từ `load_policy`/`load.py` sang `hcdw.config.validate_dss`.
- Ngưỡng cắt thu nhập 900.000 không còn viết cứng; giá trị được đọc từ kho lúc chạy.
- Nhãn `*` của phân khúc hiển thị thành `Any`.
- Hạng luật NULL hiển thị thành `No rule hit` trong các API phân tích.
- Thêm kiểm tra điểm lệch mô hình (`trained_at`) sau khi train lại.

**Các stage**

| Stage | Nội dung |
|---|---|
| 1 | Thiết kế DSS |
| 2 | Config, ETL, view DSS |
| 3 | Mô hình |
| 4 | API |
| 5 | QA |

## 10/11 — chốt star schema

- Bản nháp Day 1 được rà soát: thêm `dim_bureau_category` và `close_date_key`.
- Cả nhóm review và chốt (freeze) lúc 21:00.
