# Home Credit Data Warehouse & DSS (CO4031 - HK261)

Kho dữ liệu (star schema) + ETL + OLAP + web dashboard + DSS xếp hạng tín dụng A–E trên bộ
[Home Credit Default Risk](https://www.kaggle.com/competitions/home-credit-default-risk/data).

## Kiến trúc

```
Kaggle CSV (data/raw | data/sample)  +  data/synthetic/application_dates.csv (mô phỏng, hcdw synth-dates)
   │  hoặc nguồn nhiều định dạng mô phỏng (data/sources, hcdw make-sources): JSON, CSV, Parquet
   │  hoặc theo lô qua cửa nạp: POST /api/ingest | hcdw ingest → data/landing → hcdw worker (dựng, chấm, công bố)
   │    chế độ backfill (dựng lại từ mọi lô) | incremental (chỉ thêm lô mới); Source Simulator là một nguồn như thế
   │  hcdw etl: hợp đồng staging → clean → load → quality
   │    bronze (thô, như lúc giao) → silver (đã làm sạch, tách theo bảng, chia theo lô) → gold (tổng hợp cho mô hình)
   │    engine duckdb (mặc định): silver + gold là bảng staging.* ngay trong file kho (storage warehouse)
   │    storage lake: cả ba tầng là Parquet trong data/lake, ghi bởi PySpark (engine spark, luôn luôn)
   │      hoặc DuckDB (engine duckdb + rules v2), cùng quy tắc và cùng SQL tổng hợp: chỉ khác bộ máy chạy
   ▼
DuckDB hc.duckdb:  staging.*  →  dw.dim_* + dw.fact_*  →  mart.* (views)
   │  hcdw train: LightGBM 5-fold OOF + isotonic → models/
   │  hcdw score: PD → hạng điểm, luật → hạng luật, hạng cuối + chính sách → dw.fact_risk_assessment
   ▼  read-only SQL
FastAPI (src/hcdw/api)  ──  query layer + cube + explorer + DSS (src/dss)   hcdw serve  → /api/*
   ▼  HTTP JSON
React + TypeScript + Tailwind + Recharts (frontend/)                            → /
```

Hai engine, ba tầng dữ liệu, các công tắc `pipeline.engine` / `rules` / `storage` / `mode` (mặc định `duckdb` / `v1` / `warehouse` / `backfill`; preset `v2` = `spark` / `v2` / `lake` / `incremental`) và data lake được mô tả trong [docs/engines.md](docs/engines.md); cửa nạp, worker, hai chế độ backfill/incremental và trang Pipeline trong [docs/pipeline.md](docs/pipeline.md); công cụ thử Source Simulator trong [docs/source_simulator.md](docs/source_simulator.md).

Sơ đồ chi tiết (kiến trúc hệ thống, ETL, star schema, data lineage, luồng truy vấn, DSS, phép OLAP trên Analytics, phạm vi KPI) nằm trong
[docs/architecture.md](docs/architecture.md). Mỗi sơ đồ là một file SVG vẽ tay trong `docs/diagrams/`; trang **Architecture** của web app hiển thị đúng các file đó.

Kho dữ liệu là **DuckDB**: chạy local bằng file `data/warehouse/hc.duckdb`, hoặc trên
**MotherDuck** (DuckDB cloud) để cả nhóm dùng chung. Chọn nơi dùng bằng biến `DW_TARGET` trong `.env`.

## Bắt đầu nhanh

Cần Python 3.11+ và Node.js 20+. Các bước chạy theo thứ tự, từ thư mục gốc của repo.

**1. Cài đặt**

| | Windows (PowerShell) | macOS / Linux |
|---|---|---|
| Môi trường Python | `python -m venv .venv` | `uv sync --all-extras` (bỏ qua dòng dưới) |
| Gói Python | `.venv\Scripts\pip install -e ".[etl,api,ml,dev]"` | |
| Giao diện web | `cd frontend; npm install; npm run build; cd ..` | `cd frontend && npm install && npm run build && cd ..` |
| Cấu hình | `copy .env.example .env` | `cp .env.example .env` |

Engine `spark` (tuỳ chọn) cần thêm Java 17 (`JAVA_HOME`, hoặc macOS: `brew install openjdk@17`) và gói `.[spark]` (đã gồm trong `uv sync --all-extras`; Windows: thêm `spark` vào danh sách extras ở dòng trên).

Sau bước này lệnh `hcdw` nằm ở `.venv\Scripts\hcdw` (Windows) hoặc `.venv/bin/hcdw` (macOS/Linux); kích hoạt môi trường (`.venv\Scripts\activate` hoặc `source .venv/bin/activate`) để gõ thẳng `hcdw`.

**2. Dựng kho và chấm điểm.** Chọn một trong hai nguồn dữ liệu:

| Nguồn | Lệnh | Thời gian |
|---|---|---|
| Dữ liệu mẫu có sẵn trong repo (khoảng 5.000 khách, không cần tài khoản Kaggle) | `hcdw etl --source sample --score` | khoảng 35 giây |
| Dữ liệu thật | `hcdw download` → `hcdw synth-dates` → `hcdw etl --source raw --score` | khoảng 1,5 phút cho bước cuối |

`hcdw download` cần đã tham gia cuộc thi trên Kaggle và có `KAGGLE_API_TOKEN` trong `.env` (hoặc `~/.kaggle/kaggle.json`). `hcdw synth-dates` sinh nguồn ngày mô phỏng; dữ liệu mẫu đã kèm sẵn file này.

**3. Mở web app:** `hcdw serve`, rồi vào http://127.0.0.1:8000.

**4. Kiểm thử (tùy chọn):** `pytest -q` (macOS: `.venv/bin/python -m pytest -q`).

Báo cáo và slide build riêng: xem [reports/latex](reports/latex) (`latexmk -pdf -shell-escape main.tex`) và [reports/slides/README.md](reports/slides/README.md) (`latexmk -xelatex slides.tex`).

## Các lệnh hcdw

| Lệnh | Việc làm |
|---|---|
| `hcdw download` | Tải dữ liệu Kaggle về `data/raw/`. Trước đó phải join cuộc thi trên Kaggle và đặt `KAGGLE_API_TOKEN` trong `.env` (hoặc `~/.kaggle/kaggle.json`) |
| `hcdw fixture` | Sinh dữ liệu giả nhỏ vào `data/fixture/` để thử pipeline khi chưa tải dữ liệu thật (kèm `application_dates.csv`) |
| `hcdw synth-dates` | Sinh nguồn **mô phỏng** `data/synthetic/application_dates.csv` (ngày nộp hồ sơ, ngày có kết quả) từ `data/raw/`. Tất định, không có xu hướng; chạy trước `hcdw etl`. Không có file thì mọi hồ sơ nằm ở ngày mốc. Chi tiết: [docs/data_dictionary.md](docs/data_dictionary.md) |
| `hcdw etl --source raw` | Chạy ETL đầy đủ (khoảng 15 giây trên dữ liệu thật). `--source` nhận `raw`, `sample`, `fixture` hoặc một thư mục |
| `hcdw etl --score` | ETL rồi train và chấm điểm luôn (khoảng 1,5 phút trên dữ liệu thật). Cần `.[ml]` |
| `hcdw etl --engine spark` | Dựng kho bằng engine Spark (data lake bronze/silver/gold ở `data/lake/`). Mặc định lấy `pipeline.engine` trong `configs/settings.yaml`. Xem [docs/engines.md](docs/engines.md) |
| `HCDW_RULES=v2 hcdw etl --storage lake` | Engine DuckDB ghi cùng data lake đó (cần quy tắc chung `rules: v2`), rồi nạp hợp đồng từ lake như engine Spark. Mặc định lấy `pipeline.storage` (`warehouse`) |
| `hcdw make-sources` | Sinh nguồn **mô phỏng** nhiều định dạng (JSON, CSV, Parquet) vào `data/sources/` từ dữ liệu Kaggle; dựng kho từ đó bằng `hcdw etl --source sources` |
| `hcdw ingest <file hoặc thư mục>` | Gửi file thành một lô vào `data/landing/` như một hệ thống nguồn (cùng cửa với `POST /api/ingest`). Xem [docs/pipeline.md](docs/pipeline.md) |
| `hcdw worker` | Dựng kho từ các lô đã nhận, chấm điểm bằng mô hình có sẵn, công bố hoặc từ chối từng lô; nhật ký ở `data/ops/runs/`. `--once` xử lý hết lô đang chờ rồi dừng; `--mode incremental` chỉ thêm lô mới; `--profile v2` = Spark + incremental |
| `hcdw parity --source raw` | Dựng kho bằng cả hai engine từ cùng dữ liệu và kiểm tra hai kho giống nhau (`--score` để so cả kết quả chấm điểm). `--incremental --engine <e>`: so backfill với incremental của một engine |
| `hcdw bench` | Đo thời gian, bộ nhớ đỉnh khi dựng kho ở nhiều mức dữ liệu (`--scales`) và so CSV với Parquet (`--no-storage` để bỏ). Đơn vị đo là biến thể `<engine>-<rules>-<storage>`: `--variants duckdb-v2-lake,spark-v2-lake` (hai biến thể làm cùng khối việc, là phép so trong benchmark.md); `--engines duckdb,spark` (mặc định) là mỗi engine với rules / storage đang cấu hình. `--latency`: độ trễ từ lúc nộp lô đến lúc công bố theo biến thể × chế độ × cỡ lô. Kết quả ở `data/bench/results/` hoặc `--out <thư mục>`. Chạy lâu trên dữ liệu thật. Xem [docs/benchmark.md](docs/benchmark.md) |
| `cd tools/source_simulator && streamlit run app.py` | Source Simulator: tạo hồ sơ và lịch sử tổng hợp, gửi qua `POST /api/ingest`, so mong đợi với thực tế. Cần `.[simulator]`. Xem [docs/source_simulator.md](docs/source_simulator.md) |
| `hcdw train` | Train mô hình DSS (LightGBM 5-fold + hiệu chỉnh isotonic) vào `models/`. In AUC và các yếu tố SHAP lớn nhất |
| `hcdw score` | Chấm mọi hồ sơ (PD, hạng A–E, chính sách) vào `dw.fact_risk_assessment` và `dw.fact_rule_hit`. Chạy lại sau mỗi lần `hcdw train` |
| `hcdw sample --n 5000` | Tạo `data/sample/` (dữ liệu mẫu để nộp bài) từ `data/raw/` |
| `hcdw dq` | Chạy lại các bước kiểm tra chất lượng dữ liệu |
| `hcdw olap [01]` | Chạy các truy vấn OLAP mẫu (ROLLUP, CUBE, drill-down, slice/dice, PIVOT, RANK) |
| `hcdw serve` | Mở web app tại http://127.0.0.1:8000 (API + dashboard đã build). Tài liệu API: `/docs`. `--reload-on-publish`: API tự mở lại kho khi worker công bố bản mới |
| `hcdw push` | Đẩy kho local lên MotherDuck (cần `MOTHERDUCK_TOKEN`) |
| `hcdw info` | Xem kho đang dùng và số dòng của từng bảng |
| `hcdw ui` | Mở DuckDB UI (giao diện SQL trên trình duyệt) tại http://localhost:4213, kho gắn ở chế độ chỉ đọc (catalog `hc`) |
| `python scripts/capture_figures.py` | Chụp ảnh các trang và sơ đồ vào `reports/figures/` (cần `hcdw serve` đang chạy) |

Lưu ý: với file DuckDB local, chỉ một tiến trình được ghi vào kho. Hãy **tắt `hcdw serve` trước khi chạy `hcdw etl` hoặc `hcdw score`**
(nếu quên, lệnh sẽ báo lỗi rõ ràng và kho đang dùng vẫn giữ nguyên). Sau `hcdw train`, chạy `hcdw score` trước khi mở lại web; nếu không, trang Application details báo mô hình mới hơn điểm đã lưu và yêu cầu chạy `hcdw score`.

Các trang web (trang DSS cần chạy `hcdw etl --score` trước `hcdw serve`):

| Nhóm | Trang | Việc làm |
|---|---|---|
| Menu chính | Overview `/` | Ô waffle "Out of every 100 applications" (khoản vay lịch sử theo quyết định × kết quả; bấm một ô để mở Explorer); 5 KPI trên mọi hồ sơ đã chấm, tỷ lệ vỡ nợ chỉ trên khoản vay lịch sử (không theo bộ lọc); phân tích nhóm khách theo một thuộc tính tự chọn (Group by); bấm một cột để mở Explorer với nhóm đó |
| Menu chính | Analytics `/analytics` | Tab **Cube**: thanh lọc dạng chip (slice/dice), Interval Year / Quarter / Month cho các biểu đồ theo thời gian, 4 biểu đồ cố định, bảng Cube với ▲/▼ (roll-up / drill-down theo năm ↔ quý ↔ tháng), × bỏ chiều, + thêm chiều, ⇄ pivot, chọn measure; bấm một ô hoặc một cột để mở Explorer. Trạng thái lưu trên URL (`?state=`). Tab **SQL queries**: 6 truy vấn OLAP mẫu |
| Menu chính | Explorer `/explore` | Lọc một nhóm hồ sơ bằng điều kiện dạng chip (trường · toán tử · giá trị, lưu trên URL); so với mọi hồ sơ: quy mô, tỷ lệ quyết định, rủi ro còn lại, rủi ro đã chặn, kết quả của nhóm thẩm định thêm; danh sách hồ sơ phân trang, chọn cột, bấm dòng để mở Application details |
| Menu chính | Application details `/applications-details` | Tra một hồ sơ: ba hạng, đề xuất, hạn mức, SHAP, luật vi phạm, thông tin khách |
| Menu chính | Pipeline `/pipeline` | Bên trái: các lô (đang chờ, đã công bố, bị từ chối kèm lý do). Bên phải: lô được chọn qua 4 giai đoạn Ingest → Build → Score → Publish kèm thời gian từng chặng, kết quả của từng hồ sơ trong lô (hạng, quyết định, PD, luật vi phạm, liên kết tới Application details), dòng bị cách ly, các tab dữ liệu đã gửi / trong kho / kiểm tra chất lượng. Worker, engine và chế độ đang chạy ở góc phải. Tự cập nhật |
| Menu chính | Playground `/playground` | Mô phỏng chính sách: preset (Approve C, Loosen, Tighten, Rules off) và Reset; 5 KPI hiện hành → mô phỏng; Decision mix kèm Who moves; bảng Policy by grade (ngưỡng PD, quyết định, hạn mức); thẻ Rules (bật/tắt từng luật, đổi ngưỡng của luật có tham số) |
| Tham khảo (chân sidebar) | Grades & model `/grades` | Chọn phạm vi All applications / Historical loans / New applications (mặc định All) và loại hạng Score / Rule / Final; thang hạng, yếu tố ảnh hưởng điểm, PD so với vỡ nợ thực tế |
| Tham khảo (chân sidebar) | Architecture `/architecture` | Sơ đồ thiết kế |


API chính (tài liệu đầy đủ ở `/docs` khi chạy `hcdw serve`; hợp đồng DSS ở [docs/dss_design.md](docs/dss_design.md) §7):

| API | Dùng cho |
|---|---|
| `GET /api/kpis/summary` | 5 KPI của Overview |
| `POST /api/analytics/cube` | Khối OLAP của trang Analytics (slice/dice, roll-up/drill-down, pivot) |
| `GET /api/by/{dim}`, `GET /api/olap/*` | Phân tích theo chiều (Overview); truy vấn SQL mẫu (Analytics, tab SQL queries) |
| `GET /api/meta` | Danh sách chiều, measure, giá trị của từng chiều, phân cấp thời gian (mọi trang) |
| `GET /api/explore/fields`, `POST /api/explore/metrics`, `POST /api/explore/applications` | Explorer: danh sách trường lọc, chỉ số nhóm so với mọi hồ sơ, danh sách hồ sơ. `POST /api/explore/metrics` cũng cấp số cho ô waffle của Overview |
| `GET /api/assessment/{id}` | Application details |
| `GET /api/grades`, `GET /api/explain/global` | Grades & model; `/api/grades` còn dùng cho Playground |
| `GET /api/rules`, `POST /api/policy/simulate` | Playground |
| `GET /api/ingest/sources`, `POST /api/ingest`, `GET /api/ingest[/{batch_id}]` | Cửa nạp: hợp đồng dữ liệu của nguồn, nhận lô, trạng thái lô |
| `GET /api/pipeline/status`, `GET /api/pipeline/runs[/{run_id}]` | Pipeline |
| `POST /api/assessment/what-if`, `/api/simulator/*` | Chỉ API: what-if một hồ sơ, chấm hồ sơ nhập tay |
| `GET /api/pivot`, `GET /api/kpis`, `GET /api/cross`, `/api/hierarchy`, `/api/bureau/*` | Chỉ API |

### Phát triển giao diện
Chạy hai terminal: `hcdw serve --reload` (API ở cổng 8000) và `cd frontend && npm run dev` (giao diện ở cổng 5173, tự chuyển `/api` sang cổng 8000).

### Dùng chung kho qua MotherDuck
1. Chạy `hcdw etl --source raw --push` (hoặc chạy `hcdw push` sau khi ETL xong).
2. Máy dùng chung đặt `DW_TARGET=motherduck` và `MOTHERDUCK_TOKEN=...` trong `.env`. Web app và `hcdw olap` sẽ đọc thẳng từ cloud, không cần tải 2,7 GB dữ liệu. `hcdw train` và `hcdw score` chỉ chạy trên kho local, nên chạy `hcdw etl --score --push` để đẩy cả điểm lên cloud.

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| `src/sql/ddl/` | Schema `staging` / `dw` / `mart`, DDL star schema có ràng buộc |
| `src/sql/transform/` | `1x` gộp nhiều dòng, `2x` dimension, `3x` fact |
| `src/sql/marts/` | View cho web app (`40_`), luật DSS (`45_`) và KPI (`50_`) |
| `src/sql/olap/` | Truy vấn OLAP mẫu để đưa vào báo cáo |
| `src/hcdw/` | Package Python: config, kết nối DB, ETL, CLI, sample, fixture, danh mục nguồn (`source_files.py`, `sources.py`), hợp đồng staging (`contract.py`), đối chiếu (`parity.py`), benchmark (`bench.py`), landing (`landing.py`), worker (`worker.py`), chế độ incremental (`incremental.py`), khoá, nhật ký chạy và trạng thái (`ops.py`) |
| `src/hcdw/spark/` | Engine Spark: phiên Spark, data lake bronze/silver/gold, nạp hợp đồng vào DuckDB |
| `src/hcdw/api/` | FastAPI: toàn bộ SQL của web app (`queries.py`), các endpoint (`app.py`), cửa nạp và pipeline (`ingest.py`) |
| `tools/source_simulator/` | Source Simulator (Streamlit, ứng dụng riêng, chỉ gọi API công khai) và các ca test JSON |
| `frontend/` | React + Tailwind: các trang ở bảng trên (menu chính và hai trang tham khảo) |
| `src/dss/` | Features, train, predict (PD + SHAP), rules, grading (A–E, chính sách), score, policy (mô phỏng) |
| `models/` | `model.pkl` và `oof_pd.parquet` (không commit, sinh lại bằng `hcdw train`), `metrics.json` |
| `docs/` | `business_requirements.md`, `dss_design.md`, `star_schema.md`, `etl_mapping.md`, `architecture.md`, `diagrams/`, `kpi_definitions.md`, `data_dictionary.md`, `data_profiling.md`, `engines.md` (engine DuckDB và Spark, data lake, đối chiếu, benchmark), `benchmark.md` (kết quả đo DuckDB và Spark), `pipeline.md` (cửa nạp, worker, backfill/incremental, nhật ký chạy, trang Pipeline), `source_simulator.md` (công cụ thử), `CHANGELOG.md` (lịch sử phiên bản) |
| `reports/` | LaTeX báo cáo, hình, slide |
| `notebooks/` | EDA và thử nghiệm |
| `tests/` | pytest trên dữ liệu fixture (ETL, API, DSS, hai engine, cửa nạp và worker, incremental, Source Simulator) |
| `data/` | `raw/`, `warehouse/`, `synthetic/`, `sources/`, `lake/`, `landing/` (lô đã nhận), `ops/` (nhật ký chạy) và đầu vào benchmark không commit (sinh lại bằng `hcdw synth-dates`, `hcdw make-sources`, `hcdw etl --engine spark`, `hcdw bench`) · `sample/` và `bench/results/` được commit |


## Kiểm thử

```bash
pytest                          # Windows (venv đã kích hoạt)
.venv/bin/python -m pytest -q   # macOS
```

Test của engine `spark` cần Java 17; máy không có Java thì các test đó được bỏ qua kèm lý do.

```bash
cd frontend && npm run typecheck
```

## Nộp bài (đúng mục 5.1 của đề)
`report.pdf` (lấy từ `reports/latex`) · `src/` + `frontend/` (không gồm `node_modules`) · `data/` (chỉ `sample/` và README) · `slides.pdf` · link video đặt ở trang bìa báo cáo.

Tạo file ZIP nộp bài (sau khi đã commit báo cáo và slide mới nhất, và đã `npm run build`):

```bash
python scripts/package_submission.py
```

Kết quả: `submission/CO4031_2311186_2310853_2310381.zip` gồm báo cáo `CO4031_2311186_2310853_2310381.pdf`, `slides.pdf`, `README.md` (cách chạy), `data/sample/`
và `src/` chứa toàn bộ project kèm frontend đã build sẵn. Trong ZIP, chạy từ `src/` theo README đi kèm
(`hcdw etl --source sample --score` rồi `hcdw serve`); chỉ những file đã commit mới được đóng gói.
